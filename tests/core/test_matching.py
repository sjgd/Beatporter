"""Offline tests for the Beatport -> Spotify matcher."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from src.matching import (
    MatchCache,
    Matcher,
    SearchError,
    clean_artist,
    mix_class,
    score_candidate,
    split_spotify_name,
    strip_feat,
)
from src.models import BeatportTrack
from src.spotify_utils import _slim_track


def bp(
    name: str, mix: str, artists: list[str], ms: int = 360000, **kw: Any
) -> BeatportTrack:
    """Build a Beatport track with defaults."""
    return BeatportTrack(
        name=name,
        mix=mix,
        artists=artists,
        remixers=kw.pop("remixers", []),
        release=name,
        label="L",
        duration="",
        duration_ms=ms,
        **kw,
    )


def sp(
    tid: str, name: str, artists: list[str], ms: int = 360000, **album: str
) -> dict[str, Any]:
    """Build a Spotify search item."""
    return {
        "id": tid,
        "name": name,
        "artists": [{"name": a} for a in artists],
        "duration_ms": ms,
        "album": {"album_type": album.get("album_type", "single"), "name": "x"},
    }


class FakeSearch:
    """Return canned results per query prefix and count calls."""

    def __init__(self, results: dict[str, list[dict[str, Any]]]) -> None:
        """Map query substrings to result lists."""
        self.results = results
        self.calls: list[str] = []

    def __call__(self, query: str) -> list[dict[str, Any]]:
        """Run a fake search."""
        self.calls.append(query)
        for key, items in self.results.items():
            if key in query:
                return items
        return []


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Taking Flight feat. Nathan Nicholson", "Taking Flight"),
        ("Tremble (ft. Kim English)", "Tremble"),
        ("Dance With Me", "Dance With Me"),
        ("Track (with Bob)", "Track"),
        ("Another Song - feat. bbyclose", "Another Song"),
        ("Track Ft. Artist", "Track"),
        ("  Track feat. Artist  ", "Track"),
    ],
)
def test_strip_feat(raw: str, expected: str) -> None:
    """Featuring credits are removed, titles containing "with" are kept."""
    assert strip_feat(raw) == expected


def test_clean_artist_and_split_name() -> None:
    """Country suffixes go; Spotify version text is split off."""
    assert clean_artist("Nautik (US)") == "Nautik"
    assert clean_artist("GUZ (NL)") == "GUZ"
    assert split_spotify_name("Mumble - Extended Mix") == ("Mumble", "Extended Mix")
    assert split_spotify_name("Sete (Original Mix)") == ("Sete", "Original Mix")
    assert split_spotify_name("Sete") == ("Sete", "")


@pytest.mark.parametrize(
    ("mix", "kind"),
    [
        ("Original Mix", "original"),
        ("Extended", "original"),
        ("Extended Version", "original"),
        ("Radio Edit", "original"),
        ("", "original"),
        ("Colyn Extended Remix", "remix"),
        ("Dimension Remix", "remix"),
        ("Dub Mix", "other"),
        ("Bob Edit", "remix"),
    ],
)
def test_mix_class(mix: str, kind: str) -> None:
    """Mix strings are classified into original / remix / other."""
    assert mix_class(mix).kind == kind


def test_remix_never_matches_original_edit() -> None:
    """A remix must not be matched to the original's radio edit."""
    track = bp("Sandstorm", "Dimension Remix", ["Darude"], remixers=["Dimension"])
    cand = score_candidate(track, sp("a", "Sandstorm - Radio Edit", ["Darude"], 220000))
    assert not cand.accepted
    remix = score_candidate(track, sp("b", "Sandstorm - Dimension Remix", ["Darude"]))
    assert remix.accepted


def test_extended_remix_matches_shorter_remix() -> None:
    """An extended remix may match the shorter Spotify edit of the same remix."""
    track = bp("Tremble", "9OASES Extended Remix", ["Yolanda Be Cool"], ms=360000)
    item = sp("x", "Tremble - 9OASES Remix", ["Yolanda Be Cool", "9OASES"], 240000)
    assert score_candidate(track, item).accepted


def test_wrong_artist_rejected() -> None:
    """Same title by an unrelated artist is not accepted."""
    track = bp("Dope", "Original Mix", ["A M MÉ"])
    cand = score_candidate(track, sp("x", "Dope", ["Lady Gaga"], 220000))
    assert not cand.accepted


def test_extended_mix_matches_radio_edit() -> None:
    """An extended/original mix may match the shorter Spotify single."""
    track = bp("Mumble", "Extended Mix", ["Kormak"], ms=397500)
    cand = score_candidate(track, sp("x", "Mumble", ["Kormak"], 265000))
    assert cand.accepted


def test_compilation_mixed_penalised() -> None:
    """DJ-mixed compilation versions score below the original release."""
    track = bp("Sete", "Original Mix", ["BLOND:ISH"])
    single = score_candidate(track, sp("a", "Sete", ["BLOND:ISH"]))
    mixed = score_candidate(
        track, sp("b", "Sete - Mixed", ["BLOND:ISH"], album_type="compilation")
    )
    assert single.score > mixed.score


def test_isrc_first_single_call() -> None:
    """An ISRC hit with a matching artist ends the search in one call."""
    search = FakeSearch({"isrc:GB123": [sp("id1", "Mumble", ["Kormak"])]})
    result = Matcher(search).match(bp("Mumble", "Extended Mix", ["Kormak"], isrc="GB123"))
    assert result.spotify_id == "id1"
    assert result.method == "isrc"
    assert search.calls == ["isrc:GB123"]


def test_text_search_dedups_queries_and_picks_best() -> None:
    """Fallback queries are each sent once and the best candidate wins."""
    items = [
        sp("wrong", "Toma Dale - Some Remix", ["Classmatic"]),
        sp("right", "Toma Dale - Original Mix", ["Classmatic"]),
    ]
    search = FakeSearch({"Toma Dale": items})
    matcher = Matcher(search)
    track = bp("Toma Dale", "Original Mix", ["Classmatic"])
    assert matcher.match(track).spotify_id == "right"
    assert len(search.calls) == len(set(search.calls))
    # Second call is served from the match cache
    assert matcher.match(track).method == "cache"
    assert len(search.calls) == 1


def test_miss_is_cached_and_persisted(tmp_path: Path) -> None:
    """Misses are cached (retried later) and the cache survives a reload."""
    path = tmp_path / "cache.parquet"
    matcher = Matcher(FakeSearch({}), MatchCache(path))
    track = bp("Nothing", "Original Mix", ["Nobody"], bp_id=42)
    assert matcher.match(track).spotify_id is None
    matcher.cache.save()
    reloaded = MatchCache(path)
    assert reloaded.get("bp:42") is not None


def test_search_error_not_cached() -> None:
    """A failed search is reported as an error and not cached as a miss."""

    def failing(_query: str) -> list[dict[str, Any]]:
        raise SearchError("429")

    matcher = Matcher(failing)
    track = bp("X", "Original Mix", ["Y"], bp_id=1)
    assert matcher.match(track).method == "error"
    assert matcher.cache.get("bp:1") is None


def test_named_version_prefers_its_name() -> None:
    """A named version ("Night Version") beats the plain original."""
    track = bp("Lights", "Fabian Argomedo Night Version", ["Somebody"])
    plain = score_candidate(track, sp("a", "Lights", ["Somebody"]))
    named = score_candidate(
        track, sp("b", "Lights - Fabian Argomedo Night Version", ["Somebody"])
    )
    assert named.score > plain.score


def test_other_named_version_rejected() -> None:
    """A named mix never accepts a different version, unless the length matches."""
    track = bp("Leave Your Body", "Voigtmann's Broken Tequila Mix", ["Reboot"], ms=420000)
    radio = sp("a", "Leave Your Body - Radio Cut", ["Reboot"], ms=200000)
    assert not score_candidate(track, radio).accepted
    track = bp("DFCW", "Dirty Fuckin' Coke Whore Extended Mix", ["Sosa UK"], ms=365000)
    assert score_candidate(
        track, sp("b", "DFCW - Extended Mix", ["SOSA"], ms=365000)
    ).accepted


def test_plain_mix_rejects_other_named_version() -> None:
    """An Original Mix does not take a "Warehouse Mix"; a "(with X)" credit is fine."""
    track = bp("I Dream Of You", "Original Mix", ["Joeski"], ms=400000)
    other = sp("a", "I Dream Of You - Warehouse Mix", ["Joeski"], ms=330000)
    assert not score_candidate(track, other).accepted
    track = bp("Where Are U Now", "Original Mix", ["Diplo"])
    assert score_candidate(
        track, sp("b", "Where Are U Now (with Bieber)", ["Diplo"])
    ).accepted


def test_dj_mix_penalised_label_compilation_kept() -> None:
    """DJ mixes are penalised hard, label compilations only slightly."""
    track = bp("Sete", "Original Mix", ["BLOND:ISH"])
    comp = score_candidate(
        track, sp("a", "Sete", ["BLOND:ISH"], album_type="compilation")
    )
    asot = score_candidate(track, sp("b", "Sete (ASOT 1200)", ["BLOND:ISH"]))
    assert comp.accepted
    assert not asot.accepted


def test_mix_repeated_in_name_and_bare_country_suffix() -> None:
    """A mix repeated in the name and a bare country suffix still match."""
    track = bp("Paradise (Extended)", "Extended", ["SOSA UK"])
    assert score_candidate(track, sp("a", "Paradise", ["Sosa"])).accepted


def test_slim_track_scores_the_same() -> None:
    """Dropping unused Spotify fields does not change the score."""
    track = bp("Lights", "Extended Mix", ["Somebody"])
    full = sp("a", "Lights - Extended Mix", ["Somebody"], album_type="compilation")
    full["available_markets"] = full["album"]["available_markets"] = ["FR", "DE"]
    slim = _slim_track(full)
    assert "available_markets" not in slim
    assert "available_markets" not in slim["album"]
    assert score_candidate(track, slim).score == score_candidate(track, full).score


def test_lowercase_country_suffix_is_dropped() -> None:
    """Beatport also writes the country in lowercase: "Butters (uk)"."""
    assert clean_artist("Butters (uk)") == "Butters"
    track = bp("The Party", "Extended Mix", ["Butters (uk)"], ms=320000)
    match = score_candidate(track, sp("a", "The Party", ["Butters"], ms=250000))
    assert match.score >= 0.85


def test_version_moved_into_the_title() -> None:
    """The "2026 Mix" matches "In Silence 2026", still not the first release."""
    track = bp("In Silence", "2026 Mix", ["Amelie Lens"], ms=304000)
    new = sp("a", "In Silence 2026", ["Amelie Lens"], ms=304714)
    old = sp("b", "In Silence", ["Amelie Lens"], ms=393000)
    assert score_candidate(track, new).score >= 0.95
    assert not score_candidate(track, old).accepted


def test_much_shorter_version_rejected() -> None:
    """Under 65% of the Beatport length is rejected, just above is not."""
    track = bp("The Party", "Extended Mix", ["Butters"], ms=320000)
    short = score_candidate(track, sp("a", "The Party", ["Butters"], ms=205000))
    close = score_candidate(track, sp("b", "The Party", ["Butters"], ms=211000))
    assert not short.accepted
    assert close.accepted


def test_lengths_survive_the_cache(tmp_path: Path) -> None:
    """Both lengths are shown for a new match and for the same match once cached."""
    path = tmp_path / "cache.parquet"
    track = bp("The Party", "Extended Mix", ["Butters"], ms=320000, bp_id=1)
    item = sp("a", "The Party", ["Butters"], ms=250000)
    matcher = Matcher(lambda _query: [item], MatchCache(path))
    first = matcher.match(track)
    matcher.cache.save()
    again = Matcher(lambda _query: [], MatchCache(path)).match(track)
    assert again.method == "cache"
    assert first.matched_on == again.matched_on
    assert first.matched_on.endswith("5:20 -> 4:10")


def test_recent_misses_are_retried_every_run() -> None:
    """A Beatport exclusive is searched again on the next run, an old miss is not."""
    today = datetime.now(tz=UTC)
    for days, expected in ((5, "search"), (200, "cache")):
        track = bp("Lights", "Original Mix", ["Somebody"], bp_id=1)
        track.released_date = f"{today - timedelta(days=days):%Y-%m-%d}"
        cache = MatchCache(None)
        assert Matcher(lambda _query: [], cache).match(track).spotify_id is None
        later = Matcher(lambda _query: [sp("a", "Lights", ["Somebody"])], cache)
        assert later.match(track).method == expected


def test_miss_reports_the_closest_match_and_why() -> None:
    """A miss names the nearest result and why it was refused, if there is one."""
    track = bp("Work It", "Extended Mix", ["Matt"], ms=317000)
    remix = sp("b", "Work It - Bob Remix", ["Matt"], ms=317000)
    short = sp("a", "Work It", ["Matt"], ms=170000)
    unrelated = sp("c", "Freaked Out", ["Someone"], ms=317000)
    miss = Matcher(lambda _query: [unrelated, remix, short]).match(track)
    assert miss.spotify_id is None
    assert str(miss.closest) == "Matt - Work It [too short 53%, 5:17 -> 2:50]"
    miss = Matcher(lambda _query: [unrelated, remix]).match(track)
    assert str(miss.closest) == "Matt - Work It - Bob Remix [other version, 5:17 -> 5:17]"
    assert Matcher(lambda _query: [unrelated]).match(track).closest is None
