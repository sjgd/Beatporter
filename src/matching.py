"""Match Beatport tracks to Spotify tracks: ISRC first, then scored text search."""

from __future__ import annotations

import logging
import re
import threading
import unicodedata
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, ClassVar

import pandas as pd

from src.models import BeatportTrack

logger = logging.getLogger("matching")

MATCHER_VERSION = 6
SEARCH_LIMIT = 10  # Spotify search max since Feb 2026
ACCEPT_SCORE = 0.70
CONFIDENT_SCORE = 0.85
STOP_SCORE = 0.95  # stop querying: same version, same length
MIN_ARTIST = 0.75
MIN_TITLE = 0.8
NOT_FOUND_RETRY_DAYS = 3
# Beatport exclusives reach Spotify within days: retry recent releases on every run
RECENT_RELEASE_DAYS = 30

SearchFn = Callable[[str], list[dict[str, Any]]]

_FEAT_RE = re.compile(
    r"\s*(?:[\(\[](?:feat|ft|featuring|with)\b[^\)\]]*[\)\]]"
    r"|\s(?:feat|ft|featuring)\.?\s.*)\s*$",
    re.IGNORECASE,
)
_ARTIST_SUFFIX_RE = re.compile(
    r"\s*(?:\([A-Za-z]{2,3}\)|\s(?:UK|US|USA|DE|NL|IT|FR|BR|ES|AU|OZ|SA|ZA))\s*$"
)
# DJ mixes and radio shows: never the track itself
_DJ_MIX_RE = re.compile(
    r"\b(mixed|mini mix|mix edit|continuous|dj mix|asot|a state of trance|"
    r"episode \d+|radio ep\s?\d+|fsoe \d+|tr\d{3})\b",
    re.IGNORECASE,
)
_VERSION_WORDS = {
    "original",
    "extended",
    "mix",
    "radio",
    "edit",
    "version",
    "club",
    "intro",
    "outro",
    "main",
    "vocal",
    "remastered",
    "remaster",
    "the",
    "s",
}
_REMIX_WORDS = {"remix", "rework", "bootleg", "flip", "refix", "reshape", "reedit"}
_OTHER_WORDS = {
    "dub",
    "instrumental",
    "vip",
    "acapella",
    "acappella",
    "pella",
    "beats",
    "tool",
    "acoustic",
    "live",
    "slowed",
    "sped",
    "reverb",
    "nightcore",
    "karaoke",
    "perc",
}
# Another cut or master of the same recording: the length or sound may differ, but it
# is an acceptable match, unlike a named mix ("Warehouse Mix")
_SAME_RECORDING_WORDS = {
    "radio",
    "cut",
    "album",
    "single",
    "spotify",
    "short",
    "remaster",
    "remastered",
    "mono",
    "stereo",
    "clean",
    "explicit",
    "edit",
    "version",
    "mix",
    "original",
}


def fold(text: str) -> str:
    """Lower-case, strip accents and punctuation, collapse spaces."""
    text = unicodedata.normalize("NFKD", text or "")
    text = "".join(c for c in text if not unicodedata.combining(c))
    text = text.lower().replace("&", " and ").replace("'", "").replace("\u2019", "")
    text = re.sub(r"[^\w\s]", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def clean_artist(artist: str) -> str:
    """Drop Beatport disambiguation suffixes such as "(US)" or "(UK)"."""
    return _ARTIST_SUFFIX_RE.sub("", artist or "").strip()


def strip_feat(title: str) -> str:
    """Remove a trailing featuring credit from a title."""
    title = (title or "").strip()
    if re.match(r"^(?:feat|ft|featuring)\b", title, re.IGNORECASE):
        return ""
    return _FEAT_RE.sub("", title).strip().rstrip(" -").strip()


def split_spotify_name(name: str) -> tuple[str, str]:
    """Split a Spotify track name into (base title, version text).

    Spotify writes versions as "Title - Extended Mix" or "Title (Extended Mix)".
    """
    name = name or ""
    if " - " in name:
        base, version = name.split(" - ", 1)
        return base.strip(), version.strip()
    match = re.match(r"^(.*?)\s*[\(\[]([^\)\]]*)[\)\]]\s*$", name)
    if match and match.group(1):
        return match.group(1).strip(), match.group(2).strip()
    return name.strip(), ""


@dataclass(frozen=True)
class MixClass:
    """Kind of version and the distinguishing words (e.g. remixer names)."""

    kind: str  # "original", "remix" or "other"
    tokens: frozenset[str]
    extended: bool = False


def mix_class(mix: str) -> MixClass:
    """Classify a mix string ("Extended Mix", "Bob Remix", "Dub") into a MixClass."""
    folded = fold(strip_feat(mix)).replace("re edit", "reedit")
    words = folded.replace("a pella", "pella").split()
    if any(w in _REMIX_WORDS for w in words):
        kind = "remix"
    elif any(w in _OTHER_WORDS for w in words):
        kind = "other"
    else:
        kind = "original"
    tokens = frozenset(
        w for w in words if w not in _VERSION_WORDS | _REMIX_WORDS and w != "and"
    )
    if kind == "original" and "edit" in words and not tokens <= _SAME_RECORDING_WORDS:
        kind = "remix"  # "Bob Edit" is someone else's version
    return MixClass(kind, tokens, "extended" in words or "original" in words)


def _version_name(mix: MixClass) -> frozenset[str]:
    """Distinguishing words of an original-kind version ("Night Version", "2026 Mix")."""
    if mix.kind != "original":
        return frozenset()
    words = {w for w in mix.tokens if w not in _SAME_RECORDING_WORDS}
    if mix.tokens & {"remaster", "remastered"}:
        words = {w for w in words if not re.fullmatch(r"\d{4}", w)}
    return frozenset(words)


def strip_brackets(text: str) -> str:
    """Remove every bracketed part of a title."""
    return re.sub(r"\s*[\(\[][^\)\]]*[\)\]]", "", text or "").strip()


def beatport_name_mix(track: BeatportTrack) -> tuple[str, str]:
    """Name and mix without the mix repeated in the name."""
    name, mix = track.name, track.mix
    if mix:
        pattern = r"\s*[\(\[]" + re.escape(mix) + r"[\)\]]\s*$"
        stripped = re.sub(pattern, "", name, flags=re.IGNORECASE)
        if stripped and stripped != name:
            name = stripped  # "Paradise (Extended)" with mix "Extended"
        elif fold(mix) in fold(name) and mix_class(mix).kind == "original":
            mix = ""  # "Marea (we've lost dancing)" with mix "we've lost dancing"
    return name, mix


def similarity(a: str, b: str) -> float:
    """Return the best of character and token-set similarity of two folded strings."""
    a, b = fold(a), fold(b)
    if not a or not b:
        return 0.0
    if a == b:
        return 1.0
    seq = SequenceMatcher(None, a, b).ratio()
    ta, tb = set(a.split()), set(b.split())
    token = len(ta & tb) / max(len(ta), len(tb))
    return max(seq, token)


def _split_artists(names: list[str]) -> list[str]:
    """Split joint credits ("A & B", "A x B") into single artists."""
    out: list[str] = []
    for name in names:
        out.extend(p for p in re.split(r"\s*(?:,|&| x | and | vs\.? )\s*", name) if p)
    return out


def artist_score(bp_artists: list[str], sp_artists: list[str]) -> float:
    """Best similarity between any Beatport artist and any Spotify artist."""
    bp = [clean_artist(a) for a in _split_artists(bp_artists)] or [""]
    sp = [clean_artist(a) for a in _split_artists(sp_artists)] or [""]
    return max(similarity(a, b) for a in bp for b in sp)


# Shortest acceptable Spotify version, as a share of the Beatport length
MIN_LENGTH_RATIO = 0.65
TOO_SHORT = "too short"
_OTHER_VERSION = 0.5  # another named version: never enough alone


def _mix_score(bp_mix: MixClass, sp_mix: MixClass, sp_artist_tokens: set[str]) -> float:
    """Score how compatible two versions are, from 0 to 1."""
    if bp_mix.kind == "original":
        if sp_mix.kind != "original":
            return 0.0
        bp_name, sp_name = _version_name(bp_mix), _version_name(sp_mix)
        if bp_name:  # a named version needs its name on Spotify
            overlap = len(bp_name & (sp_name | sp_artist_tokens)) / len(bp_name)
            return 1.0 if overlap >= 0.5 else _OTHER_VERSION
        if sp_name:
            return _OTHER_VERSION
        if bp_mix.extended and not sp_mix.extended:
            return 0.95  # prefer an explicit Extended Mix if durations tie
        return 1.0
    if sp_mix.kind != bp_mix.kind:
        return 0.0
    if not bp_mix.tokens:
        return 0.8
    # Remixer named in the Spotify version text or credited as artist
    overlap = len(bp_mix.tokens & (sp_mix.tokens | sp_artist_tokens))
    return 1.0 if overlap / len(bp_mix.tokens) >= 0.5 else 0.0


def _duration_score(bp_ms: int, sp_ms: int, bp_mix: MixClass) -> float:
    """Score how close two durations are; a shorter edit is tolerated."""
    if not bp_ms or not sp_ms:
        return 1.0
    if sp_ms < MIN_LENGTH_RATIO * bp_ms:
        return 0.6  # too short to stand in for the full track: never accepted
    delta = abs(bp_ms - sp_ms)
    if delta <= 3000:
        return 1.0
    if (bp_mix.kind == "original" or bp_mix.extended) and sp_ms < bp_ms:
        return 0.9  # Spotify often only has the radio edit of an extended mix
    if delta <= 15000:
        return 0.9
    return 0.6


@dataclass
class Candidate:
    """One Spotify search result with its match scores."""

    item: dict[str, Any]
    score: float = 0.0
    artist: float = 0.0
    title: float = 0.0
    mix: float = 0.0
    duration: float = 0.0

    @property
    def id(self) -> str:
        """Spotify track id."""
        return self.item["id"]

    @property
    def label(self) -> str:
        """Human-readable "Artists - Name"."""
        artists = ", ".join(a["name"] for a in self.item.get("artists", []))
        return f"{artists} - {self.item.get('name', '')}"

    @property
    def accepted(self) -> bool:
        """Whether the candidate clears every threshold."""
        return (
            self.score >= ACCEPT_SCORE
            and self.artist >= MIN_ARTIST
            and self.title >= MIN_TITLE
        )


def score_candidate(track: BeatportTrack, item: dict[str, Any]) -> Candidate:
    """Score how well a Spotify search result matches a Beatport track."""
    sp_artists = [a["name"] for a in item.get("artists", [])]
    full_name = item.get("name", "")
    sp_base, sp_version = split_spotify_name(full_name)
    bp_name, bp_mix_text = beatport_name_mix(track)
    bp_title = strip_feat(bp_name)
    bp_mix = mix_class(bp_mix_text)
    sp_mix = mix_class(sp_version)
    if re.match(r"^with\b", sp_version, re.IGNORECASE):
        sp_mix = mix_class("")  # "(with X)" is a credit, not a version
    elif sp_version and fold(sp_version) and fold(sp_version) in fold(bp_title):
        sp_mix = mix_class("")  # the bracket is part of the title
    sp_artist_tokens = set(fold(f"{' '.join(sp_artists)} {full_name}").split())

    artist = artist_score(track.artists + track.remixers, sp_artists)
    name_only = strip_feat(full_name.split(" - ", 1)[0])
    title = max(
        similarity(bp_title, strip_feat(sp_base)),
        similarity(bp_title, name_only),
        similarity(strip_brackets(bp_title), strip_brackets(name_only)),
    )
    if version := _version_name(bp_mix):
        # Spotify may move the version into the title: "In Silence 2026"
        words = [w for w in fold(bp_mix_text).split() if w in version]
        title = max(title, similarity(f"{bp_title} {' '.join(words)}", name_only))
    mix = _mix_score(bp_mix, sp_mix, sp_artist_tokens)
    sp_ms = item.get("duration_ms", 0)
    duration = _duration_score(track.duration_ms, sp_ms, bp_mix)
    if (
        mix == _OTHER_VERSION
        and track.duration_ms
        and abs(track.duration_ms - sp_ms) <= 2000
    ):
        mix = 0.9  # same length: the version name was only spelled differently

    album = item.get("album") or {}
    penalty = 1.0
    if _DJ_MIX_RE.search(f"{full_name} | {album.get('name', '')}"):
        penalty = 0.5
    elif album.get("album_type") == "compilation":
        penalty = 0.95  # label compilations often hold the only copy

    score = artist * title**1.5 * mix * duration * penalty
    return Candidate(item, round(score, 3), artist, title, mix, duration)


def _queries(track: BeatportTrack) -> list[str]:
    """Text searches to try for a track, most precise first."""
    name, mix = beatport_name_mix(track)
    title = strip_feat(name).replace('"', "")
    artists = [clean_artist(a).replace('"', "") for a in track.artists] or [""]
    bp_mix = mix_class(mix)
    queries = [f'track:"{title}" artist:"{artists[0]}"']
    if bp_mix.kind == "original" and not _version_name(bp_mix):
        queries.append(f"{title} {artists[0]}")
    else:
        queries.append(f"{title} {mix} {artists[0]}")
    if len(artists) > 1:
        queries.append(f'track:"{title}" artist:"{artists[1]}"')
    return list(dict.fromkeys(queries))


def song_signature(label: str) -> tuple[str, frozenset[str]]:
    """(title + version key, artist set) of an "Artists - Name" Spotify label.

    Two tracks are the same song when keys are equal and artists overlap: the radio
    edit and the extended mix share a key, a remix or a named version does not.
    """
    artists_text, _, name = label.partition(" - ")
    base, version = split_spotify_name(name)
    mix = mix_class(version)
    words = sorted(
        w
        for w in (mix.tokens if mix.kind != "original" else _version_name(mix))
        if w != "mixed"
    )
    title = fold(strip_brackets(strip_feat(base))) or fold(base)
    key = f"{title}|{mix.kind}:{' '.join(words)}"
    artists = frozenset(fold(clean_artist(a)) for a in _split_artists([artists_text]))
    return key, artists


def _clock(ms: int) -> str:
    """Format a duration as minutes and seconds ("5:20")."""
    return f"{ms // 60000}:{ms // 1000 % 60:02d}"


@dataclass(frozen=True)
class Refused:
    """The nearest candidate of a miss, and why it was refused."""

    label: str
    reasons: tuple[str, ...]  # the first one is the main reason
    beatport_ms: int = 0
    spotify_ms: int = 0

    @property
    def length_pct(self) -> int:
        """Spotify length as a percentage of the Beatport length, rounded down."""
        return 100 * self.spotify_ms // self.beatport_ms if self.beatport_ms else 0

    def __str__(self) -> str:
        """Format as "Matt - Work It [too short 53%, 5:17 -> 2:50]"."""
        parts = [f"{r} {self.length_pct}%" if r == TOO_SHORT else r for r in self.reasons]
        if self.beatport_ms and self.spotify_ms:
            parts.append(f"{_clock(self.beatport_ms)} -> {_clock(self.spotify_ms)}")
        return f"{self.label} [{', '.join(parts)}]"


def _refused(track: BeatportTrack, cand: Candidate) -> Refused:
    """Explain a refusal; "too short" only leads when nothing else is wrong."""
    bp_ms, sp_ms = track.duration_ms, cand.item.get("duration_ms", 0)
    album = (cand.item.get("album") or {}).get("name", "")
    checks = {
        "other artist": cand.artist < MIN_ARTIST,
        "other title": cand.title < MIN_TITLE,
        "other version": cand.mix <= _OTHER_VERSION,
        "DJ mix": bool(_DJ_MIX_RE.search(f"{cand.item.get('name', '')} | {album}")),
        TOO_SHORT: bool(bp_ms and sp_ms and sp_ms < MIN_LENGTH_RATIO * bp_ms),
    }
    reasons = tuple(reason for reason, applies in checks.items() if applies)
    return Refused(cand.label, reasons or ("low score",), bp_ms, sp_ms)


def _closest(track: BeatportTrack, candidates: Iterable[Candidate]) -> Refused | None:
    """Return the nearest refused candidate, or None if none is the same song."""
    near = [c for c in candidates if c.artist >= 0.5 and c.title >= 0.6]
    if not near:
        return None
    best = max(near, key=lambda c: (round(c.artist * c.title, 2), c.score))
    return _refused(track, best)


@dataclass
class MatchResult:
    """Outcome of matching one Beatport track."""

    track: BeatportTrack
    spotify_id: str | None
    score: float = 0.0
    method: str = "none"  # isrc, search, cache, none, error
    spotify_label: str = ""
    queries: int = 0
    alternatives: list[str] = field(default_factory=list)
    closest: Refused | None = None  # only for a miss
    cached_method: str = ""  # how a cached match was first found
    spotify_ms: int = 0

    @property
    def matched_on(self) -> str:
        """How it was matched, then the Beatport and Spotify lengths."""
        method = self.cached_method or self.method
        how = f"search {self.score:.2f}" if method == "search" else method
        if self.track.duration_ms and self.spotify_ms:
            how += f", {_clock(self.track.duration_ms)} -> {_clock(self.spotify_ms)}"
        return how

    @property
    def low_confidence(self) -> bool:
        """Accepted, but with a score worth a human look."""
        return self.spotify_id is not None and self.score < CONFIDENT_SCORE


def track_key(track: BeatportTrack) -> str:
    """Stable cache key: the Beatport id, or the folded artist/name/mix."""
    if track.bp_id:
        return f"bp:{track.bp_id}"
    artist = track.artists[0] if track.artists else ""
    return f"txt:{fold(artist)}|{fold(track.name)}|{fold(track.mix)}"


def is_recent(track: BeatportTrack, now: datetime | None = None) -> bool:
    """Whether the track came out in the last weeks, or is still to come out."""
    released = pd.to_datetime(
        track.released_date or track.published_date, errors="coerce", utc=True
    )
    if pd.isna(released):
        return False
    age = (now or datetime.now(tz=UTC)) - released
    return bool(age < timedelta(days=RECENT_RELEASE_DAYS))


class MatchCache:
    """Persistent Beatport -> Spotify match cache (parquet)."""

    COLUMNS: ClassVar[list[str]] = [
        "key",
        "spotify_id",
        "score",
        "method",
        "spotify_label",
        "spotify_ms",
        "checked_at",
        "matcher_version",
    ]

    def __init__(self, path: Path | None) -> None:
        """Load the cache from ``path`` if it exists; ``None`` keeps it in memory."""
        self.path = path
        self._lock = threading.Lock()
        self._rows: dict[str, dict[str, Any]] = {}
        self._dirty = False
        if path and path.exists():
            df = pd.read_parquet(path).reindex(columns=self.COLUMNS)
            df["spotify_ms"] = df["spotify_ms"].fillna(0).astype(int)  # older files
            self._rows = {r["key"]: r for r in df.to_dict("records")}
            logger.info(f"Loaded match cache with {len(self._rows):,} entries")

    def get(self, key: str, recent: bool = False) -> dict[str, Any] | None:
        """Return a usable cache entry, or None if absent or due for a retry.

        Misses of ``recent`` releases are always due.
        """
        with self._lock:
            row = self._rows.get(key)
        if row is None or row.get("matcher_version") != MATCHER_VERSION:
            return None
        if row["spotify_id"]:
            return row
        if recent:
            return None
        checked = pd.Timestamp(row["checked_at"]).to_pydatetime()
        fresh = datetime.now(tz=UTC) - checked < timedelta(days=NOT_FOUND_RETRY_DAYS)
        if fresh:
            return row
        return None

    def put(self, key: str, result: MatchResult) -> None:
        """Store a found or not-found result; errors are never cached."""
        if result.method == "error":
            return
        with self._lock:
            self._rows[key] = {
                "key": key,
                "spotify_id": result.spotify_id or "",
                "score": float(result.score),
                "method": result.method,
                "spotify_label": result.spotify_label,
                "spotify_ms": result.spotify_ms,
                "checked_at": datetime.now(tz=UTC),
                "matcher_version": MATCHER_VERSION,
            }
            self._dirty = True

    def save(self) -> None:
        """Write the cache if it changed."""
        if not self.path or not self._dirty:
            return
        with self._lock:
            df = pd.DataFrame(list(self._rows.values()), columns=self.COLUMNS)
            self._dirty = False
        df.to_parquet(self.path, compression="zstd", index=False)
        logger.info(f"Saved match cache with {len(df):,} entries")


class SearchError(Exception):
    """Spotify search failed (rate limit, server error): do not cache a miss."""


class Matcher:
    """Find the Spotify track for a Beatport track with as few searches as possible."""

    def __init__(self, search: SearchFn, cache: MatchCache | None = None) -> None:
        """Build a matcher on a search function returning Spotify track items."""
        self._search = search
        self.cache = cache or MatchCache(None)
        self._query_cache: dict[str, list[dict[str, Any]]] = {}
        self.n_searches = 0

    def _run(self, query: str) -> list[dict[str, Any]]:
        """Search once per distinct query and reuse the results."""
        if query not in self._query_cache:
            self.n_searches += 1
            self._query_cache[query] = self._search(query)
        return self._query_cache[query]

    def match(self, track: BeatportTrack, use_cache: bool = True) -> MatchResult:
        """Return the best accepted Spotify match for ``track`` (or a miss)."""
        key = track_key(track)
        if use_cache and (row := self.cache.get(key, is_recent(track))):
            return MatchResult(
                track,
                row["spotify_id"] or None,
                row["score"],
                "cache",
                row["spotify_label"],
                cached_method=row["method"],
                spotify_ms=int(row["spotify_ms"]),
            )
        try:
            result = self._match_uncached(track)
        except SearchError as e:
            logger.warning(f"Search failed for {track_label(track)}: {e}")
            return MatchResult(track, None, method="error")
        self.cache.put(key, result)
        return result

    def _match_uncached(self, track: BeatportTrack) -> MatchResult:
        """Search by ISRC, then by text, and keep the best candidate."""
        n_before = self.n_searches
        seen: dict[str, Candidate] = {}

        if track.isrc:
            for item in self._run(f"isrc:{track.isrc}"):
                cand = score_candidate(track, item)
                album = (item.get("album") or {}).get("name", "")
                if _DJ_MIX_RE.search(f"{item.get('name', '')} | {album}"):
                    continue  # DJ mixes reuse the ISRC of the track they play
                # Same recording: trust it when the artist agrees
                if cand.artist >= MIN_ARTIST:
                    cand.score = max(cand.score, CONFIDENT_SCORE + 0.1)
                    return self._result(track, cand, "isrc", n_before, [])

        for query in _queries(track):
            for item in self._run(query):
                if item and item.get("id") and item["id"] not in seen:
                    seen[item["id"]] = score_candidate(track, item)
            best = max(seen.values(), key=lambda c: c.score, default=None)
            if best and best.accepted and best.score >= STOP_SCORE:
                break

        ranked = sorted(seen.values(), key=lambda c: c.score, reverse=True)
        alternatives = [f"{c.label} ({c.score:.2f})" for c in ranked[:3]]
        if ranked and ranked[0].accepted:
            return self._result(track, ranked[0], "search", n_before, alternatives)
        logger.debug(f"No match for {track_label(track)}; best: {alternatives}")
        return MatchResult(
            track,
            None,
            ranked[0].score if ranked else 0.0,
            "none",
            queries=self.n_searches - n_before,
            alternatives=alternatives,
            closest=_closest(track, ranked),
        )

    def _result(
        self,
        track: BeatportTrack,
        cand: Candidate,
        method: str,
        n_before: int,
        alternatives: list[str],
    ) -> MatchResult:
        """Build the match result of an accepted candidate."""
        return MatchResult(
            track,
            cand.id,
            cand.score,
            method,
            cand.label,
            self.n_searches - n_before,
            alternatives,
            spotify_ms=cand.item.get("duration_ms", 0),
        )


def track_label(track: BeatportTrack) -> str:
    """Human-readable "Artists - Name (Mix)" for a Beatport track."""
    name, mix = beatport_name_mix(track)
    mix = f" ({mix})" if mix else ""
    return f"{', '.join(track.artists)} - {name}{mix}"
