"""Offline tests for the history store and the run feed."""

from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from src import spotify_utils
from src.config import playlist_prefix
from src.history import HIST_COLUMNS, HistoryStore
from src.matching import TOO_SHORT, MatchResult, Refused
from src.models import BeatportTrack
from src.run_report import Added, RunReport, trim_feed


def _store(tmp_path: Path, read_only: bool = False) -> HistoryStore:
    """Build a store holding a single track."""
    hist = tmp_path / "hist.parquet"
    pd.DataFrame(
        [["p1", "P1", "t1", pd.Timestamp("2026-01-01", tz="UTC"), "A"]],
        columns=HIST_COLUMNS,
    ).to_parquet(hist)
    return HistoryStore(hist, tmp_path / "snap.json", read_only=read_only)


def test_history_add_flush_reload(tmp_path: Path) -> None:
    """Added rows are visible at once and written in one flush."""
    store = _store(tmp_path)
    playlist = {"id": "p1", "name": "P1"}
    store.add(playlist, "t2", "B")
    store.add(playlist, "t2", "B")  # duplicate ignored
    assert store.track_ids("p1") == {"t1", "t2"}
    store.set_snapshot("p1", "snap-1")
    store.flush()

    reloaded = HistoryStore(tmp_path / "hist.parquet", tmp_path / "snap.json")
    assert reloaded.track_ids("p1") == {"t1", "t2"}
    assert reloaded.snapshot("p1") == "snap-1"
    assert [t for t, _ in reloaded.track_ids_ordered("p1")] == ["t1", "t2"]
    assert reloaded.last_added("p1") is not None


def test_history_read_only_never_writes(tmp_path: Path) -> None:
    """Dry runs keep additions in memory only."""
    store = _store(tmp_path, read_only=True)
    store.add({"id": "p1", "name": "P1"}, "t9", "Z")
    store.flush()
    assert len(pd.read_parquet(tmp_path / "hist.parquet")) == 1


def test_feed_trim_drops_oldest_runs(tmp_path: Path) -> None:
    """Runs older than the retention window are removed from the top."""
    feed = tmp_path / "feed.log"
    feed.write_text(
        "===== RUN 2026-11-01 10:00 (genres) =====\nold\n"
        "===== RUN 2026-12-15 10:00 (genres) =====\nnew\n"
    )
    trim_feed(feed, retention_days=14, now=datetime(2026, 12, 16))
    assert feed.read_text().startswith("===== RUN 2026-12-15")


def test_report_feed_lines(tmp_path: Path) -> None:
    """Added tracks and new misses end up in the feed and summary."""
    feed = tmp_path / "feed.log"
    report = RunReport.start(feed, ["genres"], dry_run=False, retention_days=14)
    track = BeatportTrack(
        name="Mumble",
        mix="Extended Mix",
        artists=["Kormak"],
        remixers=[],
        release="",
        label="",
        duration="",
        duration_ms=0,
    )
    closest = Refused("Kormak - Mumble", (TOO_SHORT,), 397500, 214000)
    report.record_match("PL", MatchResult(track, None, method="none", closest=closest))
    report.record_added("PL", [Added("Kormak - Mumble", "Kormak - Mumble", "id1")])
    summary = report.finish()
    text = feed.read_text()
    assert "[PL] added 1" in text
    assert "+ Kormak - Mumble\n" in text
    assert f"    - Kormak - Mumble (Extended Mix) | closest: {closest}" in summary


def test_new_playlist_is_in_the_feed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A created playlist is reported with the line to paste in the config."""
    feed = tmp_path / "feed.log"
    RunReport.start(feed, ["charts"], dry_run=False, retention_days=14)
    monkeypatch.setattr(spotify_utils, "get_playlist_id", lambda _: None)
    monkeypatch.setattr(spotify_utils, "create_playlist", lambda _: "id1")
    name = f"{playlist_prefix}Weekend Picks 51 (2026)"
    uri = "weekend-picks-2026-week-51/912197"
    spotify_utils.ensure_playlist(name, context=uri)
    text = feed.read_text()
    assert f"[{name}] NEW PLAYLIST\n" in text
    assert f'      "Weekend Picks 51 (2026)": "{uri}",\n' in text


def test_snapshots_dropped_when_history_is_older(tmp_path: Path) -> None:
    """Snapshots saved with a bigger history are not trusted."""
    store = _store(tmp_path)
    store.add({"id": "p1", "name": "P1"}, "t2", "B")
    store.set_snapshot("p1", "snap-1")
    store.flush()  # snapshots saved with 2 history rows
    _store(tmp_path)  # history rewritten with 1 row only (stale copy)
    stale = HistoryStore(tmp_path / "hist.parquet", tmp_path / "snap.json")
    assert stale.snapshot("p1") is None


def test_flush_refuses_to_shrink_history(tmp_path: Path) -> None:
    """A flush never writes fewer rows than were loaded."""
    store = _store(tmp_path)
    store._min_rows = 5  # as if the loaded history had 5 rows
    store.add({"id": "p2", "name": "P2"}, "t3", "C")
    with pytest.raises(RuntimeError):
        store.flush()


def test_same_song_other_copy_is_detected(tmp_path: Path) -> None:
    """A radio edit in the playlist blocks the extended mix; a remix is new."""
    store = _store(tmp_path)
    store.set_track_label("t1", "Beave - 1997 - Radio Edit")
    assert store.has_all_keys("p1")
    index = store.song_index("p1")
    assert spotify_utils._same_song_present(index, "Beave - 1997 - Extended Mix")
    assert spotify_utils._same_song_present(index, "Other Artist, Beave - 1997")
    assert not spotify_utils._same_song_present(index, "Beave - 1997 - Bob Remix")
    assert not spotify_utils._same_song_present(index, "Someone Else - 1997")
    store.flush()
    reloaded = HistoryStore(tmp_path / "hist.parquet", tmp_path / "snap.json")
    assert reloaded.has_all_keys("p1")


def test_feed_shows_what_a_match_relied_on(tmp_path: Path) -> None:
    """ISRC and search matches are told apart, also when they come from the cache."""
    track = BeatportTrack(
        name="Lights",
        mix="Original Mix",
        artists=["X"],
        remixers=[],
        release="Lights",
        label="L",
        duration="",
        duration_ms=1,
    )
    results = [
        MatchResult(track, "a", 0.95, "isrc", "X - Lights"),
        MatchResult(track, "b", 0.9, "cache", "X - Lights", cached_method="search"),
        MatchResult(track, "c", 0.75, "search", "X - Lights"),
    ]
    feed = tmp_path / "feed.log"
    report = RunReport.start(feed, ["genres"], dry_run=False, retention_days=14)
    report.record_added("PL", [Added.from_match(r) for r in results])
    text = feed.read_text()
    assert "[isrc]" in text
    assert "[search 0.90]" in text
    assert "[search 0.75 ?]" in text
    assert "http" not in text


def test_added_count_is_logged_after_the_playlist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The count comes last, so it lines up right after the playlist name."""
    monkeypatch.setattr(HistoryStore, "_instance", _store(tmp_path))
    monkeypatch.setattr(spotify_utils.SpotifyClient, "dry_run", True)
    monkeypatch.setattr(spotify_utils, "add_tracks_to_playlist", lambda *_: None)
    spotify_utils.add_new_tracks({"id": "p1", "name": "P1"}, [("t2", "B - C", None)])
    assert 'new tracks to the playlist "P1": 1' in caplog.text


def test_miss_stats_per_reason() -> None:
    """Misses are counted per main reason, with how short the short ones are."""
    track = BeatportTrack(
        name="N",
        mix="",
        artists=["A"],
        remixers=[],
        release="",
        label="",
        duration="",
        duration_ms=100_000,
    )
    report = RunReport(None)
    for pct in (40, 50, 54, 58, 62):
        closest = Refused("A - N", (TOO_SHORT,), 100_000, pct * 1000)
        report.record_match("PL", MatchResult(track, None, closest=closest))
    version = Refused("A - N", ("other version", TOO_SHORT), 100_000, 30_000)
    report.record_match("PL", MatchResult(track, None, closest=version))
    report.record_match("PL", MatchResult(track, None))
    lines = report.finish().splitlines()
    assert "Not found on Spotify: 7" in lines
    assert "  too short        5 (71%)" in lines
    assert "  nothing close    1 (14%)" in lines
    short = next(line for line in lines if line.startswith("  Too short:"))
    assert "median 54%, p90 62%" in short
    assert short.endswith("Would pass: 1 at 60%, 2 at 55%, 4 at 50%")
