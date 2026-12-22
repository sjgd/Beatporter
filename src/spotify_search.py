"""Sync Beatport track lists (genres, charts, labels) to Spotify playlists."""

import logging
from pathlib import Path
from typing import Any

from src.config import (
    ROOT_PATH,
    daily_mode,
    daily_n_track,
    digging_mode,
    playlist_prefix,
)
from src.configure_logging import configure_logging
from src.history import HistoryStore
from src.matching import MatchCache, Matcher, MatchResult, track_label
from src.models import BeatportTrack
from src.run_report import Added, RunReport
from src.spotify_utils import (
    SpotifyClient,
    add_new_tracks,
    clear_playlist,
    ensure_playlist,
    search_tracks,
    sync_playlist_history,
)

configure_logging()
logger = logging.getLogger("spotify_search")

FILE_NAME_MATCH_CACHE = "match_cache.parquet"


class MatcherHolder:
    """Shared matcher so the match cache and query cache live for the whole run."""

    _matcher: Matcher | None = None

    @classmethod
    def get(cls) -> Matcher:
        """Return the shared matcher, loading the persistent cache on first use."""
        if cls._matcher is None:
            path = Path(ROOT_PATH) / "data" / FILE_NAME_MATCH_CACHE
            cls._matcher = Matcher(search_tracks, MatchCache(path))
        return cls._matcher

    @classmethod
    def set(cls, matcher: Matcher | None) -> None:
        """Replace the shared matcher (tests)."""
        cls._matcher = matcher


def search_track_function(track: BeatportTrack, use_cache: bool = True) -> str | None:
    """Return the Spotify id of the best match for a Beatport track, if any."""
    return MatcherHolder.get().match(track, use_cache=use_cache).spotify_id


def match_tracks(tracks: list[BeatportTrack], playlist_name: str) -> list[MatchResult]:
    """Match every track and record the outcome in the run report."""
    matcher = MatcherHolder.get()
    report = RunReport.get()
    results = []
    for track in tracks:
        result = matcher.match(track)
        report.record_match(playlist_name, result)
        if result.spotify_id is None and result.method == "none":
            logger.info(f"  [!] Not found: {track_label(track)}")
        results.append(result)
    report.n_searches = matcher.n_searches
    return results


def _add(
    playlist: dict[str, Any], entries: list[Added], known: set[str] | None = None
) -> list[Added]:
    """Add entries not yet in the playlist history and write them to the feed."""
    by_id = {e.spotify_id: e for e in entries}
    triples = [
        (e.spotify_id, e.source, e.spotify_label if e.check_song else None)
        for e in entries
    ]
    added = add_new_tracks(playlist, triples, known=known)
    added_entries = [by_id[track_id] for track_id, _ in added]
    RunReport.get().record_added(playlist["name"], added_entries)
    return added_entries


def _found(results: list[MatchResult]) -> list[Added]:
    """Playlist entries for the tracks that were matched."""
    return [Added.from_match(r) for r in results if r.spotify_id]


def add_new_tracks_to_playlist_chart_label(
    title: str,
    tracks_dict: list[BeatportTrack],
    use_prefix: bool = True,
    uri: str | None = None,
) -> None:
    """Add the tracks of a Beatport chart or label to its Spotify playlist."""
    name = f"{playlist_prefix}{title}" if use_prefix else title
    logger.info(f'[+] Identifying new tracks for playlist: "{name}"')
    playlist = ensure_playlist(name, context=uri or "")
    sync_playlist_history(playlist)
    _add(playlist, _found(match_tracks(tracks_dict, name)))


def _daily_candidates(
    found: list[Added], known: set[str], persistent: dict[str, Any], room: int
) -> list[Added]:
    """Today's chart first, then the freshest tracks of the persistent playlist."""
    known = set(known)
    picked: list[Added] = []
    for entry in found:
        if len(picked) >= room:
            return picked
        if entry.spotify_id not in known:
            picked.append(entry)
            known.add(entry.spotify_id)

    ordered = HistoryStore.get().track_ids_ordered(persistent["id"])
    for track_id, label in reversed(ordered):
        if len(picked) >= room:
            break
        if track_id not in known:
            picked.append(Added(f"(backfill) {label}", label, track_id, check_song=False))
            known.add(track_id)
    return picked


def add_new_tracks_to_playlist_genre(
    genre: str, top_100_chart: list[BeatportTrack]
) -> None:
    """Add a genre Top 100 to its persistent playlist, and refill the daily playlist."""
    persistent = ensure_playlist(f"{playlist_prefix}{genre} - Top 100")
    logger.info(f'[+] Identifying new tracks for playlist: "{persistent["name"]}"')
    sync_playlist_history(persistent)
    found = _found(match_tracks(top_100_chart, persistent["name"]))
    _add(persistent, found)

    if not daily_mode:
        return

    daily = ensure_playlist(f"{playlist_prefix}{genre} - Daily Top")
    if digging_mode == "":
        logger.info(f"Clearing daily playlist for {genre} as digging_mode is empty")
        clear_playlist(daily["id"])
        n_daily, known = 0, set()
    else:
        sync_playlist_history(daily)
        n_daily = (SpotifyClient.listing(daily["id"]) or {}).get("total", 0)
        # Own history only: "all" digging would exclude today's Top 100 additions
        known = HistoryStore.get().track_ids(daily["id"])

    room = daily_n_track - n_daily
    if room <= 0:
        logger.info(f'[+] Daily playlist "{daily["name"]}" is full ({n_daily} tracks)')
        return
    _add(daily, _daily_candidates(found, known, persistent, room), known=known)
