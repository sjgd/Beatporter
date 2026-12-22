"""Spotify access: auth, search, playlists, and history sync."""

import logging
import re
import threading
import time
from collections.abc import Callable
from datetime import datetime
from typing import Any, ClassVar

import pandas as pd
import requests
import spotipy
from spotipy import SpotifyException, oauth2
from spotipy.oauth2 import CacheFileHandler

from src.config import (
    add_at_top_playlist,
    client_id,
    client_secret,
    digging_mode,
    folder_path,
    playlist_description,
    playlist_prefix,
    redirect_uri,
    scope,
    username,
)
from src.configure_logging import configure_logging
from src.history import HistoryStore
from src.matching import SEARCH_LIMIT, SearchError, song_signature
from src.run_report import RunReport

configure_logging()
logger = logging.getLogger("spotify_utils")

DRY_RUN_PREFIX = "dry-run:"
handler = CacheFileHandler(cache_path=f"{folder_path}/.spotify_cache")
sp_oauth = oauth2.SpotifyOAuth(
    client_id, client_secret, redirect_uri, cache_handler=handler, scope=scope
)


class SpotifyClient:
    """Shared Spotify client plus a cache of the user's playlists."""

    _instance: ClassVar[spotipy.Spotify | None] = None
    _playlists: ClassVar[dict[str, dict[str, Any]] | None] = None  # name -> listing entry
    _lock: ClassVar[threading.RLock] = threading.RLock()
    dry_run: ClassVar[bool] = False

    @classmethod
    def get_instance(cls) -> spotipy.Spotify:
        """Get the shared Spotify client instance, creating it if necessary."""
        if cls._instance is None:
            cls._instance = spotipy.Spotify(
                auth_manager=sp_oauth,
                requests_timeout=20,
                retries=5,
                backoff_factor=30,
            )
        return cls._instance

    @classmethod
    def playlists(cls) -> dict[str, dict[str, Any]]:
        """The user's own playlists by name, fetched once per run."""
        with cls._lock:
            if cls._playlists is None:
                cls.refresh_playlists_cache()
            return cls._playlists or {}

    @classmethod
    def refresh_playlists_cache(cls) -> None:
        """Fetch all user playlists (id, snapshot id, size) in one paged listing."""
        cache: dict[str, dict[str, Any]] = {}
        for playlist in get_all_playlists():
            if playlist["owner"]["id"] == username:
                items = playlist.get("tracks") or playlist.get("items") or {}
                cache[playlist["name"]] = {
                    "id": playlist["id"],
                    "name": playlist["name"],
                    "snapshot_id": playlist.get("snapshot_id"),
                    "total": items.get("total", 0),
                }
        with cls._lock:
            cls._playlists = cache
        logger.debug(f"Playlist cache refreshed with {len(cache)} playlists.")

    @classmethod
    def get_cached_playlist_id(cls, playlist_name: str) -> str | None:
        """Playlist id for a name, from the cached listing."""
        entry = cls.playlists().get(playlist_name)
        return entry["id"] if entry else None

    @classmethod
    def listing(cls, playlist_id: str) -> dict[str, Any] | None:
        """Cached listing entry (snapshot id, size) for a playlist id."""
        for entry in cls.playlists().values():
            if entry["id"] == playlist_id:
                return entry
        return None


def call[T](fn: Callable[..., T], *args: Any, tries: int = 3, **kwargs: Any) -> T:
    """Call a Spotify API method, retrying network timeouts with a growing pause."""
    for attempt in range(1, tries + 1):
        try:
            return fn(*args, **kwargs)
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            if attempt == tries:
                raise
            logger.warning(f"Spotify timeout ({e.__class__.__name__}), retry {attempt}")
            time.sleep(10 * attempt)
    raise AssertionError("unreachable")


def spotify_auth() -> spotipy.Spotify:
    """Return the shared, authenticated Spotify client."""
    return SpotifyClient.get_instance()


def _slim_track(item: dict[str, Any]) -> dict[str, Any]:
    """Keep only the fields the matcher reads.

    Results stay in memory for the whole run, and a full one weighs about 25 KB.
    """
    album = item.get("album") or {}
    return {
        "id": item["id"],
        "name": item.get("name", ""),
        "duration_ms": item.get("duration_ms", 0),
        "artists": [{"name": a["name"]} for a in item.get("artists", [])],
        "album": {"name": album.get("name", ""), "album_type": album.get("album_type")},
    }


def search_tracks(query: str) -> list[dict[str, Any]]:
    """Run one Spotify track search and return the result items.

    Raises:
        SearchError: on rate limits, server errors or timeouts, so the caller does
            not mistake an outage for "not on Spotify".
    """
    try:
        result = call(spotify_auth().search, q=query, type="track", limit=SEARCH_LIMIT)
    except SpotifyException as e:
        if e.http_status in (400, 404):
            return []
        raise SearchError(f"HTTP {e.http_status}: {e.msg}") from e
    except requests.exceptions.RequestException as e:
        raise SearchError(str(e)) from e
    items = ((result or {}).get("tracks") or {}).get("items") or []
    return [_slim_track(item) for item in items if item and item.get("id")]


def get_all_playlists() -> list[dict[str, Any]]:
    """Get all playlists of the current user."""
    spotify_ins = spotify_auth()
    pager = call(spotify_ins.current_user_playlists, limit=50)
    playlists = pager["items"]
    while pager["next"]:
        pager = call(spotify_ins.next, pager)
        playlists.extend(pager["items"])
    return [p for p in playlists if p]


def create_playlist(playlist_name: str) -> str:
    """Create a playlist and return its id (a placeholder id in dry runs)."""
    if SpotifyClient.dry_run:
        logger.warning(f'[dry run] Would create playlist "{playlist_name}"')
        playlist_id = DRY_RUN_PREFIX + playlist_name
    else:
        playlist = call(
            spotify_auth().current_user_playlist_create,
            playlist_name,
            description=playlist_description,
        )
        playlist_id = playlist["id"]
    SpotifyClient.playlists()[playlist_name] = {
        "id": playlist_id,
        "name": playlist_name,
        "snapshot_id": None,
        "total": 0,
    }
    return playlist_id


def get_playlist_id(playlist_name: str) -> str | None:
    """Get the id of one of the user's playlists by exact name."""
    return SpotifyClient.get_cached_playlist_id(playlist_name)


def ensure_playlist(playlist_name: str, context: str = "") -> dict[str, Any]:
    """Return ``{"name", "id"}`` for a playlist, creating it if missing."""
    playlist_id = get_playlist_id(playlist_name)
    if not playlist_id:
        suffix = f" ({context})" if context else ""
        logger.warning(
            f'[!] Playlist "{playlist_name}"{suffix} does not exist, creating it.'
        )
        playlist_id = create_playlist(playlist_name)
        title = playlist_name.removeprefix(playlist_prefix)
        config_line = f'"{title}": "{context}",' if context else ""
        RunReport.get().record_created(playlist_name, config_line)
    return {"name": playlist_name, "id": playlist_id}


def find_playlist_chart_label(playlist_name: str) -> dict[str, Any]:
    """Find a prefixed chart/label playlist, creating it if it doesn't exist."""
    return ensure_playlist(f"{playlist_prefix}{playlist_name}")


def get_all_tracks_in_playlist(
    playlist_id: str, fields: str | None = None
) -> list[dict[str, Any]]:
    """Get all items of a playlist (paged)."""
    if playlist_id.startswith(DRY_RUN_PREFIX):
        return []
    spotify_ins = spotify_auth()
    pager = call(
        spotify_ins.playlist_items,
        playlist_id=playlist_id,
        additional_types=("track",),
        fields=fields,
        limit=100,
    )
    items = pager["items"]
    while pager.get("next"):
        pager = call(spotify_ins.next, pager)
        if pager is None:
            break
        items.extend(pager["items"])
    return items


def _current_snapshot(playlist_id: str) -> str | None:
    """Snapshot id of a playlist; None for dry-run playlists."""
    if playlist_id.startswith(DRY_RUN_PREFIX):
        return None
    result = call(spotify_auth().playlist, playlist_id, fields="snapshot_id")
    return result.get("snapshot_id")


def add_tracks_to_playlist(playlist_id: str, track_ids: list[str]) -> None:
    """Add tracks to a playlist in chunks of 100 (no-op in dry runs)."""
    if not track_ids or SpotifyClient.dry_run:
        return
    spotify_ins = spotify_auth()
    position = 0 if add_at_top_playlist else None
    for i in range(0, len(track_ids), 100):
        chunk = track_ids[i : i + 100]
        call(
            spotify_ins.playlist_add_items,
            playlist_id=playlist_id,
            items=chunk,
            position=position,
        )
        if position is not None:
            position += len(chunk)  # keep the chunks in order at the top


def clear_playlist(playlist_id: str) -> None:
    """Remove every track from a playlist (no-op in dry runs)."""
    if SpotifyClient.dry_run:
        logger.info(f"[dry run] Would clear playlist {playlist_id}")
        return
    items = get_all_tracks_in_playlist(playlist_id, fields="items(track(id)),next")
    track_ids = [
        i["track"]["id"] for i in items if i.get("track") and i["track"].get("id")
    ]
    spotify_ins = spotify_auth()
    for i in range(0, len(track_ids), 100):
        spotify_ins.playlist_remove_all_occurrences_of_items(
            playlist_id, track_ids[i : i + 100]
        )


def sync_playlist_history(playlist: dict[str, Any], force: bool = False) -> None:
    """Record in the history any track in the playlist that it does not know yet.

    Skipped when the playlist's snapshot id has not changed since the last sync.
    """
    store = HistoryStore.get()
    listing = SpotifyClient.listing(playlist["id"]) or {}
    current = listing.get("snapshot_id")
    unchanged = current and current == store.snapshot(playlist["id"])
    if not force and unchanged and store.has_all_keys(playlist["id"]):
        logger.debug(f"History up to date for {playlist['name']} (snapshot unchanged)")
        return

    fields = "items(added_at,track(id,name,artists(name))),next"
    n_before = store.n_pending
    for item in get_all_tracks_in_playlist(playlist["id"], fields=fields):
        track = item.get("track") or {}
        if not track.get("id"):
            continue
        artists = track.get("artists") or []
        artist = artists[0]["name"] if artists else "Unknown Artist"
        names = ", ".join(a["name"] for a in artists)
        store.set_track_label(track["id"], f"{names} - {track.get('name', '')}")
        added_at = item.get("added_at")
        store.add(
            playlist,
            track["id"],
            f"{artist} - {track.get('name', '')}",
            pd.Timestamp(added_at).strftime("%Y-%m-%d %H:%M:%S") if added_at else None,
        )
    n_new = store.n_pending - n_before
    if n_new:
        logger.info(f"History: {n_new} tracks of '{playlist['name']}' were missing")
    store.set_snapshot(playlist["id"], current or _current_snapshot(playlist["id"]))


def update_hist_pl_tracks(playlist: dict[str, Any]) -> None:
    """Update the history with the current content of a playlist."""
    sync_playlist_history(playlist)


def known_track_ids(playlist: dict[str, Any]) -> set[str]:
    """Track ids that must not be added again, according to the digging mode."""
    store = HistoryStore.get()
    if digging_mode == "all":
        return store.all_track_ids()
    return store.track_ids(playlist["id"])


def _same_song_present(
    index: dict[str, list[frozenset[str]]], song_label: str | None
) -> bool:
    """Whether the song is indexed with at least one common artist."""
    if not song_label:
        return False
    key, artists = song_signature(song_label)
    return any(artists & other for other in index.get(key, []))


def add_new_tracks(
    playlist: dict[str, Any],
    tracks: list[tuple[str, str, str | None]],
    known: set[str] | None = None,
) -> list[tuple[str, str]]:
    """Add tracks that are new to the playlist, by id and by song.

    A track is skipped when its id is in ``known`` or when the same song is already
    in the playlist under another Spotify id.

    Args:
        playlist: ``{"id", "name"}``.
        tracks: ``(track_id, history_label, song_label)``; ``song_label`` is the
            Spotify "Artists - Name", or None to check the id only.
        known: Track ids to skip; defaults to the digging-mode history.

    Returns:
        ``(track_id, history_label)`` of the tracks added, in order.
    """
    if known is None:
        known = known_track_ids(playlist)
    store = HistoryStore.get()
    index = store.song_index(playlist["id"]) if known else {}
    new: list[tuple[str, str]] = []
    seen: set[str] = set()
    n_same_song = 0
    for track_id, label, song_label in tracks:
        if not track_id or track_id in known or track_id in seen:
            continue
        if _same_song_present(index, song_label):
            n_same_song += 1
            logger.debug(f"Skip {song_label}: same song already in {playlist['name']}")
            continue
        new.append((track_id, label))
        seen.add(track_id)
        if song_label:
            store.set_track_label(track_id, song_label)
            key, artists = song_signature(song_label)
            index.setdefault(key, []).append(artists)
    if n_same_song:
        logger.info(
            f"Skipped {n_same_song} tracks already in the playlist as another copy"
        )
    if not new:
        logger.info(f'[+] No new tracks to add to the playlist: "{playlist["name"]}"')
        return []

    prefix = "[dry run] Would add" if SpotifyClient.dry_run else "[+] Adding"
    logger.warning(
        f'{prefix} {len(new)} new tracks to the playlist: "{playlist["name"]}"'
    )
    add_tracks_to_playlist(playlist["id"], [track_id for track_id, _ in new])
    for track_id, label in new:
        store.add(playlist, track_id, label)
    update_playlist_description_with_date(playlist)
    if not SpotifyClient.dry_run:
        store.set_snapshot(playlist["id"], _current_snapshot(playlist["id"]))
    return new


def back_up_spotify_playlist(playlist_name: str, org_playlist_id: str) -> list[str]:
    """Copy new tracks of a playlist into a backup playlist.

    Returns:
        Labels ("Artist - Name") of the tracks added.
    """
    fields = "items(track(id,name,artists(name))),next"
    tracks: list[tuple[str, str, str | None]] = []
    for item in get_all_tracks_in_playlist(org_playlist_id, fields=fields):
        track = item.get("track") or {}
        if track.get("id"):
            artists = ", ".join(a["name"] for a in track.get("artists") or [])
            label = f"{artists} - {track.get('name', '')}"
            tracks.append((track["id"], label, label))

    playlist = ensure_playlist(playlist_name)
    sync_playlist_history(playlist)
    added = add_new_tracks(playlist, tracks)
    return [label for _, label in added]


def update_playlist_description_with_date(playlist: dict[str, Any]) -> None:
    """Set "Updated on <today>." at the end of the playlist description."""
    if SpotifyClient.dry_run:
        return
    spotify_ins = spotify_auth()
    info = call(spotify_ins.playlist, playlist["id"], fields="description")
    today = datetime.today().strftime("%Y-%m-%d")
    description = re.sub(r"\s*Updated on \d{4}-\d{2}-\d{2}\.*", "", info["description"])
    description = description.replace("&#x2F;", "/")
    if f"Updated on {today}" in (info["description"] or ""):
        return
    call(
        spotify_ins.playlist_change_details,
        playlist_id=playlist["id"],
        description=f"{description} Updated on {today}.",
    )


def get_playlist_tracks_df(
    playlist_id: str, prefixed_playlist_name: str
) -> pd.DataFrame | None:
    """Get all tracks of a playlist as a DataFrame sorted by date added."""
    items = get_all_tracks_in_playlist(
        playlist_id, fields="items(added_at,track(id,uri,name)),next"
    )
    rows: list[dict[str, Any]] = [
        {
            "track_id": item["track"]["id"],
            "name": item["track"].get("name", ""),
            "added_at": item["added_at"],
            "uri": item["track"]["uri"],
            "position": index,
        }
        for index, item in enumerate(items)
        if item and item.get("track") and item["track"].get("id")
    ]
    if not rows:
        logger.info(f"Playlist '{prefixed_playlist_name}' has no processable tracks.")
        return None
    tracks_df = pd.DataFrame(rows)
    tracks_df["added_at"] = pd.to_datetime(tracks_df["added_at"])
    return tracks_df.sort_values("added_at", ascending=True)


def remove_playlist_duplicates(
    playlist_id: str, tracks_df: pd.DataFrame, prefixed_playlist_name: str
) -> None:
    """Remove duplicate tracks from a playlist, keeping the latest addition."""
    duplicated_df = tracks_df[tracks_df.duplicated(subset=["track_id"], keep="last")]
    if duplicated_df.empty:
        logger.info(f"No duplicates found in playlist '{prefixed_playlist_name}'.")
        return

    logger.warning(
        f"Found {len(duplicated_df)} duplicates in playlist '{prefixed_playlist_name}'."
    )
    if SpotifyClient.dry_run:
        return
    spotify_ins = spotify_auth()
    for _, row in duplicated_df.sort_values("position").iterrows():
        logger.info(f"Removing duplicate track {row['name']}, uri {row['uri']}")
        try:
            # Spotify removes every occurrence, so add one back
            spotify_ins.playlist_remove_all_occurrences_of_items(
                playlist_id, [row["uri"]]
            )
            spotify_ins.playlist_add_items(playlist_id=playlist_id, items=[row["uri"]])
        except Exception as e:
            logger.error(
                f"Failed to remove duplicate {row['uri']} from "
                f"{prefixed_playlist_name}: {e}"
            )


def dedup_playlists(playlist_names: list[str]) -> None:
    """Remove duplicate tracks from the given (unprefixed) playlists."""
    logger.info("Deduplicating playlists...")
    for playlist_name in sorted(set(playlist_names)):
        prefixed_playlist_name = f"{playlist_prefix}{playlist_name}"
        logger.info(" ")
        logger.info(f"Deduplicating playlist : ***** {prefixed_playlist_name} *****")
        playlist_id = get_playlist_id(prefixed_playlist_name)
        if not playlist_id:
            logger.info(f"Playlist '{prefixed_playlist_name}' not found, skipping.")
            continue
        try:
            tracks_df = get_playlist_tracks_df(playlist_id, prefixed_playlist_name)
            if tracks_df is not None:
                remove_playlist_duplicates(playlist_id, tracks_df, prefixed_playlist_name)
        except Exception as e:
            logger.error(
                f"FAILED to deduplicate playlist '{prefixed_playlist_name}': {e}",
                exc_info=True,
            )
