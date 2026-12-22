"""In-memory playlist history: loaded once per run, written once at the end."""

from __future__ import annotations

import json
import logging
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar

import pandas as pd

logger = logging.getLogger("history")

HIST_COLUMNS = [
    "playlist_id",
    "playlist_name",
    "track_id",
    "datetime_added",
    "artist_name",
]


class HistoryStore:
    """Track ids added per playlist, plus the last seen Spotify snapshot per playlist.

    Reads and writes go through one shared instance, so the parquet file is read once
    and written once per run instead of once per playlist.
    """

    _instance: ClassVar[HistoryStore | None] = None

    def __init__(
        self, hist_path: Path, snapshots_path: Path, read_only: bool = False
    ) -> None:
        """Load the history parquet and the snapshot ids if present."""
        self.hist_path = hist_path
        self.snapshots_path = snapshots_path
        self.read_only = read_only
        self._lock = threading.RLock()
        self._pending: list[dict[str, Any]] = []
        self._df = self._load(hist_path)
        self._min_rows = len(self._df.drop_duplicates(subset=["playlist_id", "track_id"]))
        self._by_playlist: dict[str, set[str]] = {}
        self._names_by_playlist: dict[str, set[str]] = {}
        self._snapshots = self._load_snapshots(snapshots_path, len(self._df))
        self.keys_path = hist_path.parent / "track_keys.parquet"
        self._track_keys: dict[str, tuple[str, frozenset[str]]] = {}
        self._keys_dirty = False
        if self.keys_path.exists():
            keys = pd.read_parquet(self.keys_path)
            self._track_keys = {
                t: (k, frozenset(a.split("|")))
                for t, k, a in zip(
                    keys["track_id"], keys["key"], keys["artists"], strict=True
                )
            }

    @classmethod
    def get(cls) -> HistoryStore:
        """Return the shared store, loading it on first use."""
        if cls._instance is None:
            from src.config import ROOT_PATH
            from src.utils import FILE_NAME_HIST

            data = Path(ROOT_PATH) / "data"
            cls._instance = cls(data / FILE_NAME_HIST, data / "playlist_snapshots.json")
        return cls._instance

    @classmethod
    def use(cls, store: HistoryStore | None) -> None:
        """Replace the shared store (dry runs, tests)."""
        cls._instance = store

    @staticmethod
    def _load(path: Path) -> pd.DataFrame:
        """Read the history parquet, or start empty if there is none."""
        if not path.exists():
            logger.warning(f"No history file at {path}, starting empty")
            return pd.DataFrame(columns=HIST_COLUMNS)
        df = pd.read_parquet(path)
        logger.info(f"Loaded history with {len(df):,} rows")
        return df

    @staticmethod
    def _load_snapshots(path: Path, n_rows: int) -> dict[str, str]:
        """Snapshot ids, dropped unless the history is at least as recent as them.

        A snapshot is only a valid "nothing new" marker for the history it was saved
        with; an older or missing history must be rebuilt from Spotify.
        """
        if not path.exists():
            return {}
        state = json.loads(path.read_text())
        snapshots = state.get("snapshots", {})
        if n_rows == 0 or n_rows < state.get("history_rows", 0):
            logger.warning(
                f"History has {n_rows:,} rows but snapshots were saved with "
                f"{state.get('history_rows', 0):,}: re-reading every playlist"
            )
            return {}
        return snapshots

    def _index(self, playlist_id: str) -> None:
        """Build the track id and name sets of a playlist on first use."""
        if playlist_id in self._by_playlist:
            return
        rows = self._df[self._df["playlist_id"].astype(str) == playlist_id]
        self._by_playlist[playlist_id] = set(rows["track_id"].astype(str))
        self._names_by_playlist[playlist_id] = set(rows["artist_name"].astype(str))

    def track_ids(self, playlist_id: str) -> set[str]:
        """Spotify track ids ever added to ``playlist_id``."""
        with self._lock:
            self._index(playlist_id)
            return self._by_playlist[playlist_id]

    def track_ids_ordered(self, playlist_id: str) -> list[tuple[str, str]]:
        """``(track_id, artist_name)`` of a playlist, oldest addition first."""
        with self._lock:
            rows = self._df[self._df["playlist_id"].astype(str) == playlist_id]
            rows = rows.sort_values("datetime_added", kind="stable")
            ordered = list(
                zip(
                    rows["track_id"].astype(str),
                    rows["artist_name"].astype(str),
                    strict=True,
                )
            )
            ordered += [
                (r["track_id"], r["artist_name"])
                for r in self._pending
                if r["playlist_id"] == playlist_id
            ]
        return ordered

    def all_track_ids(self) -> set[str]:
        """Spotify track ids ever added to any playlist."""
        with self._lock:
            ids = set(self._df["track_id"].astype(str))
            return ids.union(r["track_id"] for r in self._pending)

    def last_added(self, playlist_id: str) -> datetime | None:
        """Most recent addition time (naive UTC) for a playlist, if any."""
        with self._lock:
            rows = self._df[self._df["playlist_id"].astype(str) == playlist_id]
            times = pd.to_datetime(rows["datetime_added"], utc=True, format="ISO8601")
            pending = [
                pd.Timestamp(r["datetime_added"], tz="UTC")
                for r in self._pending
                if r["playlist_id"] == playlist_id
            ]
            all_times = [*times.dropna().tolist(), *pending]
        if not all_times:
            return None
        return max(all_times).tz_convert(None).to_pydatetime()

    def add(
        self,
        playlist: dict[str, Any],
        track_id: str,
        artist_name: str,
        added_at: str | None = None,
    ) -> None:
        """Record that ``track_id`` is in ``playlist``."""
        with self._lock:
            self._index(playlist["id"])
            if track_id in self._by_playlist[playlist["id"]]:
                return
            self._by_playlist[playlist["id"]].add(track_id)
            self._pending.append(
                {
                    "playlist_id": playlist["id"],
                    "playlist_name": playlist["name"],
                    "track_id": track_id,
                    "datetime_added": added_at
                    or datetime.now(tz=UTC).strftime("%Y-%m-%d %H:%M:%S"),
                    "artist_name": artist_name,
                }
            )

    def set_track_label(self, track_id: str, label: str) -> None:
        """Remember the song signature of a Spotify track ("Artists - Name")."""
        from src.matching import song_signature

        signature = song_signature(label)
        with self._lock:
            if self._track_keys.get(track_id) != signature:
                self._track_keys[track_id] = signature
                self._keys_dirty = True

    def has_all_keys(self, playlist_id: str) -> bool:
        """Whether every track of the playlist has a known song signature."""
        with self._lock:
            return all(t in self._track_keys for t in self.track_ids(playlist_id))

    def song_index(self, playlist_id: str) -> dict[str, list[frozenset[str]]]:
        """Song key -> artist sets of the tracks in a playlist."""
        index: dict[str, list[frozenset[str]]] = {}
        with self._lock:
            for track_id in self.track_ids(playlist_id):
                if track_id in self._track_keys:
                    key, artists = self._track_keys[track_id]
                    index.setdefault(key, []).append(artists)
        return index

    def snapshot(self, playlist_id: str) -> str | None:
        """Last Spotify snapshot id the history was synced against."""
        return self._snapshots.get(playlist_id)

    def set_snapshot(self, playlist_id: str, snapshot_id: str | None) -> None:
        """Remember the snapshot id after syncing or writing to a playlist."""
        if snapshot_id:
            with self._lock:
                self._snapshots[playlist_id] = snapshot_id

    @property
    def n_pending(self) -> int:
        """Rows added since the last flush."""
        return len(self._pending)

    def flush(self) -> None:
        """Write pending rows and snapshot ids to disk (no-op in read-only mode)."""
        with self._lock:
            if self.read_only:
                if self._pending:
                    logger.info(f"Dry run: not writing {len(self._pending)} history rows")
                return
            if self._pending:
                new = pd.DataFrame(self._pending, columns=HIST_COLUMNS)
                df = pd.concat([self._df, new], ignore_index=True)
                df["datetime_added"] = pd.to_datetime(
                    df["datetime_added"], format="ISO8601", utc=True
                )
                df = df.drop_duplicates(subset=["playlist_id", "track_id"], keep="first")
                for col in ["playlist_id", "playlist_name", "track_id", "artist_name"]:
                    df[col] = df[col].astype("string")
                if len(df) < self._min_rows:
                    raise RuntimeError(
                        f"Refusing to save a history of {len(df):,} rows, "
                        f"{self._min_rows:,} were loaded"
                    )
                df.to_parquet(self.hist_path, compression="zstd", index=False)
                logger.info(
                    f"Saved history: +{len(self._pending)} rows, {len(df):,} total"
                )
                self._df = df
                self._pending = []
            if self._keys_dirty:
                pd.DataFrame(
                    [
                        (t, k, "|".join(sorted(a)))
                        for t, (k, a) in self._track_keys.items()
                    ],
                    columns=["track_id", "key", "artists"],
                ).to_parquet(self.keys_path, compression="zstd", index=False)
                self._keys_dirty = False
            state = {"history_rows": len(self._df), "snapshots": self._snapshots}
            self.snapshots_path.write_text(json.dumps(state, indent=0))
