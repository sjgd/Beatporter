"""Human-readable run feed: one line per added or missed track, oldest run first.

The feed is append-only so it can be followed live (``tail -f``); runs older than
the retention window are dropped from the top at the start of each run.
"""

from __future__ import annotations

import re
import threading
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import ClassVar

from src.matching import MatchResult, track_label

RUN_HEADER = "===== RUN "
_HEADER_RE = re.compile(r"^===== RUN (\d{4}-\d{2}-\d{2} \d{2}:\d{2})")


def _spotify_url(track_id: str) -> str:
    """Web link of a Spotify track."""
    return f"https://open.spotify.com/track/{track_id}"


def trim_feed(path: Path, retention_days: int, now: datetime | None = None) -> None:
    """Drop whole runs that started more than ``retention_days`` ago."""
    if not path.exists():
        return
    cutoff = (now or datetime.now()) - timedelta(days=retention_days)
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    keep_from = 0
    for i, line in enumerate(lines):
        match = _HEADER_RE.match(line)
        if match:
            if datetime.strptime(match.group(1), "%Y-%m-%d %H:%M") >= cutoff:
                keep_from = i
                break
            keep_from = len(lines)
    if keep_from:
        path.write_text("".join(lines[keep_from:]), encoding="utf-8")


@dataclass(frozen=True)
class Added:
    """One track added to a playlist, as shown in the feed."""

    source: str  # what was asked for, e.g. the Beatport "Artist - Name (Mix)"
    spotify_label: str
    spotify_id: str
    low_confidence: bool = False
    check_song: bool = True  # also skip if the same song is in under another id

    @classmethod
    def from_match(cls, result: MatchResult) -> Added:
        """Build from an accepted match."""
        return cls(
            track_label(result.track),
            result.spotify_label,
            result.spotify_id or "",
            result.low_confidence,
        )


@dataclass
class RunReport:
    """Collect what a run did and stream it to the feed file."""

    path: Path | None
    dry_run: bool = False
    started: datetime = field(default_factory=datetime.now)
    added: Counter[str] = field(default_factory=Counter[str])
    missed: dict[str, list[str]] = field(default_factory=lambda: defaultdict(list))
    low_confidence: list[str] = field(default_factory=list)
    failures: list[str] = field(default_factory=list)
    timings: dict[str, float] = field(default_factory=dict)
    methods: Counter[str] = field(default_factory=Counter[str])
    n_searches: int = 0

    _instance: ClassVar[RunReport | None] = None
    _lock: ClassVar[threading.Lock] = threading.Lock()

    @classmethod
    def get(cls) -> RunReport:
        """Shared report; a no-file report until ``start`` is called."""
        if cls._instance is None:
            cls._instance = RunReport(None)
        return cls._instance

    @classmethod
    def start(
        cls, path: Path | None, args: list[str], dry_run: bool, retention_days: int
    ) -> RunReport:
        """Begin a run: trim old runs and write the run header."""
        if path:
            path.parent.mkdir(parents=True, exist_ok=True)
            trim_feed(path, retention_days)
        report = RunReport(path, dry_run=dry_run)
        cls._instance = report
        mode = " DRY RUN" if dry_run else ""
        report._write(
            f"\n{RUN_HEADER}{report.started:%Y-%m-%d %H:%M}{mode} "
            f"({', '.join(args)}) =====\n"
        )
        return report

    def _write(self, text: str) -> None:
        """Append text to the feed file, if there is one."""
        if not self.path:
            return
        with self._lock, self.path.open("a", encoding="utf-8") as fh:
            fh.write(text)

    def _line(self, text: str) -> None:
        """Append a line prefixed with the current time."""
        self._write(f"{datetime.now():%H:%M} {text}\n")

    def record_match(self, playlist: str, result: MatchResult) -> None:
        """Count the match method and remember misses and doubtful matches."""
        found = result.spotify_id is not None
        self.methods[result.method + ("" if found else " miss")] += 1
        if not found and result.method == "none":
            # Cached misses repeat every day: count them, list only new ones
            self.missed[playlist].append(track_label(result.track))
        elif result.low_confidence and result.method != "cache":
            self.low_confidence.append(
                f"[{playlist}] {track_label(result.track)} -> {result.spotify_label} "
                f"({result.score:.2f}) {_spotify_url(result.spotify_id or '')}"
            )

    def record_added(self, playlist: str, added: list[Added]) -> None:
        """Write one feed line per track added to ``playlist``."""
        if not added:
            return
        self.added[playlist] += len(added)
        verb = "would add" if self.dry_run else "added"
        self._line(f"[{playlist}] {verb} {len(added)}")
        for a in added:
            flag = " ?" if a.low_confidence else ""
            target = "" if a.spotify_label == a.source else f" -> {a.spotify_label}"
            self._write(
                f"      + {a.source}{target}{flag} {_spotify_url(a.spotify_id)}\n"
            )

    def record_failure(self, what: str, error: object) -> None:
        """Remember and print a failed job."""
        msg = f"{what}: {str(error).splitlines()[0] if str(error) else type(error)}"
        self.failures.append(msg)
        self._line(f"FAILED {msg}")

    def finish(self) -> str:
        """Write the run summary to the feed and return it."""
        elapsed = datetime.now() - self.started
        n_missed = sum(len(v) for v in self.missed.values())
        lines = [
            f"--- Summary {datetime.now():%Y-%m-%d %H:%M} (ran {str(elapsed)[:7]}) ---",
            f"Added {sum(self.added.values())} tracks to {len(self.added)} playlists, "
            f"{n_missed} not found, {len(self.low_confidence)} low confidence, "
            f"{len(self.failures)} failures, {self.n_searches} Spotify searches",
            "Match methods: "
            + ", ".join(f"{k} {v}" for k, v in self.methods.most_common()),
        ]
        if self.timings:
            lines.append(
                "Timings: "
                + ", ".join(f"{k} {v / 60:.1f} min" for k, v in self.timings.items())
            )
        if self.low_confidence:
            lines.append("Low confidence (check these):")
            lines.extend(f"  ? {x}" for x in self.low_confidence)
        if n_missed:
            lines.append("Not found on Spotify:")
            for playlist, tracks in self.missed.items():
                lines.append(f"  [{playlist}] {len(tracks)}")
                lines.extend(f"    - {t}" for t in tracks)
        if self.failures:
            lines.append("Failures:")
            lines.extend(f"  ! {f}" for f in self.failures)
        summary = "\n".join(lines)
        self._write(summary + "\n")
        return summary
