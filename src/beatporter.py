"""Main module to run Beatporter.

Usage: ``python src/beatporter.py [charts] [genres] [labels] [backups] [refresh_hist]
[dedup_playlists] [--dry-run]``. With no job argument, runs charts, genres, labels
and backups. ``--dry-run`` scrapes and matches but writes nothing to Spotify or to
the history.
"""

import logging
import os
import queue
import random
import sys
import threading
import time
from collections import defaultdict
from collections.abc import Callable
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import Any

import pandas as pd

from src.beatport import (
    BeatportBrowser,
    find_chart,
    get_chart,
    get_label_tracks,
    get_top_100_tracks,
    parse_chart_url_datetime,
)
from src.config import (
    ROOT_PATH,
    charts,
    daily_mode,
    genres,
    labels,
    shuffle_label,
    spotify_bkp,
    use_gcp,
    username,
)
from src.gcp import download_file_to_gcs, upload_file_to_gcs
from src.history import HistoryStore
from src.run_report import Added, RunReport
from src.spotify_search import (
    FILE_NAME_MATCH_CACHE,
    MatcherHolder,
    add_new_tracks_to_playlist_chart_label,
    add_new_tracks_to_playlist_genre,
)
from src.spotify_utils import (
    SpotifyClient,
    back_up_spotify_playlist,
    dedup_playlists,
    get_all_playlists,
    sync_playlist_history,
)
from src.utils import FILE_NAME_HIST, PATH_HIST_LOCAL

logger = logging.getLogger("beatporter")

FILE_NAME_SNAPSHOTS = "playlist_snapshots.json"
# History first: the other files are only valid next to it
SYNCED_FILES = [
    FILE_NAME_HIST,
    "track_keys.parquet",
    FILE_NAME_MATCH_CACHE,
    FILE_NAME_SNAPSHOTS,
]
DEFAULT_JOBS = ["charts", "genres", "labels", "backups"]
VALID_JOBS = [*DEFAULT_JOBS, "refresh_hist", "dedup_playlists"]
FEED_RETENTION_DAYS = 14


def parse_args(argv: list[str]) -> tuple[list[str], bool]:
    """Return (jobs, dry_run); accepts "charts" or "--charts" spellings."""
    words = [a.lstrip("-").replace("-", "_") for a in argv]
    dry_run = any(w in ("dry_run", "dryrun") for w in words)
    jobs = [w for w in words if w in VALID_JOBS]
    flags = ("dry_run", "dryrun")
    unknown = [w for w in words if w not in VALID_JOBS and w not in flags]
    if unknown:
        logger.warning(f"Ignoring unknown arguments: {unknown} (valid: {VALID_JOBS})")
    return jobs or DEFAULT_JOBS, dry_run


def refresh_all_playlists_history() -> None:
    """Refresh the history from every playlist the user owns."""
    for playlist in get_all_playlists():
        if playlist["owner"]["id"] == username:
            logger.info(f"Refreshing history for playlist: {playlist['name']}")
            sync_playlist_history(playlist, force=True)


def _transfer_excel_to_parquet_if_needed() -> None:
    """Create the parquet history from the legacy Excel file if needed."""
    excel_path = f"{PATH_HIST_LOCAL}hist_playlists_tracks.xlsx"
    parquet_path = f"{PATH_HIST_LOCAL}{FILE_NAME_HIST}"
    if not os.path.exists(parquet_path) and os.path.exists(excel_path):
        logger.info("Transferring excel file to parquet...")
        df = pd.read_excel(excel_path)
        df.to_parquet(parquet_path, compression="zstd", index=False)


def _download_state() -> None:
    """Fetch the state files from GCS; only the history is required."""
    for file_name in SYNCED_FILES:
        try:
            download_file_to_gcs(file_name=file_name, local_folder=PATH_HIST_LOCAL)
        except Exception as e:
            if file_name == FILE_NAME_HIST:
                # Running on a stale or empty history would re-add old tracks
                raise RuntimeError(f"Could not download the history: {e}") from e
            if "404" in str(e):
                # Normal until the first real run has uploaded it
                logger.info(f"{file_name} not on GCS yet, starting without it")
            else:
                logger.warning(f"Could not download {file_name} from GCS: {e}")


def _upload_state() -> None:
    """Upload the history first; the snapshots only make sense next to it."""
    for file_name in SYNCED_FILES:
        if not os.path.exists(PATH_HIST_LOCAL + file_name):
            continue
        try:
            upload_file_to_gcs(file_name=file_name, local_folder=PATH_HIST_LOCAL)
        except Exception as e:
            logger.error(f"Could not upload {file_name} to GCS: {e}")
            if file_name == FILE_NAME_HIST:
                return


def _build_jobs(jobs: list[str]) -> list[dict[str, Any]]:
    """List the pages to scrape for the requested jobs."""
    queue_: list[dict[str, Any]] = []
    if "charts" in jobs:
        for chart, code in charts.items():
            name, code = parse_chart_url_datetime(chart), parse_chart_url_datetime(code)
            if name != chart and name in charts:
                logger.info(f"{name} already has its own config line, skipping {chart}")
                continue
            queue_.append({"type": "chart", "name": name, "code": code})
    if "genres" in jobs:
        queue_.extend({"type": "genre", "name": genre} for genre in genres)
    if "labels" in jobs:
        queue_.extend(
            {"type": "label", "name": label, "code": code}
            for label, code in labels.items()
        )
    return queue_


def _scrape_job(job: dict[str, Any]) -> dict[str, Any] | None:
    """Scrape the tracks of one job; returns the job with its tracks, or None."""
    kind, name = job["type"], job["name"]
    logger.info(f"[Scraper] Scraping {kind}: {name}")
    if kind == "chart":
        chart_url = find_chart(name, job["code"])
        if not chart_url:
            logger.warning(f"[Scraper] Chart {name} not found")
            return None
        uri = chart_url.split("/chart/")[-1]
        return {**job, "uri": uri, "tracks": get_chart(chart_url)}
    if kind == "genre":
        return {**job, "tracks": get_top_100_tracks(name)}
    tracks = get_label_tracks(name, job["code"])
    if shuffle_label:
        random.shuffle(tracks)
    return {**job, "uri": job["code"], "tracks": tracks}


def _scraper_producer(
    jobs: list[dict[str, Any]],
    results: queue.Queue[dict[str, Any] | None],
    timings: dict[str, float],
) -> None:
    """Scrape every job in order and hand results to the Spotify consumer."""
    run_start = time.monotonic()
    try:
        for job in jobs:
            start = time.monotonic()
            try:
                result = _scrape_job(job)
                if result:
                    result["scrape_s"] = time.monotonic() - start
                    results.put(result)
            except Exception as e:
                what = f"scrape {job['type']} {job['name']}"
                logger.error(f"[Scraper] FAILED {what}: {e}")
                RunReport.get().record_failure(what, e)
    finally:
        timings["scraping (parallel)"] = time.monotonic() - run_start
        BeatportBrowser.quit()
        results.put(None)


def _sync_result(result: dict[str, Any]) -> None:
    """Match and add one scraped list to Spotify."""
    kind, name, tracks = result["type"], result["name"], result["tracks"]
    logger.info(" ")
    logger.info(f"Syncing {kind} : ***** {name} ***** ({len(tracks)} tracks)")
    if kind == "genre":
        add_new_tracks_to_playlist_genre(name, tracks)
    else:
        add_new_tracks_to_playlist_chart_label(name, tracks, uri=result.get("uri"))


def _timed[T](timings: dict[str, float], key: str, fn: Callable[[], T]) -> T:
    """Run ``fn`` and add its duration to ``timings[key]``."""
    start = time.monotonic()
    try:
        return fn()
    finally:
        timings[key] += time.monotonic() - start


def _handle_backups() -> None:
    """Copy the new tracks of each followed playlist to its backup."""
    report = RunReport.get()
    for playlist_name, org_playlist_id in spotify_bkp.items():
        logger.info(" ")
        logger.info(f"Backing up playlist : ***** {playlist_name} *****")
        try:
            added = back_up_spotify_playlist(playlist_name, org_playlist_id)
            report.record_added(playlist_name, [Added(x, x, "") for x in added])
        except Exception as e:
            logger.error(f"FAILED backing up playlist {playlist_name}: {e}")
            report.record_failure(f"backup {playlist_name}", e)


def _save_state() -> None:
    """Write the history and the match cache to disk."""
    HistoryStore.get().flush()  # no-op in dry runs
    MatcherHolder.get().cache.save()  # matches are lookups, safe to keep


def _run_maintenance(jobs: list[str], timings: dict[str, float]) -> None:
    """Run the optional history refresh and deduplication jobs."""
    if "refresh_hist" in jobs:
        _timed(timings, "refresh_hist", refresh_all_playlists_history)
    if "dedup_playlists" in jobs:
        names = [
            *charts.keys(),
            *labels.keys(),
            *[f"{genre} - Top 100" for genre in genres],
            *[f"{genre} - Daily Top" for genre in genres if daily_mode],
        ]
        _timed(timings, "dedup", lambda: dedup_playlists(names))


def _run_sync(jobs: list[str], timings: dict[str, float]) -> None:
    """Scrape in a background thread and sync each list as soon as it is ready."""
    scrape_jobs = _build_jobs(jobs)
    results: queue.Queue[dict[str, Any] | None] = queue.Queue()
    scraper = threading.Thread(
        target=_scraper_producer,
        args=(scrape_jobs, results, timings),
        name="ScraperThread",
    )
    if scrape_jobs:
        scraper.start()

    if "backups" in jobs:
        _timed(timings, "backups", _handle_backups)

    while scrape_jobs:
        result = results.get()
        if result is None:
            break
        what = f"{result['type']} {result['name']}"
        try:
            _timed(timings, f"sync {result['type']}s", partial(_sync_result, result))
        except Exception as e:
            logger.error(f"[Sync] FAILED syncing {what}: {e}")
            RunReport.get().record_failure(f"sync {what}", e)
        HistoryStore.get().flush()


def main(argv: list[str] | None = None) -> None:
    """Run Beatporter: scrape Beatport in a thread while syncing to Spotify."""
    jobs, dry_run = parse_args(sys.argv[1:] if argv is None else argv)
    feed_name = "beatporter-feed-dryrun.log" if dry_run else "beatporter-feed.log"
    feed_path = Path(ROOT_PATH) / "logs" / feed_name
    report = RunReport.start(feed_path, jobs, dry_run, FEED_RETENTION_DAYS)
    start_time = datetime.now()
    logger.info(f"[!] Starting @ {start_time} jobs={jobs} dry_run={dry_run}")
    timings: dict[str, float] = defaultdict(float)

    _transfer_excel_to_parquet_if_needed()
    if use_gcp:
        _timed(timings, "state download", _download_state)
    SpotifyClient.dry_run = dry_run
    HistoryStore.get().read_only = dry_run
    SpotifyClient.refresh_playlists_cache()  # before the scraper thread needs it

    try:
        _run_maintenance(jobs, timings)
        _run_sync(jobs, timings)
    finally:
        _save_state()
        if use_gcp and not dry_run:
            _timed(timings, "state upload", _upload_state)
        report.timings = dict(timings)
        for line in report.finish().splitlines()[:3]:
            logger.warning(line)
        logger.info(
            f"[!] Done @ {datetime.now()} (Ran for: {datetime.now() - start_time})"
        )


if __name__ == "__main__":
    main()
    logger.handlers.clear()
