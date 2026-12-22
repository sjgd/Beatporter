"""Module to manage Beatport."""

import gc
import json
import logging
import math
import re
import subprocess
import sys
from contextlib import suppress
from datetime import date, datetime, timedelta
from functools import lru_cache
from time import monotonic, sleep
from typing import Any

from bs4 import BeautifulSoup
from curl_cffi import requests as cffi_requests
from pandas import to_datetime
from selenium.common.exceptions import NoSuchWindowException, WebDriverException
from selenium.webdriver.common.by import By
from selenium.webdriver.remote.webdriver import WebDriver
from selenium.webdriver.remote.webelement import WebElement
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

from src.config import genres, overwrite_label, silent_search
from src.history import HistoryStore
from src.models import BeatportTrack
from src.spotify_utils import get_playlist_id

# Reduce noise from third-party libraries - move to the very top
logging.getLogger("undetected_chromedriver").setLevel(logging.ERROR)
logging.getLogger("undetected_chromedriver.patcher").setLevel(logging.ERROR)
logging.getLogger("uc").setLevel(logging.ERROR)
logging.getLogger("selenium").setLevel(logging.ERROR)
logging.getLogger("urllib3").setLevel(logging.ERROR)

logger = logging.getLogger("beatport")

BEATPORT_URL = "https://www.beatport.com"
HTTP_IMPERSONATE = "chrome"
HTTP_TIMEOUT = 30
HTTP_RETRIES = 1
HTTP_RETRY_BACKOFF = 2.0
HTTP_MIN_INTERVAL = 0.7
HTTP_MAX_CONSECUTIVE_FAILURES = 3
# Charts listing is capped at 100 per page; ~450 charts are published per week.
CHARTS_PER_PAGE = 100
CHARTS_MAX_PAGES = 12
# Read label pages this far back, for exclusives that were not on Spotify last time
LABEL_LOOKBACK_DAYS = 30

_NEXT_DATA_RE = re.compile(
    r'<script[^>]*id="__NEXT_DATA__"[^>]*>(.*?)</script>', re.DOTALL
)
WEEKEND_PICKS_RE = re.compile(r"^weekend-picks-(\d{4})-week-(\d{1,2})$")

# Run-wide state of the HTTP fetch layer (one scraper thread uses it).
_http_state: dict[str, Any] = {
    "session": None,
    "last_request": 0.0,
    "failures": 0,
    "disabled": False,
    "methods_logged": set(),
}


class BeatportFetchError(Exception):
    """Raised when a Beatport page cannot be fetched or parsed over HTTP."""


def _accept_cookies(driver: WebDriver) -> None:
    """Attempt to accept cookies if a banner is present."""
    try:
        # Check if window still exists
        if not driver.window_handles:
            return

        # Beatport typically uses OneTrust
        cookie_button_selector = "#onetrust-accept-btn-handler"
        WebDriverWait(driver, 5).until(
            EC.element_to_be_clickable((By.CSS_SELECTOR, cookie_button_selector))
        ).click()
        logger.debug("Accepted cookies.")
    except (NoSuchWindowException, WebDriverException):
        pass
    except Exception:
        # Banner might not be present or different selector
        pass


HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36"
    ),
    "accept": "application/json",
}


class BeatportBrowser:
    """Manages a persistent browser instance for Beatport scraping."""

    _driver: WebDriver | None = None
    _cookies_accepted: bool = False

    @classmethod
    def get_driver(cls) -> WebDriver:
        """Get or create the persistent driver instance."""
        is_dead = False
        if cls._driver is not None:
            try:
                # Rigorous check: must have handles and be able to access them
                handles = cls._driver.window_handles
                if not handles:
                    is_dead = True
                else:
                    # Try to access current window to be sure
                    _ = cls._driver.current_window_handle
            except Exception:
                is_dead = True

        if cls._driver is None or is_dead:
            if cls._driver is not None:
                logger.warning("Persistent driver session invalid, recreating...")
                with suppress(Exception):
                    cls._driver.quit()
            cls._driver = _get_driver()
            cls._cookies_accepted = False

        return cls._driver

    @classmethod
    def accept_cookies_once(cls, driver: WebDriver) -> None:
        """Accept the cookie banner once per driver, as each try waits up to 5 s."""
        if not cls._cookies_accepted:
            _accept_cookies(driver)
            cls._cookies_accepted = True

    @classmethod
    def quit(cls) -> None:
        """Safely quit the persistent driver."""
        if cls._driver:
            with suppress(Exception):
                cls._driver.quit()
            cls._driver = None
            cls._cookies_accepted = False


def _get_chrome_major_version() -> int | None:
    """Detect the major version of Google Chrome installed on the system."""
    try:
        if sys.platform == "darwin":
            path = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
        elif sys.platform == "win32":
            path = "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe"
        else:
            path = "google-chrome"

        output = subprocess.check_output([path, "--version"]).decode()
        version_match = re.search(r"(\d+)\.", output)
        if version_match:
            return int(version_match.group(1))
    except Exception as e:
        logger.debug(f"Failed to detect Chrome version: {e}")
    return None


def _get_active_mac_app() -> str | None:
    """Return the name of the currently frontmost macOS process, if available."""
    if sys.platform != "darwin":
        return None
    with suppress(Exception):
        script = (
            'tell application "System Events" to get name of first process '
            "whose frontmost is true"
        )
        return subprocess.check_output(["osascript", "-e", script]).decode().strip()
    return None


def _restore_mac_focus(active_app: str | None, delay_seconds: int = 0) -> None:
    """Restore window focus to the previously active macOS app."""
    if not active_app:
        return
    activate_script = (
        f'try\n    tell application "{active_app}" to activate\n'
        "on error\n"
        '    tell application "System Events" to set frontmost of first process '
        f'whose name is "{active_app}" to true\n'
        "end try"
    )
    cmd = ["osascript"]
    if delay_seconds > 0:
        cmd.extend(["-e", f"delay {delay_seconds}"])
    cmd.extend(["-e", activate_script])

    with suppress(Exception):
        if delay_seconds > 0:
            subprocess.Popen(
                cmd,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        else:
            subprocess.run(cmd, capture_output=True)


def _get_driver(max_retries: int = 3) -> WebDriver:
    """Create a new undetected_chromedriver instance with retries."""
    import undetected_chromedriver as uc

    # Detect Chrome version to avoid driver mismatch
    chrome_version = _get_chrome_major_version()

    # On Mac, restore focus to the previous app after Chrome pops up
    active_app = _get_active_mac_app()

    for i in range(max_retries):
        try:
            # Create fresh options for each attempt to avoid 'cannot reuse' error
            options = uc.ChromeOptions()
            options.add_argument("--no-sandbox")
            options.add_argument("--disable-dev-shm-usage")
            options.add_argument("--disable-gpu")
            options.add_argument("--window-size=1920,1080")
            options.add_argument("--disable-extensions")
            options.add_argument("--disable-popup-blocking")
            options.add_argument("--disable-blink-features=AutomationControlled")

            # Anti-throttling flags for when screen is locked or window is hidden
            options.add_argument("--disable-background-timer-throttling")
            options.add_argument("--disable-backgrounding-occluded-windows")
            options.add_argument("--disable-breakpad")
            options.add_argument("--disable-component-update")
            options.add_argument("--disable-domain-reliability")
            options.add_argument("--disable-renderer-backgrounding")

            # Proactively start a background task to restore focus during uc.Chrome()
            _restore_mac_focus(active_app, delay_seconds=2)

            # Use standard headless=False to better bypass Cloudflare
            # This is a blocking call that can take several seconds
            driver = uc.Chrome(
                options=options, headless=False, version_main=chrome_version
            )

            # Restore focus again once driver creation finishes
            _restore_mac_focus(active_app)

            # Give it more time to settle
            sleep(2)
            return driver
        except Exception as e:
            err_msg = str(e).split("\n")[0] if str(e) else type(e).__name__
            logger.warning(
                f"Failed to create driver (attempt {i + 1}/{max_retries}): {err_msg}"
            )
            if i == max_retries - 1:
                raise
            sleep(5)
    raise ValueError("max_retries must be at least 1")


def _wait_for_dehydrated_state(driver: WebDriver, url: str) -> str:
    """Wait for dehydratedState to appear in page source and return it."""
    page_source = ""
    for i in range(60):
        try:
            # Check if window still exists before accessing
            if not driver.window_handles:
                raise ValueError("Browser window closed unexpectedly")

            page_source = driver.page_source
            if "dehydratedState" in page_source:
                break

            if i % 10 == 0:
                logger.debug(
                    f"Still waiting for dehydratedState on {url} (attempt {i}/60)..."
                )
        except (NoSuchWindowException, WebDriverException) as e:
            err_msg = str(e).split("\n")[0] if str(e) else type(e).__name__
            logger.warning(f"Browser window lost during wait: {err_msg}")
            raise
        except Exception as e:
            logger.debug(f"Transient error getting page source: {e}")
        sleep(1)

    if not page_source or "dehydratedState" not in page_source:
        with suppress(Exception):
            logger.warning(f"Failed to find dehydratedState. Page title: {driver.title}")
        raise ValueError(f"Failed to find dehydratedState in {url}")
    return page_source


def _short_error(e: Exception) -> str:
    """Return the first line of an exception message, or its type name."""
    return str(e).split("\n")[0] if str(e) else type(e).__name__


def extract_next_data_queries(html: str) -> list[dict[str, Any]]:
    """Extract the dehydrated React Query list from a Beatport page HTML.

    Args:
        html: Page HTML, from an HTTP response or a browser page source.

    Returns:
        The ``props.pageProps.dehydratedState.queries`` list.

    Raises:
        BeatportFetchError: If the script is missing or has no dehydrated queries.

    """
    match = _NEXT_DATA_RE.search(html)
    if match:
        script_text = match.group(1)
    else:
        # Fallback for page sources whose JSON script lost the __NEXT_DATA__ id.
        soup = BeautifulSoup(html, features="html.parser")
        scripts = [
            s.text
            for s in soup.find_all("script", type="application/json")
            if "dehydratedState" in s.text
        ]
        if not scripts:
            raise BeatportFetchError("No __NEXT_DATA__ script with dehydratedState")
        script_text = scripts[0]

    try:
        data = json.loads(script_text)
        queries = data["props"]["pageProps"]["dehydratedState"]["queries"]
    except (ValueError, KeyError, TypeError) as e:
        raise BeatportFetchError(f"Invalid __NEXT_DATA__: {_short_error(e)}") from e
    if not isinstance(queries, list):
        raise BeatportFetchError("dehydratedState.queries is not a list")
    return queries


def _get_http_session() -> cffi_requests.Session:
    """Return the shared curl_cffi session, impersonating Chrome's TLS fingerprint."""
    if _http_state["session"] is None:
        _http_state["session"] = cffi_requests.Session(impersonate=HTTP_IMPERSONATE)
    return _http_state["session"]


def _polite_wait() -> None:
    """Space HTTP requests by at least HTTP_MIN_INTERVAL seconds."""
    elapsed = monotonic() - _http_state["last_request"]
    if elapsed < HTTP_MIN_INTERVAL:
        sleep(HTTP_MIN_INTERVAL - elapsed)
    _http_state["last_request"] = monotonic()


def _fetch_html_http(url: str) -> str:
    """Fetch a Beatport page over HTTP, with one retry.

    Raises:
        BeatportFetchError: On network error, non-200 status or Cloudflare challenge.

    """
    session = _get_http_session()
    last_error = BeatportFetchError(f"HTTP fetch not attempted for {url}")
    for attempt in range(HTTP_RETRIES + 1):
        if attempt:
            sleep(HTTP_RETRY_BACKOFF)
        _polite_wait()
        try:
            response = session.get(url, timeout=HTTP_TIMEOUT)
        except Exception as e:
            last_error = BeatportFetchError(f"HTTP error: {_short_error(e)}")
            continue
        if response.headers.get("cf-mitigated") == "challenge":
            last_error = BeatportFetchError(
                f"Cloudflare challenge ({response.status_code})"
            )
        elif response.status_code != 200:
            last_error = BeatportFetchError(f"HTTP {response.status_code}")
        else:
            return response.text
    raise last_error


def _fetch_queries_http(url: str) -> list[dict[str, Any]]:
    """Fetch a page over HTTP and return its dehydrated queries.

    Raises:
        BeatportFetchError: If HTTP is disabled for this run, or the fetch or parse fails.

    """
    if _http_state["disabled"]:
        raise BeatportFetchError("HTTP fetch disabled after repeated failures")
    try:
        queries = extract_next_data_queries(_fetch_html_http(url))
    except BeatportFetchError:
        _http_state["failures"] += 1
        if _http_state["failures"] >= HTTP_MAX_CONSECUTIVE_FAILURES:
            _http_state["disabled"] = True
            logger.warning(
                f"HTTP fetch failed {_http_state['failures']} times in a row, "
                "using the browser for the rest of the run"
            )
        raise
    _http_state["failures"] = 0
    return queries


def _log_fetch_method(method: str) -> None:
    """Log at INFO the first time a fetch method succeeds in this run."""
    if method not in _http_state["methods_logged"]:
        _http_state["methods_logged"].add(method)
        logger.info(f"Beatport pages fetched via {method}")


def _get_queries_selenium(url: str) -> list[dict[str, Any]]:
    """Fetch the dehydrated queries of a page with undetected-chromedriver."""
    max_load_retries = 3
    last_error: Exception | None = None

    for attempt in range(max_load_retries):
        try:
            logger.debug(f"Browser attempt {attempt + 1}/{max_load_retries} for {url}")
            driver = BeatportBrowser.get_driver()
            driver.get(url)
            page_source = _wait_for_dehydrated_state(driver, url)
            BeatportBrowser.accept_cookies_once(driver)
            return extract_next_data_queries(page_source)

        except Exception as e:
            last_error = e
            logger.warning(
                f"Attempt {attempt + 1}/{max_load_retries} failed for {url}: "
                f"{_short_error(e)}"
            )
            # If window is lost, force a driver reset for the next attempt
            if "no such window" in str(e).lower() or "session" in str(e).lower():
                logger.info("Resetting driver due to lost window...")
                BeatportBrowser.quit()
            sleep(5)

    raise last_error or ValueError(
        f"Failed to scrape {url} after {max_load_retries} attempts"
    )


@lru_cache(maxsize=16)
def get_beatport_page_script_queries(url: str) -> list[dict[str, Any]]:
    """Return the dehydrated script queries of a Beatport page.

    Tries a plain HTTP fetch first and falls back to a browser, started lazily, when
    Cloudflare blocks it or the page cannot be parsed.

    Args:
        url: URL to query.

    Returns:
        List of the page's dehydrated queries.

    """
    if not _http_state["disabled"]:
        try:
            queries = _fetch_queries_http(url)
        except BeatportFetchError as e:
            logger.warning(f"HTTP fetch failed for {url} ({e}), falling back to browser")
        else:
            _log_fetch_method("HTTP (curl_cffi)")
            return queries

    queries = _get_queries_selenium(url)
    _log_fetch_method("browser (undetected-chromedriver)")
    return queries


def _wait_for_charts(driver: WebDriver, max_wait: int) -> None:
    """Wait for chart links, which the page loads client-side after the HTML."""
    for _ in range(max_wait):
        try:
            if not driver.window_handles:
                raise ValueError("Browser window closed unexpectedly")

            if driver.find_elements(By.CSS_SELECTOR, 'a[href*="/chart/"]'):
                break
        except (NoSuchWindowException, WebDriverException) as e:
            err_msg = str(e).split("\n")[0] if str(e) else type(e).__name__
            logger.warning(f"Browser window lost during charts wait: {err_msg}")
            raise
        except Exception as e:
            logger.debug(f"Transient error in scrape_beatport_charts wait: {e}")
        sleep(1)


def _extract_links(driver: WebDriver) -> list[WebElement]:
    """Extract chart links from the page."""
    try:
        if not driver.window_handles:
            raise ValueError("Browser window closed unexpectedly before finding elements")
        return driver.find_elements(By.CSS_SELECTOR, 'a[href*="/chart/"]')
    except (NoSuchWindowException, WebDriverException) as e:
        err_msg = str(e).split("\n")[0] if str(e) else type(e).__name__
        logger.warning(f"Browser window lost before element find: {err_msg}")
        raise
    except Exception as e:
        err_msg = str(e).split("\n")[0] if str(e) else type(e).__name__
        logger.error(f"Failed to find elements: {err_msg}")
        return []


def _chart_url_matches(chart_url: str, chart_bp_url_code: str) -> bool:
    """Check a chart URL against a slug code, so "week-5" does not match "week-50"."""
    if not chart_bp_url_code:
        return True
    return f"/{chart_bp_url_code.strip('/')}/" in f"{chart_url.rstrip('/')}/"


def extract_chart_urls(
    queries: list[dict[str, Any]], chart_bp_url_code: str = ""
) -> list[str]:
    """Build chart URLs from the chart lists found in dehydrated queries.

    Args:
        queries: Dehydrated queries of a Beatport page.
        chart_bp_url_code: If provided, keep only charts whose slug path matches it.

    Returns:
        Unique chart URLs, newest (highest id) first.

    """
    charts: dict[int, str] = {}
    for query in queries:
        query_key = query.get("queryKey") if isinstance(query, dict) else None
        if not (query_key and str(query_key[0]).startswith("charts")):
            continue
        data = (query.get("state") or {}).get("data")
        results = data.get("results") if isinstance(data, dict) else None
        for chart in results or []:
            if not (isinstance(chart, dict) and chart.get("slug") and chart.get("id")):
                continue
            url = f"{BEATPORT_URL}/chart/{chart['slug']}/{chart['id']}"
            if _chart_url_matches(url, chart_bp_url_code):
                charts[int(chart["id"])] = url
    return [charts[chart_id] for chart_id in sorted(charts, reverse=True)]


def _weekend_picks_windows(year: int, week: int) -> list[tuple[date, date]]:
    """Return publish-date windows to search, narrowest first, for an ISO week."""
    monday = date.fromisocalendar(year, week, 1)
    return [
        (monday - timedelta(days=1), monday + timedelta(days=1)),
        (monday - timedelta(days=7), monday + timedelta(days=7)),
    ]


def _search_weekend_picks_http(chart_bp_url_code: str) -> list[str]:
    """Find a weekend-picks chart in the all-charts listing filtered by publish date.

    The artist charts page loads its list client-side, so the HTML has no charts.
    """
    match = WEEKEND_PICKS_RE.match(chart_bp_url_code)
    if not match:
        return []
    try:
        windows = _weekend_picks_windows(int(match.group(1)), int(match.group(2)))
    except ValueError:
        return []

    for start, end in windows:
        for page in range(1, CHARTS_MAX_PAGES + 1):
            url = (
                f"{BEATPORT_URL}/charts/all?page={page}&per_page={CHARTS_PER_PAGE}"
                f"&publish_date={start.isoformat()}:{end.isoformat()}"
            )
            queries = _fetch_queries_http(url)
            charts = extract_chart_urls(queries, chart_bp_url_code)
            if charts:
                return charts
            if not extract_chart_urls(queries):
                break  # past the last page
    return []


def _find_charts_http(url: str, chart_bp_url_code: str) -> list[str]:
    """Find chart URLs over HTTP: from the page itself, then the charts listing."""
    charts = extract_chart_urls(_fetch_queries_http(url), chart_bp_url_code)
    if charts or not chart_bp_url_code:
        return charts
    return _search_weekend_picks_http(chart_bp_url_code)


def _scrape_charts_selenium(url: str, max_wait: int, chart_bp_url_code: str) -> list[str]:
    """Scrape chart links from the rendered page DOM with undetected-chromedriver."""
    max_load_retries = 3
    last_error: Exception | None = None

    for attempt in range(max_load_retries):
        charts: list[str] = []
        try:
            driver = BeatportBrowser.get_driver()
            logger.info(f"Loading URL in browser: {url}")
            driver.get(url)
            BeatportBrowser.accept_cookies_once(driver)
            _wait_for_charts(driver, max_wait)

            for link in _extract_links(driver):
                try:
                    href = link.get_attribute("href")
                    if not href:
                        continue
                    full_url = (
                        href if href.startswith("http") else f"{BEATPORT_URL}{href}"
                    )
                    if _chart_url_matches(full_url, chart_bp_url_code):
                        charts.append(full_url)
                except Exception as e:
                    logger.debug(f"Error extracting link attribute: {e}")

            return list(set(charts))

        except Exception as e:
            last_error = e
            logger.warning(
                f"Attempt {attempt + 1}/{max_load_retries} failed for {url}: "
                f"{_short_error(e)}"
            )
            # If window is lost, force a driver reset for the next attempt
            if "no such window" in str(e).lower() or "session" in str(e).lower():
                logger.info("Resetting driver due to lost window...")
                BeatportBrowser.quit()
            sleep(5)

    logger.error(f"Failed to scrape charts from {url}: {last_error}")
    return []


def scrape_beatport_charts(
    url: str, max_wait: int = 20, chart_bp_url_code: str = ""
) -> list[str]:
    """Find chart links for a Beatport artist charts page.

    Uses the dehydrated JSON over HTTP first and falls back to scraping the rendered
    page in a browser.

    Args:
        url: The Beatport artist page URL to scrape for charts.
        max_wait: Maximum seconds to wait for chart links in the browser.
        chart_bp_url_code: If provided, only charts with this slug are returned.

    Returns:
        A list of chart URLs, newest first when found over HTTP.

    """
    try:
        charts = _find_charts_http(url, chart_bp_url_code)
    except BeatportFetchError as e:
        logger.warning(
            f"HTTP chart lookup failed for {url} ({e}), falling back to browser"
        )
    else:
        _log_fetch_method("HTTP (curl_cffi)")
        if not charts:
            # HTTP worked: the chart is not published yet, a browser won't find it
            logger.warning(f"No chart matching '{chart_bp_url_code}' published yet")
        return charts
    return _scrape_charts_selenium(url, max_wait, chart_bp_url_code)


def _find_tracks_results(
    queries: list[dict[str, Any]], fallback_index: int
) -> list[dict[str, Any]]:
    """Return the track results of the tracks query, by key, else by index."""
    for query in queries:
        if not isinstance(query, dict):
            continue
        query_key = query.get("queryKey")
        data = (query.get("state") or {}).get("data")
        if (
            isinstance(query_key, list)
            and query_key
            and "tracks" in str(query_key[0])
            and isinstance(data, dict)
            and isinstance(data.get("results"), list)
        ):
            return data["results"]
    return queries[fallback_index]["state"]["data"]["results"]


def get_top_100_playables(genre: str) -> list[dict[str, Any]]:
    """Get top 100 tracks for a given genre.

    Args:
        genre: Genre name

    Returns:
        raw_tracks_dicts: Beatport list of tracks as dict

    """
    url = "https://www.beatport.com/{}/{}/top-100".format(
        "genre" if genres[genre] else "", genres[genre]
    )

    results_data = get_beatport_page_script_queries(url)
    raw_tracks_dicts = _find_tracks_results(results_data, fallback_index=0)
    assert len(raw_tracks_dicts) > 0, f"No tracks found on the genre page: {url}"

    return raw_tracks_dicts


def _format_duration_ms(duration_ms: int) -> str:
    """Format duration in milliseconds into M:SS string."""
    total_seconds = max(duration_ms, 0) // 1000
    minutes, seconds = divmod(total_seconds, 60)
    return f"{minutes}:{seconds:02d}"


def parse_tracks(raw_tracks_dicts: list[dict[str, Any]]) -> list[BeatportTrack]:
    """Parse tracks from Beatport JSON response.

    Args:
        raw_tracks_dicts: Beatport list of tracks as dict.

    Returns:
        List of tracks.

    """
    tracks = []
    for track in raw_tracks_dicts:
        try:
            track_id = track.get("id")
            duration_ms = int(track.get("length_ms") or 0)
            duration = str(track.get("length") or _format_duration_ms(duration_ms))
            published_date = (
                track.get("publish_date") or track.get("new_release_date") or ""
            )
            release_obj = track.get("release") or {}
            label_obj = release_obj.get("label") or {}
            genre_obj = track.get("genre") or {}
            key_obj = track.get("key") or {}

            tracks.append(
                BeatportTrack.model_validate(
                    {
                        "name": track["name"].strip(),
                        "mix": (track.get("mix_name") or "").strip(),
                        "artists": [
                            artist["name"] for artist in (track.get("artists") or [])
                        ],
                        "remixers": [
                            remixer["name"] for remixer in (track.get("remixers") or [])
                        ],
                        "release": release_obj.get("name", ""),
                        "label": label_obj.get("name", ""),
                        "published_date": published_date,
                        "released_date": track.get("new_release_date") or "",
                        "duration": duration,
                        "duration_ms": duration_ms,
                        "genres": genre_obj.get("name", ""),
                        "bpm": track.get("bpm"),
                        "key": key_obj.get("name", ""),
                        "bp_id": int(track_id) if track_id is not None else None,
                        "isrc": (track.get("isrc") or "").strip().upper(),
                    }
                )
            )
        except Exception as e:
            if isinstance(track, dict):
                ref = f"id={track.get('id')} name={track.get('name')!r}"
            else:
                ref = type(track).__name__
            logger.warning(f"Failed to parse track {ref}: {_short_error(e)}")
    return tracks


def get_top_100_tracks(genre: str) -> list[BeatportTrack]:
    """Get top 100 tracks from Beatport for a given genre.

    Args:
        genre: Beatport genre.

    Returns:
        List of tracks.

    """
    # logger.info("[+] Fetching Top 100 {} Tracks".format(genre))
    raw_tracks_dicts = get_top_100_playables(genre)
    return parse_tracks(raw_tracks_dicts)


def _validate_chart_year(
    chart_url: str, match_year_name_str: str, chart_bp_url_code: str
) -> str | None:
    """Validate if the chart's release year matches the requested year."""
    try:
        results_data = get_beatport_page_script_queries(chart_url)
        chart_data = next(
            (
                q["state"]["data"]
                for q in results_data
                if isinstance((q.get("state") or {}).get("data"), dict)
                and "change_date" in q["state"]["data"]
            ),
            results_data[0]["state"]["data"],
        )
        change_date_chart = chart_data["change_date"]

        # TODO: better match release year
        is_year = bool(re.search(r"2[0-9]{3}-[0-9]{2}-[0-9]{2}", change_date_chart))
        if not is_year:
            logger.warning(
                f"ERROR - Release date: {change_date_chart},"
                " does not seem to be a date, aborting"
            )
            return None

        release_year_match = re.match(r"2[0-9]{3}", change_date_chart)
        if release_year_match:
            release_year = release_year_match.group(0)
            if (
                f"({release_year})" == match_year_name_str
                and chart_bp_url_code in chart_url
            ):
                logger.info(f"Years match ({release_year}), returning chart {chart_url}")
                return chart_url

            logger.warning(
                f"ERROR - Release date: {change_date_chart}, "
                f"does not match requeried date: {match_year_name_str},"
                f" aborting chart: {chart_url}"
            )
        return None
    except Exception as e:
        logger.error(f"Error during year validation for {chart_url}: {e}")
        return None


def find_chart(chart: str, chart_bp_url_code: str) -> str | None:
    """Find Beatport chart URL from chart name or URL code.

    Finds Beatport chart URL from Beatport chart name or URL code.
    If chart 6 digits number is given, will return the URL directly.
    If chart contains a year,
      will only return the URL of the chart if the publication year matches.

    Args:
        chart: Beatport chart name or URL code.
        chart_bp_url_code: Beatport chart URL code (optional).

    Returns: Beatport chart URL.

    """
    # Check if have chart number is missing
    # And if format with year-week pattern
    if (re.match(r".*(\/[0-9]{6})", chart_bp_url_code) is None) and (
        # Regex to match patterns like weekend-picks-2025-week-7
        re.match(r"^weekend-picks-(\d{4})-week-(\d{1,2})$", chart_bp_url_code) is not None
    ):
        url = "https://www.beatport.com/artist/beatport/45/charts?page=1&per_page=150"
        chart_urls = scrape_beatport_charts(url, chart_bp_url_code=chart_bp_url_code)
    # Otherwise need to find the chart ID
    elif re.match(r".*(\/[0-9]{6})", chart_bp_url_code) is None:
        # If not, search for chart code
        url = (
            "https://www.beatport.com/search/charts"
            f"?q={chart_bp_url_code}&page=1&per_page=150"
        )
        results_data = get_beatport_page_script_queries(url)

        charts = results_data[0]["state"]["data"]["data"]

        for i in range(len(charts)):
            charts[i]["url_tentative"] = (
                "https://www.beatport.com/chart/"
                + re.sub(
                    "[^a-zA-Z0-9 \n\\.]", "", charts[i]["chart_name"].lower()
                ).replace(" ", "-")
                + "/"
                + str(charts[i]["chart_id"])
            )
            charts[i]["url_tentative"] = charts[i]["url_tentative"].replace("--", "-")

        charts.sort(
            key=lambda x: x["chart_id"], reverse=True
        )  # That way larger ID is on top = newest chart
        chart_urls = [chart["url_tentative"] for chart in charts]
        # TODO reverse above not necessary charts have release date now
    elif re.match(r".*(\/[0-9]{6})", chart_bp_url_code) is not None:
        # Direct chart ID
        chart_urls = ["https://www.beatport.com/chart/" + chart_bp_url_code]
    else:
        raise ValueError("Chart code format not recognized")

    if len(chart_urls) >= 1:
        # TODO export as function ?
        # Checking if '(2XXX)' year is present
        # in chart name and matching chart release year
        match_year_name = re.match(r".*(\(2[0-9]{3}\))", chart)
        if match_year_name:
            match_year_name_str = match_year_name.group(1)
            logger.info(
                f"Found year {match_year_name_str} in chart name,"
                " checking if release is matching"
            )
            return _validate_chart_year(
                chart_urls[0], match_year_name_str, chart_bp_url_code
            )

        logger.info(f"No year found in chart name, returning {chart_urls[0]}")
        return chart_urls[0]

    return None


def get_chart(url: str) -> list[BeatportTrack]:
    """Get chart tracks from a given URL.

    Args:
        url: Chart full url, including beatport.com, chart name and chart ID.

    Returns:
        tracks_dicts: List of dicts of tracks.

    """
    results_data = get_beatport_page_script_queries(url)
    raw_tracks_dicts = _find_tracks_results(results_data, fallback_index=1)
    assert len(raw_tracks_dicts) > 0, f"No tracks found on the genre page: {url}"

    tracks_dicts = parse_tracks(raw_tracks_dicts)

    # Clean up large JSON data
    del results_data, raw_tracks_dicts
    gc.collect()

    return tracks_dicts


def parse_chart_url_datetime(date_str: str) -> str:
    """Format date string; if Sunday, return previous week.

    Args:
        date_str: string to format.

    Returns:
        datetime object.

    """
    if datetime.today().weekday() > 5:
        return (datetime.today() - timedelta(days=6)).strftime(date_str)
    return datetime.today().strftime(date_str)


def _extract_label_tracks_data(results_data: list[Any]) -> dict[str, Any]:
    """Extract the tracks query state data from Beatport dehydrated queries."""
    for query in results_data:
        if not isinstance(query, dict):
            continue
        query_key = query.get("queryKey")
        state_data = query.get("state", {}).get("data")
        if (
            isinstance(query_key, list)
            and query_key
            and query_key[0] == "tracks"
            and isinstance(state_data, dict)
        ):
            return state_data

    if len(results_data) > 1 and isinstance(results_data[1], dict):
        fallback_data = results_data[1].get("state", {}).get("data")
        if isinstance(fallback_data, dict):
            return fallback_data

    raise ValueError("Could not find tracks query data in label page response")


def _get_label_max_pages(tracks_data: dict[str, Any], per_page: int = 50) -> int:
    """Determine total number of pages from label tracks query data."""
    page_str = tracks_data.get("page")
    if isinstance(page_str, str) and "/" in page_str:
        max_page_str = page_str.split("/")[1]
        if max_page_str.isdigit():
            return int(max_page_str)

    count = tracks_data.get("count")
    if isinstance(count, int):
        if count <= 0:
            return 0
        results = tracks_data.get("results")
        results_len = len(results) if isinstance(results, list) else 0
        effective_per_page = results_len if 0 < results_len < count else per_page
        return math.ceil(count / effective_per_page)

    raise KeyError("Neither 'page' nor 'count' found in label tracks data")


def _get_label_last_update(label: str, max_page_number: int) -> datetime:
    """Last time tracks were added to the label playlist (naive UTC), from history."""
    from src.config import playlist_prefix

    playlist_id = get_playlist_id(f"{playlist_prefix}{label}")
    last_update = HistoryStore.get().last_added(playlist_id) if playlist_id else None
    if last_update is None:
        logger.info(f"Label {label} has {max_page_number} pages, no playlist history")
        return datetime.min
    logger.info(
        f"Label {label} has {max_page_number} pages. "
        f"Last playlist update found {last_update}(UTC)"
    )
    return last_update


def get_label_tracks(
    label: str,
    label_bp_url_code: str,
    overwrite: bool = overwrite_label,
    silent: bool = silent_search,
) -> list[BeatportTrack]:
    """Get all tracks from a given label.

    Args:
        label: label name.
        label_bp_url_code: label url code.
        overwrite: If True, reload all tracks; otherwise, stop once the date
                     of the last playlist refresh, minus the lookback, is reached.
        silent: If True, suppress logging messages.

    Returns:
        List of dict of tracks from oldest (first) to newest (last).

    """
    per_page = 50
    first_page_url = (
        f"https://www.beatport.com/label/{label_bp_url_code}/tracks"
        f"?page=1&per_page={per_page}"
    )
    results_data = get_beatport_page_script_queries(first_page_url)
    tracks_data = _extract_label_tracks_data(results_data)
    max_page_number = _get_label_max_pages(tracks_data, per_page=per_page)
    assert max_page_number > 0, "No pages found in label page"

    label_tracks: list[BeatportTrack] = []
    last_update = _get_label_last_update(label, max_page_number)
    if last_update != datetime.min:
        last_update -= timedelta(days=LABEL_LOOKBACK_DAYS)

    # Parse label pages
    for i in range(1, max_page_number + 1):
        if not silent:
            logger.info(f"\t[+] Getting label {label_bp_url_code}, page {i}")
        url = (
            f"https://www.beatport.com/label/{label_bp_url_code}/tracks"
            f"?page={i}&per_page={per_page}"
        )
        results_data = get_beatport_page_script_queries(url)
        page_data = _extract_label_tracks_data(results_data)
        raw_tracks_dicts = page_data.get("results") or []
        if i == 1:
            assert len(raw_tracks_dicts) > 0, f"No tracks found on the label page: {url}"
        elif not raw_tracks_dicts:
            break

        raw_tracks = parse_tracks(raw_tracks_dicts)
        label_tracks.extend(raw_tracks)

        # Check if release date reached last update
        reached_last_update = sum(
            [
                bool(track.published_date)
                and to_datetime(track.published_date, utc=True).tz_localize(None)
                < last_update
                for track in raw_tracks
            ]
        )

        # Clean up per page
        del results_data, page_data, raw_tracks_dicts, raw_tracks
        gc.collect()

        if reached_last_update > 0 and not overwrite:
            logger.info("\t[+] Reached last updated date, stopping")
            break

    label_tracks.reverse()
    gc.collect()

    return label_tracks
