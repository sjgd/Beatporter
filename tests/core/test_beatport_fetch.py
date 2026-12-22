"""Offline tests for the Beatport HTTP fetch layer, its browser fallback and parsing."""

import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from src import beatport
from src.beatport import (
    BeatportFetchError,
    _chart_url_matches,
    _find_tracks_results,
    extract_chart_urls,
    extract_next_data_queries,
    get_beatport_page_script_queries,
    parse_tracks,
    scrape_beatport_charts,
)

FIXTURES = Path(__file__).parent / "fixtures" / "beatport"
CHALLENGE_HTML = "<html><head><title>Just a moment...</title></head><body></body></html>"


def _html(name: str) -> str:
    """Read a saved Beatport page."""
    return (FIXTURES / f"{name}.html").read_text()


def _response(
    status: int = 200, text: str = "", headers: dict[str, Any] | None = None
) -> MagicMock:
    """Build a fake HTTP response."""
    response = MagicMock()
    response.status_code = status
    response.text = text
    response.headers = headers or {}
    return response


def _session(*responses: MagicMock | Exception) -> MagicMock:
    """Build a fake session returning the responses in order."""
    session = MagicMock()
    session.get.side_effect = list(responses)
    return session


def _charts_query(charts: list[tuple[int, str]]) -> list[dict[str, Any]]:
    """Build the charts listing query embedded in a page."""
    return [
        {
            "queryKey": ["charts-page=1&per_page=100"],
            "state": {
                "data": {
                    "count": len(charts),
                    "results": [{"id": i, "slug": slug} for i, slug in charts],
                }
            },
        }
    ]


@pytest.fixture(autouse=True)
def _reset_fetch_state(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Give each test a fresh HTTP state and cache, and skip real sleeps."""
    monkeypatch.setattr(
        beatport,
        "_http_state",
        {
            "session": None,
            "last_request": 0.0,
            "failures": 0,
            "disabled": False,
            "methods_logged": set(),
        },
    )
    monkeypatch.setattr(beatport, "sleep", lambda _s: None)
    get_beatport_page_script_queries.cache_clear()
    yield
    get_beatport_page_script_queries.cache_clear()


# __NEXT_DATA__ extraction


@pytest.mark.parametrize(
    ("name", "first_key"),
    [
        ("top100", "genre-11-top-100-tracks-per_page=100&hype=false"),
        ("label", "label-4001"),
        ("chart", "track-900001"),
        ("artist_charts", "artist-45"),
    ],
)
def test_extract_next_data_queries(name: str, first_key: str) -> None:
    """Each saved page type yields its dehydrated queries."""
    queries = extract_next_data_queries(_html(name))
    assert queries[0]["queryKey"][0] == first_key


def test_extract_next_data_queries_without_id() -> None:
    """A JSON script without the __NEXT_DATA__ id is still found via BeautifulSoup."""
    html = (
        '<script type="application/json">'
        '{"props": {"pageProps": {"dehydratedState": '
        '{"queries": [{"queryKey": ["x"]}]}}}}'
        "</script>"
    )
    assert extract_next_data_queries(html) == [{"queryKey": ["x"]}]


@pytest.mark.parametrize(
    "html",
    [
        CHALLENGE_HTML,
        '<script id="__NEXT_DATA__" type="application/json">{not json</script>',
        '<script id="__NEXT_DATA__" type="application/json">{"props": {}}</script>',
    ],
)
def test_extract_next_data_queries_errors(html: str) -> None:
    """Challenge pages and malformed scripts raise BeatportFetchError."""
    with pytest.raises(BeatportFetchError):
        extract_next_data_queries(html)


# Track parsing and query lookup


def test_parse_tracks_fills_bp_id_and_isrc() -> None:
    """Page tracks get bp_id and an upper-case ISRC."""
    for name, index in (("top100", 0), ("label", 1), ("chart", 1)):
        raw = _find_tracks_results(extract_next_data_queries(_html(name)), index)
        tracks = parse_tracks(raw)
        assert len(tracks) == len(raw) > 0
        for track, raw_track in zip(tracks, raw, strict=True):
            assert track.bp_id == raw_track["id"]
            assert track.isrc == raw_track["isrc"].strip().upper()
            assert track.isrc


def test_parse_tracks_strips_and_normalises() -> None:
    """Name and mix are stripped; ISRC is stripped and upper-cased; missing is empty."""
    raw = [
        {
            "id": "123",
            "name": "  Made Up Track ",
            "mix_name": "Extended Mix ",
            "isrc": " xxaaa2600001 ",
            "artists": [{"name": "Made Up Artist"}],
            "release": {"name": "EP", "label": {"name": "Made Up Label"}},
            "length_ms": 1000,
        },
        {"name": "No Id", "mix_name": None, "release": {}, "length_ms": 0},
    ]
    first, second = parse_tracks(raw)
    assert (first.name, first.mix, first.isrc, first.bp_id) == (
        "Made Up Track",
        "Extended Mix",
        "XXAAA2600001",
        123,
    )
    assert (second.bp_id, second.isrc, second.mix) == (None, "", "")


def test_parse_tracks_failure_logs_reference_only(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failing track logs id and name, not the whole raw dict."""
    raw = [{"id": 7, "name": "Broken", "length_ms": "oops", "secret_blob": "x" * 50}]
    with caplog.at_level(logging.WARNING, logger="beatport"):
        assert parse_tracks(raw) == []
    assert "id=7 name='Broken'" in caplog.text
    assert "secret_blob" not in caplog.text


def test_find_tracks_results_by_key_not_index() -> None:
    """The tracks query is found by key even when the page order changes."""
    queries = extract_next_data_queries(_html("chart"))
    expected = queries[1]["state"]["data"]["results"]
    assert _find_tracks_results(queries, fallback_index=1) is expected
    assert _find_tracks_results(list(reversed(queries)), fallback_index=1) is expected

    top100 = extract_next_data_queries(_html("top100"))
    assert (
        _find_tracks_results(list(reversed(top100)), fallback_index=0)
        == (top100[0]["state"]["data"]["results"])
    )


def test_find_tracks_results_falls_back_to_index() -> None:
    """Unknown query keys fall back to the given index."""
    queries = [{"queryKey": ["x"], "state": {"data": {"results": [{"id": 1}]}}}]
    assert _find_tracks_results(queries, fallback_index=0) == [{"id": 1}]


# Chart list extraction


def test_extract_chart_urls_from_listing() -> None:
    """Chart URLs are built from slug and id, newest first, filtered by slug."""
    queries = extract_next_data_queries(_html("charts_all"))
    urls = extract_chart_urls(queries)
    assert len(urls) >= 4
    assert all(u.startswith("https://www.beatport.com/chart/") for u in urls)
    ids = [int(u.rsplit("/", 1)[1]) for u in urls]
    assert ids == sorted(ids, reverse=True)
    assert extract_chart_urls(queries, "weekend-picks-house-week-50") == [
        "https://www.beatport.com/chart/weekend-picks-house-week-50/900005"
    ]
    assert extract_chart_urls(extract_next_data_queries(_html("artist_charts"))) == []


def test_chart_url_matches_whole_slug() -> None:
    """Week 5 must not match week 50."""
    url = "https://www.beatport.com/chart/weekend-picks-2026-week-50/900001"
    assert _chart_url_matches(url, "weekend-picks-2026-week-50")
    assert not _chart_url_matches(url, "weekend-picks-2026-week-5")
    assert _chart_url_matches(url, "")


# Fetch method selection


def test_http_success_does_not_start_browser() -> None:
    """A 200 with __NEXT_DATA__ is parsed without touching Selenium."""
    session = _session(_response(200, _html("top100")))
    with (
        patch.object(beatport, "_get_http_session", return_value=session),
        patch.object(beatport.BeatportBrowser, "get_driver") as get_driver,
    ):
        queries = get_beatport_page_script_queries("https://www.beatport.com/a")
    assert queries[0]["queryKey"][0].startswith("genre-11-top-100")
    get_driver.assert_not_called()


@pytest.mark.parametrize(
    "responses",
    [
        [_response(403, CHALLENGE_HTML), _response(403, CHALLENGE_HTML)],
        [ConnectionError("reset"), TimeoutError("timed out")],
        [_response(200, CHALLENGE_HTML, {"cf-mitigated": "challenge"})] * 2,
        [_response(200, "<html>no data</html>")],
    ],
)
def test_http_failure_falls_back_to_browser(responses: list[Any]) -> None:
    """403, network errors, challenges and unparsable pages use the browser path."""
    session = _session(*responses)
    browser_queries = [{"queryKey": ["from-browser"]}]
    with (
        patch.object(beatport, "_get_http_session", return_value=session),
        patch.object(
            beatport, "_get_queries_selenium", return_value=browser_queries
        ) as selenium,
    ):
        assert get_beatport_page_script_queries("https://www.beatport.com/b") == (
            browser_queries
        )
    selenium.assert_called_once_with("https://www.beatport.com/b")


def test_http_retries_once_then_succeeds() -> None:
    """One retry recovers from a transient error."""
    session = _session(ConnectionError("reset"), _response(200, _html("chart")))
    with (
        patch.object(beatport, "_get_http_session", return_value=session),
        patch.object(beatport, "_get_queries_selenium") as selenium,
    ):
        get_beatport_page_script_queries("https://www.beatport.com/c")
    assert session.get.call_count == 2
    selenium.assert_not_called()


def test_http_disabled_after_repeated_failures() -> None:
    """After 3 failed pages in a row, HTTP is skipped for the rest of the run."""
    session = MagicMock()
    session.get.return_value = _response(403, CHALLENGE_HTML)
    with (
        patch.object(beatport, "_get_http_session", return_value=session),
        patch.object(beatport, "_get_queries_selenium", return_value=[]) as selenium,
    ):
        for i in range(5):
            get_beatport_page_script_queries(f"https://www.beatport.com/p{i}")
    assert session.get.call_count == 3 * (beatport.HTTP_RETRIES + 1)
    assert selenium.call_count == 5


def test_logs_fetch_method_once(caplog: pytest.LogCaptureFixture) -> None:
    """The INFO line naming the fetch method appears once per run."""
    session = MagicMock()
    session.get.return_value = _response(200, _html("label"))
    with (
        caplog.at_level(logging.INFO, logger="beatport"),
        patch.object(beatport, "_get_http_session", return_value=session),
    ):
        get_beatport_page_script_queries("https://www.beatport.com/l1")
        get_beatport_page_script_queries("https://www.beatport.com/l2")
    assert caplog.text.count("fetched via HTTP") == 1


# Weekend-picks chart lookup


def test_scrape_charts_finds_weekend_picks_over_http() -> None:
    """The artist page has no charts, so the dated listing is searched."""
    code = "weekend-picks-2026-week-50"
    listing_pages = {
        1: _charts_query([(911400, "other"), (911390, "weekend-picks-2026-week-5")]),
        2: _charts_query(
            [(900001, code), (911300, "weekend-picks-melodic-2026-week-50")]
        ),
    }
    calls: list[str] = []

    def fake_fetch(url: str) -> list[dict[str, Any]]:
        calls.append(url)
        if "/artist/" in url:
            return extract_next_data_queries(_html("artist_charts"))
        page = int(url.split("page=")[1].split("&")[0])
        return listing_pages.get(page, _charts_query([]))

    with (
        patch.object(beatport, "_fetch_queries_http", side_effect=fake_fetch),
        patch.object(beatport, "_scrape_charts_selenium") as selenium,
    ):
        urls = scrape_beatport_charts(
            "https://www.beatport.com/artist/beatport/45/charts", chart_bp_url_code=code
        )
    assert urls == [f"https://www.beatport.com/chart/{code}/900001"]
    assert "publish_date=2026-12-06:2026-12-08" in calls[1]
    selenium.assert_not_called()


def test_scrape_charts_falls_back_to_browser() -> None:
    """Only a failed HTTP lookup falls back to the browser DOM scraper."""
    url = "https://www.beatport.com/artist/beatport/45/charts"
    code = "weekend-picks-2026-week-50"
    with (
        patch.object(
            beatport, "_fetch_queries_http", side_effect=BeatportFetchError("HTTP 403")
        ),
        patch.object(beatport, "_scrape_charts_selenium", return_value=["x"]) as selenium,
    ):
        assert scrape_beatport_charts(url, chart_bp_url_code=code) == ["x"]
    selenium.assert_called_once()


def test_scrape_charts_unpublished_skips_browser() -> None:
    """HTTP worked but the chart is not out yet: no browser, no chart."""
    url = "https://www.beatport.com/artist/beatport/45/charts"
    with (
        patch.object(beatport, "_find_charts_http", return_value=[]),
        patch.object(beatport, "_scrape_charts_selenium") as selenium,
    ):
        assert scrape_beatport_charts(url, chart_bp_url_code="weekend-picks-x") == []
    selenium.assert_not_called()
