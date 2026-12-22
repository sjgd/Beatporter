"""Offline tests for the list of pages to scrape."""

import pytest

from src import beatporter
from src.beatport import parse_chart_url_datetime

NAME_TEMPLATE = "Weekend Picks %V (%Y)"
CODE_TEMPLATE = "weekend-picks-%Y-week-%-V"


@pytest.mark.parametrize("template_first", [True, False])
def test_template_skipped_when_week_has_its_own_line(
    monkeypatch: pytest.MonkeyPatch, template_first: bool
) -> None:
    """The line with the chart id wins over the template, whatever the order."""
    name = parse_chart_url_datetime(NAME_TEMPLATE)
    code = parse_chart_url_datetime(CODE_TEMPLATE) + "/912197"
    lines = [(NAME_TEMPLATE, CODE_TEMPLATE), (name, code)]
    charts = dict(lines if template_first else lines[::-1])
    monkeypatch.setattr(beatporter, "charts", charts)
    assert beatporter._build_jobs(["charts"]) == [
        {"type": "chart", "name": name, "code": code}
    ]


def test_template_used_when_week_has_no_line(monkeypatch: pytest.MonkeyPatch) -> None:
    """Another week's line does not switch the template off."""
    charts = {
        "Weekend Picks 01 (2020)": "weekend-picks-2020-week-1/111111",
        NAME_TEMPLATE: CODE_TEMPLATE,
    }
    monkeypatch.setattr(beatporter, "charts", charts)
    jobs = beatporter._build_jobs(["charts"])
    assert [j["code"] for j in jobs] == [
        "weekend-picks-2020-week-1/111111",
        parse_chart_url_datetime(CODE_TEMPLATE),
    ]
