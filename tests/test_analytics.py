"""Stage 4 tests that don't need a running Trino (the live checks are `make trino-smoke`)."""

from __future__ import annotations

from nightswatch.analytics.trino_client import render, trino_settings


def test_trino_settings_point_at_the_local_lake_catalog():
    s = trino_settings()
    assert (s["host"], s["port"], s["catalog"]) == ("127.0.0.1", 8090, "lake")


def test_render_aligns_columns_and_shows_nulls_as_blank():
    out = render(["day", "events"], [("2026-12-07", 314063), ("2026-12-08", None)])
    lines = out.splitlines()
    assert lines[1] == "| day        | events |"
    assert lines[3] == "| 2026-12-07 | 314063 |"
    assert lines[4] == "| 2026-12-08 |        |"
    assert len({len(line) for line in lines}) == 1  # every line the same width


def test_render_truncates_long_results():
    out = render(["n"], [(i,) for i in range(5)], max_rows=2)
    assert out.splitlines()[-1] == "(3 more rows)"
