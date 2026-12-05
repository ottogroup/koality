# Copyright (c) 2026 koality maintainers
"""DriftCheck: the PSI or KS statistic of the checked day's values against the days before."""

import math
from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

# Shop A: each reference day (2024-01-07 to 2024-01-09) has a, a, b, b with x 1 to 4; the checked day (2024-01-10)
# has a, b, b, b with x 3 to 6 and a NULL. Shop B's rows and a row before the reference days don't count.
EVENTS = """
CREATE TABLE {p}events (d DATE, shop VARCHAR, cat VARCHAR, x DOUBLE);
INSERT INTO {p}events
    SELECT DATE '2024-01-07' + CAST(day AS INTEGER), 'A', v.cat, v.x
    FROM range(3) t(day), (VALUES ('a', 1.0), ('a', 2.0), ('b', 3.0), ('b', 4.0)) v(cat, x);
INSERT INTO {p}events VALUES
    (DATE '2024-01-10', 'A', 'a', 3.0), (DATE '2024-01-10', 'A', 'b', 4.0), (DATE '2024-01-10', 'A', 'b', 5.0),
    (DATE '2024-01-10', 'A', 'b', 6.0), (DATE '2024-01-10', 'A', NULL, NULL),
    (DATE '2024-01-10', 'B', 'c', 100.0), (DATE '2024-01-10', 'B', 'c', 100.0),
    (DATE '2024-01-01', 'A', 'z', 1000.0);
"""


def _psi(pairs: list[tuple[float, float]]) -> float:
    """Return the PSI of (actual, expected) shares, with a share of 0 counted as 0.0001."""
    return round(sum((a - e) * math.log(a / e) for a, e in ((max(a, 1e-4), max(e, 1e-4)) for a, e in pairs)), 4)


def _config(accessor: str, *checks: dict[str, Any], day: str = "2024-01-10") -> Config:
    return Config.model_validate(
        {
            "name": "drift",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "events",
                "filters": {
                    "day": {"column": "d", "value": day, "type": "date"},
                    "shop": {"column": "shop", "value": "A", "type": "identifier"},
                },
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _drift(**options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {"check_type": "DriftCheck", "check_column": "cat", "reference_days": 3, "method": "psi", **options}


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the rows)."""
    return request.param


def _run(accessor: str, *checks: dict[str, Any], day: str = "2024-01-10", more_rows: str = "") -> list[dict]:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute((EVENTS + more_rows).format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(_config(accessor, *checks, day=day), duckdb_client=conn, send_alerts=False).run()


@pytest.mark.parametrize(
    ("check", "name", "value"),
    [
        # a: 1/4 against 1/2, b: 3/4 against 1/2
        ({}, "cat_psi", _psi([(0.25, 0.5), (0.75, 0.5)])),
        # The median of the reference days' 1 to 4 is 2.5: the checked day's 3 to 6 are all in the upper bin
        ({"check_column": "x", "bins": 2}, "x_psi_2_bins", _psi([(0, 0.5), (1, 0.5)])),
        # Up to 2, the reference days have 1/2 of their values and the checked day none
        ({"check_column": "x", "method": "ks"}, "x_ks", 0.5),
    ],
)
def test_value_against_the_reference_days(accessor: str, check: dict[str, Any], name: str, value: float) -> None:
    """The checked day's values of shop A (without NULLs) against those of the 3 days before."""
    (result,) = _run(accessor, _drift(upper_threshold=0.1, **check))

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == (name, value, "FAIL")


@pytest.mark.parametrize("check", [{}, {"check_column": "x", "bins": 4}, {"check_column": "x", "method": "ks"}])
def test_the_same_distribution_doesnt_drift(check: dict[str, Any]) -> None:
    """A reference day against the days before it, with the same values: 0."""
    (result,) = _run("", _drift(reference_days=1, upper_threshold=0, **check), day="2024-01-09")

    assert (result["VALUE"], result["RESULT"]) == (0, "SUCCESS")


def test_a_new_value_counts_with_a_small_share(accessor: str) -> None:
    """A value the reference days don't have counts with a share of 0.0001 there, so the PSI is large but finite."""
    new_value = "INSERT INTO {p}events VALUES (DATE '2024-01-10', 'A', 'new', 7.0);"

    (result,) = _run(accessor, _drift(reference_days=1, upper_threshold=0.2), more_rows=new_value)

    assert result["VALUE"] == _psi([(0.2, 0.5), (0.6, 0.5), (0.2, 0)])


def test_diagnostics_list_the_values_whose_share_changed_most() -> None:
    """A failed categorical PSI lists the values with their share and reference share, the largest change first."""
    (result,) = _run("", _drift(upper_threshold=0.1))

    assert result["DIAGNOSTICS"]["rows"] == [
        {"value": "a", "share": 0.25, "reference_share": 0.5},
        {"value": "b", "share": 0.75, "reference_share": 0.5},
    ]


def test_without_reference_values_the_value_is_null() -> None:
    """Without values on the reference days (e.g. a new table), the value is NULL and the check fails."""
    (result,) = _run("", _drift(reference_days=1), day="2024-01-07")

    assert (result["VALUE"], result["RESULT"]) == (None, "FAIL")


def test_a_day_without_values_is_missing_data(accessor: str) -> None:
    """Without values of the column on the checked day, the check fails as missing data."""
    (result,) = _run(accessor, _drift(), day="2024-01-11")

    assert (result["METRIC_NAME"], result["TABLE"]) == ("data_exists", "events")


def test_fetches_the_reference_days_too() -> None:
    """With an accessor, the rows of the checked day and the reference days are fetched."""
    (fetch,) = explain(_config("src", _drift()))["fetch_queries"]

    assert "BETWEEN DATE '2024-01-07' AND DATE '2024-01-10'" in fetch["query"]


def test_diagnostics_show_a_vanished_values_share_as_0() -> None:
    """A value without rows on the checked day has a share of 0 there, not the 0.0001 its PSI term counts it as."""
    (result,) = _run("", _drift(check_column="x", upper_threshold=0.1))

    assert {"value": 1.0, "share": 0.0, "reference_share": 0.25} in result["DIAGNOSTICS"]["rows"]


def test_a_struct_fields_date_column_when_fetched() -> None:
    """With a database_accessor, a struct field date column is read flattened, as the executor fetches it."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.events (meta STRUCT(d DATE), cat VARCHAR);"
        "INSERT INTO src.events VALUES ({'d': '2024-01-09'}, 'a'), ({'d': '2024-01-10'}, 'a');",
    )
    config = Config.model_validate(
        {
            "name": "drift",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {
                "table": "events",
                "filters": {"day": {"column": "meta.d", "value": "2024-01-10", "type": "date"}},
            },
            "check_bundles": [{"name": "b", "checks": [_drift(reference_days=1)]}],
        },
    )

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert (result["METRIC_NAME"], result["VALUE"]) == ("cat_psi", 0)
