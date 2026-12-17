# Copyright (c) 2026 koality maintainers
"""Unit tests for `koality.explain`: the resolved filters and thresholds of each check, without a database."""

import json

import duckdb
import pytest

from koality.exceptions import KoalityError
from koality.executor import CheckExecutor
from koality.explain import _cost, _cost_lines, _plan, explain, to_json, to_text
from koality.models import Config

pytestmark = pytest.mark.unit

DATE_FILTER = {"partition_date": {"column": "d", "value": "2024-01-10", "type": "date"}}


def _config(*checks: dict) -> Config:
    return Config.model_validate(
        {
            "name": "explain",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": DATE_FILTER},
            "check_bundles": [{"name": "b", "defaults": {"table": "orders"}, "checks": list(checks)}],
        },
    )


def test_rolling_checks_show_their_date_filter() -> None:
    """A rolling check moves its date filter out of `filters`, but the explanation still shows it."""
    explanation = explain(
        _config(
            {"check_type": "RelCountChangeCheck", "check_column": "x", "rolling_days": 3, "lower_threshold": -0.5},
            {"check_type": "RollingValuesInSetCheck", "check_column": "x", "value_set": ["a"], "lower_threshold": 1},
        ),
    )

    for check in explanation["checks"]:
        # Under its configured name, which -o overwrites use
        assert check["filters"]["partition_date"]["value"] == "2024-01-10"
    assert "partition_date: d = '2024-01-10' (type date)" in to_text(explanation)
    # The checks read a window of days, not only the date filter's day
    assert [check["date_window_days"] for check in explanation["checks"]] == [3, 14]
    assert "Date window: the date filter's day and the 3 days before it" in to_text(explanation)


def test_the_run_s_time_zone_is_shown_with_its_set_statement() -> None:
    """The queries' days of a TIMESTAMPTZ follow it (https://github.com/ottogroup/koality/issues/762)."""
    check = {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}
    config = _config(check)
    config.time_zone = "Asia/Tokyo"

    explanation = explain(config)

    assert json.loads(to_json(explanation))["time_zone"] == "Asia/Tokyo"
    assert "Time zone: Asia/Tokyo (a run's DuckDB session; to reproduce its queries, first: " in to_text(explanation)
    assert "SET TimeZone = 'Asia/Tokyo';)" in to_text(explanation)
    # Without, koality's connection's, which database_setup may change
    unset = explain(_config(check))
    assert (unset["time_zone"], unset["time_zone_configured"]) == ("UTC", False)
    assert "Time zone: UTC (a run's DuckDB session, unless database_setup sets another; " in to_text(unset)
    # Connected, as database_setup left it
    config = _config(check)
    config.database_setup = "SET TimeZone = 'Europe/Berlin'; CREATE TABLE orders AS SELECT 1 AS x"
    with CheckExecutor(config, writes_log=False) as executor:
        connected = explain(config, executor)
    assert "Time zone: Europe/Berlin (a run's DuckDB session, as database_setup left it; " in to_text(connected)


def test_a_boolean_filter_value_is_shown_as_in_sql() -> None:
    """A boolean filter value is shown TRUE, as the query writes it, not as Python's True."""
    explanation = explain(
        _config(
            {
                "check_type": "CountCheck",
                "check_column": "*",
                "filters": {"active": {"column": "active", "value": True}},
                "lower_threshold": 1,
            },
        ),
    )

    assert "active: active = TRUE" in to_text(explanation)


def test_an_identifier_filter_without_a_value_and_not_equal_is_shown_as_is_not_null() -> None:
    """As the query applies it (https://github.com/ottogroup/koality/issues/551)."""
    shop = {"column": "shop", "value": None, "operator": "!=", "type": "identifier"}
    explanation = explain(
        _config({"check_type": "CountCheck", "check_column": "*", "filters": {"shop": shop}, "lower_threshold": 1}),
    )

    assert "shop: shop IS NOT NULL (type identifier)" in to_text(explanation)


def test_unbounded_thresholds_are_null_and_iqr_thresholds_come_from_the_data() -> None:
    """An infinite threshold is None; an IqrOutlierCheck's thresholds aren't configured but computed."""
    explanation = explain(
        _config(
            {"check_type": "NullRatioCheck", "check_column": "x", "upper_threshold": 0.1},
            {
                "check_type": "IqrOutlierCheck",
                "check_column": "x",
                "interval_days": 7,
                "how": "both",
                "iqr_factor": 1.5,
                "min_history": 1,
            },
        ),
    )

    null_ratio, iqr = explanation["checks"]
    assert (null_ratio["lower_threshold"], null_ratio["upper_threshold"]) == (None, 0.1)
    assert "partition_date" in iqr["filters"]
    assert "date_filter" not in iqr["filters"]
    text = to_text(explanation)
    assert "Passes if the result is <= 0.1" in text
    assert "Thresholds: computed from the data's interquartile range" in text


def test_unknown_check_type_is_an_error() -> None:
    """A check type that doesn't exist is an error, not an empty explanation."""
    with pytest.raises(KoalityError, match="No check type 'NullRatio'"):
        explain(
            _config({"check_type": "NullRatioCheck", "check_column": "x", "upper_threshold": 0.1}),
            check_types=["NullRatio"],
        )


def test_an_executor_from_another_config_is_rejected() -> None:
    """explain() writes the SQL with the executor's backend, so the executor must belong to the explained config."""
    config = _config({"check_type": "NullRatioCheck", "check_column": "x", "upper_threshold": 0.1})
    other = config.model_copy()
    executor = CheckExecutor(config=other)
    try:
        with pytest.raises(ValueError, match="executor must be built from config"):
            explain(config, executor)
    finally:
        executor.duckdb_client.close()


def test_adaptive_thresholds_are_explained() -> None:
    """A check with adaptive_thresholds says where its thresholds come from when it runs."""
    config = Config.model_validate(
        {
            "name": "explain",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": DATE_FILTER, "result_table": "dqm_results"},
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"table": "orders"},
                    "checks": [
                        {
                            "check_type": "NullRatioCheck",
                            "check_column": "x",
                            "upper_threshold": 0.5,
                            "adaptive_thresholds": {"how": "upper", "method": "zscore", "factor": 2},
                        },
                        {
                            "check_type": "NullRatioCheck",
                            "check_column": "y",
                            "upper_threshold": 0.5,
                            "adaptive_thresholds": {"exclude_failed": True, "period": 7},
                        },
                    ],
                },
            ],
        },
    )

    explanation = explain(config)

    check, excluding = explanation["checks"]
    assert check["adaptive_thresholds"]["method"] == "zscore"
    assert excluding["adaptive_thresholds"]["exclude_failed"] is True
    assert (
        "results of the 196 days before, one every 7 days, in result_table (iqr, failed and warned days left out), "
        "within the above; with fewer than 7 results"
    ) in to_text(explanation)
    assert (
        "  Passes if the result is <= 0.5\n"
        "  Adaptive: the upper threshold from its results of the 28 days before in result_table (zscore, factor 2.0), "
        "within the above; with fewer than 7 results, the above"
    ) in to_text(explanation)


def test_cost_counts_queries_without_bytes_and_shows_a_tiny_cost() -> None:
    """A query planned without bytes or not at all is counted apart (https://github.com/ottogroup/koality/issues/405)."""
    explanation = {
        "aggregate_at_source": False,
        "checks": [{"plan": None, "plan_error": "missing column"}, {"query": "SELECT 1"}],
        "fetch_queries": [{"plan": "dry run", "bytes_processed": 100, "bytes_billed": 10 * 2**20}],
    }

    cost = _cost(explanation, 6.25)

    assert cost is not None
    assert (cost["queries"], cost["unestimated_queries"], cost["bytes_billed"]) == (1, 1, 10 * 2**20)
    line = _cost_lines(cost)[1]
    assert "1 query, 100 bytes processed, 10.0 MiB (10485760 bytes) billed, about < 0.0001 at 6.25 per TiB" in line
    assert line.endswith("(and 1 without an estimate, see their plans)")
    assert _cost({**explanation, "fetch_queries": []}, None) is None


def test_a_query_that_processes_no_bytes_isnt_billed_the_minimum() -> None:
    """E.g. one BigQuery answers from its cache (https://github.com/ottogroup/koality/issues/405)."""

    class _Backend:
        min_billed_bytes = 10 * 2**20

        def plan_estimate(self, _sql: str) -> tuple[str, int]:
            return "dry run (cached)", 0

    assert _plan(_Backend(), "SELECT 1") == {  # ty: ignore[invalid-argument-type]
        "plan": "dry run (cached)",
        "bytes_processed": 0,
        "bytes_billed": 0,
    }


def test_json_writes_non_finite_numbers_as_strings() -> None:
    """Strict JSON parsers reject Infinity and NaN (https://github.com/ottogroup/koality/issues/439)."""
    explanation = {"filters": [{"value": float("inf")}, {"value": [float("-inf"), float("nan"), 1.5]}]}

    assert json.loads(to_json(explanation, indent=0).replace("\n", "")) == {
        "filters": [{"value": "Infinity"}, {"value": ["-Infinity", "NaN", 1.5]}],
    }


@pytest.mark.parametrize(
    ("accessor", "aggregate_at_source", "check", "assumed"),
    [
        ("src", True, {"check_type": "DuplicateCheck"}, True),
        ("src", False, {"check_type": "DuplicateCheck"}, False),
        ("", True, {"check_type": "DuplicateCheck"}, False),
        # Its rows are fetched from any source
        ("src", True, {"check_type": "QuantileCheck", "quantile": 0.5}, False),
    ],
)
def test_unconnected_aggregates_at_the_source_say_they_assume_a_duckdb_source(
    accessor: str,
    aggregate_at_source: bool,  # noqa: FBT001
    check: dict,
    assumed: bool,  # noqa: FBT001
) -> None:
    """Without the attached database's type, explain can't tell the checks whose rows a run fetches instead.

    https://github.com/ottogroup/koality/issues/607
    """
    config = _config({**check, "check_column": "x", "upper_threshold": 0})
    config.database_accessor = accessor
    config.defaults.aggregate_at_source = aggregate_at_source

    explanation = explain(config)

    assert explanation["aggregates_assume_duckdb_source"] is assumed
    assert ("Aggregates at the source: as for a source like DuckDB;" in to_text(explanation)) is assumed


def test_a_selection_without_aggregates_at_the_source_assumes_no_source() -> None:
    """The note is about the explained checks only (https://github.com/ottogroup/koality/issues/607)."""
    config = _config(
        {"check_type": "DuplicateCheck", "check_column": "x", "upper_threshold": 0},
        # Its rows are fetched from any source
        {"check_type": "QuantileCheck", "check_column": "x", "quantile": 0.5, "upper_threshold": 0},
    )
    config.database_accessor = "src"
    config.defaults.aggregate_at_source = True

    assert explain(config, check_types=["QuantileCheck"])["aggregates_assume_duckdb_source"] is False


@pytest.mark.parametrize("aggregate_at_source", [False, True])
def test_a_selection_fetches_and_stages_for_its_checks_only(aggregate_at_source: bool) -> None:  # noqa: FBT001
    """As a run of them: not the columns, rows or aggregates of the checks it leaves out.

    https://github.com/ottogroup/koality/issues/642
    """

    def config(*bundles: str) -> Config:
        checks = {
            "a": {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
            "b": {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 1},
        }
        return Config.model_validate(
            {
                "name": "n",
                "database_setup": "",
                "database_accessor": "src",
                "defaults": {"table": "orders", "filters": DATE_FILTER, "aggregate_at_source": aggregate_at_source},
                "check_bundles": [{"name": name, "checks": [checks[name]]} for name in bundles],
            },
        )

    selected = explain(config("a", "b"), bundles=["a"])
    alone = explain(config("a"))

    assert selected["fetch_queries"] == alone["fetch_queries"]
    assert selected["checks"] == alone["checks"]
    assert "amount" not in json.dumps(selected["fetch_queries"])


@pytest.mark.parametrize("accessor", ["", "src"])
def test_an_executor_runs_after_its_explanation(accessor: str) -> None:
    """Its connection has no unfinished result then (https://github.com/ottogroup/koality/issues/844)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src; CREATE TABLE src.orders AS SELECT DATE '2024-01-10' AS d")
    if not accessor:
        conn.execute("USE src")
    config = _config({"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1})
    config.database_accessor = accessor
    executor = CheckExecutor(config, duckdb_client=conn)

    assert explain(config, executor)["time_zone"]

    assert conn.sql("SELECT 1").fetchall() == [(1,)]
    assert [result["RESULT"] for result in executor.run()] == ["SUCCESS"]
