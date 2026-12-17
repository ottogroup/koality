# Copyright (c) 2026 koality maintainers
"""An identifier filter's `each` with `value: "*"`: a result per distinct value of its column.

https://github.com/ottogroup/koality/issues/538
"""

import json
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from click.testing import CliRunner

from koality.cli import EXIT_CHECKS_FAILED, cli
from koality.exceptions import KoalityError
from koality.executor import CheckExecutor, create_checks
from koality.explain import explain, to_text
from koality.models import Config
from koality.report import check_records, render

pytestmark = pytest.mark.integration

ORDERS = """
CREATE TABLE {p}orders AS SELECT * FROM (VALUES
    (1, DATE '2024-01-10', 'A', NULL),
    (2, DATE '2024-01-10', 'A', 10.0),
    (3, DATE '2024-01-10', 'B', 30.0),
    (4, DATE '2024-01-10', NULL, NULL),
    (5, DATE '2024-01-09', 'A', 5.0),
    (6, DATE '2024-01-09', 'C', 5.0)
) v(id, d, shop, revenue);
"""
DAY = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
EVERY = {"shop": {"column": "shop", "value": "*", "type": "identifier", "each": True}}
NULLS = {"check_type": "NullRatioCheck", "check_column": "revenue", "upper_threshold": 0.4}
ROWS = {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}
MODES = [("", False), ("src", False), ("src", True)]
MODE_IDS = ["duckdb", "fetched", "at_source"]


def _config(*checks: dict[str, Any], accessor: str = "", filters: dict | None = None, **defaults: Any) -> Config:  # noqa: ANN401
    return Config.model_validate(
        {
            "name": "each",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"table": "orders", "filters": filters or {**DAY, **EVERY}, **defaults},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _executor(config: Config, sql: str = ORDERS) -> CheckExecutor:
    conn = duckdb.connect()
    if config.database_accessor:
        conn.execute(f"ATTACH ':memory:' AS {config.database_accessor}")
    conn.execute(sql.format(p=f"{config.database_accessor}." if config.database_accessor else ""))
    return CheckExecutor(config, duckdb_client=conn, send_alerts=False)


def _values(results: list[dict]) -> list[tuple[str, str, Any, Any]]:
    return [(r["IDENTIFIER"], r["METRIC_NAME"], r.get("VALUE"), r.get("RESULT")) for r in results]


@pytest.mark.parametrize(("accessor", "at_source"), MODES, ids=MODE_IDS)
def test_a_result_per_distinct_value_of_the_day_null_included(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """The day's values, NULL last as `shop=NULL` (IS NULL); C, only of another day, has no result."""
    executor = _executor(_config(NULLS, ROWS, accessor=accessor, aggregate_at_source=at_source))

    results = executor.run()

    assert _values(results) == [
        ("shop=A", "revenue_null_ratio", 0.5, "FAIL"),
        ("shop=B", "revenue_null_ratio", 0.0, "SUCCESS"),
        ("shop=NULL", "revenue_null_ratio", 1.0, "FAIL"),
        ("shop=A", "row_count", 2, "SUCCESS"),
        ("shop=B", "row_count", 1, "SUCCESS"),
        ("shop=NULL", "row_count", 1, "SUCCESS"),
    ]
    null_check = executor.checks[2]
    assert null_check.filters["shop"]["is_null"]
    assert "shop IS NULL" in null_check.query
    # Computed at the source: one query, a row per value, which each value's check reads
    assert [(check.aggregate_table, check.aggregate_segment) for check in executor.checks] == (
        [("koality_aggregates_0", segment) for segment in range(3)] * 2 if at_source else [(None, None)] * 6
    )
    assert [record["index"] for record in check_records(executor)] == [0, 0, 0, 1, 1, 1]


def test_aggregates_at_the_source_are_one_grouped_query() -> None:
    """`GROUP BY` the identifier column, at most max_identifiers and one more rows; no other query of its values."""
    executor = _executor(_config(NULLS, ROWS, accessor="src", aggregate_at_source=True))
    queries: list[str] = []
    original = executor.backend.query
    executor.backend.query = lambda sql: queries.append(sql) or original(sql)  # ty: ignore[invalid-assignment]

    executor.run()

    (query,) = queries
    assert "shop AS koality_identifier" in query
    assert "GROUP BY shop" in query
    assert "LIMIT 101" in query


@pytest.mark.parametrize(("accessor", "at_source"), MODES, ids=MODE_IDS)
def test_more_values_than_max_identifiers_is_one_error_naming_how_many(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Not a result per value: one ERROR of the check, which says how many values it found."""
    filters = {**DAY, "shop": {**EVERY["shop"], "max_identifiers": 2}}
    executor = _executor(_config(NULLS, accessor=accessor, aggregate_at_source=at_source, filters=filters))

    results = executor.run()

    assert _values(results) == [("shop=*", "revenue_null_ratio", None, "ERROR")]
    assert executor.check_errored
    # Its error, not a query's, which didn't run
    assert "query" not in results[0]["DIAGNOSTICS"]
    assert (
        "its identifier filter 'shop' (each) has 3 values on 2024-01-10, more than max_identifiers (2)"
        in executor.get_failed_checks_msg()
    )


@pytest.mark.parametrize(("accessor", "at_source"), MODES, ids=MODE_IDS)
def test_a_day_without_rows_has_missing_data(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """No values, so the check runs as it is: missing data, or with `missing_data: pass` a count of 0."""
    filters = {"day": {**DAY["day"], "value": "2024-01-08"}, **EVERY}
    config = _config(NULLS, {**ROWS, "missing_data": "pass"}, accessor=accessor, aggregate_at_source=at_source)
    config.defaults.filters = filters
    for check in config.check_bundles[0].checks:
        check.filters["day"].value = "2024-01-08"
    executor = _executor(config)

    results = executor.run()

    assert _values(results) == [("shop=*", "data_exists", None, None), ("shop=*", "row_count", 0, "FAIL")]


def test_values_appear_and_disappear_between_days_each_with_its_history(tmp_path: Path) -> None:
    """`--from/--to` find each day's values; a value's adaptive thresholds read its own history alone."""
    rows = ", ".join(
        f"(DATE '2024-01-0{day}', '{shop}', {value})"
        for day, shop, value in [
            *((day, "A", 10.0 + day) for day in range(1, 9)),
            (9, "A", 90.0),
            *((day, "B", 50.0) for day in range(1, 9)),
            (9, "C", 7.0),
        ]
    )
    path = tmp_path / "days.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "days",
                "database_setup": f"CREATE TABLE orders AS SELECT * FROM (VALUES {rows}) v(d, shop, revenue)",  # noqa: S608
                "database_accessor": "",
                "defaults": {
                    "table": "orders",
                    "result_table": "results",
                    "filters": {"day": {"column": "d", "value": "2024-01-09", "type": "date"}, **EVERY},
                },
                "check_bundles": [
                    {
                        "name": "b",
                        "checks": [
                            {
                                "check_type": "AverageCheck",
                                "check_column": "revenue",
                                "lower_threshold": 0,
                                "upper_threshold": 100,
                                "adaptive_thresholds": {"window_days": 14, "min_history": 3, "method": "iqr"},
                            },
                        ],
                    },
                ],
            },
        ),
    )
    result = CliRunner().invoke(
        cli,
        ["run", "--config_path", str(path), "--format", "json", "--from", "2024-01-01", "--to", "2024-01-09"],
    )

    assert result.exit_code in (0, EXIT_CHECKS_FAILED), result.output
    checks = json.loads(result.stdout)["checks"]
    on_day = {(c["date"], c["identifier"]): c for c in checks}
    # B stops after the 8th, C starts on the 9th: no result for a value of no rows
    assert {identifier for date, identifier in on_day if date == "2024-01-08"} == {"shop=A", "shop=B"}
    assert {identifier for date, identifier in on_day if date == "2024-01-09"} == {"shop=A", "shop=C"}
    # A's thresholds from its own history (11 to 18), so its 90 fails; C's as configured: it has none
    a, c = on_day["2024-01-09", "shop=A"], on_day["2024-01-09", "shop=C"]
    assert (a["lower_threshold"], a["upper_threshold"]) != (0, 100)
    assert a["result"] == "FAIL"
    assert (c["lower_threshold"], c["upper_threshold"], c["result"]) == (0, 100, "SUCCESS")


def test_result_table_and_keys_table_have_a_row_per_value() -> None:
    """Each value's result and failing rows' keys are its own rows, by its identifier."""
    diagnostics = {"key_columns": ["id"]}
    config = _config({**NULLS, "diagnostics": diagnostics}, result_table="results", keys_table="keys")
    executor = _executor(config)

    executor.run()

    results = executor.duckdb_client.sql("SELECT IDENTIFIER, VALUE FROM results ORDER BY 1").fetchall()
    assert results == [("shop=A", 0.5), ("shop=B", 0.0), ("shop=NULL", 1.0)]
    keys = executor.duckdb_client.sql("SELECT IDENTIFIER, KEYS FROM keys ORDER BY 1").fetchall()
    assert [(identifier, json.loads(row)) for identifier, row in keys] == [
        ("shop=A", {"id": 1}),
        ("shop=NULL", {"id": 4}),
    ]


def test_a_two_table_check_takes_the_values_of_its_left_table() -> None:
    """Of its left table's rows on its filters: D, of the right table alone, has no result; B has no match."""
    sql = ORDERS + "CREATE TABLE {p}shops AS SELECT * FROM (VALUES ('A'), ('D')) v(shop);"  # noqa: S608
    match = {
        "check_type": "MatchRateCheck",
        "left_table": "orders",
        "right_table": "shops",
        "join_columns": ["shop"],
        "check_column": "shop",
        "lower_threshold": 1,
        "filters": EVERY,
        "filters_left": DAY,
    }
    config = Config.model_validate(
        {
            "name": "each",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {},
            "check_bundles": [{"name": "b", "checks": [match]}],
        },
    )

    results = _executor(config, sql).run()

    assert [(r["IDENTIFIER"], r["METRIC_NAME"], r["TABLE"]) for r in results] == [
        ("shop=A", "shop_matchrate", "orders_JOIN_shops"),
        ("shop=B", "data_exists", "shops"),
        ("shop=NULL", "data_exists", "shops"),
    ]


@pytest.mark.parametrize(("accessor", "at_source"), MODES, ids=MODE_IDS)
def test_a_value_named_as_another_is_an_error(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """A text "NULL" and NULL would share a result's key: the second is an error, not a second history."""
    sql = ORDERS + "INSERT INTO {p}orders VALUES (7, DATE '2024-01-10', 'NULL', 1.0);"  # noqa: S608
    executor = _executor(_config(NULLS, accessor=accessor, aggregate_at_source=at_source), sql)

    results = executor.run()

    assert _values(results)[2:] == [
        ("shop=NULL", "revenue_null_ratio", 0.0, "SUCCESS"),
        ("shop=NULL", "revenue_null_ratio", None, "ERROR"),
    ]
    assert "would both be named 'shop=NULL'" in executor.get_failed_checks_msg()


def test_a_value_s_check_measuring_otherwise_than_a_written_one_is_an_error() -> None:
    """A check written for a value it finds, measuring something else under the same key: the value's is an error."""
    written = {**NULLS, "filters": {"shop": {"each": False, "value": "A"}, "status": {"column": "id", "value": 1}}}

    results = _executor(_config(written, NULLS)).run()

    assert _values(results)[:2] == [
        ("shop=A", "revenue_null_ratio", 1.0, "FAIL"),
        ("shop=A", "revenue_null_ratio", None, "ERROR"),
    ]


def test_a_window_s_values_are_its_day_s_and_fetched() -> None:
    """A check of a window reads its day's values (not C, of the day before), from its fetched rows."""
    window = {**NULLS, "window_days": 2}
    executor = _executor(_config(window, accessor="src", aggregate_at_source=True))

    results = executor.run()

    assert _values(results) == [
        ("shop=A", "revenue_null_ratio_2d", pytest.approx(1 / 3), "SUCCESS"),
        ("shop=B", "revenue_null_ratio_2d", 0.0, "SUCCESS"),
        ("shop=NULL", "revenue_null_ratio_2d", 1.0, "FAIL"),
    ]
    assert all(check.aggregate_table is None for check in executor.checks)


@pytest.mark.parametrize(("accessor", "at_source"), MODES, ids=MODE_IDS)
def test_validate_connect_binds_the_values_query(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """A missing identifier column is a problem of the check, also where its values are read."""
    filters = {**DAY, "shop": {**EVERY["shop"], "column": "nope"}}
    executor = _executor(_config(NULLS, accessor=accessor, aggregate_at_source=at_source, filters=filters))

    problems = executor.find_missing_columns()

    assert problems
    assert all(problem.startswith("bundle 'b', check 0 (NullRatioCheck): ") for problem in problems)
    assert any('"nope" not found' in problem for problem in problems)
    assert _executor(_config(NULLS, accessor=accessor, aggregate_at_source=at_source)).find_missing_columns() == []


@pytest.mark.parametrize(("accessor", "at_source"), MODES, ids=MODE_IDS)
def test_explain_shows_how_the_values_are_found(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """One entry for the check, with the query of its values (or its aggregates' query at the source)."""
    explanation = explain(_config(NULLS, accessor=accessor, aggregate_at_source=at_source))

    (entry,) = explanation["checks"]
    each = entry["each"]
    assert (each["filter"], each["column"], each["max_identifiers"]) == ("shop", "shop", 100)
    text = to_text(explanation)
    assert "shop: shop = each value (identifier, a result per value)" in text
    if at_source:
        assert each["values_query"] is None
        (aggregates,) = [fetch["query"] for fetch in explanation["fetch_queries"] if "aggregates" in fetch["table"]]
        assert "GROUP BY shop" in aggregates
    else:
        assert "SELECT DISTINCT shop AS koality_identifier" in each["values_query"]
        assert "LIMIT 101" in each["values_query"]
        assert "The values query:" in text


def test_values_of_other_types_name_their_results() -> None:
    """A number, a date and a DECIMAL (as a number where that keeps it) select their rows and name them."""
    sql = """
    CREATE TABLE {p}orders AS SELECT * FROM (VALUES
        (DATE '2024-01-10', 1, DATE '2024-01-01', 1.50::DECIMAL(4, 2), NULL),
        (DATE '2024-01-10', 2, DATE '2024-01-02', 2.00::DECIMAL(4, 2), 1.0)
    ) v(d, n, created, price, revenue);
    """
    for column, names in (
        ("n", ["n=1", "n=2"]),
        ("created", ["created=2024-01-01", "created=2024-01-02"]),
        ("price", ["price=1.5", "price=2"]),
    ):
        filters = {**DAY, "shop": {"column": column, "value": "*", "type": "identifier", "each": True}}
        results = _executor(_config(NULLS, filters=filters), sql).run()

        assert _values(results) == [
            (names[0], "revenue_null_ratio", 1.0, "FAIL"),
            (names[1], "revenue_null_ratio", 0.0, "SUCCESS"),
        ]


@pytest.mark.parametrize(("accessor", "at_source"), MODES, ids=MODE_IDS)
def test_a_value_star_is_an_error_not_every_row(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """A value "*" would name (and select) every value: its check is an error; the other values' run."""
    sql = ORDERS + "INSERT INTO {p}orders VALUES (7, DATE '2024-01-10', '*', 1.0);"  # noqa: S608
    executor = _executor(_config(ROWS, accessor=accessor, aggregate_at_source=at_source), sql)

    results = executor.run()

    assert _values(results) == [
        ("shop=*", "row_count", None, "ERROR"),
        ("shop=A", "row_count", 2, "SUCCESS"),
        ("shop=B", "row_count", 1, "SUCCESS"),
        ("shop=NULL", "row_count", 1, "SUCCESS"),
    ]
    assert "found the value '*', which names every value" in executor.get_failed_checks_msg()


@pytest.mark.parametrize(
    ("value", "named"),
    [
        ("'\\x01'::BLOB", "values of type bytes"),
        ("INTERVAL 1 DAY", "values of type timedelta"),
        ("TIMESTAMP_NS '2024-01-10 10:00:00.123456789'", "values of type TIMESTAMP_NS"),
        ("TIMESTAMPTZ '2024-01-10 10:00:00+00'", "values of type TIMESTAMP WITH TIME ZONE"),
        ("TIMESTAMPTZ_NS '2024-01-10 10:00:00+00'", "values of type TIMESTAMPTZ_NS"),
        ("DATE 'infinity'", "an infinite value"),
        ("TIMESTAMP '-infinity'", "an infinite value"),
    ],
    ids=["blob", "interval", "timestamp_ns", "timestamptz", "timestamptz_ns", "date_infinity", "timestamp_infinity"],
)
@pytest.mark.parametrize(("accessor", "at_source"), MODES, ids=MODE_IDS)
def test_values_whose_text_doesn_t_select_them_are_an_error(
    value: str,
    named: str,
    accessor: str,
    at_source: bool,  # noqa: FBT001
) -> None:
    """Their text isn't a literal selecting their rows, or is of the machine's time zone: one error, not a result each.

    A TIMESTAMPTZ's values aren't read, whose Python values need the time zone database.
    """
    sql = f"CREATE TABLE {{p}}orders AS SELECT DATE '2024-01-10' AS d, {value} AS shop, 1.0 AS revenue"
    executor = _executor(_config(ROWS, accessor=accessor, aggregate_at_source=at_source), sql)

    results = executor.run()

    assert _values(results) == [("shop=*", "row_count", None, "ERROR")]
    assert f"its identifier filter 'shop' (each) has {named}" in executor.get_failed_checks_msg()


def test_a_check_of_every_value_runs_only_in_the_executor() -> None:
    """Run on its own, it would be one result over every value's rows: refused, as a fetched table's check is."""
    (check,) = create_checks(_config(ROWS))
    conn = duckdb.connect()
    conn.execute(ORDERS.format(p=""))

    with pytest.raises(KoalityError, match="a check per value of its data, which CheckExecutor makes"):
        check.check(conn)


def test_explain_shows_a_two_table_check_s_values_of_its_left_table() -> None:
    """Its values are the left table's column's; each value selects the rows of both tables."""
    match = {
        "check_type": "MatchRateCheck",
        "left_table": "orders",
        "right_table": "shops",
        "join_columns": ["shop"],
        "check_column": "shop",
        "filters": {"shop": {"value": "*", "type": "identifier", "each": True}},
        "filters_left": {"shop": {"column": "shop_l"}},
        "filters_right": {"shop": {"column": "shop_r"}},
        "lower_threshold": 1,
    }
    config = Config.model_validate(
        {
            "name": "each",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {},
            "check_bundles": [{"name": "b", "checks": [match]}],
        },
    )

    explanation = explain(config)

    (entry,) = explanation["checks"]
    assert entry["each"]["column"] == "shop_l"
    assert "SELECT DISTINCT shop_l AS koality_identifier" in entry["each"]["values_query"]
    text = to_text(explanation)
    assert "left shop: shop_l = each value" in text
    assert "right shop: shop_r = each value" in text
    assert "Each: a result per distinct value of shop_l on the checked day (a two-table check's in its left" in text


def test_a_source_counting_distinct_values_otherwise_has_its_rows_fetched() -> None:
    """E.g. MySQL's GROUP BY merges values by its collation: the values come from the fetched rows instead."""
    executor = _executor(_config(ROWS, accessor="src", aggregate_at_source=True))
    executor.backend.counts_distinct_exactly = False

    results = executor.run()

    assert [r["IDENTIFIER"] for r in results] == ["shop=A", "shop=B", "shop=NULL"]
    assert all(check.aggregate_table is None for check in executor.checks)


@pytest.mark.parametrize(("accessor", "at_source"), MODES, ids=MODE_IDS)
def test_a_window_s_day_without_rows_has_missing_data(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Not a value of every shop's rows of the window, named `shop=*`: its day's rows are missing."""
    window = {**NULLS, "window_days": 3, "filters": {"day": {"value": "2024-01-11"}}}

    results = _executor(_config(window, accessor=accessor, aggregate_at_source=at_source)).run()

    assert _values(results) == [("shop=*", "data_exists", None, None)]


def test_validate_connect_names_a_missing_table_as_without_each() -> None:
    """The check's own query reports it, not its values' query."""
    (problem,) = _executor(_config({**NULLS, "table": "nope"})).find_missing_columns()

    assert "query errored with Catalog Error" in problem
    assert "(each)" not in problem


def test_a_value_its_source_compares_otherwise_reads_staged_rows() -> None:
    """Without a database_accessor, a value its source compares otherwise reads its rows staged, as a listed one does.

    E.g. MySQL's backslash in a text value, filtered in DuckDB (https://github.com/ottogroup/koality/issues/713).
    """
    sql = ORDERS + "INSERT INTO {p}orders VALUES (7, DATE '2024-01-10', 'a\\b', 1.0);"  # noqa: S608
    executor = _executor(_config(ROWS), sql)
    original = executor.backend.filter_at_source

    def backslash(config: dict, table: str | None = None) -> str:
        if isinstance(config.get("value"), str) and "\\" in config["value"]:
            return "none"
        return original(config, table)

    executor.backend.filter_at_source = backslash  # ty: ignore[invalid-assignment]
    copied: list[str] = []
    run_checks = executor._run_checks  # noqa: SLF001

    def recording() -> list[dict]:
        copied.extend(check.identifier for check in executor.checks if check.staged_copies)
        return run_checks()

    executor._run_checks = recording  # ty: ignore[invalid-assignment]  # noqa: SLF001

    results = executor.run()

    assert ("shop=a\\b", "row_count", 1, "SUCCESS") in _values(results)
    assert copied == ["shop=a\\b"]


def test_a_values_control_characters_are_escaped_in_messages_and_reports(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A value of the data can't add a line to the log, nor send a terminal its sequences; the result keeps it.

    https://github.com/ottogroup/koality/issues/870
    """
    sql = """CREATE TABLE {p}orders AS SELECT DATE '2024-01-10' AS d, shop
    FROM (VALUES (E'A\\nALL: Metric fake passed'), (E'B\\x1b[31mred\\r')) v(shop);"""
    config = _config({**ROWS, "lower_threshold": 2}, log_path=str(tmp_path / "run.log"))
    executor = _executor(config, sql)

    with caplog.at_level("INFO"):
        results = executor.run()

    assert [result["IDENTIFIER"] for result in results] == ["shop=A\nALL: Metric fake passed", "shop=B\x1b[31mred\r"]
    written = (tmp_path / "run.log").read_text(encoding="utf-8")
    for text in (caplog.text, written):
        assert r"shop=A\nALL: Metric fake passed: Metric row_count failed on 2024-01-10" in text
        assert r"shop=B\x1b[31mred\r: Metric row_count failed on 2024-01-10" in text
    reports = [render(executor, report_format) for report_format in ("markdown", "junit", "json")]
    for text in (caplog.text, written, *reports):
        assert "\x1b" not in text
        assert "\r" not in text
        assert "\nALL: Metric fake" not in text
    assert r"| shop=A\\nALL: Metric fake passed |" in reports[0]
    assert r"row_count (shop=A\nALL: Metric fake passed)" in reports[1]
    assert json.loads(reports[2])["checks"][0]["identifier"] == results[0]["IDENTIFIER"]


def test_missing_data_names_its_identifiers_escaped(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """As a value of the configuration may have control characters too."""
    shop = {"shop": {"column": "shop", "value": "X\nALL: fake", "type": "identifier"}}
    executor = _executor(_config(ROWS, filters={**DAY, **shop}, log_path=str(tmp_path / "run.log")))

    with caplog.at_level("INFO"):
        (result,) = executor.run()

    assert result["IDENTIFIER"] == "shop=X\nALL: fake"
    assert r"No data in orders on 2024-01-10 for: shop=X\nALL: fake" in caplog.text
    assert "\nALL: fake" not in caplog.text + (tmp_path / "run.log").read_text(encoding="utf-8")
