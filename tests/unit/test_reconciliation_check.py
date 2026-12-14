# Copyright (c) 2026 koality maintainers
"""ReconciliationCheck's validation, without running a query."""

from collections.abc import Callable
from typing import Any

import duckdb
import pytest
from pydantic import ValidationError

from koality.backends import AthenaBackend, BigQueryBackend, DuckDBBackend, SnowflakeBackend
from koality.checks import ReconciliationCheck
from koality.exceptions import KoalityError
from koality.executor import create_checks
from koality.explain import explain
from koality.models import Config, DatabaseProvider
from koality.utils import DUCKDB_DIALECT

pytestmark = pytest.mark.unit


def _check(**options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {
        "check_type": "ReconciliationCheck",
        "left_table": "source",
        "right_table": "target",
        "name": "count_difference",
        "aggregate": "COUNT(*)",
        "upper_threshold": 0,
        **options,
    }


def _config(check: dict[str, Any], defaults: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "name": "reconciliation",
        "database_setup": "",
        "database_accessor": "",
        "defaults": defaults or {},
        "check_bundles": [{"name": "b", "checks": [check]}],
    }


@pytest.mark.parametrize(
    ("check", "defaults", "message"),
    [
        (_check(name="count difference"), None, "name"),
        (_check(name="data_exists"), None, "missing data"),
        (_check(aggregate=" "), None, "aggregate"),
        (_check(aggregate_right="SUM({column: })"), None, "aggregate_right names a blank column"),
        (_check(difference="ratio"), None, "difference"),
        (_check(metric_name="other"), None, "ReconciliationCheck's metric name is its name"),
        (_check(columns_left=[]), None, "columns_left"),
        (_check(), {"aggregate": "SUM(x)"}, "aggregate"),
        ({key: value for key, value in _check().items() if key != "right_table"}, None, "right_table"),
    ],
)
def test_invalid_configuration(check: dict[str, Any], defaults: dict[str, Any] | None, message: str) -> None:
    """A bad name, a blank aggregate or placeholder, another difference, a metric_name, a default aggregate."""
    with pytest.raises(ValidationError, match=message):
        Config.model_validate(_config(check, defaults))


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"name": "1st"}, "SQL identifier"),
        ({"aggregate": " ; "}, "aggregate can't be blank"),
        ({"aggregate_right": "SUM({column:})"}, "aggregate_right names a blank column"),
        ({"aggregate_right": ""}, "aggregate_right can't be blank"),
        ({"difference": "ratio"}, "difference"),
        ({"metric_name": "other"}, "metric name is its name"),
    ],
)
def test_the_check_class_validates_too(options: dict[str, Any], message: str) -> None:
    """Created in code, the check rejects the same."""
    arguments = {"name": "n", "aggregate": "COUNT(*)", **options}
    with pytest.raises(KoalityError, match=message):
        ReconciliationCheck("", None, "source", "target", **arguments)


def test_left_and_right_tables_and_their_filters() -> None:
    """Both tables are read, each with its own filters on top of the shared ones; the left table's day is the date."""
    check = ReconciliationCheck(
        "",
        None,
        "source",
        "target",
        "n",
        "COUNT(*) -- the rows",
        filters={"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
        filters_right={"day": {"column": "load_day"}},
    )

    assert check.source_tables() == ["source", "target"]
    assert check.date_filter["column"] == "d"
    assert "load_day" in check.query
    assert "COUNT(*) -- the rows\n" in check.query


def test_checks_differing_only_in_their_columns_may_share_a_metric() -> None:
    """`columns_left` and `columns_right` only say what's fetched, not the value, as a CustomSqlCheck's `columns`."""
    config = _config(_check())
    config["check_bundles"][0]["checks"].append(_check(columns_left=["id"], columns_right=["id"]))

    first, second = create_checks(Config.model_validate(config))

    assert first.name == second.name == "count_difference"


def test_a_table_in_another_database_is_aggregated_there() -> None:
    """Only the side whose accessor differs is remote; its query counts the rows and runs the aggregate there.

    https://github.com/ottogroup/koality/issues/370
    """
    check = ReconciliationCheck(
        "bq",
        None,
        "public.orders",
        "mart.orders",
        "n",
        "SUM({column:amount})",
        left_accessor="pg",
        right_accessor="bq",
        filters={"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
    )

    assert check.remote_sides == ["left"]
    query = check.remote_query("left", DUCKDB_DIALECT, '"pg"."public"."orders"')
    assert "COUNT(*) AS koality_rows" in query
    assert "SUM(amount)" in query
    assert 'FROM\n            "pg"."public"."orders"' in query
    assert "DATE '2024-01-10'" in query


def test_explain_shows_the_check_reading_the_staged_aggregate() -> None:
    """Not the other database's table as if it were in DuckDB, nor planned there (https://github.com/ottogroup/koality/issues/370)."""
    config = Config.model_validate(_config(_check(right_accessor="mart")))

    (entry,) = explain(config)["checks"]

    assert entry["tables"] == ["source", "target"]
    assert '"koality_stage".main."koality_reconciliation_0"' in entry["query"]
    assert '"koality_stage".main."koality_reconciliation_0"' in entry["data_exists_query"]


@pytest.mark.parametrize(
    ("aggregate", "scale"),
    [
        ("SUM(amount)", ("SUM", "amount")),
        ("avg ( price * qty ) -- per order", ("AVG", " price * qty ")),
        ("SUM(f(a, b))", ("SUM", "f(a, b)")),
        ("SUM({column:info.amount})", ("SUM", "{column:info.amount}")),
        ('SUM("a)" + 0)', ("SUM", '"a)" + 0')),
        ("SUM(x -- a ) comment\n)", ("SUM", "x -- a ) comment\n")),
        ("COUNT(*)", None),
        ("SUM(DISTINCT amount)", None),
        ("SUM(amount) FILTER (WHERE amount > 0)", None),
        ("SUM(a) - SUM(b)", None),
        ("SUM(amount) / 100", None),
        ("SUM(amount ORDER BY d)", None),
        ("SUM(amount HAVING MAX d)", None),
        ("SUM(ignore + respect)", ("SUM", "ignore + respect")),
        ("SUMMARY(amount)", None),
        ("MAX(amount)", None),
    ],
)
def test_the_scale_of_one_sum_or_avg(aggregate: str, scale: tuple[str, str] | None) -> None:
    """The SUM (AVG) of the absolute values summed, only of an aggregate that is one SUM(x) or AVG(x).

    https://github.com/ottogroup/koality/issues/676
    """
    expected = None if scale is None else (scale[0], DUCKDB_DIALECT.magnitude(f"({scale[1]})"))

    assert ReconciliationCheck._magnitude(aggregate, DUCKDB_DIALECT) == expected  # noqa: SLF001


def test_the_scale_is_of_floating_point_numbers_only() -> None:
    """Not of exact ones, whose SUM and AVG DuckDB computes exactly, nor of others DuckDB sums (e.g. INTERVALs)."""
    rows = "(1.5::DOUBLE, -2::BIGINT, -2.5::DECIMAL(4, 1), -0.5::FLOAT, INTERVAL 1 DAY, TRUE)"
    columns = "(d, b, n, f, i, t)"

    (scales,) = duckdb.sql(
        f"SELECT {', '.join(DUCKDB_DIALECT.magnitude(c) for c in 'dbnfit')} FROM (VALUES {rows}) v{columns}",  # noqa: S608
    ).fetchall()

    assert scales == (1.5, None, None, 0.5, None, None)


def test_a_remote_side_computes_the_scale_in_its_sql() -> None:
    """At its source, in its SQL: BigQuery's SAFE_CAST, Snowflake's CAST (its TRY_CAST takes only text).

    https://github.com/ottogroup/koality/issues/676
    """
    check = ReconciliationCheck("", None, "l", "r", "n", "SUM(amount)", right_accessor="bq")
    conn = duckdb.connect()

    bigquery = check.remote_query("right", BigQueryBackend(conn, "bq", None), "`p.d.r`")
    snowflake = check.remote_query("right", SnowflakeBackend(conn, "sf", None), "r")
    count = ReconciliationCheck("", None, "l", "r", "n", "COUNT(*)", right_accessor="bq")

    assert "SUM(ABS(SAFE_CAST(CAST((amount) AS STRING) AS FLOAT64)))\n            ) AS koality_scale" in bigquery
    assert "SUM(ABS(TRY_CAST(TO_VARCHAR((amount)) AS FLOAT)))\n            ) AS koality_scale" in snowflake
    assert "NULL\n            ) AS koality_scale" in count.remote_query("right", DUCKDB_DIALECT, "r")
    # Only a relative difference compares with it
    absolute = ReconciliationCheck("", None, "l", "r", "n", "SUM(amount)", difference="absolute", right_accessor="bq")
    assert "NULL\n            ) AS koality_scale" in absolute.remote_query("right", DUCKDB_DIALECT, "r")
    assert "ABS(" not in absolute.query


@pytest.mark.parametrize(
    ("backend", "scaled"),
    [
        (lambda conn: DuckDBBackend(conn, "pg", _provider("postgres")), True),
        # Oracle's extension sends the aggregate to Oracle, without DuckDB's `typeof` (as for `is_text`)
        (lambda conn: DuckDBBackend(conn, "ora", _provider("oracle")), False),
        (lambda conn: AthenaBackend(conn, "ath", None), False),
    ],
    ids=["postgres", "oracle", "athena"],
)
def test_a_source_that_may_not_evaluate_typeof_has_no_scale(
    backend: Callable[[duckdb.DuckDBPyConnection], DuckDBBackend],
    *,
    scaled: bool,
) -> None:
    """Where DuckDB may not evaluate `typeof` on the source's rows, no scale: not an error at the source."""
    check = ReconciliationCheck("", None, "l", "r", "n", "SUM(amount)", right_accessor="src")

    query = check.remote_query("right", backend(duckdb.connect()), "r")

    assert ("typeof" in query) == scaled
    assert ("NULL\n            ) AS koality_scale" in query) != scaled


def _provider(type_: str) -> DatabaseProvider:
    return DatabaseProvider(
        database_name="src",
        database_oid=1,
        path="",
        comment=None,
        tags={},
        internal=False,
        type=type_,
        readonly=True,
        encrypted=False,
        cipher=None,
    )
