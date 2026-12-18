# Copyright (c) 2026 koality maintainers
"""Integration tests: date filters in the fetch query are written by the source's backend."""

import itertools
from typing import ClassVar

import duckdb
import pytest

from koality.backends import BigQueryBackend, DuckDBBackend, register_backend
from koality.executor import CheckExecutor
from koality.models import Config, DatabaseProvider
from koality.utils import DUCKDB_DIALECT, TypedDialect

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("no_installed_plugins")]


def _filter_key(name: str, **config: object) -> frozenset:
    return frozenset(((name, frozenset(config.items())),))


def _requirements(*filter_keys: frozenset) -> dict:
    return {"orders": {"columns": {"d"}, "filters": set(filter_keys)}}


def _executor(**config: object) -> CheckExecutor:
    return CheckExecutor(
        Config.model_validate(
            {
                "name": "dates",
                "database_setup": "",
                "database_accessor": "",
                "defaults": {},
                "check_bundles": [],
                **config,
            },
        ),
    )


def _capture_bigquery_fetch(monkeypatch: pytest.MonkeyPatch, executor: CheckExecutor) -> list[str]:
    executor.config.database_accessor = "bq"
    executor.database_provider = DatabaseProvider(
        database_name="bq",
        database_oid=1,
        path="",
        comment=None,
        tags={},
        internal=False,
        type="bigquery",
        readonly=False,
        encrypted=False,
        cipher=None,
    )
    queries: list[str] = []

    def fake_query(backend: BigQueryBackend, sql: str) -> duckdb.DuckDBPyRelation:
        queries.append(sql)
        return backend.duckdb_client.query("SELECT DATE '2024-01-08' AS d")

    monkeypatch.setattr(BigQueryBackend, "query", fake_query)
    return queries


def test_bigquery_date_filters_are_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    """BigQuery gets the same date SQL as before backends wrote it: CAST(... AS DATE) and DATE literals."""
    executor = _executor()
    queries = _capture_bigquery_fetch(monkeypatch, executor)

    executor.fetch_data_into_memory(
        _requirements(
            _filter_key("d", column="d", value="2024-01-08", operator="=", type="date"),
            _filter_key("__date_range__", column="d", value=("2024-01-01", "2024-01-08"), operator="BETWEEN"),
        ),
    )

    (query,) = queries
    assert "CAST(d AS DATE) = DATE '2024-01-08'" in query
    assert "CAST(d AS DATE) BETWEEN DATE '2024-01-01' AND DATE '2024-01-08'" in query


def test_unparsable_date_range_end_is_escaped(monkeypatch: pytest.MonkeyPatch) -> None:
    """A date-range end that isn't an ISO date is written as an escaped literal, not interpolated."""
    executor = _executor()
    queries = _capture_bigquery_fetch(monkeypatch, executor)

    executor.fetch_data_into_memory(
        _requirements(_filter_key("__date_range__", column="d", value=(None, "x' OR '1'='1"), operator="BETWEEN")),
    )

    assert r"CAST(d AS DATE) <= DATE 'x\' OR \'1\'=\'1'" in queries[0]


def test_backend_writes_date_filters_in_the_fetch_query(registry: None) -> None:  # noqa: ARG001
    """A backend's date_column and date_literal are used for date filters and date ranges in the fetch query."""

    class StrptimeBackend(DuckDBBackend):
        """Writes dates the way a source without DATE literals might: parsed from text."""

        type: ClassVar[str] = "duckdb"
        queries: ClassVar[list[str]] = []

        def date_column(self, column: str) -> str:
            return f"strptime(CAST({column} AS VARCHAR), '%Y-%m-%d')::DATE"

        def date_literal(self, value: object) -> str:
            return f"strptime({self.format_filter_value(value, '=')}, '%Y-%m-%d')::DATE"

        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            self.queries.append(sql)
            return super().query(sql)

    register_backend(StrptimeBackend)
    executor = _executor(
        database_setup=(
            "ATTACH ':memory:' AS src; CREATE TABLE src.main.orders AS "
            "SELECT * FROM (VALUES (DATE '2024-01-07'), (DATE '2024-01-08'), (DATE '2024-01-08')) t(d)"
        ),
        database_accessor="src",
        defaults={"filters": {"d": {"column": "d", "value": "2024-01-08", "type": "date"}}},
        check_bundles=[
            {
                "name": "b",
                "checks": [{"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1}],
            },
        ],
    )

    results = executor.run()
    executor.fetch_data_into_memory(
        _requirements(
            _filter_key("__date_range__", column="d", value=("2024-01-01", "2024-01-08"), operator="BETWEEN"),
        ),
    )

    assert results[0]["VALUE"] == 2
    first_fetch, range_fetch = StrptimeBackend.queries
    assert "strptime(CAST(d AS VARCHAR), '%Y-%m-%d')::DATE = strptime('2024-01-08', '%Y-%m-%d')::DATE" in first_fetch
    assert "CAST(d AS DATE)" not in first_fetch
    assert "BETWEEN strptime('2024-01-01', '%Y-%m-%d')::DATE AND strptime('2024-01-08'" in range_fetch


@pytest.mark.parametrize("accessor", ["src", ""])
def test_a_date_column_is_compared_as_it_is_a_timestamp_as_a_range(accessor: str) -> None:
    """A DATE column's day isn't cast, which a source sent the query whole couldn't use an index for.

    E.g. MySQL's, sent `CAST(day AS DATE) = DATE '...'` (https://github.com/ottogroup/koality/issues/920); a TIMESTAMP's
    is the range of the day (https://github.com/ottogroup/koality/issues/937).
    """
    client = duckdb.connect()
    client.execute("ATTACH ':memory:' AS src")
    client.execute(
        "CREATE TABLE src.orders AS SELECT DATE '2024-01-09' + CAST(i % 2 AS INTEGER) AS d, "
        "TIMESTAMP '2024-01-09 10:00' + INTERVAL (i % 2) DAY AS ts, i AS amount FROM range(6) r(i)",
    )
    table = "orders" if accessor else "src.orders"
    checks = [
        {"check_type": "AverageCheck", "check_column": "amount", "lower_threshold": 0},
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "lower_threshold": 0,
            "filters": {"day": {"column": "ts", "value": "2024-01-10", "type": "date"}},
        },
    ]
    executor = CheckExecutor(
        Config.model_validate(
            {
                "name": "dates",
                "database_setup": "",
                "database_accessor": accessor,
                "defaults": {
                    "table": table,
                    "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                },
                "check_bundles": [{"name": "b", "checks": checks}],
            },
        ),
        duckdb_client=client,
    )

    results = executor.run()

    assert [(result["METRIC_NAME"], result["VALUE"]) for result in results] == [("amount_avg", 3.0), ("row_count", 3.0)]
    average, count = (" ".join(check.query.split()) for check in executor.checks)
    assert "WHERE d = DATE '2024-01-10'" in average
    assert "WHERE (ts >= TIMESTAMP '2024-01-10' AND ts < TIMESTAMP '2024-01-11')" in count


# Of each day around midnight: its last microsecond (millisecond, second for the coarser types), its midnight and the
# next instant, noon; on days of a change of the clocks in Europe/Berlin, America/Santiago (no midnight on 2024-09-08)
# and America/Havana (two on 2024-11-03), the first and last days, infinity and NULL
_EDGE_DAYS = ["2024-03-31", "2024-09-08", "2024-11-03", "2024-01-10", "0001-01-01", "9999-12-31"]
_EDGE_ROWS = """
CREATE TABLE stamps AS
WITH days(day) AS (SELECT unnest([{days}]::DATE[])),
     offsets(o) AS (SELECT unnest([-1000000, -1000, -1, 0, 1, 1000, 43200000000, 86400000000 - 1]))
SELECT CAST(day AS TIMESTAMP) + to_microseconds(o) AS ts FROM days, offsets
WHERE CAST(day AS TIMESTAMP) + to_microseconds(o) < TIMESTAMP '10000-01-01'
UNION ALL SELECT unnest(['infinity', '-infinity', NULL]::TIMESTAMP[]);
ALTER TABLE stamps ADD COLUMN ts_s TIMESTAMP_S;
ALTER TABLE stamps ADD COLUMN ts_ms TIMESTAMP_MS;
UPDATE stamps SET ts_s = CAST(ts AS TIMESTAMP_S), ts_ms = CAST(ts AS TIMESTAMP_MS);
"""


@pytest.mark.parametrize("time_zone", ["UTC", "Europe/Berlin", "America/Santiago", "America/Havana", "Pacific/Apia"])
def test_a_timestamp_s_day_as_a_range_selects_the_rows_of_its_cast(time_zone: str) -> None:
    """A date filter on a TIMESTAMP is a range of it, which selects the rows its cast to DATE does, in any time zone.

    By each operator and day, of TIMESTAMP, TIMESTAMP_S and TIMESTAMP_MS, a NULL value and a window's BETWEEN too
    (https://github.com/ottogroup/koality/issues/937).
    """
    client = duckdb.connect()
    client.execute(f"SET TimeZone = '{time_zone}'")
    client.execute(_EDGE_ROWS.format(days=", ".join(f"'{day}'" for day in _EDGE_DAYS)))
    types = dict(
        client.execute("SELECT column_name, data_type FROM duckdb_columns() WHERE table_name = 'stamps'").fetchall(),
    )
    typed = TypedDialect(types.get)
    comparisons = [
        *itertools.product(["=", "!=", "<", "<=", ">", ">="], [*_EDGE_DAYS, "2024-09-07", "2024-11-02"]),
        ("=", None),
        ("!=", None),
        ("BETWEEN", ("2024-03-31", "2024-09-08")),
        ("BETWEEN", ("2024-09-08", "2024-03-31")),
        ("BETWEEN", (None, "2024-11-03")),
        ("BETWEEN", ("0001-01-01", "9999-12-31")),
    ]
    ranges = 0
    for column, (operator, value) in itertools.product(types, comparisons):
        as_range = typed.day_condition(column, operator, value)
        as_cast = DUCKDB_DIALECT.day_condition(column, operator, value)
        ranges += "CAST(" not in as_range
        selected = [
            client.execute(f"SELECT list(ts ORDER BY ts) FROM stamps WHERE {condition}").fetchone()  # noqa: S608
            for condition in (as_range, as_cast)
        ]

        assert selected[0] == selected[1], (as_range, as_cast)
    # Each but those of 9999-12-31, which has no next day to end its range
    assert ranges == len(types) * (len(comparisons) - 7)


@pytest.mark.parametrize(
    ("type_", "day_condition"),
    [
        ("TIMESTAMP", "(ts >= TIMESTAMP '2024-01-10' AND ts < TIMESTAMP '2024-01-11')"),
        ("TIMESTAMP_MS", "(ts >= TIMESTAMP '2024-01-10' AND ts < TIMESTAMP '2024-01-11')"),
        # Its day is the session time zone's
        ("TIMESTAMP WITH TIME ZONE", "CAST(ts AS DATE) = DATE '2024-01-10'"),
        # Whose 23:59:59.9999995 DuckDB casts to the next day (https://github.com/ottogroup/koality/issues/951)
        ("TIMESTAMP_NS", "(ts >= TIMESTAMP '2024-01-10' AND ts < TIMESTAMP '2024-01-11')"),
        ("DATE", "ts = DATE '2024-01-10'"),
        ("VARCHAR", "CAST(ts AS DATE) = DATE '2024-01-10'"),
    ],
)
def test_only_a_timestamp_without_a_time_zone_s_day_is_a_range(type_: str, day_condition: str) -> None:
    """The day of a TIMESTAMP, TIMESTAMP_S, TIMESTAMP_MS or TIMESTAMP_NS is a range of it; another type's is cast."""
    client = duckdb.connect()
    client.execute(f"CREATE TABLE src_rows (ts {type_})")
    count = {"check_type": "CountCheck", "check_column": "*", "upper_threshold": 9}
    config = {
        "name": "dates",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {"table": "src_rows", "filters": {"day": {"column": "ts", "value": "2024-01-10", "type": "date"}}},
        "check_bundles": [{"name": "b", "checks": [count]}],
    }
    executor = CheckExecutor(Config.model_validate(config), duckdb_client=client)

    executor.run()

    assert f"WHERE {day_condition}" in " ".join(executor.checks[0].query.split())
