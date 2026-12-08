# Copyright (c) 2026 koality maintainers
"""Integration tests: date filters in the fetch query are written by the source's backend."""

from typing import ClassVar

import duckdb
import pytest

from koality.backends import BigQueryBackend, DuckDBBackend, register_backend
from koality.executor import CheckExecutor
from koality.models import Config, DatabaseProvider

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
