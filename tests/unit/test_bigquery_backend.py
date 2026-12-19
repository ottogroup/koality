# Copyright (c) 2026 koality maintainers
"""The BigQuery backend's SQL, without BigQuery: its filters by column types and collations, its batched INSERTs."""

import datetime as dt
import math

import duckdb
import pytest

from koality.backends import BigQueryBackend
from koality.exceptions import DatabaseError
from koality.executor import create_checks, data_requirements, fetch_query, source_aggregate
from koality.init import same_tables_once
from koality.models import Config
from koality.utils import DUCKDB_DIALECT

pytestmark = pytest.mark.unit

NOW = dt.datetime(2024, 1, 10, 12, 30, tzinfo=dt.UTC)
# INFORMATION_SCHEMA.COLUMN_FIELD_PATHS of ds.orders
COLUMNS = (
    "SELECT * FROM (VALUES ('d', 'DATE', NULL), ('status', 'STRING', 'und:ci'), ('shop', 'STRING', NULL), "
    "('sku', 'STRING', ''), ('score', 'FLOAT64', NULL), ('amount', 'INT64', NULL), ('price', 'NUMERIC', NULL), "
    "('info', 'STRUCT<Code STRING, ratio FLOAT64>', NULL), ('info.Code', 'STRING', 'und:ci'), "
    "('info.ratio', 'FLOAT64', NULL)) t(field_path, data_type, collation_name)"
)
LOOKUP = (
    "SELECT DISTINCT field_path, data_type, collation_name FROM `ds`.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS "
    "WHERE table_name = 'orders'"
)


class _Recording(BigQueryBackend):
    """Records the SQL sent to BigQuery; answers with `answer`'s rows, or raises the next of `errors`."""

    def __init__(self, answer: str = COLUMNS, errors: list[str | None] | None = None) -> None:
        super().__init__(duckdb.connect(), "bq", None)
        self.sent: list[str] = []
        self.answer = answer
        self.errors = errors or []

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        self.sent.append(sql)
        if self.errors and (error := self.errors.pop(0)) is not None:
            raise duckdb.Error(error)
        return self.duckdb_client.query(self.answer)


@pytest.mark.parametrize(
    ("filter_", "at_source"),
    [
        ({"column": "score", "value": 0, "operator": ">="}, "none"),
        ({"column": "score", "value": 0.5, "operator": ">"}, "none"),
        ({"column": "score", "value": -math.inf, "operator": ">"}, "none"),
        ({"column": "SCORE * 2", "value": 1, "operator": ">"}, "none"),
        ({"column": "info.ratio", "value": 0, "operator": ">="}, "none"),
        # An expression may make a FLOAT64 of other columns
        ({"column": "SAFE_CAST(shop AS FLOAT64)", "value": 0, "operator": ">"}, "none"),
        ({"column": "IEEE_DIVIDE(amount, price)", "value": 0, "operator": ">"}, "none"),
        ({"column": "amount + price", "value": 0, "operator": ">"}, "exact"),
        # Not NaN in DuckDB either, or the same in both
        ({"column": "amount", "value": 0, "operator": ">="}, "exact"),
        ({"column": "price", "value": 0.5, "operator": ">"}, "exact"),
        ({"column": "score", "value": 0, "operator": "<="}, "exact"),
        ({"column": "score", "value": 0, "operator": "!="}, "exact"),
        ({"column": "score", "value": [1, 2], "operator": "NOT IN"}, "exact"),
        ({"column": "score", "value": True, "operator": ">="}, "exact"),
        # A column the table hasn't: its type isn't known
        ({"column": "nope", "value": 0, "operator": ">="}, "none"),
    ],
)
def test_a_filter_above_a_number_on_a_float64_column_is_applied_in_duckdb(
    filter_: dict[str, object],
    at_source: str,
) -> None:
    """NaN is the largest number in DuckDB; in BigQuery every comparison with it but != is false.

    https://github.com/ottogroup/koality/issues/754
    """
    backend = _Recording()

    assert backend.filter_at_source(filter_, "ds.orders") == at_source
    assert backend.sent == ([LOOKUP] if filter_["operator"] in (">", ">=") and filter_["value"] is not True else [])


@pytest.mark.parametrize(
    ("filter_", "at_source"),
    [
        ({"column": "amount % 2", "value": 1}, "none"),
        ({"column": "items[1]", "value": 1}, "none"),
        # A comparison of its own, which BigQuery makes otherwise for NaN (https://github.com/ottogroup/koality/issues/871)
        ({"column": "score > 0", "value": True}, "none"),
        ({"column": "status != 'ok'", "value": True}, "none"),
        ({"column": "amount > 0", "value": True}, "exact"),
        ({"column": "amount + price > 0", "value": True}, "exact"),
        ({"column": "abs(amount) BETWEEN 1 AND 2 AND amount IS DISTINCT FROM price", "value": True}, "exact"),
        ({"column": "amount IN (1, 2)", "value": True}, "exact"),
        ({"column": "_TABLE_SUFFIX >= '20240101'", "value": True}, "exact"),
        ({"column": "SAFE_CAST(sku AS FLOAT64) > 0", "value": True}, "exact"),
        ({"column": "nope > 0", "value": True}, "none"),
        ({"column": "shop IN ('a', 'b')", "value": True}, "exact"),
        ({"column": "status IN ('a', 'b')", "value": False}, "none"),
        ({"column": "SAFE_DIVIDE(amount, 2) > 1", "value": True}, "exact"),
        # A text in double quotes, BigQuery's SQL
        ({"column": 'IF(shop = "x", 1, 0) = 1', "value": True}, "exact"),
        ({"column": "\"amount\" || '-'", "value": "1-"}, "none"),
        ({"column": 'ABS("amount")', "value": 1}, "none"),
        ({"column": 'CASE WHEN "amount" IS NULL THEN 1 END', "value": 1}, "none"),
        ({"column": '"amount"', "value": 1}, "exact"),
        ({"column": 'REGEXP_CONTAINS(shop, "a%")', "value": True}, "exact"),
        ({"column": "items[OFFSET(0)]", "value": 1}, "exact"),
        ({"column": "amount / 2", "value": 1}, "exact"),
    ],
)
def test_a_filter_on_an_expression_bigquery_computes_otherwise_is_applied_in_duckdb(
    filter_: dict[str, object],
    at_source: str,
) -> None:
    """It has no operator %, an array's first element is its 0th, and a name in double quotes is a text.

    https://github.com/ottogroup/koality/issues/860
    """
    assert _Recording().filter_at_source(filter_, "ds.orders") == at_source


@pytest.mark.parametrize("operator", ["=", "!=", ">=", "<"])
def test_a_filter_with_a_nan_value_is_applied_in_duckdb(operator: str) -> None:
    """NaN equals itself in DuckDB, not in BigQuery (https://github.com/ottogroup/koality/issues/754)."""
    assert _Recording().filter_at_source({"column": "score", "value": math.nan, "operator": operator}) == "none"
    assert _Recording().filter_at_source({"column": "score", "value": [1.0, math.nan], "operator": "IN"}) == "none"
    assert DUCKDB_DIALECT.filter_at_source({"column": "score", "value": math.nan, "operator": operator}) == "exact"


def test_the_fetch_query_leaves_a_filter_dropping_nan_to_duckdb() -> None:
    """Also without aggregate_at_source: rows the source drops can't be brought back."""
    config = Config.model_validate(
        {
            "name": "bq",
            "database_setup": "",
            "database_accessor": "bq",
            "defaults": {
                "table": "ds.orders",
                "filters": {
                    "day": {"column": "d", "value": "2024-01-10", "type": "date"},
                    "scored": {"column": "score", "value": 0, "operator": ">="},
                    "counted": {"column": "amount", "value": 0, "operator": ">="},
                },
            },
            "check_bundles": [
                {"name": "b", "checks": [{"check_type": "MaxCheck", "check_column": "score", "upper_threshold": 1}]},
            ],
        },
    )
    (check,) = create_checks(config)

    query = fetch_query("ds.orders", data_requirements([check])["ds.orders"], _Recording())

    assert " ".join(query.split()) == (
        "SELECT amount, d, score FROM `ds.orders` WHERE (amount >= 0 AND CAST(d AS DATE) = DATE '2024-01-10')"
    )


@pytest.mark.parametrize(
    ("filter_", "at_source"),
    [
        ({"column": "status", "value": "ok", "operator": "!="}, "none"),
        ({"column": "STATUS", "value": ["ok"], "operator": "NOT IN"}, "none"),
        ({"column": "status", "value": "o%", "operator": "NOT LIKE"}, "none"),
        ({"column": "status", "value": "m", "operator": "<"}, "none"),
        ({"column": "info.code", "value": "a", "operator": ">="}, "none"),
        ({"column": "LOWER(`status`)", "value": "ok", "operator": "!="}, "none"),
        ({"column": "COLLATE(shop, 'und:ci')", "value": "ok", "operator": "!="}, "none"),
        ({"column": "nope", "value": "ok", "operator": "!="}, "none"),
        # Sent, but they select 'OK' for 'ok' too: filtered again in DuckDB, not computed at the source
        ({"column": "status", "value": "ok"}, "wider"),
        ({"column": "status", "value": ["ok"], "operator": "IN"}, "wider"),
        ({"column": "status", "value": "o%", "operator": "LIKE"}, "wider"),
        ({"column": "COLLATE(shop, 'und:ci')", "value": "ok"}, "wider"),
        ({"column": "nope", "value": "ok"}, "wider"),
        # No collation, or an empty (binary) one
        ({"column": "shop", "value": "ok", "operator": "!="}, "exact"),
        ({"column": "sku", "value": "ok", "operator": "!="}, "exact"),
        ({"column": "d", "value": "2024-01-10", "operator": ">"}, "exact"),
        ({"column": "shop", "value": "ok"}, "exact"),
        ({"column": "sku", "value": ["ok"], "operator": "IN"}, "exact"),
        ({"column": "shop", "value": "o%", "operator": "LIKE"}, "exact"),
    ],
)
def test_a_text_filter_selecting_other_rows_by_a_collation_is_applied_in_duckdb(
    filter_: dict[str, object],
    at_source: str,
) -> None:
    """Under `und:ci`, `!= 'ok'` drops 'OK', `= 'ok'` selects it (https://github.com/ottogroup/koality/issues/756).

    Live: tests/live/test_bigquery_collation_live.py.
    """
    backend = _Recording()

    assert backend.filter_at_source(filter_, "ds.orders") == at_source
    assert backend.sent == ([] if "COLLATE" in str(filter_["column"]) else [LOOKUP])


def test_the_columns_of_a_wildcard_table_are_those_of_every_table_it_matches() -> None:
    """A collation of an older table counts too; looked up once."""
    backend = _Recording()

    backend.filter_at_source({"column": "shop", "value": "ok", "operator": "!="}, "ds.events_*")
    backend.filter_at_source({"column": "status", "value": "ok", "operator": "!="}, "ds.events_*")

    assert backend.sent == [
        (
            "SELECT DISTINCT field_path, data_type, collation_name FROM `ds`.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS "
            "WHERE STARTS_WITH(table_name, 'events_')"
        ),
    ]


@pytest.mark.parametrize("column", ["_TABLE_SUFFIX", "_PARTITIONTIME"])
def test_a_pseudo_column_s_filter_is_exact_without_a_lookup(column: str) -> None:
    """A wildcard table's shards stay selected at the source, also if the lookup would fail."""
    backend = _Recording(errors=["Access Denied"])

    assert backend.filter_at_source({"column": column, "value": "20241201", "operator": ">="}, "ds.events_*") == "exact"
    assert backend.sent == []


@pytest.mark.parametrize(
    "filter_",
    [
        {"column": "score", "value": 0, "operator": "!="},
        {"column": "status", "value": None, "operator": "!="},
        {"column": "d", "value": "2024-01-10", "type": "date", "operator": ">="},
    ],
)
def test_other_filters_are_exact_without_a_lookup(filter_: dict[str, object]) -> None:
    """A number's comparison but `>` or `>=`, `IS NULL`, a date filter."""
    backend = _Recording()

    assert backend.filter_at_source(filter_, "ds.orders") == "exact"
    assert backend.sent == []


def test_a_failed_lookup_applies_the_filter_in_duckdb(caplog: pytest.LogCaptureFixture) -> None:
    """The types and collations aren't known, so the filter may select fewer rows there."""
    backend = _Recording(errors=["Access Denied: Table ds.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS"])

    assert backend.filter_at_source({"column": "shop", "value": "a", "operator": "!="}, "ds.orders") == "none"
    assert backend.filter_at_source({"column": "amount", "value": 0, "operator": ">"}, "ds.orders") == "none"
    assert len(backend.sent) == 1
    assert "Could not look up the column types of ds.orders in BigQuery" in caplog.text
    # Without a table, or one BigQuery can't name, likewise
    assert backend.filter_at_source({"column": "shop", "value": "a", "operator": "!="}) == "none"
    assert backend.filter_at_source({"column": "shop", "value": "a", "operator": "!="}, "orders") == "none"


def _checks_of(checks: list[dict], filters: dict | None = None) -> list:
    config = Config.model_validate(
        {
            "name": "bq",
            "database_setup": "",
            "database_accessor": "bq",
            "defaults": {"table": "ds.orders", "aggregate_at_source": True, "filters": filters or {}},
            "check_bundles": [{"name": "b", "checks": checks}],
        },
    )
    return create_checks(config)


COLLATED_CHECKS = [
    {"check_type": "DistinctRatioCheck", "check_column": "shop", "lower_threshold": 1},
    {"check_type": "DuplicateCheck", "check_column": "shop", "upper_threshold": 0},
    {"check_type": "CountCheck", "check_column": "shop", "distinct": True, "lower_threshold": 1},
    {
        "check_type": "ValueSetCheck",
        "check_column": "shop",
        "direction": "values_in_set",
        "value_set": ["a"],
        "lower_threshold": 1,
    },
    {"check_type": "RangeRatioCheck", "check_column": "shop", "min_value": "a", "max_value": "m", "lower_threshold": 1},
]


@pytest.mark.parametrize("collation", ["'und:ci'", "NULL", "error"])
def test_text_compared_or_counted_by_a_collation_of_the_table_is_computed_in_duckdb(collation: str) -> None:
    """On a table with a collated column, 'OK' = 'ok' and they're one distinct value there.

    Or whose columns can't be looked up. Live: tests/live/test_bigquery_collation_live.py
    (https://github.com/ottogroup/koality/issues/508).
    """
    errors: list[str | None] = ["Access Denied"] if collation == "error" else []
    # Another column than the checks' is collated: the table's (or dataset's) default collation sets every new one's
    sku = f"('sku', 'STRING', {'NULL' if collation == 'error' else collation})"
    backend = _Recording(COLUMNS.replace("'und:ci'", "NULL").replace("('sku', 'STRING', '')", sku), errors=errors)
    checks = _checks_of(COLLATED_CHECKS)

    computed = [source_aggregate(check, backend) is not None for check in checks]

    assert computed == [collation == "NULL"] * len(checks)
    # Looked up once a run, and only for a table
    assert backend.sent == [LOOKUP]
    assert backend.compares_text_exactly
    assert backend.counts_distinct_exactly


def test_a_check_with_a_text_filter_on_a_collated_column_is_computed_in_duckdb() -> None:
    """`= 'ok'` selects 'OK' there too (https://github.com/ottogroup/koality/issues/508)."""
    backend = _Recording()
    filters = {"status": {"column": "status", "value": "ok", "type": "identifier"}}
    (on_status,) = _checks_of([{"check_type": "AverageCheck", "check_column": "amount", "lower_threshold": 0}], filters)
    (on_shop,) = _checks_of(
        [{"check_type": "AverageCheck", "check_column": "amount", "lower_threshold": 0}],
        {"shop": {"column": "shop", "value": "a", "type": "identifier"}},
    )

    assert source_aggregate(on_status, backend) is None
    # Sent, and filtered again in DuckDB
    assert "status = 'ok'" in fetch_query("ds.orders", data_requirements([on_status])["ds.orders"], backend)
    assert source_aggregate(on_shop, backend) is not None


@pytest.mark.parametrize(
    ("aggregate", "collated", "unknown"),
    [
        ("COUNT(DISTINCT status)", True, True),
        ("SUM(CASE WHEN status = 'ok' THEN 1 ELSE 0 END)", True, True),
        ("COUNTIF(status LIKE 'o%')", True, True),
        ("COUNT(DISTINCT {column:info.Code})", True, True),
        ("SUM(IF(`status` < 'a', 1, 0))", True, True),
        # Columns without a collation, or text without one: BigQuery's values are DuckDB's
        ("COUNT(DISTINCT shop)", False, True),
        ("SUM(amount)", False, True),
        ("COUNTIF(CAST(amount AS STRING) = '1')", False, True),
        # No column at all
        ("COUNT(*)", False, False),
        # SQL only BigQuery runs stays there, rather than fail in DuckDB, as does SQL DuckDB reads otherwise: "ok" a
        # column, DAY too
        ("COUNTIF(REGEXP_CONTAINS(status, r'^o'))", False, False),
        ('SUM(CASE WHEN status = "ok" THEN 1 ELSE 0 END)', False, True),
        ("MAX(DATE_DIFF(d, d, DAY) + LENGTH(status))", False, True),
        # A tab in BigQuery, a backslash and a t in DuckDB
        (r"SUM(CASE WHEN status = 'a\tb' THEN 1 ELSE 0 END)", False, False),
    ],
)
def test_a_reconciliation_side_reading_a_collated_column_is_computed_in_duckdb(
    aggregate: str,
    *,
    collated: bool,
    unknown: bool,
) -> None:
    """Its rows are fetched; an aggregate reading other columns is computed there.

    With the collations unknown, also one reading any column (https://github.com/ottogroup/koality/issues/966).
    """
    from koality.executor import fetches_remote_rows  # noqa: PLC0415

    backend = _Recording()
    config = Config.model_validate(
        {
            "name": "bq",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "ReconciliationCheck",
                            "left_table": "orders",
                            "right_table": "ds.orders",
                            "right_accessor": "bq",
                            "name": "n",
                            "aggregate": aggregate,
                            "upper_threshold": 0,
                        },
                        {
                            "check_type": "RowDiffCheck",
                            "left_table": "orders",
                            "right_table": "ds.orders",
                            "right_accessor": "bq",
                            "join_columns": ["status"],
                            "compare_columns": ["shop"],
                            "upper_threshold": 0,
                        },
                    ],
                },
            ],
        },
    )
    reconciliation, row_diff = create_checks(config)

    assert fetches_remote_rows(reconciliation, "right", backend) is collated
    # Its rows are compared in DuckDB anyway
    assert fetches_remote_rows(row_diff, "right", backend) is False
    # Of a table without a collated column, at the source
    assert fetches_remote_rows(reconciliation, "right", _Recording(COLUMNS.replace("'und:ci'", "NULL"))) is False
    assert fetches_remote_rows(reconciliation, "right", _Recording(errors=["Access Denied"])) is unknown


@pytest.mark.parametrize(
    ("aggregate", "column", "selected"),
    [
        ("COUNT(DISTINCT status)", "_PARTITIONDATE", "_PARTITIONDATE, status"),
        ("COUNT(DISTINCT status)", "DATE(_PARTITIONTIME)", "_PARTITIONTIME, status"),
        ("COUNT(DISTINCT status)", "d", "d, status"),
        # Columns that can't be told: all of them
        ("COUNT(DISTINCT status) + (SELECT 0)", "_PARTITIONDATE", "*, _PARTITIONDATE"),
        ("COUNT(DISTINCT status) + (SELECT 0)", "DATE(_PARTITIONTIME)", "*, _PARTITIONTIME"),
        ("COUNT(DISTINCT status) + (SELECT 0)", "d", "*"),
    ],
)
def test_a_reconciliation_side_s_fetched_rows_keep_a_filter_s_pseudo_column(
    aggregate: str,
    column: str,
    selected: str,
) -> None:
    """`*` leaves out `_PARTITIONDATE`, which DuckDB filters the fetched rows by again.

    Only the columns the aggregate and the filters read, if DuckDB tells them
    (https://github.com/ottogroup/koality/issues/968).
    """
    from koality.executor import remote_fetch  # noqa: PLC0415

    config = Config.model_validate(
        {
            "name": "bq",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "ReconciliationCheck",
                            "left_table": "orders",
                            "right_table": "ds.orders",
                            "right_accessor": "bq",
                            "name": "n",
                            "aggregate": aggregate,
                            "filters_right": {
                                "day": {"column": column, "value": "2024-01-10", "type": "date"},
                            },
                            "upper_threshold": 0,
                        },
                    ],
                },
            ],
        },
    )
    (reconciliation,) = create_checks(config)

    backend = _Recording()
    # As INFORMATION_SCHEMA.COLUMNS lists them, with the pseudo-columns (`BigQueryBackend.column_types`)
    backend.columns = lambda _table: ["d", "status", "_PARTITIONTIME", "_PARTITIONDATE"]  # ty: ignore[invalid-assignment]

    query, of_rows = remote_fetch(reconciliation, "right", backend)

    assert of_rows
    assert query.startswith(f"SELECT {selected} FROM `ds.orders`")  # noqa: S608


@pytest.mark.parametrize("operator", ["!=", "NOT IN", "<", "=", "LIKE"])
def test_a_text_filter_on_a_column_without_a_collation_is_kept_in_a_source_query(operator: str) -> None:
    """Also on a table with a collated column: a FreshnessCheck's filter on another is BigQuery's, as DuckDB's."""
    from koality.executor import source_fetch  # noqa: PLC0415

    value = ["ok"] if "IN" in operator else "ok"
    filters = {"shop": {"column": "shop", "value": value, "operator": operator}}
    freshness_check = {"check_type": "FreshnessCheck", "check_column": "d", "unit": "days", "upper_threshold": 1}
    (freshness,) = _checks_of([freshness_check], filters)
    backend = _Recording()

    query, fetched = source_fetch(freshness, backend)

    assert not fetched
    assert "shop" in query
    assert backend.for_table("ds.orders").filter_at_source(filters["shop"], "ds.orders") == "exact"


def test_a_regex_on_a_table_with_a_collated_column_matches_the_text_without_its_collation() -> None:
    """BigQuery's REGEXP_CONTAINS refuses a collated text ("Collation is not allowed on argument 1")."""
    check = {
        "check_type": "RegexMatchCheck",
        "check_column": "status",
        "regex_to_match": "^[a-z]+$",
        "lower_threshold": 1,
    }
    (regex,) = _checks_of([check])

    collated = source_aggregate(regex, _Recording())
    binary = source_aggregate(regex, _Recording(COLUMNS.replace("'und:ci'", "NULL")))

    assert collated == "AVG(CASE WHEN REGEXP_CONTAINS(COLLATE(status, ''), '^[a-z]+$') THEN 1e0 ELSE 0e0 END)"
    assert binary == "AVG(CASE WHEN REGEXP_CONTAINS(status, '^[a-z]+$') THEN 1e0 ELSE 0e0 END)"


def test_a_table_without_columns_in_information_schema_is_not_known(caplog: pytest.LogCaptureFixture) -> None:
    """E.g. missing, which its fetch reports: its filter isn't taken as exact."""
    backend = _Recording("SELECT 'a' AS field_path, 'STRING' AS data_type, NULL AS collation_name WHERE FALSE")

    with caplog.at_level("DEBUG"):
        assert backend.filter_at_source({"column": "shop", "value": "a", "operator": "!="}, "ds.orders") == "none"

    assert "BigQuery's INFORMATION_SCHEMA has no columns of ds.orders" in caplog.text


ROW = {
    "DATE": "2024-01-10",
    "METRIC_NAME": "customer_email_regex_match_ratio",
    "TABLE": "my-project.sales.orders_enriched",
    "COLUMN": "customer_email",
    "VALUE": 0.9987654321,
    "LOWER_THRESHOLD": 0.99,
    "UPPER_THRESHOLD": math.inf,
    "RESULT": "SUCCESS",
}


def test_results_are_inserted_in_one_statement_when_they_fit() -> None:
    """All or none (https://github.com/ottogroup/koality/issues/755): more than keys' 1,000 rows in one INSERT."""
    backend = _Recording()
    rows = [{**ROW, "IDENTIFIER": f"shop_code=SHOP{i:05d}"} for i in range(1_500)]

    assert backend.write_results("dq.results", rows, "IDENTIFIER", NOW) == "bq.dq.results"

    (insert,) = backend.sent
    assert insert.count("SHOP0") == len(rows)


def test_results_longer_than_bigquery_takes_are_inserted_in_statements_that_fit() -> None:
    """A query is at most 1 MB long (https://github.com/ottogroup/koality/issues/755)."""
    backend = _Recording()
    rows = [{**ROW, "IDENTIFIER": f"shop_code=SHOP{i:05d}"} for i in range(10_000)]

    backend.write_results("dq.results", rows, "IDENTIFIER", NOW)

    assert len(backend.sent) == 3
    assert all(len(insert.encode()) <= BigQueryBackend.MAX_STATEMENT_BYTES for insert in backend.sent)
    assert all(insert.startswith("INSERT INTO `dq.results` (`DATE`, ") for insert in backend.sent)
    assert sum(insert.count("SHOP") for insert in backend.sent) == len(rows)
    # In order
    assert "SHOP00000" in backend.sent[0]
    assert "SHOP09999" in backend.sent[-1]


def test_keys_are_inserted_in_batches_of_rows_and_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    """A KEYS value of a few hundred bytes takes fewer rows than KEYS_BATCH_SIZE past the limit."""
    monkeypatch.setattr(BigQueryBackend, "MAX_STATEMENT_BYTES", 1_400)
    backend = _Recording()
    rows = [{"METRIC_NAME": "m", "KEYS": f'{{"id": "{i:03d}{"x" * 500}"}}'} for i in range(5)]

    backend.write_keys("dq.keys", rows, "IDENTIFIER", NOW)

    assert [insert.count('{"id": ') for insert in backend.sent] == [2, 2, 1]
    assert all(len(insert.encode()) <= 1_400 for insert in backend.sent)


def test_a_missing_table_is_created_before_the_first_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Once, then each batch is inserted."""
    monkeypatch.setattr(BigQueryBackend, "MAX_STATEMENT_BYTES", 2_000)
    backend = _Recording(errors=["Not found: Table koality:dq.results was not found in location US"])
    rows = [{**ROW, "IDENTIFIER": f"shop={i}"} for i in range(20)]

    backend.write_results("dq.results", rows, "IDENTIFIER", NOW)

    first, create, *inserts = backend.sent
    assert create.startswith("CREATE TABLE IF NOT EXISTS `dq.results` (")
    assert inserts[0] == first
    assert len(inserts) > 1
    assert not any(statement.startswith("CREATE") for statement in inserts)
    assert sum(insert.count("shop=") for insert in inserts) == len(rows)


def test_a_failed_batch_says_how_many_rows_were_inserted_before(monkeypatch: pytest.MonkeyPatch) -> None:
    """So that they can be found by their INSERT_TIMESTAMP: BigQuery can't write several statements in one transaction.

    https://github.com/ottogroup/koality/issues/755
    """
    monkeypatch.setattr(BigQueryBackend, "MAX_STATEMENT_BYTES", 2_000)
    backend = _Recording(errors=[None, "Quota exceeded"])
    rows = [{**ROW, "IDENTIFIER": f"shop={i}"} for i in range(20)]

    with pytest.raises(DatabaseError, match=r"Could not insert rows into table dq\.results") as error:
        backend.write_results("dq.results", rows, "IDENTIFIER", NOW)

    inserted = backend.sent[0].count("shop=")
    assert f"({inserted} rows were inserted before, with the INSERT_TIMESTAMP 2024-01-10 12:30:00)" in str(error.value)


def test_a_composite_keys_duplicates_are_counted_on_fetched_rows() -> None:
    """Not by BigQuery's JSON texts of the values, which may tell 0 from -0 (https://github.com/ottogroup/koality/issues/771)."""
    from koality.executor import aggregate_staging  # noqa: PLC0415

    config = Config.model_validate(
        {
            "name": "bq",
            "database_setup": "",
            "database_accessor": "bq",
            "defaults": {"table": "ds.orders", "aggregate_at_source": True},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "DuplicateCheck", "check_columns": ["d", "shop"], "upper_threshold": 0},
                        {"check_type": "DuplicateCheck", "check_column": "shop", "upper_threshold": 0},
                    ],
                },
            ],
        },
    )
    # Without a collation, which would count distinct values by it
    backend = _Recording(COLUMNS.replace("'und:ci'", "NULL"))

    checks = create_checks(config)
    ((make_query, members),) = aggregate_staging(checks, backend).values()

    assert members == [checks[1]]
    assert "TO_JSON_STRING" not in make_query()
    assert list(data_requirements(checks)) == ["ds.orders"]


def _tables_sql(dataset: str) -> str:
    return (
        f"SELECT table_name FROM {dataset}.INFORMATION_SCHEMA.TABLES "  # noqa: S608
        "WHERE table_type IN ('BASE TABLE', 'CLONE') ORDER BY table_name"
    )


def test_tables_are_listed_per_dataset_a_pattern_names() -> None:
    """Once each, also of another project; only those matching a pattern, a name with a space in backticks.

    https://github.com/ottogroup/koality/issues/761.
    """
    backend = _Recording("SELECT unnest(['Orders', 'customers', 'my orders', 'my-orders', 'größe']) AS table_name")

    tables = backend.tables(["Sales.*orders", "my-project.sales.cust*", "Sales.gr*", "example.com:shop.sales.Orders"])

    assert tables == [
        "Sales.Orders",
        "Sales.`my orders`",
        "Sales.my-orders",
        "Sales.größe",
        "my-project.sales.customers",
        "`example.com:shop`.sales.Orders",
    ]
    assert backend.sent == [
        _tables_sql("`Sales`"),
        _tables_sql("`my-project`.`sales`"),
        _tables_sql("`example.com:shop`.`sales`"),
    ]
    refs = [backend.table_ref(table) for table in tables]
    assert refs == [
        "`Sales.Orders`",
        "`Sales`.`my orders`",
        "`Sales.my-orders`",
        "`Sales.größe`",
        "`my-project.sales.customers`",
        "`example.com:shop`.`sales`.`Orders`",
    ]


@pytest.mark.parametrize("pattern", ["*", "orders", "sales_*.orders", "*.orders", ".orders", "my-*.sales.*", "s[ab].*"])
def test_a_pattern_that_names_no_dataset_is_refused(pattern: str) -> None:
    """BigQuery lists the tables of a dataset, so nothing is sent (https://github.com/ottogroup/koality/issues/761)."""
    backend = _Recording()

    with pytest.raises(DatabaseError, match=r"doesn't name: write it out, e\.g\. 'my_dataset\.\*'") as error:
        backend.tables(["sales.*", pattern])

    assert repr(pattern) in str(error.value)
    assert backend.sent == []


def test_datasets_that_differ_in_case_are_two() -> None:
    """BigQuery's names are case-sensitive, so `koality init` keeps both tables; one quoted otherwise is the same."""
    names = ["Sales.orders", "sales.orders", "`sales`.orders", "my-project.sales.orders", "`my-project.sales.orders`"]

    assert same_tables_once(names, "bq", None, _Recording().stored_name) == [
        "Sales.orders",
        "sales.orders",
        "my-project.sales.orders",
    ]


@pytest.mark.parametrize("column", ["DATE(_PARTITIONTIME)", 'DATE("_PARTITIONTIME")'])
def test_a_pseudo_column_an_expression_reads_is_fetched_with_all_columns(column: str) -> None:
    """`*` leaves it out; unquoted also if the expression quotes it (https://github.com/ottogroup/koality/issues/972)."""
    check = {
        "check_type": "CustomSqlCheck",
        "name": "n",
        "sql": "SELECT COUNT(*) FROM {table} {where}",
        "monitor_only": True,
    }
    (custom,) = _checks_of([check], {"day": {"column": column, "value": "2024-01-10", "type": "date"}})
    backend = _Recording()

    query = fetch_query("ds.orders", data_requirements([custom])["ds.orders"], backend)

    assert "SELECT *, _PARTITIONTIME" in " ".join(query.split())
