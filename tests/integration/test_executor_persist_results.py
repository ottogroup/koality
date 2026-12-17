# Copyright (c) 2026 koality maintainers
"""Integration tests for persisting check results to `result_table`."""

import datetime as dt
import logging
import math
from pathlib import Path

import duckdb
import pytest

from koality.backends import BigQueryBackend
from koality.exceptions import DatabaseError, KoalityError
from koality.executor import CheckExecutor
from koality.models import Config, DatabaseProvider

pytestmark = pytest.mark.integration

ORDERS = "CREATE TABLE {catalog}orders AS SELECT DATE '2024-01-01' AS d, i, 'SHOP01' AS shop FROM range(5) t(i);"


def _config(
    database_setup: str,
    database_accessor: str,
    result_table: str = "dqm_results",
    **defaults: object,
) -> Config:
    return Config.model_validate(
        {
            "name": "persist",
            "database_setup": database_setup,
            "database_accessor": database_accessor,
            "defaults": {
                "result_table": result_table,
                "filters": {
                    "d": {"column": "d", "value": "2024-01-01", "type": "date"},
                    "shop": {"column": "shop", "value": "SHOP01", "type": "identifier"},
                },
                **defaults,
            },
            "check_bundles": [
                {
                    "name": "orders",
                    "defaults": {"table": "orders"},
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
                        {"check_type": "NullRatioCheck", "check_column": "i", "upper_threshold": 0.5},
                    ],
                },
            ],
        },
    )


def test_persists_without_accessor(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Without an accessor, results go to the session's current database; reruns append."""
    duckdb_client.execute(ORDERS.format(catalog=""))
    config = _config("", "")

    CheckExecutor(config, duckdb_client=duckdb_client).run()
    CheckExecutor(config, duckdb_client=duckdb_client).run()

    rows = duckdb_client.execute(
        'SELECT "DATE", "METRIC_NAME", "TABLE", "IDENTIFIER", "COLUMN", "VALUE", "LOWER_THRESHOLD", '
        '"UPPER_THRESHOLD", "RESULT", "INSERT_TIMESTAMP" FROM dqm_results ORDER BY "METRIC_NAME"',
    ).fetchall()
    assert len(rows) == 4
    date, metric, table, identifier, column, value, lower, upper, result, inserted = rows[0]
    assert (str(date), metric, table, identifier, column, value) == (
        "2024-01-01",
        "i_null_ratio",
        "orders",
        "shop=SHOP01",
        "i",
        0.0,
    )
    assert (lower, upper, result) == (-math.inf, 0.5, "SUCCESS")
    assert inserted is not None


def test_result_table_schema(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """The result table has typed columns; thresholds are DOUBLE so infinite thresholds fit."""
    duckdb_client.execute(ORDERS.format(catalog=""))
    CheckExecutor(_config("", ""), duckdb_client=duckdb_client).run()

    schema = dict(duckdb_client.execute("SELECT column_name, column_type FROM (DESCRIBE dqm_results)").fetchall())
    assert schema == {
        "DATE": "DATE",
        "METRIC_NAME": "VARCHAR",
        "TABLE": "VARCHAR",
        "IDENTIFIER": "VARCHAR",
        "COLUMN": "VARCHAR",
        "VALUE": "DOUBLE",
        "LOWER_THRESHOLD": "DOUBLE",
        "UPPER_THRESHOLD": "DOUBLE",
        "RESULT": "VARCHAR",
        "INSERT_TIMESTAMP": "TIMESTAMP",
    }


def test_persists_into_accessor_database(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """With an accessor, result_table resolves inside the accessor's database, like a check's table."""
    duckdb_client.execute("ATTACH ':memory:' AS warehouse")
    duckdb_client.execute(ORDERS.format(catalog="warehouse.main."))

    CheckExecutor(_config("", "warehouse"), duckdb_client=duckdb_client).run()

    assert duckdb_client.execute("SELECT count(*) FROM warehouse.main.dqm_results").fetchall() == [(2,)]
    tables = duckdb_client.execute("SELECT database_name FROM duckdb_tables() WHERE table_name = 'dqm_results'")
    assert tables.fetchall() == [("warehouse",)]


def test_persists_to_attached_file_with_own_connection(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """The CLI case: the executor's own connection writes results that outlive it in an attached file."""
    db_path = tmp_path / "warehouse.duckdb"
    setup = f"ATTACH '{db_path}' AS warehouse; {ORDERS.format(catalog='warehouse.main.')}"

    with caplog.at_level(logging.WARNING):
        executor = CheckExecutor(_config(setup, "warehouse"))
        executor.run()
        executor.duckdb_client.close()

    with duckdb.connect(str(db_path), read_only=True) as conn:
        assert conn.execute("SELECT count(*) FROM dqm_results").fetchall() == [(2,)]
    assert "in-memory database" not in caplog.text


def test_no_warning_for_attached_catalog_without_accessor(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """Without an accessor, `catalog.table` lands in the attached file, so there is nothing to warn about."""
    setup = f"ATTACH '{tmp_path / 'warehouse.duckdb'}' AS warehouse; {ORDERS.format(catalog='')}"

    with caplog.at_level(logging.WARNING):
        executor = CheckExecutor(_config(setup, "", result_table="warehouse.dqm_results"))
        executor.run()

    assert executor.duckdb_client.execute("SELECT count(*) FROM warehouse.main.dqm_results").fetchall() == [(2,)]
    assert "in-memory database" not in caplog.text


def test_warns_when_own_in_memory_results_would_be_lost(caplog: pytest.LogCaptureFixture) -> None:
    """Results written to an in-memory database the executor created are lost at exit, so warn."""
    with caplog.at_level(logging.WARNING):
        executor = CheckExecutor(_config(ORDERS.format(catalog=""), "memory"))
        executor.run()

    assert "in-memory database" in caplog.text
    assert executor.duckdb_client.execute("SELECT count(*) FROM dqm_results").fetchall() == [(2,)]


def test_no_warning_for_callers_in_memory_connection(
    duckdb_client: duckdb.DuckDBPyConnection,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A caller-provided connection can still read in-memory results, so there is nothing to warn about."""
    duckdb_client.execute(ORDERS.format(catalog=""))
    with caplog.at_level(logging.WARNING):
        CheckExecutor(_config("", "memory"), duckdb_client=duckdb_client).run()

    assert "in-memory database" not in caplog.text


def test_identifier_column_name(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """With identifier_format column_name, the identifier column is named after the filter column."""
    duckdb_client.execute(ORDERS.format(catalog=""))
    CheckExecutor(_config("", "", identifier_format="column_name"), duckdb_client=duckdb_client).run()

    assert duckdb_client.execute('SELECT DISTINCT "SHOP" FROM dqm_results').fetchall() == [("SHOP01",)]


def test_missing_data_is_persisted_as_one_row_per_table_and_date(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Missing-data records of several checks and identifiers are written as one FAIL row listing the identifiers."""
    duckdb_client.execute(ORDERS.format(catalog=""))

    def bundle(shop: str) -> dict:
        return {
            "name": shop,
            "defaults": {
                "table": "orders",
                "filters": {"shop": {"column": "shop", "value": shop, "type": "identifier"}},
            },
            "checks": [
                {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
                {"check_type": "NullRatioCheck", "check_column": "i", "upper_threshold": 0},
            ],
        }

    config = Config.model_validate(
        {
            "name": "persist",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {
                "result_table": "dqm_results",
                "filters": {"d": {"column": "d", "value": "2024-01-01", "type": "date"}},
            },
            "check_bundles": [bundle("SHOP01"), bundle("SHOP98"), bundle("SHOP99")],
        },
    )

    CheckExecutor(config, duckdb_client=duckdb_client).run()

    rows = duckdb_client.execute(
        'SELECT "METRIC_NAME", "TABLE", "IDENTIFIER", "COLUMN", "VALUE", "RESULT" FROM dqm_results ORDER BY ALL',
    ).fetchall()
    assert rows == [
        ("data_exists", "orders", "shop=SHOP98, shop=SHOP99", None, None, "FAIL"),
        ("i_null_ratio", "orders", "shop=SHOP01", "i", 0.0, "SUCCESS"),
        ("row_count", "orders", "shop=SHOP01", "*", 5.0, "SUCCESS"),
    ]


def _result(**overrides: object) -> dict:
    return {
        "DATE": "2024-01-01",
        "METRIC_NAME": "row_count",
        "IDENTIFIER": "ALL",
        "TABLE": "orders",
        "COLUMN": "*",
        "VALUE": 5.0,
        "LOWER_THRESHOLD": -math.inf,
        "UPPER_THRESHOLD": math.inf,
        "RESULT": "SUCCESS",
    } | overrides


def test_values_are_bound_not_formatted(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Quotes and NULLs in result values are stored as-is because rows are inserted with bound parameters."""
    executor = CheckExecutor(_config("", ""), duckdb_client=duckdb_client)
    executor.result_dicts = [_result(IDENTIFIER="shop=O'Brien", TABLE='weird"table', COLUMN=None, VALUE=None)]

    executor.load_to_database()

    rows = duckdb_client.execute('SELECT "IDENTIFIER", "TABLE", "COLUMN", "VALUE" FROM dqm_results').fetchall()
    assert rows == [("shop=O'Brien", 'weird"table', None, None)]


@pytest.mark.parametrize("exists", [False, True], ids=["new table", "existing table"])
def test_bigquery_sql(monkeypatch: pytest.MonkeyPatch, exists: bool) -> None:  # noqa: FBT001
    """BigQuery results are written through BigQuery with typed columns and escaped literals.

    Inserted first, and the table created only if BigQuery doesn't find it: an account that may only insert into it
    may not create tables (https://github.com/ottogroup/koality/issues/331).
    """
    executor = CheckExecutor(_config("", "", result_table="dqm.results"))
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
    executor.result_dicts = [_result(IDENTIFIER="shop=O'Brien")]
    queries: list[str] = []
    created = exists

    def fake_query(_: BigQueryBackend, sql: str) -> None:
        nonlocal created
        queries.append(sql)
        if sql.startswith("CREATE"):
            created = True
        elif not created:
            msg = "Not found: Table koality:dqm.results was not found in location US"
            raise duckdb.BinderException(msg)

    monkeypatch.setattr(BigQueryBackend, "query", fake_query)

    executor.load_to_database()

    if exists:
        (insert,) = queries
        assert insert.startswith("INSERT INTO `dqm.results`")
        return
    first_insert, create, insert = queries
    assert first_insert == insert
    assert create.startswith("CREATE TABLE IF NOT EXISTS `dqm.results` (")
    assert "`TABLE` STRING" in create
    assert "`VALUE` FLOAT64" in create
    assert "`LOWER_THRESHOLD` FLOAT64" in create
    assert insert.startswith("INSERT INTO `dqm.results` (`DATE`, `METRIC_NAME`, `TABLE`, `IDENTIFIER`,")
    assert r"'shop=O\'Brien'" in insert
    assert "CAST('-Infinity' AS FLOAT64)" in insert
    assert "CAST('+Infinity' AS FLOAT64)" in insert


@pytest.mark.parametrize(
    ("table", "reference"),
    [("dqm.koality-results", "`dqm.koality-results`"), ('"dqm".results', "`dqm`.`results`")],
    ids=["dash", "double-quoted part"],
)
def test_bigquery_quotes_result_table_as_a_check_s_table(
    monkeypatch: pytest.MonkeyPatch,
    table: str,
    reference: str,
) -> None:
    """Written, created and read in backticks, as a check's table (https://github.com/ottogroup/koality/issues/554)."""
    backend = BigQueryBackend(duckdb.connect(), "bq", None)
    queries: list[str] = []

    def fake_query(_: BigQueryBackend, sql: str) -> duckdb.DuckDBPyRelation:
        queries.append(sql)
        if sql.startswith("INSERT") and len(queries) == 1:
            raise duckdb.BinderException(MISSING_TABLE)
        return duckdb.connect().sql("SELECT 1 WHERE false")

    monkeypatch.setattr(BigQueryBackend, "query", fake_query)

    backend.write_results(table, [_result()], "IDENTIFIER", dt.datetime(2024, 1, 1, tzinfo=dt.UTC))
    backend.read_results(table, "IDENTIFIER", ["row_count"], (dt.date(2024, 1, 1), dt.date(2024, 1, 8)))

    assert backend.table_ref(table) == reference
    insert, create, _, read = queries
    assert insert.startswith(f"INSERT INTO {reference} (")
    assert create.startswith(f"CREATE TABLE IF NOT EXISTS {reference} (")
    assert f" FROM {reference} WHERE " in read


def test_bigquery_insert_error_repeating_a_value_creates_no_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """An insert error whose text repeats a value like "Table not found" isn't a missing table, so none is created."""
    executor = CheckExecutor(_config("", "", result_table="dqm.results"))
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
    executor.result_dicts = [_result(IDENTIFIER="shop=Table not found")]
    queries: list[str] = []

    def fake_query(_: BigQueryBackend, sql: str) -> None:
        queries.append(sql)
        msg = "Conversion Error: Could not convert string 'shop=Table not found' to DATE"
        raise duckdb.ConversionException(msg)

    monkeypatch.setattr(BigQueryBackend, "query", fake_query)

    with pytest.raises(DatabaseError, match="Could not insert rows"):
        executor.load_to_database()

    assert [query.split(" ", 1)[0] for query in queries] == ["INSERT"]


def test_failed_insert_persists_nothing(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """All rows are inserted in one statement, so a row that can't be stored leaves no partial results."""
    executor = CheckExecutor(_config("", ""), duckdb_client=duckdb_client)
    executor.result_dicts = [_result(), _result(DATE="not-a-date")]

    with pytest.raises(DatabaseError):
        executor.load_to_database()

    assert duckdb_client.execute("SELECT count(*) FROM dqm_results").fetchall() == [(0,)]


@pytest.mark.parametrize("result_table", ['"unbalanced', "a.b.c.d"])
def test_invalid_result_table(duckdb_client: duckdb.DuckDBPyConnection, result_table: str) -> None:
    """A malformed result_table is rejected when the executor is created, before any check runs."""
    with pytest.raises(KoalityError, match="Invalid result_table"):
        CheckExecutor(_config("", "", result_table=result_table), duckdb_client=duckdb_client)


MISSING_TABLE = "Not found: Table koality:dqm.results was not found in location US"


@pytest.mark.parametrize(
    ("failing", "message"),
    [
        ("CREATE", "Could not create table dqm.results, which inserting rows didn't find"),
        ("second INSERT", "Could not insert rows into table dqm.results"),
    ],
)
def test_bigquery_a_failure_after_a_missing_table_is_reported(
    monkeypatch: pytest.MonkeyPatch,
    failing: str,
    message: str,
) -> None:
    """Creating the table the insert didn't find, or inserting again, fails with what failed."""
    backend = BigQueryBackend(duckdb.connect(), "bq", None)
    inserts = 0

    def fake_query(_: BigQueryBackend, sql: str) -> None:
        nonlocal inserts
        if sql.startswith("INSERT"):
            inserts += 1
            if inserts == 1:
                raise duckdb.BinderException(MISSING_TABLE)
            if failing == "second INSERT":
                msg = "Access Denied"
                raise duckdb.IOException(msg)
        elif failing == "CREATE":
            msg = "Access Denied: Permission bigquery.tables.create denied"
            raise duckdb.IOException(msg)

    monkeypatch.setattr(BigQueryBackend, "query", fake_query)

    with pytest.raises(DatabaseError, match=message):
        backend.write_results("dqm.results", [_result()], "IDENTIFIER", dt.datetime(2024, 1, 1, tzinfo=dt.UTC))


@pytest.mark.parametrize(
    ("error", "history"),
    [(duckdb.BinderException(MISSING_TABLE), []), (duckdb.IOException("Access Denied"), None)],
    ids=["no table yet", "another error"],
)
def test_bigquery_history_of_a_missing_result_table_is_empty(
    monkeypatch: pytest.MonkeyPatch,
    error: duckdb.Error,
    history: list | None,
) -> None:
    """Before the first run wrote results there is no history; another error is reported."""
    backend = BigQueryBackend(duckdb.connect(), "bq", None)

    def fake_query(_: BigQueryBackend, __: str) -> None:
        raise error

    monkeypatch.setattr(BigQueryBackend, "query", fake_query)
    dates = (dt.date(2024, 1, 1), dt.date(2024, 1, 8))

    if history is None:
        with pytest.raises(DatabaseError, match="Could not read the history"):
            backend.read_results("dqm.results", "IDENTIFIER", ["row_count"], dates)
    else:
        assert backend.read_results("dqm.results", "IDENTIFIER", ["row_count"], dates) == history


def _read_only_source(tmp_path: Path) -> str:
    """Return a database_setup attaching a DuckDB file with `orders` as `src`, READ_ONLY, and `results` writable."""
    path = tmp_path / "source.duckdb"
    with duckdb.connect(str(path)) as client:
        client.execute(ORDERS.format(catalog=""))
    return f"ATTACH '{path}' AS src (READ_ONLY); ATTACH ':memory:' AS results;"


@pytest.mark.parametrize("name", ["result_table", "keys_table"])
def test_a_table_in_a_read_only_database_fails_before_the_checks_query_it(tmp_path: Path, name: str) -> None:
    """Not after every check ran (https://github.com/ottogroup/koality/issues/552); validate --connect finds it."""
    tables = {"result_table": "results.main.dqm_results", name: "dqm_table"}
    config = _config(_read_only_source(tmp_path), "src", **tables)
    executor = CheckExecutor(config, send_alerts=False)
    queries: list[str] = []
    original = executor.backend.query
    executor.backend.query = lambda sql: queries.append(sql) or original(sql)  # ty: ignore[invalid-assignment]

    with pytest.raises(DatabaseError, match=f"{name} 'dqm_table': its database 'src' is attached read-only"):
        executor.run()

    # Only result_table's columns were looked up
    assert not [query for query in queries if "orders" in query]
    assert executor.result_dicts == []
    assert [problem.split(":")[0] for problem in executor.find_missing_columns()] == [f"{name} 'dqm_table'"]


def test_a_table_in_another_writable_database_is_written(tmp_path: Path) -> None:
    """As the hint says: named as catalog.schema.table in a database attached for writing."""
    config = _config(_read_only_source(tmp_path), "src", "results.main.dqm_results")
    executor = CheckExecutor(config, send_alerts=False)

    assert executor.find_missing_columns() == []
    executor.run()

    assert executor.duckdb_client.execute("SELECT COUNT(*) FROM results.main.dqm_results").fetchone() == (2,)


def test_a_result_table_only_read_may_be_read_only(tmp_path: Path) -> None:
    """Without persist_results, result_table is only read (e.g. by adaptive thresholds), so it isn't refused."""
    executor = CheckExecutor(_config(_read_only_source(tmp_path), "src"), send_alerts=False)
    executor.persist_results = False

    assert executor.find_missing_columns() == []
    executor.run()


def test_a_result_table_in_a_missing_schema_fails_before_the_checks(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """Also a catalog that isn't attached (https://github.com/ottogroup/koality/issues/552)."""
    duckdb_client.execute(ORDERS.format(catalog=""))
    for result_table, missing in (("nope.dqm_results", "nope"), ("nocat.main.dqm_results", "nocat.main")):
        executor = CheckExecutor(_config("", "", result_table), duckdb_client=duckdb_client, send_alerts=False)

        with pytest.raises(
            DatabaseError,
            match=rf"result_table '{result_table}': .*schema \"{missing}\" does not exist",
        ):
            executor.run()


def test_an_existing_result_table_without_the_identifier_column_fails_before_the_checks(
    duckdb_client: duckdb.DuckDBPyConnection,
) -> None:
    """E.g. after identifier_format changed (https://github.com/ottogroup/koality/issues/557); validate finds it."""
    duckdb_client.execute(ORDERS.format(catalog=""))
    CheckExecutor(_config("", ""), duckdb_client=duckdb_client).run()
    executor = CheckExecutor(_config("", "", identifier_format="column_name"), duckdb_client=duckdb_client)

    with pytest.raises(
        DatabaseError,
        match=r"result_table 'dqm_results': has no column \"SHOP\", which the run writes",
    ):
        executor.run()

    # Fetched to the end, so that the connection takes other queries
    assert duckdb_client.execute("SELECT COUNT(*) FROM dqm_results").fetchall() == [(2,)]
    (problem,) = executor.find_missing_columns()
    assert "SHOP is the identifier's column under identifier_format: column_name" in problem
    # Its columns compare case-insensitively, as the database compares them
    duckdb_client.execute('ALTER TABLE dqm_results ADD COLUMN "shop" VARCHAR')
    assert executor.find_missing_columns() == []


def test_a_temp_table_of_the_result_table_s_name_isn_t_its_columns(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """The columns of the table the results are written to, not of a TEMP table a check's table would fall back to."""
    duckdb_client.execute(ORDERS.format(catalog=""))
    duckdb_client.execute("CREATE TEMP TABLE dqm_results AS SELECT 1 AS other")

    CheckExecutor(_config("", "memory"), duckdb_client=duckdb_client).run()

    assert duckdb_client.execute("SELECT COUNT(*) FROM memory.main.dqm_results").fetchone() == (2,)


def test_a_struct_fields_identifier_column_as_bigquery_writes_it(
    duckdb_client: duckdb.DuckDBPyConnection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BigQuery writes `META.SHOP` as `META_SHOP` (https://github.com/ottogroup/koality/issues/472), not missing."""
    executor = CheckExecutor(_config("", ""), duckdb_client=duckdb_client)
    monkeypatch.setattr(type(executor.backend), "write_target_columns", lambda *_: ["DATE", "META_SHOP"])

    missing = executor._missing_columns  # noqa: SLF001

    backend = executor.backend

    assert missing(backend, "dqm_results", ["DATE", "META.SHOP"], "META.SHOP") is None
    assert '"VALUE"' in (missing(backend, "dqm_results", ["DATE", "META.SHOP", "VALUE"], "META.SHOP") or "")


def test_the_result_accessor_s_database_is_checked(tmp_path: Path) -> None:
    """Not database_accessor's (https://github.com/ottogroup/koality/issues/561), read-only or not."""
    setup = _read_only_source(tmp_path)
    assert (
        CheckExecutor(_config(setup, "src", result_accessor="results"), send_alerts=False).find_missing_columns() == []
    )

    path = tmp_path / "results.duckdb"
    duckdb.connect(str(path)).close()
    setup += f" ATTACH '{path}' AS readonly_results (READ_ONLY);"
    executor = CheckExecutor(_config(setup, "src", result_accessor="readonly_results"), send_alerts=False)

    (problem,) = executor.find_missing_columns()
    assert "its database 'readonly_results' is attached read-only" in problem


def test_identifiers_of_other_operators_are_their_own_results(duckdb_client: duckdb.DuckDBPyConnection) -> None:
    """A check of `shop != 'SHOP01'` or `shop IN (...)` isn't stored as one of `shop = 'SHOP01'`.

    https://github.com/ottogroup/koality/issues/608
    """
    duckdb_client.execute(
        "CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d, i, ['SHOP01', 'SHOP02', 'SHOP03'][i % 3 + 1] AS shop "
        "FROM range(6) t(i);",
    )
    conditions = [
        {"value": "SHOP01"},
        {"value": "SHOP01", "operator": "!="},
        {"value": ["SHOP02", "SHOP01"], "operator": "IN"},
        {"value": "SHOP0%", "operator": "LIKE"},
    ]
    config = Config.model_validate(
        {
            "name": "persist",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {
                "result_table": "dqm_results",
                "filters": {"d": {"column": "d", "value": "2024-01-01", "type": "date"}},
            },
            "check_bundles": [
                {
                    "name": "orders",
                    "defaults": {"table": "orders", "check_type": "CountCheck", "check_column": "*"},
                    "checks": [
                        {"lower_threshold": 1, "filters": {"shop": {"column": "shop", "type": "identifier", **c}}}
                        for c in conditions
                    ],
                },
            ],
        },
    )

    CheckExecutor(config, duckdb_client=duckdb_client).run()

    rows = duckdb_client.execute('SELECT "IDENTIFIER", "VALUE" FROM dqm_results ORDER BY ALL').fetchall()
    assert rows == [
        ("shop IN (SHOP01, SHOP02)", 4),
        ("shop LIKE SHOP0%", 6),
        ("shop!=SHOP01", 4),
        ("shop=SHOP01", 2),
    ]


@pytest.mark.parametrize("column_type", ["TIMESTAMPTZ", "TIMESTAMPTZ_NS", "TIMESTAMP"])
@pytest.mark.parametrize("time_zone", ["America/Los_Angeles", "Asia/Kolkata", "UTC"])
def test_insert_timestamp_is_the_runs_instant_in_any_session_time_zone(column_type: str, time_zone: str) -> None:
    """Also into a TIMESTAMP WITH TIME ZONE, and read back so (https://github.com/ottogroup/koality/issues/684)."""
    setup = (
        "ATTACH ':memory:' AS res;"
        'CREATE TABLE res.results ("DATE" DATE, METRIC_NAME VARCHAR, "TABLE" VARCHAR, IDENTIFIER VARCHAR, '
        '"COLUMN" VARCHAR, "VALUE" DOUBLE, LOWER_THRESHOLD DOUBLE, UPPER_THRESHOLD DOUBLE, RESULT VARCHAR, '
        f"INSERT_TIMESTAMP {column_type});"
        f"{ORDERS.format(catalog='')}"
        f"SET TimeZone = '{time_zone}';"
    )
    executor = CheckExecutor(_config(setup, "", "res.main.results"), send_alerts=False)
    try:
        executor.run()
        run_at = executor.written_insert_timestamp
        assert run_at is not None
        conn = executor.duckdb_client
        # As naive UTC: a TIMESTAMPTZ in Python needs zoneinfo, which Windows has no database of
        written = conn.execute(
            "SELECT DISTINCT timezone('UTC', INSERT_TIMESTAMP) FROM res.results"
            if column_type != "TIMESTAMP"
            else "SELECT DISTINCT INSERT_TIMESTAMP FROM res.results",
        ).fetchall()
        history = executor.backend.read_results(
            "res.main.results",
            "IDENTIFIER",
            ["row_count"],
            (dt.date(2024, 1, 1), dt.date(2024, 1, 2)),
        )
    finally:
        executor.duckdb_client.close()

    utc = run_at.astimezone(dt.UTC).replace(tzinfo=None)
    assert written == [(utc,)]
    assert [row["INSERT_TIMESTAMP"] for row in history] == [utc]
