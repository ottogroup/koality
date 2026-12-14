# Copyright (c) 2026 koality maintainers
"""SchemaCheck on a table in DuckDB itself and on a fetched one."""

from typing import Any

import duckdb
import pytest

from koality.backends import DuckDBBackend
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.explain import explain, to_text
from koality.models import Config

pytestmark = pytest.mark.integration

ORDERS = """
CREATE TABLE {p}orders (
    d DATE, order_id BIGINT, "Shop" VARCHAR, amount DECIMAL(18, 2), info STRUCT(shop VARCHAR, line INTEGER)
);
"""


def _config(accessor: str, *checks: dict[str, Any]) -> Config:
    return Config.model_validate(
        {
            "name": "schema",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"table": "orders", "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}},
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the column types)."""
    return request.param


def _connect(accessor: str) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(ORDERS.format(p=f"{accessor}." if accessor else ""))
    return conn


def _run(accessor: str, *checks: dict[str, Any]) -> list[dict]:
    return CheckExecutor(_config(accessor, *checks), duckdb_client=_connect(accessor), send_alerts=False).run()


@pytest.mark.parametrize(
    ("expected", "value"),
    [
        # Names ignore case, types case and spaces
        (
            {
                "ORDER_ID": "bigint",
                "shop": "VARCHAR",
                "amount": "DECIMAL(18, 2)",
                "info": "struct(shop varchar, line integer)",
            },
            0,
        ),
        # Another type, another decimal scale, a missing column; the table's other columns don't count
        ({"order_id": "INTEGER", "amount": "DECIMAL(18,3)", "nope": "VARCHAR"}, 3),
    ],
)
def test_values(accessor: str, expected: dict[str, str], value: int) -> None:
    """The value counts the expected columns missing or of another type; a day without rows isn't missing data."""
    (result,) = _run(accessor, {"check_type": "SchemaCheck", "expected": expected, "upper_threshold": 0})

    assert (result["METRIC_NAME"], result["VALUE"], result["DATE"]) == ("schema_mismatches", value, "2024-01-10")
    assert result["RESULT"] == ("SUCCESS" if value == 0 else "FAIL")


def test_diagnostics(accessor: str) -> None:
    """A failed check lists the columns missing (without an actual type) or of another type, in expected's order."""
    (result,) = _run(
        accessor,
        {
            "check_type": "SchemaCheck",
            "expected": {"nope": "VARCHAR", "order_id": "BIGINT", "shop": "INTEGER"},
            "upper_threshold": 0,
            "diagnostics": True,
        },
    )

    assert result["DIAGNOSTICS"] == {
        "description": "Columns missing or of another type (expected type, actual type)",
        "rows": [
            {"column": "nope", "expected_type": "VARCHAR", "actual_type": None},
            {"column": "shop", "expected_type": "INTEGER", "actual_type": "VARCHAR"},
        ],
    }


@pytest.mark.parametrize(
    ("options", "value", "description", "others"),
    [
        # Each column not expected counts, in the order of their names
        (
            {"allow_extra_columns": False},
            4,
            "Columns missing, of another type or unexpected (expected type, actual type)",
            [("amount", "DECIMAL(18,2)"), ("d", "DATE"), ("info", "STRUCT(shop VARCHAR, line INTEGER)")],
        ),
        # Only the forbidden ones, their names ignoring case; a forbidden column the table lacks doesn't count
        (
            {"forbidden": ["AMOUNT", "i?fo", "email"]},
            3,
            "Columns missing, of another type or forbidden (expected type, actual type)",
            [("amount", "DECIMAL(18,2)"), ("info", "STRUCT(shop VARCHAR, line INTEGER)")],
        ),
        # A name with wildcards doesn't forbid the expected columns it matches (order_id, shop)
        (
            {"forbidden": ["*o*"]},
            3,
            "Columns missing, of another type or forbidden (expected type, actual type)",
            [("amount", "DECIMAL(18,2)"), ("info", "STRUCT(shop VARCHAR, line INTEGER)")],
        ),
        # A forbidden column that isn't expected either counts once
        (
            {"allow_extra_columns": False, "forbidden": ["amount"]},
            4,
            "Columns missing, of another type or unexpected (expected type, actual type)",
            [("amount", "DECIMAL(18,2)"), ("d", "DATE"), ("info", "STRUCT(shop VARCHAR, line INTEGER)")],
        ),
    ],
)
def test_unexpected_and_forbidden_columns(
    accessor: str,
    options: dict[str, Any],
    value: int,
    description: str,
    others: list[tuple[str, str]],
) -> None:
    """Other columns count without allow_extra_columns or when forbidden (https://github.com/ottogroup/koality/issues/540).

    The diagnostics list them after the expected ones, without an expected type.
    """
    (result,) = _run(
        accessor,
        {
            "check_type": "SchemaCheck",
            "expected": {"order_id": "BIGINT", "shop": "INTEGER"},
            "upper_threshold": 0,
            "diagnostics": True,
            **options,
        },
    )

    assert (result["VALUE"], result["RESULT"]) == (value, "FAIL")
    assert result["DIAGNOSTICS"] == {
        "description": description,
        "rows": [
            {"column": "shop", "expected_type": "INTEGER", "actual_type": "VARCHAR"},
            *({"column": column, "expected_type": None, "actual_type": type_} for column, type_ in others),
        ],
    }


def test_pseudo_columns_are_not_unexpected(monkeypatch: pytest.MonkeyPatch) -> None:
    """A backend's pseudo-columns (e.g. BigQuery's _PARTITIONTIME) are neither unexpected nor forbidden."""
    monkeypatch.setattr(DuckDBBackend, "pseudo_columns", frozenset({"D", "INFO"}))
    expected = {"order_id": "BIGINT", "shop": "VARCHAR", "amount": "DECIMAL(18,2)"}

    (strict, forbidding) = _run(
        "src",
        {"check_type": "SchemaCheck", "expected": expected, "allow_extra_columns": False, "upper_threshold": 0},
        {
            "check_type": "SchemaCheck",
            "expected": expected,
            "forbidden": ["d", "i*"],
            "upper_threshold": 0,
            "metric_name": "forbidden_schema",
        },
    )

    assert (strict["VALUE"], forbidding["VALUE"]) == (0, 0)


def test_checks_of_a_table_share_its_column_types() -> None:
    """With a database_accessor, the column types of a table are fetched once for all of its schema checks."""
    checks = [
        {"check_type": "SchemaCheck", "expected": {"order_id": "BIGINT"}, "upper_threshold": 0},
        {
            "check_type": "SchemaCheck",
            "expected": {"nope": "BIGINT"},
            "upper_threshold": 0,
            "monitor_only": True,
            "metric_name": "nope_schema",
        },
    ]
    executor = CheckExecutor(_config("src", *checks), duckdb_client=_connect("src"), send_alerts=False)

    results = executor.run()

    assert [result["VALUE"] for result in results] == [0, 1]
    assert {check.staged_table for check in executor.checks} == {"koality_schema_0"}


def test_a_missing_table() -> None:
    """In DuckDB itself, a missing table fails as table_exists; fetched, it fails the run, as for other checks."""
    check = {"check_type": "SchemaCheck", "table": "returns", "expected": {"a": "INTEGER"}, "upper_threshold": 0}

    (result,) = _run("", check)
    assert (result["METRIC_NAME"], result["RESULT"]) == ("table_exists", "FAIL")

    executor = CheckExecutor(_config("src", check), duckdb_client=_connect("src"), send_alerts=False)
    with pytest.raises(Exception, match="column types of returns"):
        executor.run()


def test_an_interruption_a_backend_wraps_stops_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """As it is, not as a failure to load the column types (https://github.com/ottogroup/koality/issues/618)."""
    check = {"check_type": "SchemaCheck", "expected": {"a": "INTEGER"}, "upper_threshold": 0}
    executor = CheckExecutor(_config("src", check), duckdb_client=_connect("src"), send_alerts=False)

    def interrupted(_self: DuckDBBackend, _table: str) -> dict[str, str]:
        msg = "Could not read the types"
        raise DatabaseError(msg) from duckdb.InterruptException("INTERRUPT Error: Interrupted!")

    monkeypatch.setattr(DuckDBBackend, "column_types", interrupted)

    with pytest.raises(DatabaseError, match=r"^Could not read the types$") as raised:
        executor.run()
    assert isinstance(raised.value.__cause__, duckdb.InterruptException)


@pytest.mark.parametrize(
    ("error", "stops"),
    [
        (duckdb.BinderException('Binder Error: Referenced column "status" not found'), False),
        (duckdb.IOException("IO Error: Connection refused"), True),
        (DatabaseError("Could not read the types"), True),
    ],
    ids=["an error of the SQL", "a lost connection", "another error"],
)
def test_a_failed_lookup_of_the_column_types(monkeypatch: pytest.MonkeyPatch, error: Exception, stops: bool) -> None:  # noqa: FBT001
    """As a fetch's error: of the SQL (e.g. a view that no longer binds) the checks', another the run's.

    It stopped the run whatever it was (https://github.com/ottogroup/koality/issues/767).
    """
    checks = [
        {"check_type": "SchemaCheck", "expected": {"a": "INTEGER"}, "upper_threshold": 0},
        {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 0},
    ]
    executor = CheckExecutor(_config("src", *checks), duckdb_client=_connect("src"), send_alerts=False)

    def failing(_self: DuckDBBackend, _table: str) -> dict[str, str]:
        raise error

    monkeypatch.setattr(DuckDBBackend, "column_types", failing)

    if stops:
        with pytest.raises(DatabaseError, match="Failed to load the column types of orders"):
            executor.run()
        return
    executor.run()
    # The count's table has no rows of the day
    assert [check.status for check in executor.checks] == ["ERROR", "FAIL"]
    assert "the column types of orders couldn't be fetched: Binder Error" in str(executor.checks[0].message)


def test_explain_fetches_no_rows() -> None:
    """With a database_accessor, explain lists no fetch query for the table, and the check reads the staged types."""
    explanation = explain(
        _config("src", {"check_type": "SchemaCheck", "expected": {"a": "INTEGER"}, "upper_threshold": 0}),
    )

    assert explanation["fetch_queries"] == []
    assert "koality_schema_0" in explanation["checks"][0]["query"]


def test_explain_shows_the_pseudo_columns_left_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """Explained, the query leaves out the backend's pseudo-columns as the run does."""
    monkeypatch.setattr(DuckDBBackend, "pseudo_columns", frozenset({"_PARTITIONTIME"}))
    check = {"check_type": "SchemaCheck", "expected": {"a": "INTEGER"}, "allow_extra_columns": False}

    explanation = explain(_config("src", {**check, "upper_threshold": 0}))

    assert "NOT IN ('_PARTITIONTIME')" in explanation["checks"][0]["query"]


@pytest.mark.parametrize("forbidden", ["KUNDE_İD", "kunde_*", "ΣΟΣ", "σοσ", "?Ο?"])  # noqa: RUF001
def test_a_forbidden_name_is_lower_cased_as_duckdb_lower_cases_the_columns(accessor: str, forbidden: str) -> None:
    """Both sides by DuckDB's LOWER, which differs from Python's lower() for İ or a final Σ.

    https://github.com/ottogroup/koality/issues/645
    """
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    table = f"{accessor}.orders" if accessor else "orders"
    conn.execute(f'CREATE TABLE {table} (d DATE, "KUNDE_İD" INTEGER, "ΣΟΣ" INTEGER)')
    check = {"check_type": "SchemaCheck", "expected": {"d": "DATE"}, "forbidden": [forbidden], "upper_threshold": 0}

    (result,) = CheckExecutor(_config(accessor, check), duckdb_client=conn, send_alerts=False).run()

    assert (result["VALUE"], result["RESULT"]) == (1, "FAIL")


def _previous_run(conn: duckdb.DuckDBPyConnection, accessor: str, **check: Any) -> dict:  # noqa: ANN401
    """Run a SchemaCheck with `expected: previous`, its columns kept in dqm_schemas, the results in dqm_results."""
    config = Config.model_validate(
        {
            "name": "schema",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "orders",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                "result_table": "dqm_results",
                "schema_table": "dqm_schemas",
            },
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [{"check_type": "SchemaCheck", "expected": "previous", "upper_threshold": 0, **check}],
                },
            ],
        },
    )
    with CheckExecutor(config, duckdb_client=conn, send_alerts=False) as executor:
        (result,) = executor.run()
        result["message"] = executor.checks[0].message
    return result


def test_expected_previous_counts_the_changes_since_the_last_run(accessor: str) -> None:
    """The first run has nothing to compare with; then a dropped, a retyped and an added column count, once.

    https://github.com/ottogroup/koality/issues/631
    """
    conn = _connect(accessor)
    table = f"{accessor}.orders" if accessor else "orders"

    assert _previous_run(conn, accessor)["VALUE"] == 0
    assert _previous_run(conn, accessor)["VALUE"] == 0
    conn.execute(f'ALTER TABLE {table} DROP "Shop"; ALTER TABLE {table} ALTER order_id TYPE INTEGER')
    conn.execute(f"ALTER TABLE {table} ADD returned BOOLEAN")

    changed = _previous_run(conn, accessor, diagnostics=True)

    assert (changed["VALUE"], changed["RESULT"]) == (3, "FAIL")
    assert changed["DIAGNOSTICS"] == {
        "description": "Columns changed since the last run (type then, type now)",
        "rows": [
            {"column": "order_id", "expected_type": "BIGINT", "actual_type": "INTEGER"},
            {"column": "Shop", "expected_type": "VARCHAR", "actual_type": None},
            {"column": "returned", "expected_type": None, "actual_type": "BOOLEAN"},
        ],
    }
    # Compared with the changed columns from then on
    assert _previous_run(conn, accessor)["VALUE"] == 0
    schemas = f"{accessor}.dqm_schemas" if accessor else "dqm_schemas"
    (written,) = conn.execute(f"SELECT KEYS FROM {schemas} ORDER BY INSERT_TIMESTAMP DESC LIMIT 1").fetchone()  # noqa: S608
    assert '"returned": "BOOLEAN"' in written


@pytest.mark.parametrize(
    ("on", "value"),
    [(["removed"], 1), (["added"], 1), (["retyped"], 1), (["added", "removed"], 2)],
)
def test_on_picks_the_changes_that_count(on: list[str], value: int) -> None:
    """A column dropped, one added and one retyped: each counts by `on`."""
    conn = _connect("")
    _previous_run(conn, "")
    conn.execute('ALTER TABLE orders DROP "Shop"; ALTER TABLE orders ADD returned BOOLEAN')
    conn.execute("ALTER TABLE orders ALTER order_id TYPE INTEGER")

    assert _previous_run(conn, "", on=on)["VALUE"] == value


def test_a_missing_table_keeps_the_last_columns() -> None:
    """A check that found no table writes no columns, so the next run compares with those before."""
    conn = _connect("")
    _previous_run(conn, "")
    conn.execute("ALTER TABLE orders RENAME TO kept")

    assert _previous_run(conn, "")["METRIC_NAME"] == "table_exists"
    conn.execute("ALTER TABLE kept RENAME TO orders")
    conn.execute("ALTER TABLE orders ADD returned BOOLEAN")

    assert _previous_run(conn, "")["VALUE"] == 1
    assert conn.execute("SELECT count(*) FROM dqm_schemas").fetchone() == (2,)


def test_schema_table_that_cant_be_read_stops_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Rather than compare with nothing, as adaptive thresholds' history."""
    conn = _connect("")

    def fail(*_: object, **__: object) -> list[dict]:
        msg = "permission denied"
        raise DatabaseError(msg)

    monkeypatch.setattr(DuckDBBackend, "read_latest", fail)

    with pytest.raises(DatabaseError, match="permission denied"):
        _previous_run(conn, "")


@pytest.mark.parametrize(
    ("check", "defaults", "message"),
    [
        ({"expected": "previous"}, {}, "set defaults.schema_table"),
        ({"expected": {"a": "INTEGER"}, "on": ["added"]}, {"schema_table": "s"}, "on .* is for expected: previous"),
        ({"expected": "previous", "on": ["renamed"]}, {"schema_table": "s"}, "on"),
        ({"expected": "previous"}, {"schema_table": "k", "keys_table": "K"}, "can't be result_table or keys_table"),
        ({"expected": "previous"}, {"schema_table": "r", "result_table": "R"}, "can't be result_table or keys_table"),
    ],
)
def test_expected_previous_config(check: dict, defaults: dict, message: str) -> None:
    """It needs schema_table, which is a table of its own; `on` is its option."""
    with pytest.raises(ValueError, match=message):
        Config.model_validate(
            {
                "name": "schema",
                "database_setup": "",
                "database_accessor": "",
                "defaults": {"table": "orders", **defaults},
                "check_bundles": [
                    {"name": "b", "checks": [{"check_type": "SchemaCheck", "upper_threshold": 0, **check}]},
                ],
            },
        )


def test_explain_says_where_the_previous_columns_come_from() -> None:
    """Its query, without a run, has none to compare with."""
    config = Config.model_validate(
        {
            "name": "schema",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "orders", "schema_table": "dqm_schemas"},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "SchemaCheck", "expected": "previous", "on": ["removed"], "upper_threshold": 0},
                    ],
                },
            ],
        },
    )

    (check,) = explain(config)["checks"]

    assert check["schema_changes"] == ["removed"]
    assert "the table's columns at the last run, from schema_table (the query shows none); counts those removed" in (
        to_text(explain(config))
    )


def test_columns_aren_t_kept_when_the_results_can_t_be_written(monkeypatch: pytest.MonkeyPatch) -> None:
    """A run again then compares with the columns before, so the change it found isn't lost."""
    conn = _connect("")
    _previous_run(conn, "")
    conn.execute("ALTER TABLE orders ADD returned BOOLEAN")

    def fail(*_: object, **__: object) -> None:
        msg = "disk full"
        raise DatabaseError(msg)

    with monkeypatch.context() as patch:
        patch.setattr(CheckExecutor, "load_to_database", fail)
        with pytest.raises(DatabaseError, match="disk full"):
            _previous_run(conn, "")

    assert _previous_run(conn, "")["VALUE"] == 1


def test_defaults_for_expected_columns_apply_to_expected_previous() -> None:
    """A bundle's allow_extra_columns and forbidden reach a check with expected: previous too: added and forbidden."""
    config = Config.model_validate(
        {
            "name": "schema",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "orders", "schema_table": "dqm_schemas"},
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"allow_extra_columns": False, "forbidden": ["email"]},
                    "checks": [
                        {"check_type": "SchemaCheck", "expected": {"d": "DATE"}, "upper_threshold": 0},
                        {"check_type": "SchemaCheck", "expected": "previous", "on": ["removed"], "upper_threshold": 0},
                    ],
                },
            ],
        },
    )

    assert config.check_bundles[0].checks[1].forbidden == ["email"]


def test_columns_that_can_t_be_written_are_logged_after_the_results(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The results are written, so the run goes through; the next run finds the change again."""
    conn = _connect("")
    _previous_run(conn, "")
    conn.execute("ALTER TABLE orders ADD returned BOOLEAN")

    def fail(*_: object, **__: object) -> None:
        msg = "permission denied"
        raise DatabaseError(msg)

    with monkeypatch.context() as patch:
        patch.setattr(DuckDBBackend, "write_keys", fail)
        assert _previous_run(conn, "")["VALUE"] == 1

    assert "Could not write the tables' columns to schema_table dqm_schemas" in caplog.text
    assert _previous_run(conn, "")["VALUE"] == 1
    assert conn.execute("SELECT count(*) FROM dqm_results").fetchone() == (3,)


def test_an_invalid_schema_table_fails_before_connecting() -> None:
    """As result_table and keys_table."""
    config = Config.model_validate(
        {
            "name": "schema",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "orders", "schema_table": "a.b.c.d"},
            "check_bundles": [
                {"name": "b", "checks": [{"check_type": "SchemaCheck", "expected": "previous", "upper_threshold": 0}]},
            ],
        },
    )

    with pytest.raises(Exception, match="schema_table"):
        CheckExecutor(config, duckdb_client=_connect(""), send_alerts=False)


def test_a_failed_lookup_at_a_source_in_its_own_sql_stops_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its errors don't tell what failed, and no check's SQL looks the types up (https://github.com/ottogroup/koality/issues/767)."""
    check = {"check_type": "SchemaCheck", "expected": {"a": "INTEGER"}, "upper_threshold": 0}
    executor = CheckExecutor(_config("src", check), duckdb_client=_connect("src"), send_alerts=False)
    executor.backend.parses_like_duckdb = False  # ty: ignore[invalid-assignment]

    def failing(_self: DuckDBBackend, _table: str) -> dict[str, str]:
        msg = "Binder Error: Access Denied: Table orders"
        raise duckdb.BinderException(msg)

    monkeypatch.setattr(DuckDBBackend, "column_types", failing)

    with pytest.raises(DatabaseError, match="Failed to load the column types of orders"):
        executor.run()
