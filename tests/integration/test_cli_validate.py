# Copyright (c) 2026 koality maintainers
"""Integration tests for `koality validate`: loading as `koality run` does, and checking tables and columns."""

from pathlib import Path

import duckdb
import pytest
import yaml
from click.testing import CliRunner

from koality.backends import DuckDBBackend
from koality.cli import EXIT_ERROR, EXIT_OK, cli
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

DATE_FILTER = {"d": {"column": "d", "value": "2024-01-01", "type": "date"}}


@pytest.fixture
def source(tmp_path: Path) -> Path:
    """Return a DuckDB file with an `orders` table (with a struct column) and a `shops` table."""
    path = tmp_path / "source.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute(
        "CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d, 'A' AS shop, 1.0 AS amount, {'channel': 'web'} AS info",
    )
    # Default filters also apply to a MatchRateCheck's right table, so shops needs the date column too
    conn.execute("CREATE TABLE shops AS SELECT DATE '2024-01-01' AS d, 'A' AS shop_code")
    conn.close()
    return path


def _write_config(tmp_path: Path, checks: list[dict], database_setup: str) -> Path:
    config_path = tmp_path / "checks.yaml"
    config = {
        "name": "validate",
        "database_setup": database_setup,
        "database_accessor": "src",
        # A threshold, as a check needs one that it can fail (see test_open_thresholds.py and test_config_warnings.py)
        "defaults": {"filters": DATE_FILTER, "upper_threshold": 0.9},
        "check_bundles": [{"name": "orders", "defaults": {"table": "orders"}, "checks": checks}],
    }
    config_path.write_text(yaml.safe_dump(config))
    return config_path


def _attach(source: Path) -> str:
    return f"ATTACH '{source}' AS src (READ_ONLY)"


def _problems(output: str) -> list[str]:
    """Return the problems `koality validate --connect` listed in `output`, without their dashes."""
    return [line.removeprefix("- ") for line in output.splitlines()[1:]]


def _validate(config_path: Path, *args: str) -> tuple[int, str]:
    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path), *args])
    return result.exit_code, result.output


def test_connect_passes_when_tables_and_columns_exist(tmp_path: Path, source: Path) -> None:
    """With --connect, a config whose tables and columns all exist is valid; a struct field is looked up by column."""
    config_path = _write_config(
        tmp_path,
        [
            {"check_type": "NullRatioCheck", "check_column": "amount"},
            {"check_type": "NullRatioCheck", "check_column": "info.channel"},
            {"check_type": "CountCheck", "check_column": "*"},
            {
                "check_type": "MatchRateCheck",
                "left_table": "orders",
                "right_table": "shops",
                "check_column": "shop",
                "join_columns_left": ["shop"],
                "join_columns_right": ["shop_code"],
                "filters_left": DATE_FILTER,
            },
        ],
        _attach(source),
    )

    exit_code, output = _validate(config_path, "--connect")

    assert (exit_code, output) == (
        EXIT_OK,
        f"Configuration '{config_path}' is valid, and its queries bind on its database.\n",
    )


def test_connect_reports_every_missing_table_and_column(tmp_path: Path, source: Path) -> None:
    """All missing tables and check, filter and join columns are reported at once, naming bundle and check.

    Each as the fetch of its rows fails at the source, for the check whose own rows fail it
    (https://github.com/ottogroup/koality/issues/650).
    """
    config_path = _write_config(
        tmp_path,
        [
            {"check_type": "NullRatioCheck", "check_column": "amout"},
            {"check_type": "CountCheck", "check_column": "*", "filters": {"x": {"column": "shop_id", "value": "A"}}},
            {"check_type": "CountCheck", "table": "returns", "check_column": "*"},
            {
                "check_type": "MatchRateCheck",
                "left_table": "orders",
                "right_table": "shops",
                "check_column": "shop",
                "join_columns": ["shop"],
                "filters_left": DATE_FILTER,
            },
        ],
        _attach(source),
    )

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    missing = "Binder Error: Referenced column {} not found in FROM clause! Candidate bindings: {}"
    assert _problems(output) == [
        "bundle 'orders', check 0 (NullRatioCheck): Failed to load data for table orders: "
        + missing.format('"amout"', '"amount"'),
        "bundle 'orders', check 1 (CountCheck): Failed to load data for table orders: "
        + missing.format('"shop_id"', '"shop"'),
        (
            "bundle 'orders', check 2 (CountCheck): Failed to load data for table returns: "
            'Catalog Error: Table with name returns does not exist! Did you mean "orders"?'
        ),
        "bundle 'orders', check 3 (MatchRateCheck): Failed to load data for table shops: "
        + missing.format('"shop"', '"shop_code"'),
    ]
    assert output.startswith(f"Error: Configuration '{config_path}' would fail when run:\n")


def test_connect_only_checks_columns_the_checks_read(tmp_path: Path) -> None:
    """Without an accessor, a naming-only identifier filter isn't read; a quoted column may contain a dot."""
    config_path = tmp_path / "checks.yaml"
    config = {
        "name": "validate",
        "database_setup": 'CREATE TABLE orders AS SELECT 1.0 AS "my.amount"',
        "database_accessor": "",
        "defaults": {
            "filters": {"shop": {"column": "shop_code", "type": "identifier", "value": "*"}},
            "upper_threshold": 0.9,
        },
        "check_bundles": [
            {
                "name": "orders",
                "defaults": {"table": "orders"},
                "checks": [{"check_type": "NullRatioCheck", "check_column": '"my.amount"'}],
            },
        ],
    }
    config_path.write_text(yaml.safe_dump(config))

    exit_code, output = _validate(config_path, "--connect")

    assert (exit_code, output) == (
        EXIT_OK,
        f"Configuration '{config_path}' is valid, and its queries bind on its database.\n",
    )


def test_a_column_with_an_unterminated_quote_is_reported_with_connect(tmp_path: Path, source: Path) -> None:
    """Not as the column it starts with (`amount`, `info`), which the run would fail on.

    https://github.com/ottogroup/koality/issues/599
    """
    checks = [
        {"check_type": "NullRatioCheck", "check_column": '"amount'},
        {"check_type": "CountCheck", "check_column": "*", "filters": {"x": {"column": 'info.channel"', "value": "A"}}},
        {"check_type": "CountCheck", "check_column": "*", "filters": {"x": {"column": '"shop', "value": "A"}}}
        | {"metric_name": "shops"},
    ]
    config_path = _write_config(tmp_path, checks, _attach(source))

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    fetch = "Failed to load data for table orders: Parser Error:"
    assert f"check 0 (NullRatioCheck): {fetch} unterminated quoted identifier" in output
    assert f'check 1 (CountCheck): {fetch} syntax error at or near "info_channel"' in output
    assert f'check 2 (CountCheck): {fetch} syntax error at or near "".""' in output


def test_a_quoted_name_and_more_is_reported_with_connect(tmp_path: Path, source: Path) -> None:
    """E.g. `"amount" x`, which the run would fail on too (https://github.com/ottogroup/koality/issues/599)."""
    config_path = _write_config(
        tmp_path,
        [{"check_type": "NullRatioCheck", "check_column": '"amount" x'}],
        _attach(source),
    )

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    assert 'check 0 (NullRatioCheck): query errored with Parser Error: syntax error at or near "x"' in output


def _write_direct_config(tmp_path: Path, checks: list[dict]) -> Path:
    """Write a config of `checks` on an `orders` table in DuckDB itself, which reads its columns as written."""
    config_path = _write_config(
        tmp_path,
        checks,
        "CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d, 1.0 AS amount, {'channel': 'web'} AS info, [1] AS l, "
        "'A' AS \"my col\"",
    )
    config = yaml.safe_load(config_path.read_text())
    config_path.write_text(yaml.safe_dump({**config, "database_accessor": ""}))
    return config_path


def test_an_expression_s_columns_are_looked_up_with_connect(tmp_path: Path) -> None:
    """Without an accessor, a filter's column may be an expression, which the run reads as written.

    The check's query is bound, not the expression looked up as a name (https://github.com/ottogroup/koality/issues/616,
    https://github.com/ottogroup/koality/issues/650).
    """

    def count(name: str, column: str) -> dict:
        return {
            "check_type": "CountCheck",
            "check_column": "*",
            "metric_name": name,
            "filters": {"x": {"column": column, "value": 1}},
        }

    checks = [
        {
            "check_type": "NullRatioCheck",
            "check_column": "amount",
            "filters": {"d": {**DATE_FILTER["d"], "column": '"d"::DATE'}},
        },
        {
            "check_type": "NullRatioCheck",
            "check_column": "amount",
            "metric_name": "amounts",
            "filters": {"d": {**DATE_FILTER["d"], "column": "CAST(d AS DATE)"}},
        },
        count("days", "date_diff('day', d, current_date)"),
        count("lists", "len(list_filter(l, lambda x: x > 0))"),
        count("channels", "info.channel || ''"),
        count("nopes", "CAST(nope AS DATE)"),
        count("nope_lists", "len(list_filter(nope, lambda x: x > 0))"),
        count("nope_channels", "nope.channel || ''"),
    ]
    config_path = _write_direct_config(tmp_path, checks)

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    missing = 'query errored with Binder Error: Referenced column "nope" not found in FROM clause!'
    assert _problems(output) == [
        f"bundle 'orders', check 5 (CountCheck): {missing} Candidate bindings: \"info\"",
        f"bundle 'orders', check 6 (CountCheck): {missing} Candidate bindings: \"info\"",
        (
            "bundle 'orders', check 7 (CountCheck): query errored with Binder Error: "
            'Referenced table "nope" not found! Candidate tables: "orders"'
        ),
    ]


def test_a_column_qualified_with_its_table_is_looked_up_with_connect(tmp_path: Path) -> None:
    """Without an accessor, DuckDB reads `orders.amount` as the table's column (https://github.com/ottogroup/koality/issues/621).

    And a CustomSqlCheck's `columns` entry the table has as written isn't SQL the run reads.
    """
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "filters": {"x": {"column": "orders.amount", "value": 1}}},
        {
            "check_type": "CountCheck",
            "check_column": "*",
            "filters": {"x": {"column": "main.orders.amount + 0", "value": 1}},
        }
        | {"metric_name": "positive"},
        {"check_type": "NullRatioCheck", "check_column": "orders.nope"},
        {"check_type": "CustomSqlCheck", "name": "v", "sql": "SELECT COUNT(*) FROM {table}", "columns": ["my col"]},
    ]
    config_path = _write_direct_config(tmp_path, checks)

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    assert _problems(output) == [
        (
            "bundle 'orders', check 2 (NullRatioCheck): query errored with Binder Error: "
            'Table "orders" does not have a column named "nope" Candidate bindings: : "info", "d", "l"'
        ),
    ]


def test_a_filter_column_that_isn_t_valid_sql_is_reported_with_connect(tmp_path: Path) -> None:
    """Without an accessor, as DuckDB's parser reads it in the run: not as the column it starts with.

    Its query is bound, and fails; one with more than one expression binds, but the run reads it otherwise
    (https://github.com/ottogroup/koality/issues/616, https://github.com/ottogroup/koality/issues/650).
    """
    # A semicolon is the configuration's error (https://github.com/ottogroup/koality/issues/760)
    columns = ["info.channel = 'A", '"amount" x', "amount LIMIT 1", "my col"]
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "metric_name": f"c{index}"}
        | {"filters": {"x": {"column": column, "value": 1}}}
        for index, column in enumerate(columns)
    ]
    config_path = _write_direct_config(tmp_path, checks)

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    assert [line.split(": ", 1)[1] for line in output.splitlines()[1:]] == [
        "query errored with Parser Error: unterminated string literal",
        'query errored with Parser Error: syntax error at or near "x"',
        "column 'amount LIMIT 1' of table 'orders' isn't valid SQL here: more than one expression",
        'query errored with Parser Error: syntax error at or near "col"',
    ]


def test_another_column_that_the_run_can_t_read_is_reported_with_connect(tmp_path: Path) -> None:
    """A check column that is an expression, which the run can't read (it's in the metric's name too), and malformed
    `{column:...}` placeholders of a CustomSqlCheck's sql, a ConditionCheck's condition and a ReconciliationCheck's
    aggregate, as their queries fail to bind (https://github.com/ottogroup/koality/issues/616,
    https://github.com/ottogroup/koality/issues/617, https://github.com/ottogroup/koality/issues/650).

    A date filter's column `CAST(d AS DATE)` that is also the check column binds, as in the run.
    """  # noqa: D205
    checks = [
        {"check_type": "NullRatioCheck", "check_column": "CAST(amount AS INT)"},
        # Its check column the date filter's column, which isn't read as an expression there
        {"check_type": "NullRatioCheck", "check_column": "CAST(d AS DATE)", "metric_name": "days"}
        | {"filters": {"d": {**DATE_FILTER["d"], "column": "CAST(d AS DATE)"}}},
        {"check_type": "CustomSqlCheck", "name": "v", "sql": 'SELECT SUM({column:"amount}) FROM {table}'},
        {"check_type": "ConditionCheck", "name": "c", "condition": '{column:"amount} > 0'},
        {
            "check_type": "ReconciliationCheck",
            "name": "r",
            "left_table": "orders",
            "right_table": "orders",
            "aggregate": 'SUM({column:"amount})',
        },
    ]
    config_path = _write_direct_config(tmp_path, checks)

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    parser_error = "query errored with Parser Error:"
    assert _problems(output) == [
        f"bundle 'orders', check 0 (NullRatioCheck): {parser_error} syntax error at or near \"(\"",
        f"bundle 'orders', check 2 (CustomSqlCheck): {parser_error} unterminated quoted identifier",
        f"bundle 'orders', check 3 (ConditionCheck): {parser_error} unterminated quoted identifier",
        f"bundle 'orders', check 4 (ReconciliationCheck): {parser_error} syntax error at or near \"amount\"",
    ]


def test_a_malformed_placeholder_is_reported_with_connect(tmp_path: Path, source: Path) -> None:
    """With an accessor, a `{column:...}` placeholder's unterminated quote, which the checks' queries fail on.

    https://github.com/ottogroup/koality/issues/617
    """
    checks = [
        {"check_type": "CustomSqlCheck", "name": "v", "sql": 'SELECT SUM({column:"amount}) FROM {table}'},
        {"check_type": "ConditionCheck", "name": "c", "condition": '{column:"amount} > 0'},
        {
            "check_type": "ReconciliationCheck",
            "name": "r",
            "left_table": "orders",
            "right_table": "orders",
            "aggregate": 'SUM({column:"amount})',
        },
    ]
    config_path = _write_config(tmp_path, checks, _attach(source))

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    assert "check 0 (CustomSqlCheck): query errored with Parser Error: unterminated quoted identifier" in output
    assert "check 1 (ConditionCheck): query errored with Parser Error: unterminated quoted identifier" in output
    assert "check 2 (ReconciliationCheck): query errored with Parser Error: syntax error" in output


def test_an_expression_filter_column_computed_at_the_source_binds_with_connect(tmp_path: Path, source: Path) -> None:
    """With aggregate_at_source, the source reads a filter column as written, also an expression, as the run does.

    Also a FreshnessCheck's source query computed there (https://github.com/ottogroup/koality/issues/650).
    """
    day = {"d": {**DATE_FILTER["d"], "column": "CAST(d AS DATE)"}}
    config_path = _write_config(
        tmp_path,
        [
            {"check_type": "NullRatioCheck", "check_column": "amount", "filters": day},
            {"check_type": "FreshnessCheck", "check_column": "d", "unit": "days", "filters": day},
        ],
        _attach(source),
    )
    config = yaml.safe_load(config_path.read_text())
    config["defaults"]["aggregate_at_source"] = True
    config_path.write_text(yaml.safe_dump(config))

    assert _validate(config_path, "--connect") == (
        EXIT_OK,
        f"Configuration '{config_path}' is valid, and its queries bind on its database.\n",
    )


def test_a_schema_qualified_macro_binds_with_connect(tmp_path: Path) -> None:
    """DuckDB reads `util.norm(shop)` as the schema util's macro, not as a column util's method.

    https://github.com/ottogroup/koality/issues/668
    """
    config_path = _write_config(
        tmp_path,
        [
            {
                "check_type": "CountCheck",
                "check_column": "*",
                "filters": {"shop": {"column": "util.norm(shop)", "value": "A"}},
            },
        ],
        "CREATE SCHEMA util; CREATE MACRO util.norm(x) AS upper(x); "
        "CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d, 'a' AS shop",
    )
    config = yaml.safe_load(config_path.read_text())
    config_path.write_text(yaml.safe_dump({**config, "database_accessor": ""}))

    exit_code, output = _validate(config_path, "--connect")

    assert (exit_code, output) == (
        EXIT_OK,
        f"Configuration '{config_path}' is valid, and its queries bind on its database.\n",
    )


def test_a_query_that_fails_on_the_column_s_type_is_reported_with_connect(tmp_path: Path, source: Path) -> None:
    """Not only missing names: the check's own query, bound on the fetched columns' types, as the run reports it.

    E.g. a regex of a number, or a function DuckDB lacks (https://github.com/ottogroup/koality/issues/650).
    """
    checks = [
        {"check_type": "RegexMatchCheck", "check_column": "amount", "regex_to_match": "^1"},
        {"check_type": "CustomSqlCheck", "name": "v", "sql": "SELECT SUMM(amount) FROM {table} {where}"},
        {"check_type": "NullRatioCheck", "check_column": "amount"},
    ]
    config_path = _write_config(tmp_path, checks, _attach(source))

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    problems = _problems(output)
    assert len(problems) == 2
    assert problems[0].startswith(
        "bundle 'orders', check 0 (RegexMatchCheck): errored: amount is DECIMAL(2,1), not text, which a regex matches",
    )
    assert problems[1].startswith(
        "bundle 'orders', check 1 (CustomSqlCheck): query errored with Catalog Error: Scalar Function with name summ",
    )


def test_an_error_s_variable_values_are_masked_with_connect(tmp_path: Path) -> None:
    """As in a run's messages (https://github.com/ottogroup/koality/issues/434): e.g. a column named after one."""
    config_path = _write_config(
        tmp_path,
        [{"check_type": "NullRatioCheck", "check_column": "nope"}],
        "CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d, 1 AS ${COLUMN}",
    )
    config = yaml.safe_load(config_path.read_text())
    config_path.write_text(yaml.safe_dump({**config, "database_accessor": ""}))

    exit_code, output = _validate(config_path, "--connect", "-dsv", "COLUMN=hunter2")

    assert exit_code == EXIT_ERROR
    assert 'Referenced column "nope" not found' in output
    assert "hunter2" not in output
    assert "***" in output


def test_a_missing_diagnostics_key_column_is_reported_with_connect(tmp_path: Path, source: Path) -> None:
    """Looked up by name, as the run fetches only the key columns the table has (with a warning)."""
    check = {"check_type": "NullRatioCheck", "check_column": "amount", "diagnostics": {"key_columns": ["order_id"]}}
    config_path = _write_config(tmp_path, [check], _attach(source))

    exit_code, output = _validate(config_path, "--connect")

    assert (exit_code, _problems(output)) == (
        EXIT_ERROR,
        ["bundle 'orders', check 0 (NullRatioCheck): column 'order_id' not found in table 'orders'"],
    )


def _executor(tmp_path: Path, source: Path, checks: list[dict]) -> CheckExecutor:
    config_path = _write_config(tmp_path, checks, _attach(source))
    return CheckExecutor(Config.model_validate(yaml.safe_load(config_path.read_text())), send_alerts=False)


TYPE_AND_NAME_ERRORS = [
    {"check_type": "RegexMatchCheck", "check_column": "amount", "regex_to_match": "^1"},
    {"check_type": "NullRatioCheck", "check_column": "amout"},
]


def test_a_source_that_binds_without_telling_the_columns_binds_its_queries_there(tmp_path: Path, source: Path) -> None:
    """E.g. BigQuery's dry run: the fetch's missing column is reported, the checks' own queries aren't bound."""
    executor = _executor(tmp_path, source, TYPE_AND_NAME_ERRORS)
    sent: list[str] = []

    def bind(sql: str) -> None:
        sent.append(sql)
        DuckDBBackend.bind(executor.backend, sql)

    executor.backend.bind = bind  # ty: ignore[invalid-assignment]
    try:
        problems = executor.find_missing_columns()
    finally:
        executor.duckdb_client.close()

    assert len(problems) == 1
    assert (
        'check 1 (NullRatioCheck): Failed to load data for table orders: Binder Error: Referenced column "amout"'
        in (problems[0])
    )
    assert sent


def test_a_source_that_can_t_bind_has_its_columns_looked_up_by_name(tmp_path: Path, source: Path) -> None:
    """A backend without a plan (`Backend.bind` raises NotImplementedError), e.g. one reading through an API."""
    # An expression's columns are looked up, not the expression (https://github.com/ottogroup/koality/issues/860)
    filtered = {
        "check_type": "NullRatioCheck",
        "check_column": "amount",
        "filters": {"f": {"column": "amount || d", "value": "x"}},
    }
    # A comparison isn't one that a filter's value can be compared with
    compared = {**filtered, "metric_name": "positive", "filters": {"f": {"column": "amount > 0", "value": True}}}
    executor = _executor(tmp_path, source, [*TYPE_AND_NAME_ERRORS, filtered, compared])

    def bind(sql: str) -> None:
        raise NotImplementedError(sql)

    executor.backend.bind = bind  # ty: ignore[invalid-assignment]
    try:
        problems = executor.find_missing_columns()
    finally:
        executor.duckdb_client.close()

    missing = "bundle 'orders', check {} (NullRatioCheck): column '{}' not found in table 'orders'"
    assert problems == [missing.format(1, "amout"), missing.format(len(TYPE_AND_NAME_ERRORS) + 1, "amount > 0")]


@pytest.mark.parametrize("method", ["bind", "columns"])
def test_an_interruption_stops_the_validation(tmp_path: Path, source: Path, method: str) -> None:
    """Of a source's binding, or of a lookup by name where it can't bind: not a problem of the checks.

    https://github.com/ottogroup/koality/issues/393, https://github.com/ottogroup/koality/issues/650
    """
    executor = _executor(tmp_path, source, TYPE_AND_NAME_ERRORS)
    calls: list[str] = []

    def interrupting(sql: str) -> duckdb.DuckDBPyRelation:
        if method == "columns":
            raise NotImplementedError(sql)
        calls.append(sql)
        if len(calls) > 1:
            # The interruption reached only the first query, e.g. as its KeyboardInterrupt was lost
            return DuckDBBackend.bind(executor.backend, sql)
        msg = "INTERRUPT Error: Interrupted!"
        raise duckdb.InterruptException(msg)

    def interrupted_columns(table: str) -> None:
        msg = f"INTERRUPT Error: Interrupted! ({table})"
        raise duckdb.InterruptException(msg)

    executor.backend.bind = interrupting  # ty: ignore[invalid-assignment]
    executor.backend.columns = interrupted_columns  # ty: ignore[invalid-assignment]
    try:
        with pytest.raises(duckdb.InterruptException):
            executor.find_missing_columns()
    finally:
        executor.duckdb_client.close()


def test_a_side_in_a_database_that_isn_t_attached_is_reported_with_connect(tmp_path: Path, source: Path) -> None:
    """With the other problems, not as validate's own error."""
    checks = [
        {
            "check_type": "ReconciliationCheck",
            "name": "r",
            "left_table": "orders",
            "right_table": "orders",
            "right_accessor": "nope",
            "aggregate": "SUM({column:amount})",
        },
        {"check_type": "NullRatioCheck", "check_column": "amout"},
    ]
    config_path = _write_config(tmp_path, checks, _attach(source))

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    problems = _problems(output)
    assert len(problems) == 2
    assert problems[0].startswith("bundle 'orders', check 0 (ReconciliationCheck): Database accessor 'nope' isn't")
    # The other check fetches all of the table's columns, so this one's own query fails, as in the run
    assert problems[1].startswith("bundle 'orders', check 1 (NullRatioCheck): query errored with Binder Error:")


def test_duckdb_binds_a_query_without_running_another_statement_in_it() -> None:
    """In a subquery with LIMIT 0, which DuckDB plans as an empty result; a semicolon in it is a parser error."""
    client = duckdb.connect()
    client.execute("CREATE TABLE t AS SELECT 1 AS a, 'x' AS b")
    backend = DuckDBBackend(client, "", None)

    relation = backend.bind("SELECT a, b FROM t")
    with pytest.raises(duckdb.ParserException):
        backend.bind("SELECT a FROM t; CREATE TABLE u AS SELECT 1")

    assert (relation.columns, [str(type_) for type_ in relation.types], relation.fetchall()) == (
        ["a", "b"],
        ["INTEGER", "VARCHAR"],
        [],
    )
    assert client.sql("SELECT COUNT(*) FROM duckdb_tables() WHERE table_name = 'u'").fetchall() == [(0,)]


def test_without_connect_tables_are_not_checked(tmp_path: Path) -> None:
    """Without --connect, database_setup doesn't run and tables aren't looked up."""
    config_path = _write_config(
        tmp_path,
        [{"check_type": "NullRatioCheck", "check_column": "amout"}],
        "ATTACH '/nonexistent/source.duckdb' AS src",
    )

    assert _validate(config_path) == (EXIT_OK, f"Configuration '{config_path}' is valid.\n")


def test_overwrites_are_applied_before_checking(tmp_path: Path, source: Path) -> None:
    """-o is applied as for `koality run`, so the validated config is the one that would run."""
    config_path = _write_config(tmp_path, [{"check_type": "NullRatioCheck", "check_column": "amount"}], _attach(source))

    exit_code, output = _validate(config_path, "--connect", "-o", "check_bundles.orders.0.check_column=amout")

    assert exit_code == EXIT_ERROR
    assert 'Referenced column "amout" not found' in output


def test_variables_are_substituted_and_required(
    tmp_path: Path,
    source: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """database_setup variables are substituted as for `koality run`, and an undefined one is an error with --connect.

    Without, database_setup doesn't run, so it's a warning (https://github.com/ottogroup/koality/issues/884).
    """
    monkeypatch.delenv("DATABASE_SETUP_VARIABLES", raising=False)
    config_path = _write_config(
        tmp_path,
        [{"check_type": "NullRatioCheck", "check_column": "amount"}],
        "ATTACH '${SOURCE_PATH}' AS src (READ_ONLY)",
    )

    undefined_exit_code, undefined_output = _validate(config_path, "--connect")
    plain_exit_code, plain_output = _validate(config_path)
    exit_code, _ = _validate(config_path, "--connect", "-dsv", f"SOURCE_PATH={source}")

    assert undefined_exit_code == EXIT_ERROR
    assert "SOURCE_PATH" in undefined_output
    assert plain_exit_code == EXIT_OK
    assert "Warning: database_setup's ${SOURCE_PATH} isn't given" in plain_output
    assert exit_code == EXIT_OK


def test_failing_database_setup_is_reported_with_variables_masked(tmp_path: Path) -> None:
    """A database_setup that fails exits with 2, and the error doesn't show the variable values."""
    config_path = _write_config(
        tmp_path,
        [{"check_type": "NullRatioCheck", "check_column": "amount"}],
        "ATTACH '${SOURCE_PATH}' AS src (READ_ONLY)",
    )
    secret_path = str(tmp_path / "secret-name" / "missing.duckdb")

    exit_code, output = _validate(config_path, "--connect", "-dsv", f"SOURCE_PATH={secret_path}")

    assert exit_code == EXIT_ERROR
    assert f"Could not check the queries of '{config_path}' on its database" in output
    assert secret_path not in output


def test_invalid_config_exits_with_2(tmp_path: Path) -> None:
    """An invalid config exits with 2, as `koality run` does."""
    config_path = _write_config(tmp_path, [{"check_type": "NullRatioCheck", "check_column": "amount", "uper": 1}], "")

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    assert f"Configuration '{config_path}' is invalid" in output


def test_check_settings_that_dont_work_together_are_invalid(tmp_path: Path) -> None:
    """Errors raised when a check is created (e.g. a distinct count of `*`) are found without --connect."""
    config_path = _write_config(tmp_path, [{"check_type": "CountCheck", "check_column": "*", "distinct": True}], "")

    exit_code, output = _validate(config_path)

    assert exit_code == EXIT_ERROR
    assert (
        f"Configuration '{config_path}' is invalid: Bundle 'orders', check 0 (CountCheck): Cannot COUNT(DISTINCT *)"
        in output
    )


def test_unparsable_date_filter_is_invalid(tmp_path: Path) -> None:
    """A date filter value that can't be parsed is reported as invalid, not as a traceback."""
    config_path = _write_config(
        tmp_path,
        [{"check_type": "NullRatioCheck", "check_column": "amount", "filters": {"d": {"value": "notadate"}}}],
        "",
    )

    exit_code, output = _validate(config_path)

    assert exit_code == EXIT_ERROR
    assert f"Configuration '{config_path}' is invalid" in output
    assert (
        "Filter 'd' in check 'NullRatioCheck' (bundle 'orders') has the value 'notadate', which isn't a date" in output
    )


def test_invalid_result_table_is_invalid(tmp_path: Path) -> None:
    """A result_table that `koality run` rejects is invalid without --connect too."""
    config_path = _write_config(tmp_path, [{"check_type": "NullRatioCheck", "check_column": "amount"}], "")
    config = yaml.safe_load(config_path.read_text())
    config["defaults"]["result_table"] = "a.b.c.d"
    config_path.write_text(yaml.safe_dump(config))

    exit_code, output = _validate(config_path)

    assert exit_code == EXIT_ERROR
    assert f"Configuration '{config_path}' is invalid: Invalid result_table: 'a.b.c.d'" in output


def test_connect_leaves_the_log_file_alone(tmp_path: Path) -> None:
    """--connect doesn't run the checks, so a failing database_setup doesn't replace the latest run's log file."""
    config_path = _write_config(
        tmp_path,
        [{"check_type": "NullRatioCheck", "check_column": "amount"}],
        "ATTACH '/nonexistent/source.duckdb' AS src",
    )
    log_path = tmp_path / "failed.log"
    log_path.write_text("the latest run's failures\n")

    exit_code, _ = _validate(config_path, "--connect", "-o", f"defaults.log_path={log_path}")

    assert exit_code == EXIT_ERROR
    assert log_path.read_text() == "the latest run's failures\n"


def test_connect_reports_a_result_table_in_a_read_only_database(tmp_path: Path, source: Path) -> None:
    """Which `koality run` refuses before the checks run (https://github.com/ottogroup/koality/issues/552)."""
    config_path = _write_config(tmp_path, [{"check_type": "CountCheck", "check_column": "*"}], _attach(source))

    exit_code, output = _validate(config_path, "--connect", "-o", "defaults.result_table=dqm_results")

    assert exit_code == EXIT_ERROR
    assert "- result_table 'dqm_results': its database 'src' is attached read-only" in output


def test_connect_reports_a_log_path_that_can_t_be_written(tmp_path: Path, source: Path) -> None:
    """Not only the first run with failed checks (https://github.com/ottogroup/koality/issues/556).

    Only with --connect, which runs where the checks run: without, validate may run elsewhere (e.g. in CI).
    """
    config_path = _write_config(tmp_path, [{"check_type": "CountCheck", "check_column": "*"}], _attach(source))
    log_path = tmp_path / "missing" / "failed.log"

    assert _validate(config_path, "-o", f"defaults.log_path={log_path}")[0] == EXIT_OK
    exit_code, output = _validate(config_path, "--connect", "-o", f"defaults.log_path={log_path}")

    assert exit_code == EXIT_ERROR
    assert f"- log_path '{log_path}' can't be written: its directory '{log_path.parent}' doesn't exist" in output


@pytest.mark.parametrize("command", [["run"], ["validate"], ["validate", "--connect"], ["explain"]])
def test_a_filter_column_of_two_statements_is_a_config_error_of_each_command(
    tmp_path: Path,
    source: Path,
    command: list[str],
) -> None:
    """Not a run reading the second statement's result (https://github.com/ottogroup/koality/issues/760)."""
    config_path = _write_config(
        tmp_path,
        [
            {
                "check_type": "CountCheck",
                "check_column": "*",
                "filters": {"f": {"column": "amount; SELECT 1", "value": 1}},
            },
        ],
        _attach(source),
    )

    result = CliRunner().invoke(cli, [command[0], "--config_path", str(config_path), *command[1:]])

    assert result.exit_code == EXIT_ERROR, result.output
    assert "The column of filter 'f' ('amount; SELECT 1') has a semicolon" in result.output
