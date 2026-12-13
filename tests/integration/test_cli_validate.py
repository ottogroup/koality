# Copyright (c) 2026 koality maintainers
"""Integration tests for `koality validate`: loading as `koality run` does, and checking tables and columns."""

from pathlib import Path

import duckdb
import pytest
import yaml
from click.testing import CliRunner

from koality.cli import EXIT_ERROR, EXIT_OK, cli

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
        # A threshold, so that validate doesn't warn about checks without (see test_open_thresholds.py)
        "defaults": {"filters": DATE_FILTER, "upper_threshold": 1e9},
        "check_bundles": [{"name": "orders", "defaults": {"table": "orders"}, "checks": checks}],
    }
    config_path.write_text(yaml.safe_dump(config))
    return config_path


def _attach(source: Path) -> str:
    return f"ATTACH '{source}' AS src (READ_ONLY)"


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
        f"Configuration '{config_path}' is valid, and all its tables and columns exist.\n",
    )


def test_connect_reports_every_missing_table_and_column(tmp_path: Path, source: Path) -> None:
    """All missing tables and check, filter and join columns are reported at once, naming bundle, check and column."""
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
    assert f"Configuration '{config_path}' reads tables or columns that don't exist or can't be read:" in output
    assert "- bundle 'orders', check 0 (NullRatioCheck): column 'amout' not found in table 'orders'" in output
    assert "- bundle 'orders', check 1 (CountCheck): column 'shop_id' not found in table 'orders'" in output
    assert "- bundle 'orders', check 2 (CountCheck): table 'returns' can't be read: Catalog Error" in output
    assert "- bundle 'orders', check 3 (MatchRateCheck): column 'shop' not found in table 'shops'" in output


def test_connect_only_checks_columns_the_checks_read(tmp_path: Path) -> None:
    """Without an accessor, a naming-only identifier filter isn't read; a quoted column may contain a dot."""
    config_path = tmp_path / "checks.yaml"
    config = {
        "name": "validate",
        "database_setup": 'CREATE TABLE orders AS SELECT 1.0 AS "my.amount"',
        "database_accessor": "",
        "defaults": {
            "filters": {"shop": {"column": "shop_code", "type": "identifier", "value": "*"}},
            "upper_threshold": 1,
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
        f"Configuration '{config_path}' is valid, and all its tables and columns exist.\n",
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
    assert "check 0 (NullRatioCheck): column '\"amount' not found in table 'orders'" in output
    assert "check 1 (CountCheck): column 'info.channel\"' not found in table 'orders'" in output
    assert "check 2 (CountCheck): column '\"shop' not found in table 'orders'" in output


def test_a_quoted_name_and_more_is_reported_with_connect(tmp_path: Path, source: Path) -> None:
    """E.g. `"amount" x`, which the run would fail on too (https://github.com/ottogroup/koality/issues/599)."""
    config_path = _write_config(
        tmp_path,
        [{"check_type": "NullRatioCheck", "check_column": '"amount" x'}],
        _attach(source),
    )

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    assert "check 0 (NullRatioCheck): column '\"amount\" x' not found in table 'orders'" in output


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

    Its columns are looked up, not the expression as a name; an expression whose names needn't be the table's (a
    lambda's, `current_date`) has none looked up (https://github.com/ottogroup/koality/issues/616).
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
    nopes = ["CAST(nope AS DATE)", "len(list_filter(nope, lambda x: x > 0))", "nope.channel || ''"]
    assert output.split("can't be read:\n", 1)[1].splitlines() == [
        f"- bundle 'orders', check {index} (CountCheck): column '{name}' (in '{column}') not found in table 'orders'"
        for index, (name, column) in enumerate(zip(["nope", "nope", "nope.channel"], nopes, strict=True), start=5)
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
    assert output.split("can't be read:\n", 1)[1].splitlines() == [
        "- bundle 'orders', check 2 (NullRatioCheck): column 'orders.nope' not found in table 'orders'",
    ]


def test_a_filter_column_that_isn_t_valid_sql_is_reported_with_connect(tmp_path: Path) -> None:
    """Without an accessor, as DuckDB's parser reads it in the run: not as the column it starts with.

    https://github.com/ottogroup/koality/issues/616
    """
    columns = ["info.channel = 'A", '"amount" x', "amount LIMIT 1", "d;", "my col"]
    checks = [
        {"check_type": "CountCheck", "check_column": "*", "metric_name": f"c{index}"}
        | {"filters": {"x": {"column": column, "value": 1}}}
        for index, column in enumerate(columns)
    ]
    config_path = _write_direct_config(tmp_path, checks)

    exit_code, output = _validate(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    assert [line.split(": ", 1)[1].split(" isn't valid SQL here: ") for line in output.splitlines()[1:]] == [
        ["column 'info.channel = 'A' of table 'orders'", "unterminated string literal"],
        ["column '\"amount\" x' of table 'orders'", 'syntax error at or near "x"'],
        ["column 'amount LIMIT 1' of table 'orders'", "more than one expression"],
        ["column 'd;' of table 'orders'", 'syntax error at or near "="'],
        ["column 'my col' of table 'orders'", 'syntax error at or near "col"'],
    ]


def test_another_column_is_looked_up_as_a_name_with_connect(tmp_path: Path) -> None:
    """Not as an expression, which a check column, read in a metric's name too, can't be; as written if malformed.

    Also a `{column:...}` placeholder of a CustomSqlCheck's sql, a ConditionCheck's condition and a
    ReconciliationCheck's aggregate (https://github.com/ottogroup/koality/issues/616,
    https://github.com/ottogroup/koality/issues/617).
    """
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
    assert "check 0 (NullRatioCheck): column 'CAST(amount AS INT)' not found in table 'orders'" in output
    assert "check 1 (NullRatioCheck): column 'CAST(d AS DATE)' not found in table 'orders'" in output
    for index, check_type in ((2, "CustomSqlCheck"), (3, "ConditionCheck"), (4, "ReconciliationCheck")):
        assert f"check {index} ({check_type}): column '\"amount' not found in table 'orders'" in output


def test_a_malformed_placeholder_is_reported_with_connect(tmp_path: Path, source: Path) -> None:
    """With an accessor, a `{column:...}` placeholder's unterminated quote as written, which the fetch fails on.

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
    for index, check_type in enumerate(("CustomSqlCheck", "ConditionCheck", "ReconciliationCheck")):
        assert f"check {index} ({check_type}): column '\"amount' not found in table 'orders'" in output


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
    assert "column 'amout' not found in table 'orders'" in output


def test_variables_are_substituted_and_required(
    tmp_path: Path,
    source: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """database_setup variables are substituted as for `koality run`, and an undefined one is an error."""
    monkeypatch.delenv("DATABASE_SETUP_VARIABLES", raising=False)
    config_path = _write_config(
        tmp_path,
        [{"check_type": "NullRatioCheck", "check_column": "amount"}],
        "ATTACH '${SOURCE_PATH}' AS src (READ_ONLY)",
    )

    undefined_exit_code, undefined_output = _validate(config_path)
    exit_code, _ = _validate(config_path, "--connect", "-dsv", f"SOURCE_PATH={source}")

    assert undefined_exit_code == EXIT_ERROR
    assert "SOURCE_PATH" in undefined_output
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
    assert f"Could not check the tables and columns of '{config_path}'" in output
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
