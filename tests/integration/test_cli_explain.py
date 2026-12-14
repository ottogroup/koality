# Copyright (c) 2026 koality maintainers
"""Integration tests for `koality explain`: the resolved checks, their SQL and the fetch queries, without data."""

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import ClassVar

import duckdb
import pytest
import yaml
from click.testing import CliRunner

from koality.backends import DuckDBBackend, register_backend
from koality.cli import EXIT_ERROR, EXIT_OK, cli

pytestmark = pytest.mark.integration

DATE_FILTER = {"partition_date": {"column": "d", "value": "2024-01-01", "type": "date"}}
CHECKS = [
    {
        "name": "orders",
        "defaults": {"table": "orders"},
        "checks": [{"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 0.1}],
    },
    {
        "name": "joins",
        "checks": [
            {
                "check_type": "MatchRateCheck",
                "left_table": "orders",
                "right_table": "shops",
                "check_column": "shop",
                "join_columns_left": ["shop"],
                "join_columns_right": ["shop_code"],
                "lower_threshold": 0.9,
            },
        ],
    },
]


@pytest.fixture
def source(tmp_path: Path) -> Path:
    """Return a DuckDB file with an `orders` and a `shops` table."""
    path = tmp_path / "source.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d, 'A' AS shop, 1.0 AS amount")
    conn.execute("CREATE TABLE shops AS SELECT DATE '2024-01-01' AS d, 'A' AS shop_code")
    conn.close()
    return path


def _write_config(tmp_path: Path, database_setup: str, *, database_accessor: str = "src") -> Path:
    config_path = tmp_path / "checks.yaml"
    config = {
        "name": "explain",
        "database_setup": database_setup,
        "database_accessor": database_accessor,
        "defaults": {"filters": DATE_FILTER},
        "check_bundles": CHECKS,
    }
    config_path.write_text(yaml.safe_dump(config))
    return config_path


def _attach(source: Path) -> str:
    return f"ATTACH '{source}' AS src (READ_ONLY)"


def _explain(config_path: Path, *args: str) -> tuple[int, str]:
    result = CliRunner().invoke(cli, ["explain", "--config_path", str(config_path), *args])
    return result.exit_code, result.output


def _json(config_path: Path, *args: str) -> dict:
    exit_code, output = _explain(config_path, "--format", "json", *args)
    assert exit_code == EXIT_OK, output
    return json.loads(output)


def test_text_shows_each_check_and_the_fetch_queries(tmp_path: Path, source: Path) -> None:
    """The text output has a section per check, with thresholds, filters and SQL, then a fetch query per table."""
    exit_code, output = _explain(_write_config(tmp_path, _attach(source)))

    assert exit_code == EXIT_OK, output
    assert "Backend: duckdb (not connected" in output
    assert "Bundle 'orders', check 0: NullRatioCheck (amount_null_ratio)" in output
    assert "Passes if the result is <= 0.1" in output
    assert "partition_date: d = '2024-01-01' (type date)" in output
    assert "Bundle 'joins', check 0: MatchRateCheck (shop_matchrate)" in output
    assert "left partition_date: d = '2024-01-01' (type date)" in output
    # The checks read the staged rows; the fetch queries read the source
    assert '"koality_stage".main."orders"' in output
    assert 'FROM "src"."orders"' in output
    assert 'FROM "src"."shops"' in output


def test_json_has_the_resolved_filters_and_unbounded_thresholds_as_null(tmp_path: Path, source: Path) -> None:
    """The JSON output applies -o overwrites to the filters and writes an infinite threshold as null."""
    explanation = _json(_write_config(tmp_path, _attach(source)), "-o", "partition_date=2024-02-01")

    assert explanation["connected"] is False
    assert explanation["staging_catalog"] == "koality_stage"
    null_ratio, match_rate = explanation["checks"]
    assert null_ratio["filters"]["partition_date"]["value"] == "2024-02-01"
    assert (null_ratio["lower_threshold"], null_ratio["upper_threshold"]) == (None, 0.1)
    assert set(match_rate["filters"]) == {"left", "right"}
    assert match_rate["tables"] == ["orders", "shops"]
    assert "DATE '2024-02-01'" in null_ratio["query"]
    assert [fetch["table"] for fetch in explanation["fetch_queries"]] == ["orders", "shops"]


def test_filters_select_checks_and_their_fetch_queries(tmp_path: Path, source: Path) -> None:
    """--bundle and --check-type select checks; a table's fetch query reads what they need, as a run of them.

    https://github.com/ottogroup/koality/issues/642
    """
    config_path = _write_config(tmp_path, _attach(source))

    by_bundle = _json(config_path, "--bundle", "orders")
    by_type = _json(config_path, "--check-type", "MatchRateCheck")

    assert [check["check_type"] for check in by_bundle["checks"]] == ["NullRatioCheck"]
    # Only the selected checks' tables and columns: not `shop`, which only the MatchRateCheck reads
    [orders_fetch] = by_bundle["fetch_queries"]
    assert orders_fetch["table"] == "orders"
    assert "shop" not in orders_fetch["query"]
    assert [check["check_type"] for check in by_type["checks"]] == ["MatchRateCheck"]


def test_unknown_bundle_exits_with_2(tmp_path: Path, source: Path) -> None:
    """An unknown --bundle is an error that lists the bundles."""
    exit_code, output = _explain(_write_config(tmp_path, _attach(source)), "--bundle", "nope")

    assert exit_code == EXIT_ERROR
    assert "No bundle named 'nope'; the bundles are 'orders', 'joins'" in output


def test_variable_values_in_the_config_are_shown_and_the_json_stays_valid(tmp_path: Path, source: Path) -> None:
    """Variable values are only masked in plans and their errors, not in the config's own text or the JSON."""
    config_path = _write_config(tmp_path, _attach(source))

    explanation = _json(config_path, "-dsv", "UNUSED=false", "-dsv", "OTHER=orders")

    assert explanation["checks"][0]["monitor_only"] is False
    assert explanation["checks"][0]["bundle"] == "orders"


def test_without_connect_no_database_is_contacted(tmp_path: Path) -> None:
    """database_setup only runs with --connect, so explaining needs no database."""
    config_path = _write_config(tmp_path, f"ATTACH '{tmp_path / 'missing.duckdb'}' AS src (READ_ONLY)")

    exit_code, output = _explain(config_path)
    connect_exit_code, connect_output = _explain(config_path, "--connect")

    assert exit_code == EXIT_OK, output
    assert connect_exit_code == EXIT_ERROR
    assert "Could not explain" in connect_output


def test_connect_leaves_the_log_file_alone(tmp_path: Path) -> None:
    """--connect doesn't run the checks, so a failing database_setup doesn't replace the latest run's log file."""
    config_path = _write_config(tmp_path, f"ATTACH '{tmp_path / 'missing.duckdb'}' AS src (READ_ONLY)")
    log_path = tmp_path / "failed.log"
    log_path.write_text("the latest run's failures\n")

    exit_code, _ = _explain(config_path, "--connect", "-o", f"defaults.log_path={log_path}")

    assert exit_code == EXIT_ERROR
    assert log_path.read_text() == "the latest run's failures\n"


def test_connect_adds_the_plan_of_each_fetch_query(tmp_path: Path, source: Path) -> None:
    """With --connect, each fetch query gets DuckDB's plan, which names the source table."""
    explanation = _json(_write_config(tmp_path, _attach(source)), "--connect")

    assert explanation["connected"] is True
    plans = {fetch["table"]: fetch["plan"] for fetch in explanation["fetch_queries"]}
    assert "src.main.orders" in plans["orders"]
    assert "src.main.shops" in plans["shops"]


def test_without_accessor_the_checks_read_their_tables_and_get_plans(tmp_path: Path, source: Path) -> None:
    """Without a database_accessor nothing is fetched: the check queries read the tables, and --connect plans them."""
    config_path = _write_config(
        tmp_path,
        f"{_attach(source)}; USE src;",
        database_accessor="",
    )

    explanation = _json(config_path, "--connect")

    assert explanation["staging_catalog"] is None
    assert explanation["fetch_queries"] == []
    null_ratio = explanation["checks"][0]
    assert "koality_stage" not in null_ratio["query"]
    assert "orders" in null_ratio["plan"]


def test_no_plan_where_duckdb_does_not_read_the_source() -> None:
    """Backend.plan is None for a DuckDB backend that sends its queries elsewhere, by overriding query.

    BigQuery's plans a query with a dry run (https://github.com/ottogroup/koality/issues/373; see the contract suite).
    """

    class ApiBackend(DuckDBBackend):
        def query(self, sql: str) -> duckdb.DuckDBPyRelation:
            raise AssertionError(sql)

    client = duckdb.connect()
    try:
        assert ApiBackend(client, "", None).plan("SELECT 1") is None
        assert "Projection" in DuckDBBackend(client, "", None).plan("SELECT 1 AS x")
    finally:
        client.close()


def test_a_query_that_cannot_be_planned_is_reported_and_the_rest_still_explained(tmp_path: Path, source: Path) -> None:
    """With --connect, a query that can't be planned gets its error, the others their plans, and the exit code is 2."""
    config_path = tmp_path / "checks.yaml"
    config = {
        "name": "explain",
        "database_setup": _attach(source),
        "database_accessor": "src",
        "defaults": {"filters": DATE_FILTER},
        "check_bundles": [
            {
                "name": "orders",
                "defaults": {"table": "orders", "upper_threshold": 0.1},
                "checks": [
                    {"check_type": "NullRatioCheck", "check_column": "amount"},
                    {"check_type": "NullRatioCheck", "table": "shops", "check_column": "missing_column"},
                ],
            },
        ],
    }
    config_path.write_text(yaml.safe_dump(config))

    exit_code, output = _explain(config_path, "--connect")

    assert exit_code == EXIT_ERROR
    assert "Plan failed:" in output
    assert "missing_column" in output
    assert "Bundle 'orders', check 0: NullRatioCheck (amount_null_ratio)" in output
    assert "1 query of" in output
    assert "could not be planned" in output


def test_a_table_that_cannot_be_looked_up_is_reported_and_the_rest_still_explained(tmp_path: Path) -> None:
    """With --connect, a source view that doesn't bind (e.g. a dropped column) is reported at its fetch query."""
    path = tmp_path / "source.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE orders AS SELECT DATE '2024-01-01' AS d, 'A' AS shop, 1.0 AS amount")
    conn.execute("CREATE TABLE base AS SELECT DATE '2024-01-01' AS d, 'A' AS shop_code")
    conn.execute("CREATE VIEW shops AS SELECT d, shop_code FROM base")
    conn.execute("ALTER TABLE base DROP COLUMN shop_code")
    conn.close()

    exit_code, output = _explain(_write_config(tmp_path, _attach(path)), "--connect")

    assert exit_code == EXIT_ERROR, output
    assert "Bundle 'orders', check 0: NullRatioCheck (amount_null_ratio)" in output
    assert "Plan failed:" in output
    assert "shop_code" in output
    assert "1 query of" in output


def test_a_selection_without_checks_says_so(tmp_path: Path, source: Path) -> None:
    """--bundle and --check-type that select no check together say so, rather than printing only the header."""
    exit_code, output = _explain(
        _write_config(tmp_path, _attach(source)),
        "--bundle",
        "orders",
        "--check-type",
        "MatchRateCheck",
    )

    assert exit_code == EXIT_OK, output
    assert "No checks match the selected bundles, check types and tags." in output


def test_plans_hide_database_setup_variable_values(tmp_path: Path, source: Path) -> None:
    """A plan can repeat what database_setup attached (here a catalog named by a -dsv value), which is masked."""
    config_path = _write_config(
        tmp_path,
        f"ATTACH '{source}' AS ${{CATALOG}} (READ_ONLY)",
        database_accessor="srcdb",
    )

    explanation = _json(config_path, "--connect", "-dsv", "CATALOG=srcdb")

    plans = [fetch["plan"] for fetch in explanation["fetch_queries"]]
    assert plans
    assert all("***.main." in plan and "srcdb" not in plan for plan in plans)
    # Only the plans are masked: the config's own values are shown as they are
    assert explanation["database_accessor"] == "srcdb"


def test_an_unquoted_no_stays_text_in_the_cli(tmp_path: Path) -> None:
    """The CLI reads the config with YAML 1.2's booleans, so a filter value NO (e.g. Norway) stays "NO"."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(
        "name: x\n"
        'database_setup: ""\n'
        'database_accessor: ""\n'
        "defaults:\n"
        "  filters:\n"
        "    country: {column: country, value: NO}\n"
        "check_bundles:\n"
        "  - name: b\n"
        "    checks:\n"
        "      - {check_type: NullRatioCheck, table: t, check_column: c, upper_threshold: 0.1}\n",
    )

    explanation = _json(config_path)

    assert explanation["checks"][0]["filters"]["country"]["value"] == "NO"
    assert "country = 'NO'" in explanation["checks"][0]["query"]


def test_a_fetch_querys_conditions_are_in_the_same_order_every_run(tmp_path: Path) -> None:
    """Whatever Python's hash seed: the filters are written by name (https://github.com/ottogroup/koality/issues/202).

    The fetch keeps a check's filters as a frozenset, whose order changed with the hash seed, and so did the fetch
    query's conditions.
    """
    config_path = tmp_path / "checks.yaml"
    # "kind" filters the column "type_code": by name it comes second, by column last
    filters = {
        "day": {"column": "d", "value": "2024-01-10", "type": "date"},
        "status": {"column": "status", "value": "open"},
        "kind": {"column": "type_code", "value": "k"},
        "shop": {"column": "shop", "value": "S1", "type": "identifier"},
    }
    config = {
        "name": "explain",
        "database_setup": "",
        "database_accessor": "src",
        "defaults": {"table": "orders", "filters": filters},
        "check_bundles": [
            {"name": "b", "checks": [{"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}]},
        ],
    }
    config_path.write_text(yaml.safe_dump(config))
    command = [sys.executable, "-c", "from koality.cli import cli; cli()", "explain", "--config_path", str(config_path)]

    outputs = {
        subprocess.run(  # noqa: S603
            [*command, "--format", "json"],
            capture_output=True,
            text=True,
            check=True,
            env={**os.environ, "PYTHONHASHSEED": seed},
        ).stdout
        for seed in ("1", "2", "3", "4")
    }

    assert len(outputs) == 1
    (query,) = (fetch["query"] for fetch in json.loads(outputs.pop())["fetch_queries"])
    conditions = [line.strip() for line in query.splitlines() if " = " in line]
    assert [condition.split(" = ")[0].removeprefix("WHERE ").strip("(") for condition in conditions] == [
        "CAST(d AS DATE)",
        "type_code",
        "shop",
        "status",
    ]


def test_connect_estimates_the_bytes_and_cost_with_aggregate_at_source_on_and_off(
    tmp_path: Path,
    source: Path,
    registry: None,  # noqa: ARG001
) -> None:
    """The dry runs' bytes add up to the run's, billed at least the minimum per query, and priced if asked.

    With aggregate_at_source, `orders` gets an aggregate query and is still fetched for the MatchRateCheck, so the
    run costs more (https://github.com/ottogroup/koality/issues/405).
    """

    @register_backend
    class DryRunBackend(DuckDBBackend):
        type: ClassVar[str] = "duckdb"
        min_billed_bytes: ClassVar[int] = 10 * 2**20

        def plan_estimate(self, sql: str) -> tuple[str | None, int | None]:
            return "dry run", 2**20 if "koality_rows" in sql else 2**30

    config_path = _write_config(tmp_path, _attach(source))
    args = ("--connect", "--price-per-tib", "6.25", "--compare-aggregate-at-source")
    cost = _json(config_path, *args)["cost"]

    assert cost == {
        "aggregate_at_source": False,
        "queries": 2,
        "unestimated_queries": 0,
        "bytes_processed": 2 * 2**30,
        "bytes_billed": 2 * 2**30,
        "price_per_tib": 6.25,
        "estimated_cost": 2 / 1024 * 6.25,
        "compared": {
            "aggregate_at_source": True,
            "queries": 3,
            "unestimated_queries": 0,
            "bytes_processed": 2 * 2**30 + 2**20,
            "bytes_billed": 2 * 2**30 + 10 * 2**20,
            "price_per_tib": 6.25,
            "estimated_cost": (2 * 2**30 + 10 * 2**20) / 2**40 * 6.25,
        },
    }
    exit_code, output = _explain(config_path, *args)
    assert exit_code == EXIT_OK, output
    assert "With aggregate_at_source: false: 2 queries, 2.0 GiB (2147483648 bytes) processed" in output
    assert "With aggregate_at_source: true: 3 queries" in output
    assert ", about 0.0123 at 6.25 per TiB" in output
    assert "Not included: the transfer of the fetched rows" in output


def test_no_cost_estimate_without_bytes_or_without_connect(tmp_path: Path, source: Path) -> None:
    """DuckDB's plans have no bytes; the estimate needs --connect, as it comes from the dry runs."""
    config_path = _write_config(tmp_path, _attach(source))

    result = CliRunner().invoke(
        cli,
        ["explain", "--config_path", str(config_path), "--connect", "--price-per-tib", "5"],
    )
    assert result.exit_code == EXIT_OK, result.output
    assert "Estimated cost" not in result.stdout
    assert "No cost estimate: the duckdb backend's plans don't say the bytes" in result.stderr

    exit_code, output = _explain(config_path, "--compare-aggregate-at-source")
    assert exit_code != EXIT_OK
    assert "need --connect" in output

    exit_code, output = _explain(config_path, "--connect", "--price-per-tib", "nan")
    assert exit_code != EXIT_OK
    assert "--price-per-tib must be a finite number" in output


def test_a_fetch_in_parts_shows_each_part(tmp_path: Path) -> None:
    """A rolling check reading other columns than the day's checks: a query per part, each check reading its own.

    https://github.com/ottogroup/koality/issues/669
    """
    config_path = tmp_path / "checks.yaml"
    checks = [
        {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 0.1},
        {"check_type": "RelCountChangeCheck", "check_column": "*", "rolling_days": 30, "upper_threshold": 0.5},
    ]
    config = {
        "name": "explain",
        "database_setup": "",
        "database_accessor": "src",
        "defaults": {"table": "orders", "filters": DATE_FILTER},
        "check_bundles": [{"name": "b", "checks": checks}],
    }
    config_path.write_text(yaml.safe_dump(config))

    explanation = _json(config_path)
    fetches = explanation["fetch_queries"]

    assert [fetch["table"] for fetch in fetches] == ["orders (part 1 of 2)", "orders (part 2 of 2)"]
    nulls, rolling = (check["query"] for check in explanation["checks"])
    assert '"koality_stage".main."orders"' in nulls
    # Under the table's name, which SQL may qualify columns with
    assert '"koality_stage"."koality_part2"."orders"' in rolling
    assert [" ".join(fetch["query"].split()).split(" FROM ")[0] for fetch in fetches] == [
        "SELECT amount, d",
        "SELECT d",
    ]


def test_fetch_in_parts_false_shows_the_one_fetch(tmp_path: Path) -> None:
    """With the opt-out, a table's one fetch query, which its checks read (https://github.com/ottogroup/koality/issues/669)."""
    config_path = tmp_path / "checks.yaml"
    checks = [
        {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 0.1},
        {"check_type": "RelCountChangeCheck", "check_column": "*", "rolling_days": 30, "upper_threshold": 0.5},
    ]
    config = {
        "name": "explain",
        "database_setup": "",
        "database_accessor": "src",
        "defaults": {"table": "orders", "filters": DATE_FILTER, "fetch_in_parts": False},
        "check_bundles": [{"name": "b", "checks": checks}],
    }
    config_path.write_text(yaml.safe_dump(config))

    explanation = _json(config_path)

    assert [fetch["table"] for fetch in explanation["fetch_queries"]] == ["orders"]
    assert all('"koality_stage".main."orders"' in check["query"] for check in explanation["checks"])


def test_explain_shows_the_copy_a_run_without_an_accessor_stages(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its query among the fetch queries, the checks reading it, and their SQL reading the copy.

    https://github.com/ottogroup/koality/issues/770
    """
    from koality.executor import CheckExecutor  # noqa: PLC0415
    from koality.explain import explain, to_text  # noqa: PLC0415
    from koality.models import Config  # noqa: PLC0415

    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute("CREATE TABLE src.paths AS SELECT DATE '2024-01-10' AS d, 'a\\b' AS s, 1 AS n")
    # `src` stands for a MySQL database, which reads a backslash in a value as an escape
    monkeypatch.setattr(DuckDBBackend, "_database_of", lambda _self, table: (None, "mysql" if "src" in table else None))
    day = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
    checks = [
        {
            "check_type": "CountCheck",
            "metric_name": "backslash",
            "filters": {**day, "s": {"column": "s", "value": "a\\b"}},
        },
        {"check_type": "CountCheck", "metric_name": "day", "filters": day},
    ]
    config = Config.model_validate(
        {
            "name": "copies",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "src.paths", "check_column": "*"},
            "check_bundles": [{"name": "b", "checks": [{**check, "lower_threshold": 0} for check in checks]}],
        },
    )
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    explanation = explain(config, executor)

    (copy,) = explanation["fetch_queries"]
    assert copy["table"] == 'src.paths (rows for the filters its source applies otherwise, as "koality_copy_0")'
    assert copy["read_by"] == ["backslash"]
    assert "a\\b" not in copy["query"]
    assert "plan" in copy
    backslash, plain = explanation["checks"]
    assert '"koality_stage"."koality_copy_0"."paths"' in backslash["query"]
    # Planned on the table, as explain doesn't stage the copy
    assert "plan" in backslash
    assert "plan_error" not in backslash
    assert '"src"."paths"' in plain["query"]
    assert "plan" in plain
    text = to_text(explanation)
    assert "which backslash read" in text
    assert "Read by: backslash" in text


def test_unconnected_explain_fetches_an_expressions_columns(registry: None) -> None:  # noqa: ARG001
    """As a run of a table with those columns does: a row fetch's select list, also without the table's columns.

    Rows are fetched, e.g., at a source that computes aggregates otherwise than DuckDB
    (https://github.com/ottogroup/koality/issues/770).
    """
    from koality.explain import explain  # noqa: PLC0415
    from koality.models import Config  # noqa: PLC0415

    class RowsBackend(DuckDBBackend):
        aggregates_like_duckdb = False

    register_backend(RowsBackend)
    config = Config.model_validate(
        {
            "name": "expressions",
            "database_setup": "",
            "database_accessor": "",
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "ReconciliationCheck",
                            "name": "difference",
                            "left_table": "orders",
                            "right_table": "sales",
                            "right_accessor": "mart",
                            "aggregate": "SUM(amount)",
                            "columns_right": ["amount"],
                            "filters_right": {"x": {"column": "x * 10", "value": 20, "operator": ">"}},
                            "lower_threshold": 0,
                        },
                    ],
                },
            ],
        },
    )

    (remote,) = explain(config)["fetch_queries"]

    assert remote["table"] == "sales (rows read for difference at mart)"
    assert remote["query"].startswith("SELECT amount, x FROM")
