# Copyright (c) 2026 koality maintainers
"""One configuration for two schemas: `koality run --var` (https://github.com/ottogroup/koality/issues/628)."""

import json
from pathlib import Path
from textwrap import dedent

import duckdb
import pytest
from click.testing import CliRunner

from koality.cli import cli

pytestmark = pytest.mark.integration


@pytest.fixture
def config_path(tmp_path: Path) -> Path:
    """Return a configuration whose tables and results take SCHEMA, of a database file with a schema each."""
    database = tmp_path / "shop.duckdb"
    with duckdb.connect(str(database)) as conn:
        conn.execute(
            "CREATE SCHEMA dev; CREATE SCHEMA prod; "
            "CREATE TABLE dev.orders AS SELECT 1 AS id, DATE '2024-01-02' AS day; "
            "CREATE TABLE prod.orders AS SELECT range AS id, DATE '2024-01-02' AS day FROM range(5)",
        )
    path = tmp_path / "checks.yaml"
    path.write_text(
        dedent(f"""\
        name: shop
        variables:
          SCHEMA: dev
          DAY: "2024-01-02"
        database_setup: "ATTACH '{database.as_posix()}' AS shop"
        database_accessor: shop
        defaults:
          result_table: shop.${{SCHEMA}}.dqm_results
          filters:
            day: {{column: day, value: "${{DAY}}", type: date}}
        check_bundles:
          - name: orders
            defaults:
              table: ${{SCHEMA}}.orders
            checks:
              - {{check_type: CountCheck, check_column: "*", lower_threshold: 1}}
        """),
        encoding="utf-8",
    )
    return path


def _run(config_path: Path, *arguments: str) -> tuple[int, dict]:
    report = config_path.parent / "report.json"
    result = CliRunner().invoke(
        cli,
        ["run", "--config_path", str(config_path), "--format", "json", "--output", str(report), *arguments],
    )
    assert report.exists(), result.output
    return result.exit_code, json.loads(report.read_text(encoding="utf-8"))


# A run each, which passes: `koality run` keeps shop.duckdb attached after a failed check
# (https://github.com/ottogroup/koality/issues/736)
@pytest.mark.parametrize(
    ("arguments", "schema", "value"),
    [((), "dev", 1), (("--var", "SCHEMA=prod"), "prod", 5)],
)
def test_the_default_reads_dev_and_var_reads_prod(
    config_path: Path,
    arguments: tuple[str, ...],
    schema: str,
    value: int,
) -> None:
    """The same configuration reads, and writes its results to, the schema --var names."""
    code, report = _run(config_path, *arguments)

    assert (code, report["checks"][0]["value"], report["checks"][0]["table"]) == (0, value, f"{schema}.orders")
    with duckdb.connect(str(config_path.parent / "shop.duckdb"), read_only=True) as conn:
        query = f'SELECT "TABLE", VALUE FROM {schema}.dqm_results'  # noqa: S608 -- the test's own schema
        assert conn.execute(query).fetchall() == [(f"{schema}.orders", value)]


def test_a_filter_value_takes_a_variable(config_path: Path) -> None:
    """E.g. the date filter's day."""
    code, report = _run(config_path, "--var", "SCHEMA=prod", "--var", "DAY=2024-01-03")

    assert code == 1
    assert report["checks"][0]["date"] == "2024-01-03"
