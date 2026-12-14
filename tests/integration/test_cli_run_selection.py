# Copyright (c) 2026 koality maintainers
"""`koality run --bundle/--check-type/--tag/--exclude-tag`: run some of the checks (https://github.com/ottogroup/koality/issues/537)."""

import gc
import json
from pathlib import Path

import duckdb
import pytest
import yaml
from click.testing import CliRunner

from koality.cli import EXIT_CHECKS_FAILED, EXIT_ERROR, EXIT_OK, cli
from koality.executor import CheckExecutor, Selection
from koality.models import Config

pytestmark = pytest.mark.integration


def _config(tmp_path: Path) -> Path:
    """Two bundles; `products` reads a table that doesn't exist, so running it fails the run."""
    path = tmp_path / "checks.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "selection",
                "database_setup": f"ATTACH '{tmp_path / 'source.duckdb'}' AS source;",
                "database_accessor": "source",
                "defaults": {
                    "result_table": "results",
                    "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                },
                "check_bundles": [
                    {
                        "name": "orders",
                        "defaults": {"table": "orders", "tags": ["hourly"]},
                        "checks": [
                            {"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1},
                            {"check_type": "NullRatioCheck", "check_column": "status", "upper_threshold": 0},
                            {
                                "check_type": "DistinctRatioCheck",
                                "check_column": "status",
                                "lower_threshold": 0,
                                "tags": ["nightly"],
                            },
                        ],
                    },
                    {
                        "name": "products",
                        "defaults": {"table": "products"},
                        "checks": [{"check_type": "CountCheck", "check_column": "*", "lower_threshold": 1}],
                    },
                ],
            },
        ),
    )
    with duckdb.connect(str(tmp_path / "source.duckdb")) as connection:
        connection.execute(
            "CREATE TABLE orders AS SELECT DATE '2024-01-10' AS d, s AS status FROM (VALUES ('open'), (NULL)) v(s)",
        )
    return path


def _run(config_path: Path, *args: str) -> tuple[int, dict | str]:
    result = CliRunner().invoke(cli, ["run", "--config_path", str(config_path), "--format", "json", *args])
    if result.exit_code == EXIT_ERROR:
        return result.exit_code, result.output
    return result.exit_code, json.loads(result.stdout)


def _checks(report: dict | str) -> list[tuple[str, int, str]]:
    assert isinstance(report, dict), report
    return [(check["bundle"], check["index"], check["check_type"]) for check in report["checks"]]


def test_bundle(tmp_path: Path) -> None:
    """Only the bundle's checks run: the other bundle's missing table isn't read, and result_table has its results."""
    config_path = _config(tmp_path)
    exit_code, report = _run(config_path, "--bundle", "orders")
    assert exit_code == EXIT_CHECKS_FAILED  # the NULL ratio
    assert _checks(report) == [
        ("orders", 0, "CountCheck"),
        ("orders", 1, "NullRatioCheck"),
        ("orders", 2, "DistinctRatioCheck"),
    ]
    # The run's connection, still referenced by the CLI's frames, holds the file
    gc.collect()
    with duckdb.connect(str(tmp_path / "source.duckdb")) as connection:
        assert connection.execute('SELECT COUNT(*), COUNT(DISTINCT "TABLE") FROM results').fetchone() == (3, 1)


def test_all_bundles_read_the_missing_table(tmp_path: Path) -> None:
    """Without a selection, the products bundle's missing table fails the run."""
    exit_code, output = _run(_config(tmp_path))
    assert exit_code == EXIT_ERROR, output


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        pytest.param(["--check-type", "NullRatioCheck"], [("orders", 1, "NullRatioCheck")], id="check-type"),
        # Positions in the configuration, also of a check after one left out
        pytest.param(["--tag", "nightly"], [("orders", 2, "DistinctRatioCheck")], id="tag"),
        pytest.param(
            ["--tag", "hourly", "--tag", "nightly", "--check-type", "CountCheck"],
            [("orders", 0, "CountCheck")],
            id="tags-and-type",
        ),
        pytest.param(
            ["--bundle", "orders", "--exclude-tag", "nightly"],
            [("orders", 0, "CountCheck"), ("orders", 1, "NullRatioCheck")],
            id="exclude-tag",
        ),
    ],
)
def test_selection(tmp_path: Path, args: list[str], expected: list[tuple[str, int, str]]) -> None:
    """A check of one of an option's values is selected, if it matches every option given."""
    _, report = _run(_config(tmp_path), *args)
    assert _checks(report) == expected


@pytest.mark.parametrize(
    ("args", "error"),
    [
        (["--bundle", "order"], "No bundle named 'order'; the bundles are 'orders', 'products'"),
        (["--tag", "nighly"], "No check has the tag 'nighly'; the checks' tags are 'hourly', 'nightly'"),
        (["--exclude-tag", "nighly"], "No check has the tag 'nighly'"),
        (["--check-type", "FreshnessCheck"], "No check of type 'FreshnessCheck'; the configuration's types are"),
        (
            ["--bundle", "products", "--tag", "nightly"],
            "No check matches the selection (--bundle products --tag nightly)",
        ),
    ],
)
def test_selection_errors(tmp_path: Path, args: list[str], error: str) -> None:
    """A bundle or tag the config doesn't have, or a selection of no check, exits with 2 before database_setup runs."""
    config_path = _config(tmp_path)
    config_path.write_text(
        config_path.read_text().replace("database_setup: ATTACH", "database_setup: SELECT error('ran'); ATTACH"),
    )
    exit_code, output = _run(config_path, *args)
    assert exit_code == EXIT_ERROR
    assert error in output
    assert "ran" not in output


def test_explain_tags(tmp_path: Path) -> None:
    """`koality explain` selects by tags, too."""
    result = CliRunner().invoke(
        cli,
        ["explain", "--config_path", str(_config(tmp_path)), "--exclude-tag", "hourly", "--format", "json"],
    )
    assert result.exit_code == EXIT_OK, result.output
    checks = json.loads(result.stdout)["checks"]
    assert [(check["bundle"], check["index"]) for check in checks] == [("orders", 2), ("products", 0)]


def test_missing_columns_of_the_selected_checks(tmp_path: Path) -> None:
    """`find_missing_columns` of an executor with a selection looks up its checks' tables only."""
    config = Config.model_validate(yaml.safe_load(_config(tmp_path).read_text()))
    executor = CheckExecutor(config, selection=Selection(bundles=["products"]))
    try:
        (problem,) = executor.find_missing_columns()
        assert problem.startswith("bundle 'products', check 0 (CountCheck): Failed to load data for table products")
        executor.selection = Selection(tags=["nightly"])
        assert executor.find_missing_columns() == []
    finally:
        executor.duckdb_client.close()


def test_run_error_alerts_of_the_selected_bundles(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A run that fails before its checks alerts the selected bundles' destinations, not the others'."""
    sent: list[str] = []
    monkeypatch.setattr("koality.alerts._send", lambda alert, _body: sent.append(alert.url))
    config_path = _config(tmp_path)
    config = yaml.safe_load(config_path.read_text())
    config["database_setup"] = "SELECT error('setup failed');"
    for bundle in config["check_bundles"]:
        bundle["defaults"]["alerts"] = [{"type": "webhook", "url": f"https://alerts.example/{bundle['name']}"}]
    config_path.write_text(yaml.safe_dump(config))
    exit_code, _ = _run(config_path, "--bundle", "orders")
    assert exit_code == EXIT_ERROR
    assert sent == ["https://alerts.example/orders"]


def test_a_selection_error_replaces_an_earlier_log(tmp_path: Path) -> None:
    """log_path says the run failed, so an earlier run's block doesn't read as this run's."""
    log_path = tmp_path / "koality.log"
    log_path.write_text('2020-01-01T00:00:00Z koality "selection": FAIL (1 checks, 1 failed, 0 errored)\n')
    config_path = _config(tmp_path)
    config = yaml.safe_load(config_path.read_text())
    config["defaults"]["log_path"] = str(log_path)
    config_path.write_text(yaml.safe_dump(config))
    exit_code, _ = _run(config_path, "--bundle", "order")
    assert exit_code == EXIT_ERROR
    assert "ERROR: the run failed with KoalityError before its checks had results" in log_path.read_text()
