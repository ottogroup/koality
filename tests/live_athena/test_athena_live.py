# Copyright (c) 2026 koality maintainers
"""Opt-in live tests against a real Amazon Athena workgroup (https://github.com/ottogroup/koality/issues/189).

Skipped unless KOALITY_ATHENA_LIVE=1 (see conftest.py); never run by CI. They check what can't be checked without
Athena: that AWS's `athena` extension installs from `aws.amazon.com` and attaches, that the default backend's SQL
(the fetch query's literals and `CAST(… AS DATE)`, and the aggregates computed at the source) runs there with the same
values, and that results are written to another database, as Athena is read-only.
"""

from pathlib import Path
from typing import Any

import pytest

from koality.backends import AthenaBackend
from koality.exceptions import DatabaseError
from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config
from tests.live_athena.conftest import Athena

pytestmark = pytest.mark.athena_live


def _config(athena: Athena, tmp_path: Path, **defaults: Any) -> Config:  # noqa: ANN401
    results = tmp_path / "results.duckdb"
    return Config.model_validate(
        {
            "name": "athena-live",
            "extensions": ["aws", {"name": "athena", "repository": "aws.amazon.com"}],
            "database_setup": f"{athena.database_setup}; ATTACH '{results}' AS results",
            "database_accessor": "ath",
            "defaults": {
                "table": f"{athena.database}.{athena.table}",
                "filters": {"day": {"column": athena.date_column, "value": athena.date, "type": "date"}},
                **defaults,
            },
            "check_bundles": [
                {
                    "name": "live",
                    # Not compared with thresholds: the test table's values aren't known here
                    "defaults": {"monitor_only": True},
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*"},
                        {"check_type": "NullRatioCheck", "check_column": athena.column},
                        {"check_type": "CountCheck", "check_column": athena.column, "distinct": True},
                    ],
                },
            ],
        },
    )


def test_checks_run_through_the_athena_backend(athena: Athena, tmp_path: Path) -> None:
    """The extension installs and attaches; the checks run on the fetched rows of the day."""
    executor = CheckExecutor(_config(athena, tmp_path))

    results = executor.run()

    assert isinstance(executor.backend, AthenaBackend)
    assert not executor.check_errored, results
    assert [result["RESULT"] for result in results] == ["MONITOR_ONLY"] * 3


def test_aggregates_computed_at_athena_equal_those_from_fetched_rows(athena: Athena, tmp_path: Path) -> None:
    """With aggregate_at_source, Athena computes the values (https://github.com/ottogroup/koality/issues/238)."""
    fetching = CheckExecutor(_config(athena, tmp_path))
    fetched = fetching.run()
    # Frees results.duckdb, which another connection can't attach while this one has it attached
    fetching.duckdb_client.close()
    executor = CheckExecutor(_config(athena, tmp_path, aggregate_at_source=True))

    aggregated = executor.run()

    assert [result["VALUE"] for result in aggregated] == pytest.approx([result["VALUE"] for result in fetched])
    assert all(check.aggregate_table is not None for check in executor.checks)


def test_results_go_to_another_database_not_athena(athena: Athena, tmp_path: Path) -> None:
    """Athena is read-only: result_table in an attached DuckDB file works, one in Athena's catalog is refused."""
    executor = CheckExecutor(_config(athena, tmp_path, result_table="results.main.dqm_results"))
    executor.run()
    rows = executor.duckdb_client.execute("SELECT COUNT(*) FROM results.main.dqm_results").fetchone()
    assert rows == (3,)
    # Frees results.duckdb, which another connection can't attach while this one has it attached
    executor.duckdb_client.close()

    with pytest.raises(DatabaseError, match="Athena is read-only"):
        CheckExecutor(_config(athena, tmp_path, result_table="dqm_results")).run()


def test_explain_and_validate_connect(athena: Athena, tmp_path: Path) -> None:
    """`explain --connect` plans the fetch query on the attached catalog; `validate --connect` finds the columns."""
    config = _config(athena, tmp_path)
    executor = CheckExecutor(config, writes_log=False)

    explanation = explain(config, executor)

    assert all("plan_error" not in entry for entry in explanation["fetch_queries"]), explanation["fetch_queries"]
    assert executor.find_missing_columns() == []
