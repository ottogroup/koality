# Copyright (c) 2026 koality maintainers
"""Closing an executor releases what its database_setup attached (https://github.com/ottogroup/koality/issues/691)."""

from pathlib import Path

import duckdb
import pytest

from koality import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration


def test_closing_detaches_what_database_setup_attached(tmp_path: Path) -> None:
    """Another executor of the config can attach the same file afterwards, which it can't while the first is open."""
    database = tmp_path / "shop.duckdb"
    with duckdb.connect(database) as connection:
        connection.sql("CREATE TABLE orders AS SELECT 1 AS amount")
    check = {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1}
    config = Config.model_validate(
        {
            "name": "shop",
            "database_setup": f"ATTACH '{database.as_posix()}' AS shop;",
            "database_accessor": "shop",
            "check_bundles": [{"name": "orders", "checks": [check]}],
        },
    )

    with CheckExecutor(config, send_alerts=False) as executor:
        assert executor.run()[0]["RESULT"] == "SUCCESS"
        with pytest.raises(duckdb.Error, match="already attached"):
            CheckExecutor(config, send_alerts=False)
    with CheckExecutor(config, send_alerts=False) as executor:
        assert executor.run()[0]["RESULT"] == "SUCCESS"


def test_a_failure_to_close_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    """E.g. `koality run` interrupted reports the interruption (https://github.com/ottogroup/koality/issues/736)."""
    config = Config.model_validate(
        {
            "name": "shop",
            "database_setup": "",
            "database_accessor": "",
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [{"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 0}],
                },
            ],
        },
    )

    def failing() -> None:
        msg = "Could not close"
        raise duckdb.IOException(msg)

    def run(*, interrupted: bool) -> None:
        with CheckExecutor(config, send_alerts=False) as executor:
            executor.close = failing  # ty: ignore[invalid-assignment]
            if interrupted:
                raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        run(interrupted=True)
    assert "Could not close the executor's connection: Could not close" in caplog.text
    caplog.clear()
    # Nor does it fail a block that did its work, e.g. a run whose results are written
    run(interrupted=False)
    assert "Could not close the executor's connection: Could not close" in caplog.text
