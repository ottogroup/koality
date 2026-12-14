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
