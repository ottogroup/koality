# Copyright (c) 2026 koality maintainers
r"""Fixtures for opt-in live Databricks SQL warehouse tests (https://github.com/ottogroup/koality/issues/572).

Never run by CI (there's no Databricks emulator, and the project has no workspace): they're for anyone with a
Databricks SQL warehouse to check koality against it through the community `databricks` extension. Skipped unless
KOALITY_DATABRICKS_LIVE=1 and the variables below are set, with KOALITY_DATABRICKS_TOKEN or KOALITY_DATABRICKS_CLIENT_ID
and KOALITY_DATABRICKS_CLIENT_SECRET (a service principal). KOALITY_DATABRICKS_TABLE is schema.table in
KOALITY_DATABRICKS_CATALOG, and KOALITY_DATABRICKS_DATE_COLUMN a DATE or TIMESTAMP_NTZ column (whose day the extension
sends to the warehouse); the results test also needs KOALITY_DATABRICKS_RESULTS_SCHEMA, a schema of that catalog the
user may create tables in.

    KOALITY_DATABRICKS_LIVE=1 KOALITY_DATABRICKS_HOST=my-workspace.cloud.databricks.com \
    KOALITY_DATABRICKS_WAREHOUSE_ID=abc123def456 KOALITY_DATABRICKS_TOKEN=dapi... KOALITY_DATABRICKS_CATALOG=main \
    KOALITY_DATABRICKS_TABLE=sales.orders KOALITY_DATABRICKS_COLUMN=amount KOALITY_DATABRICKS_DATE_COLUMN=order_date \
    KOALITY_DATABRICKS_DATE=2024-01-31 KOALITY_DATABRICKS_RESULTS_SCHEMA=dq poe test_databricks_live
"""

import os
from dataclasses import dataclass

import pytest

from koality.utils import sql_literal

_VARIABLES = ("HOST", "WAREHOUSE_ID", "CATALOG", "TABLE", "COLUMN", "DATE_COLUMN", "DATE")


@dataclass(frozen=True)
class Databricks:
    """Where the live tests read: a table of a Unity Catalog catalog, a column of it, and a day of its date column."""

    host: str
    warehouse_id: str
    catalog: str
    table: str
    column: str
    date_column: str
    date: str
    #: The secret's credentials: TOKEN, or CLIENT_ID and CLIENT_SECRET
    credentials: dict[str, str]
    results_schema: str | None

    @property
    def database_setup(self) -> str:
        """Return the setup that creates the secret and attaches the catalog as `dbx`, with that secret."""
        options = {"HOST": self.host, "WAREHOUSE_ID": self.warehouse_id, **self.credentials}
        settings = ", ".join(f"{name} {sql_literal(value)}" for name, value in options.items())
        return (
            f"CREATE SECRET koality_databricks (TYPE databricks, {settings}); "
            f"ATTACH {sql_literal(self.catalog)} AS dbx (TYPE databricks, SECRET koality_databricks)"
        )


@pytest.fixture
def databricks() -> Databricks:
    """Return the warehouse and table to test against, or skip without KOALITY_DATABRICKS_LIVE=1 and its variables."""
    if not os.environ.get("KOALITY_DATABRICKS_LIVE"):
        pytest.skip("Set KOALITY_DATABRICKS_LIVE=1 to run live Databricks tests (requires a SQL warehouse).")
    values = {name: os.environ.get(f"KOALITY_DATABRICKS_{name}") for name in _VARIABLES}
    if missing := [f"KOALITY_DATABRICKS_{name}" for name, value in values.items() if not value]:
        pytest.skip(f"Set {', '.join(missing)} to the warehouse and table to test against.")
    client_id, client_secret = (os.environ.get(f"KOALITY_DATABRICKS_{name}") for name in ("CLIENT_ID", "CLIENT_SECRET"))
    if token := os.environ.get("KOALITY_DATABRICKS_TOKEN"):
        credentials = {"TOKEN": token}
    elif client_id and client_secret:
        credentials = {"CLIENT_ID": client_id, "CLIENT_SECRET": client_secret}
    else:
        pytest.skip(
            "Set KOALITY_DATABRICKS_TOKEN, or KOALITY_DATABRICKS_CLIENT_ID and KOALITY_DATABRICKS_CLIENT_SECRET.",
        )
    return Databricks(
        **{name.lower(): value for name, value in values.items()},  # ty: ignore[invalid-argument-type]
        credentials=credentials,
        results_schema=os.environ.get("KOALITY_DATABRICKS_RESULTS_SCHEMA"),
    )
