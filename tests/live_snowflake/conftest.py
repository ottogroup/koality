# Copyright (c) 2026 koality maintainers
r"""Fixtures for opt-in live Snowflake tests (https://github.com/ottogroup/koality/issues/448).

Never run by CI (there's no Snowflake emulator, and the project has no Snowflake account): they're for anyone with a
Snowflake account to check koality against it. They need the ADBC Snowflake driver (see docs/databases/snowflake.md),
and are skipped unless KOALITY_SNOWFLAKE_LIVE=1 and the variables below are set, with KOALITY_SNOWFLAKE_PASSWORD or
KOALITY_SNOWFLAKE_PRIVATE_KEY_FILE (and KOALITY_SNOWFLAKE_PRIVATE_KEY_PASSWORD if the key is encrypted).
KOALITY_SNOWFLAKE_TABLE is schema.table in KOALITY_SNOWFLAKE_DATABASE; the results test also needs
KOALITY_SNOWFLAKE_RESULTS_SCHEMA, a schema the user may create tables in.

    KOALITY_SNOWFLAKE_LIVE=1 KOALITY_SNOWFLAKE_ACCOUNT=myorg-myaccount KOALITY_SNOWFLAKE_USER=koality \
    KOALITY_SNOWFLAKE_PRIVATE_KEY_FILE=~/.ssh/snowflake_key.p8 KOALITY_SNOWFLAKE_WAREHOUSE=COMPUTE_WH \
    KOALITY_SNOWFLAKE_DATABASE=ANALYTICS KOALITY_SNOWFLAKE_TABLE=SALES.ORDERS KOALITY_SNOWFLAKE_COLUMN=AMOUNT \
    KOALITY_SNOWFLAKE_DATE_COLUMN=ORDER_DATE KOALITY_SNOWFLAKE_DATE=2024-01-31 \
    KOALITY_SNOWFLAKE_RESULTS_SCHEMA=DQ poe test_snowflake_live
"""

import os
from dataclasses import dataclass

import pytest

from koality.utils import sql_literal

_VARIABLES = ("ACCOUNT", "USER", "WAREHOUSE", "DATABASE", "TABLE", "COLUMN", "DATE_COLUMN", "DATE")


@dataclass(frozen=True)
class Snowflake:
    """Where the live tests read: a table of a Snowflake database, a column of it, and a day of its date column."""

    account: str
    user: str
    warehouse: str
    database: str
    table: str
    column: str
    date_column: str
    date: str
    #: The secret's credentials: PASSWORD, or AUTH_TYPE 'key_pair' with PRIVATE_KEY_FILE (and PRIVATE_KEY_PASSWORD)
    credentials: dict[str, str]
    results_schema: str | None

    @property
    def database_setup(self) -> str:
        """Return the setup that creates the secret and attaches the database as `sf`, with that secret."""
        options = {
            "ACCOUNT": self.account,
            "USER": self.user,
            "WAREHOUSE": self.warehouse,
            "DATABASE": self.database,
            **self.credentials,
        }
        settings = ", ".join(f"{name} {sql_literal(value)}" for name, value in options.items())
        return (
            f"CREATE SECRET koality_snowflake (TYPE snowflake, {settings}); "
            "ATTACH '' AS sf (TYPE snowflake, SECRET koality_snowflake, READ_ONLY)"
        )


@pytest.fixture
def snowflake() -> Snowflake:
    """Return the account and table to test against, or skip without KOALITY_SNOWFLAKE_LIVE=1 and its variables."""
    if not os.environ.get("KOALITY_SNOWFLAKE_LIVE"):
        pytest.skip("Set KOALITY_SNOWFLAKE_LIVE=1 to run live Snowflake tests (requires a Snowflake account).")
    values = {name: os.environ.get(f"KOALITY_SNOWFLAKE_{name}") for name in _VARIABLES}
    if missing := [f"KOALITY_SNOWFLAKE_{name}" for name, value in values.items() if not value]:
        pytest.skip(f"Set {', '.join(missing)} to the account and table to test against.")
    if key_file := os.environ.get("KOALITY_SNOWFLAKE_PRIVATE_KEY_FILE"):
        credentials = {"AUTH_TYPE": "key_pair", "PRIVATE_KEY_FILE": os.path.expanduser(key_file)}  # noqa: PTH111
        if passphrase := os.environ.get("KOALITY_SNOWFLAKE_PRIVATE_KEY_PASSWORD"):
            credentials["PRIVATE_KEY_PASSWORD"] = passphrase
    elif password := os.environ.get("KOALITY_SNOWFLAKE_PASSWORD"):
        credentials = {"PASSWORD": password}
    else:
        pytest.skip("Set KOALITY_SNOWFLAKE_PASSWORD or KOALITY_SNOWFLAKE_PRIVATE_KEY_FILE to authenticate.")
    return Snowflake(
        **{name.lower(): value for name, value in values.items()},  # ty: ignore[invalid-argument-type]
        credentials=credentials,
        results_schema=os.environ.get("KOALITY_SNOWFLAKE_RESULTS_SCHEMA"),
    )
