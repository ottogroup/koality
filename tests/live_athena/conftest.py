# Copyright (c) 2026 koality maintainers
r"""Fixtures for opt-in live Amazon Athena tests (https://github.com/ottogroup/koality/issues/189).

Never run by CI (there's no Athena emulator, and the project has no AWS account): they're for anyone with an Athena
workgroup to check koality against it. Skipped unless KOALITY_ATHENA_LIVE=1 and the variables below are set;
credentials come from the AWS credential chain (e.g. `aws sso login`, AWS_PROFILE or instance roles).

    KOALITY_ATHENA_LIVE=1 KOALITY_ATHENA_REGION=eu-central-1 KOALITY_ATHENA_WORKGROUP=primary \
    KOALITY_ATHENA_DATABASE=my_db KOALITY_ATHENA_TABLE=orders KOALITY_ATHENA_COLUMN=amount \
    KOALITY_ATHENA_DATE_COLUMN=order_date KOALITY_ATHENA_DATE=2024-01-31 poe test_athena_live
"""

import os
from dataclasses import dataclass

import pytest

_VARIABLES = ("REGION", "WORKGROUP", "DATABASE", "TABLE", "COLUMN", "DATE_COLUMN", "DATE")


@dataclass(frozen=True)
class Athena:
    """Where the live tests read: a table of an Athena database, a column of it, and a day of its date column."""

    region: str
    workgroup: str
    database: str
    table: str
    column: str
    date_column: str
    date: str

    @property
    def database_setup(self) -> str:
        """Return the setup that attaches the workgroup as `ath`, with credentials from the AWS credential chain."""
        return (
            "CREATE SECRET koality_athena (TYPE aws, PROVIDER credential_chain, REFRESH 'auto'); "
            f"ATTACH 'athena://{self.region}' AS ath "
            f"(TYPE athena, WorkGroup '{self.workgroup}', Catalog 'AwsDataCatalog', Database '{self.database}')"
        )


@pytest.fixture
def athena() -> Athena:
    """Return the workgroup and table to test against, or skip without KOALITY_ATHENA_LIVE=1 and its variables."""
    if not os.environ.get("KOALITY_ATHENA_LIVE"):
        pytest.skip("Set KOALITY_ATHENA_LIVE=1 to run live Athena tests (requires AWS credentials).")
    values = {name: os.environ.get(f"KOALITY_ATHENA_{name}") for name in _VARIABLES}
    if missing := [f"KOALITY_ATHENA_{name}" for name, value in values.items() if not value]:
        pytest.skip(f"Set {', '.join(missing)} to the workgroup and table to test against.")
    return Athena(**{name.lower(): value for name, value in values.items()})  # ty: ignore[invalid-argument-type]
