# Copyright (c) 2026 koality maintainers
r"""Fixtures for opt-in live Amazon Redshift tests (https://github.com/ottogroup/koality/issues/567).

Never run by CI (there's no Redshift emulator, and the project has no AWS account): they're for anyone with a Redshift
Serverless workgroup or provisioned cluster to check koality against it. Skipped unless KOALITY_REDSHIFT_LIVE=1 and
the variables below are set, with KOALITY_REDSHIFT_WORKGROUP and KOALITY_REDSHIFT_ACCOUNT_ID, or
KOALITY_REDSHIFT_CLUSTER. Credentials come from the AWS credential chain (e.g. `aws sso login`, AWS_PROFILE or instance
roles); the user needs IAM access to the workgroup or cluster. KOALITY_REDSHIFT_TABLE is schema.table in
KOALITY_REDSHIFT_DATABASE; the results test also needs KOALITY_REDSHIFT_RESULTS_SCHEMA, a schema the user may create
tables in.

    KOALITY_REDSHIFT_LIVE=1 KOALITY_REDSHIFT_REGION=eu-central-1 KOALITY_REDSHIFT_WORKGROUP=analytics \
    KOALITY_REDSHIFT_ACCOUNT_ID=123456789012 KOALITY_REDSHIFT_DATABASE=dev KOALITY_REDSHIFT_TABLE=sales.orders \
    KOALITY_REDSHIFT_COLUMN=amount KOALITY_REDSHIFT_DATE_COLUMN=order_date KOALITY_REDSHIFT_DATE=2024-01-31 \
    KOALITY_REDSHIFT_RESULTS_SCHEMA=dq poe test_redshift_live
"""

import os
from dataclasses import dataclass

import pytest

from koality.utils import sql_literal

_VARIABLES = ("REGION", "DATABASE", "TABLE", "COLUMN", "DATE_COLUMN", "DATE")


@dataclass(frozen=True)
class Redshift:
    """Where the live tests read: a table of a Redshift database, a column of it, and a day of its date column."""

    region: str
    database: str
    table: str
    column: str
    date_column: str
    date: str
    #: WORKGROUP and ACCOUNT_ID of a Serverless workgroup, or CLUSTER of a provisioned cluster
    target: dict[str, str]
    results_schema: str | None

    @property
    def database_setup(self) -> str:
        """Return the setup that loads AWS's extension and attaches the target as `rs`, with the AWS credential chain.

        Loaded here, `FROM` its repository, rather than in the config's `extensions`: koality can't load an extension
        from a named repository yet (https://github.com/ottogroup/koality/issues/582).
        """
        options = {"REGION": self.region, **self.target, "DATABASE": self.database}
        settings = ", ".join(f"{name} {sql_literal(value)}" for name, value in options.items())
        return (
            "INSTALL redshift FROM 'aws.amazon.com'; LOAD redshift FROM 'aws.amazon.com'; "
            f"ATTACH '' AS rs (TYPE redshift, {settings}, CREDENTIAL_PROVIDER 'aws_default_chain')"
        )


@pytest.fixture
def redshift() -> Redshift:
    """Return the target and table to test against, or skip without KOALITY_REDSHIFT_LIVE=1 and its variables."""
    if not os.environ.get("KOALITY_REDSHIFT_LIVE"):
        pytest.skip("Set KOALITY_REDSHIFT_LIVE=1 to run live Redshift tests (requires AWS credentials and Redshift).")
    values = {name: os.environ.get(f"KOALITY_REDSHIFT_{name}") for name in _VARIABLES}
    if missing := [f"KOALITY_REDSHIFT_{name}" for name, value in values.items() if not value]:
        pytest.skip(f"Set {', '.join(missing)} to the database and table to test against.")
    workgroup, account_id = os.environ.get("KOALITY_REDSHIFT_WORKGROUP"), os.environ.get("KOALITY_REDSHIFT_ACCOUNT_ID")
    if workgroup and account_id:
        target = {"WORKGROUP": workgroup, "ACCOUNT_ID": account_id}
    elif cluster := os.environ.get("KOALITY_REDSHIFT_CLUSTER"):
        target = {"CLUSTER": cluster}
    else:
        pytest.skip("Set KOALITY_REDSHIFT_WORKGROUP and KOALITY_REDSHIFT_ACCOUNT_ID, or KOALITY_REDSHIFT_CLUSTER.")
    return Redshift(
        **{name.lower(): value for name, value in values.items()},  # ty: ignore[invalid-argument-type]
        target=target,
        results_schema=os.environ.get("KOALITY_REDSHIFT_RESULTS_SCHEMA"),
    )
