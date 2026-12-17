# Copyright (c) 2026 koality maintainers
"""Opt-in live tests against a real Amazon Redshift (https://github.com/ottogroup/koality/issues/567).

Skipped unless KOALITY_REDSHIFT_LIVE=1 (see conftest.py); never run by CI. They check what can't be checked without
Redshift: that AWS's `redshift` extension installs and attaches, that the backend's Redshift SQL (the fetch query's
literals, `CAST(… AS DATE)`, a FreshnessCheck's source query, SVV_ALL_COLUMNS) runs there, and that results are
written to and read back from a Redshift table.
"""

import datetime as dt
import uuid
from typing import Any

import pytest

from koality.backends import RedshiftBackend, redshift_literal
from koality.executor import CheckExecutor
from koality.models import Config
from koality.utils import split_table_name
from tests.live_redshift.conftest import Redshift

pytestmark = pytest.mark.redshift_live


def _config(redshift: Redshift, **defaults: Any) -> Config:  # noqa: ANN401
    return Config.model_validate(
        {
            "name": "redshift-live",
            "extensions": [{"name": "redshift", "repository": "aws.amazon.com"}],
            "database_setup": redshift.database_setup,
            "database_accessor": "rs",
            "defaults": {
                "table": redshift.table,
                "filters": {"day": {"column": redshift.date_column, "value": redshift.date, "type": "date"}},
                **defaults,
            },
            "check_bundles": [
                {
                    "name": "live",
                    # Not compared with thresholds: the test table's values aren't known here
                    "defaults": {"monitor_only": True},
                    "checks": [
                        {"check_type": "CountCheck", "check_column": "*"},
                        {"check_type": "NullRatioCheck", "check_column": redshift.column},
                        {"check_type": "CountCheck", "check_column": redshift.column, "distinct": True},
                        {"check_type": "DuplicateCheck", "check_columns": [redshift.column, redshift.date_column]},
                        {"check_type": "RegexMatchCheck", "check_column": redshift.column, "regex_to_match": "[0-9]"},
                        {"check_type": "FreshnessCheck", "check_column": redshift.date_column, "unit": "days"},
                    ],
                },
            ],
        },
    )


def test_checks_run_through_the_redshift_backend(redshift: Redshift) -> None:
    """The extension installs and attaches; the checks run on the rows of the day fetched through redshift_query."""
    executor = CheckExecutor(_config(redshift))

    results = executor.run()

    assert isinstance(executor.backend, RedshiftBackend)
    assert not executor.check_errored, results
    assert [result["RESULT"] for result in results] == ["MONITOR_ONLY"] * 6


def test_a_literal_with_a_question_mark_and_a_backslash_is_the_text(redshift: Redshift) -> None:
    """Written with CHR(63) and CHR(92): the driver doesn't take it for a parameter marker, nor Redshift for escapes."""
    executor = CheckExecutor(_config(redshift), writes_log=False)
    text = "it's a?b\\c%_"

    assert executor.backend.query(f"SELECT {redshift_literal(text)} AS v").fetchall() == [(text,)]
    like = executor.backend.format_filter_value(text, "LIKE")
    assert executor.backend.query(f"SELECT {redshift_literal(text)} LIKE {like} AS v").fetchall() == [(True,)]


def test_results_are_written_to_redshift_and_read_back(redshift: Redshift) -> None:
    """result_table is created in Redshift, and its rows are what adaptive thresholds read."""
    if not redshift.results_schema:
        pytest.skip("Set KOALITY_REDSHIFT_RESULTS_SCHEMA to a schema the user may create tables in.")
    result_table = f"{redshift.results_schema}.koality_live_{uuid.uuid4().hex}"
    executor = CheckExecutor(_config(redshift, result_table=result_table))
    try:
        executor.run()
        day = dt.date.fromisoformat(redshift.date)

        history = executor.backend.read_results(
            result_table,
            "IDENTIFIER",
            ["row_count"],
            (day, day + dt.timedelta(days=1)),
        )

        assert [(row["DATE"], row["METRIC_NAME"]) for row in history] == [(day, "row_count")]
    finally:
        executor.backend.query(f"DROP TABLE IF EXISTS {result_table}")


def test_columns_come_from_svv_all_columns(redshift: Redshift) -> None:
    """`validate --connect` finds the configured columns, with Redshift's names of their types."""
    executor = CheckExecutor(_config(redshift), writes_log=False)

    assert executor.find_missing_columns() == []
    types = executor.backend.column_types(redshift.table)
    assert redshift.column.lower() in {column.lower() for column in types}


def test_the_tables_are_listed_for_init(redshift: Redshift) -> None:
    """`koality init --tables` finds the configured table (https://github.com/ottogroup/koality/issues/761)."""
    executor = CheckExecutor(_config(redshift), writes_log=False)

    tables = executor.backend.tables(["*"])

    name = split_table_name(redshift.table)[-1].lower()
    assert name in {split_table_name(table)[-1].lower() for table in tables}
