# Copyright (c) 2026 koality maintainers
"""RowDiffCheck's options and SQL (https://github.com/ottogroup/koality/issues/454)."""

from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import MatchRateCheck, RowDiffCheck
from koality.exceptions import KoalityError
from koality.executor import CheckExecutor, create_checks, data_requirements
from koality.models import Config
from koality.utils import DUCKDB_DIALECT

pytestmark = pytest.mark.unit


def _config(**check: Any) -> Config:  # noqa: ANN401
    return Config.model_validate(
        {
            "name": "row_diff",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "RowDiffCheck",
                            "left_table": "staging",
                            "right_table": "mart",
                            "join_columns": ["order_id"],
                            "compare_columns": ["amount"],
                            "upper_threshold": 0,
                            **check,
                        },
                    ],
                },
            ],
        },
    )


def test_name_and_label() -> None:
    """Named `row_diff_ratio`, of `<left>_VS_<right>`; its check_column is only shown."""
    (check,) = create_checks(_config(check_column="order_id"))

    assert isinstance(check, RowDiffCheck)
    assert (check.name, check.table, check.check_column) == ("row_diff_ratio", "staging_VS_mart", "order_id")


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"join_columns": []}, "needs join_columns"),
        ({"compare_columns": []}, "needs join_columns"),
        ({"compare_columns": ["amount", "Order_ID"]}, "can't name a join column"),
        ({"compare_columns": ['"order_id"']}, "can't name a join column"),
        ({"compare_columns": [" "]}, "can't be blank"),
    ],
)
def test_its_columns_are_validated(options: dict[str, Any], message: str) -> None:
    """At least one of each, and no compared column that's a join column, by the check and the config."""
    arguments = {"join_columns": ["order_id"], "compare_columns": ["amount"], **options}
    with pytest.raises(KoalityError, match=message):
        RowDiffCheck("", None, "staging", "mart", **arguments)
    with pytest.raises(ValidationError):
        _config(**options)


def test_it_fetches_the_join_and_compared_columns_with_the_filters() -> None:
    """Of each table, with its own filters."""
    config = _config(
        compare_columns=["amount", "status"],
        filters_left={"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
        filters_right={"day": {"column": "day", "value": "2024-01-10", "type": "date"}},
    )

    requirements = data_requirements(create_checks(config))

    assert requirements["staging"]["columns"] == {"order_id", "amount", "status", "d"}
    assert requirements["mart"]["columns"] == {"order_id", "amount", "status", "day"}


def test_a_table_in_another_database_is_read_there() -> None:
    """Its join and compared columns, in that database's SQL, with its filters; not fetched with the others."""
    (check,) = create_checks(
        _config(
            right_accessor="pg",
            filters_right={"day": {"column": "day", "value": "2024-01-10", "type": "date"}},
        ),
    )

    query = check.remote_query("right", DUCKDB_DIALECT, '"pg"."mart"')

    assert check.remote_sides == ["right"]
    assert "order_id AS koality_key_0" in query
    assert "amount AS koality_value_0" in query
    assert "CAST(day AS DATE) = DATE '2024-01-10'" in query
    assert set(data_requirements([check])) == {"staging"}


def test_the_value_counts_missing_keys_only_if_asked() -> None:
    """Among the keys in both tables, or with count_missing, of either."""
    (check,) = create_checks(_config())
    (missing,) = create_checks(_config(count_missing=True))

    assert "COUNTIF(koality_differs_0) * 1e0 / NULLIF(COUNTIF(koality_in_both), 0)" in check.query
    assert "COUNTIF(NOT koality_in_both OR koality_differs_0) * 1e0 / NULLIF(COUNT(*), 0)" in missing.query


def test_keys_go_to_keys_table_only_with_it() -> None:
    """The diagnostics list the keys with their differences; keys_query is for keys_table."""
    check = RowDiffCheck("", None, "staging", "mart", ["order_id"], ["amount"])

    assert check.keys_query() is None
    check.keys_limit = 5
    assert 'koality_key_0 AS "order_id"' in str(check.keys_query())
    check.crossed = "lower"
    assert check.keys_query() is None
    assert check.diagnostics_query() is None


def test_a_check_type_without_tables_in_other_databases_rejects_their_accessor() -> None:
    """A MatchRateCheck has no `remote_query`, so it can't read a table in another database."""
    with pytest.raises(KoalityError, match="doesn't read a table in another database"):
        MatchRateCheck("", None, "a", "b", "id", join_columns=["id"], left_accessor="pg")  # ty: ignore[unknown-argument]


def test_its_columns_are_named_once_and_a_count_suffixed() -> None:
    """`Id` and `id` are one column; a key column `count` isn't taken for the diagnostics' count of a row."""
    check = RowDiffCheck("", None, "a", "b", ["count", "Id", "x", "id"], ["s", "t", "S"])
    check.keys_limit = 5

    assert (check.join_columns, check.compare_columns) == (["count", "Id", "x"], ["s", "t"])
    assert 'koality_key_0 AS "count_1", koality_key_1 AS "Id"' in str(check.keys_query())


def test_missing_data_isn_t_shared_with_a_check_reading_another_database() -> None:
    """Nor with one whose table there couldn't be read, which skips its check of missing data."""
    local = RowDiffCheck("", None, "a", "b", ["id"], ["s"])
    remote = RowDiffCheck("", None, "a", "b", ["id"], ["s"], right_accessor="pg")
    failed = RowDiffCheck("", None, "a", "b", ["id"], ["s"], right_accessor="pg")
    failed.remote_error = ValueError("unreadable")

    keys = {CheckExecutor._get_dataset_cache_key(check) for check in (local, remote, failed)}  # noqa: SLF001

    assert len(keys) == 3


def test_the_differences_aren_t_named_like_a_join_column() -> None:
    """The column of the differing columns gets the first name no join column has."""
    check = RowDiffCheck("", None, "a", "b", ["differences", "Differences_1"], ["s"])

    assert "END AS differences_2" in check.diagnostics_query()[1]  # ty: ignore[not-subscriptable]


def test_the_differences_aren_t_named_like_a_quoted_join_column() -> None:
    """A quoted join column is named alike."""
    check = RowDiffCheck("", None, "a", "b", ['"differences"'], ["s"])

    assert "END AS differences_1" in check.diagnostics_query()[1]  # ty: ignore[not-subscriptable]
