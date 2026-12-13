# Copyright (c) 2026 koality maintainers
"""Unit tests for `missing_data` (https://github.com/ottogroup/koality/issues/569)."""

import pytest

from koality.checks import CountCheck, MatchRateCheck, MissingRows, NullRatioCheck
from koality.exceptions import KoalityError
from koality.explain import _result_lines

pytestmark = pytest.mark.unit

DATE_FILTER = {"d": {"column": "d", "value": "2024-01-10", "type": "date"}}


def _count(missing_data: str) -> CountCheck:
    return CountCheck(
        database_accessor="",
        database_provider=None,
        table="orders",
        check_column="*",
        lower_threshold=1,
        filters=DATE_FILTER,
        missing_data=missing_data,  # ty: ignore[invalid-argument-type]
    )


def test_an_unknown_missing_data_is_an_error() -> None:
    """Not a typo that fails silently, as for severity."""
    with pytest.raises(KoalityError, match="missing_data must be"):
        _count("skip")


@pytest.mark.parametrize(
    ("missing_data", "status", "result"),
    [("fail", "FAIL", None), ("warn", "WARN", "WARN")],
)
def test_fail_and_warn_give_a_data_exists_result(missing_data: str, status: str, result: str | None) -> None:
    """A failure's result has no RESULT, as always; a warning's is a WARN, with a message saying so."""
    check = _count(missing_data)

    data_exists = check.missing_data_result(MissingRows("orders"))

    assert data_exists["METRIC_NAME"] == "data_exists"
    assert data_exists.get("RESULT") == result
    assert check.status == status
    assert check.message == "No data in orders on 2024-01-10" + (" (warning)" if result else "") + " for: ALL"
    assert check.missing_rows is None


def test_pass_runs_the_check_and_found_rows_reset_it() -> None:
    """With pass, the check runs, knowing which rows are missing; a later lookup that finds rows forgets them."""
    check = _count("pass")

    assert check.missing_data_result(MissingRows("orders")) == {}
    assert check.missing_rows == MissingRows("orders")
    assert check.status == "NOT_EXECUTED"
    assert check.missing_data_result(None) == {}
    assert check.missing_rows is None


def test_only_checks_with_a_value_without_rows_compute_it() -> None:
    """A count of no rows is 0; a NULL ratio of none isn't defined."""
    ratio = NullRatioCheck(
        database_accessor="",
        database_provider=None,
        table="orders",
        check_column="x",
        upper_threshold=0,
        filters=DATE_FILTER,
    )

    assert (CountCheck.value_without_rows, ratio.value_without_rows) == (True, False)


@pytest.mark.parametrize(
    ("row", "expected"),
    [
        (("", ""), None),
        (("l", "left"), MissingRows("l", no_own_rows=True, any_rows=True)),
        (("r", "right"), MissingRows("r", no_own_rows=False, any_rows=True)),
        (("l", "both"), MissingRows("l", no_own_rows=True, any_rows=False)),
        # A subclass's query without the side: as a single table's
        (("r",), MissingRows("r")),
        # The same table on both sides: the side tells which
        (("t", "right"), MissingRows("t", no_own_rows=False, any_rows=True)),
    ],
)
def test_a_two_table_check_knows_the_side_without_rows(row: tuple[str, ...], expected: MissingRows | None) -> None:
    """The data-exists query's second column says which side has no rows."""
    check = MatchRateCheck(
        database_accessor="",
        database_provider=None,
        left_table="l",
        right_table="r",
        check_column="k",
        join_columns=["k"],
        lower_threshold=0.9,
    )

    assert check._missing_rows([row]) == expected  # noqa: SLF001


@pytest.mark.parametrize(
    ("check", "lines"),
    [
        ({"monitor_only": False, "severity": "error", "missing_data": "fail"}, []),
        (
            {"monitor_only": True, "severity": "warning", "missing_data": "warn"},
            [
                "  Monitor only: the result isn't compared to the thresholds",
                "  Missing data: warns (WARN) without failing the run",
            ],
        ),
        (
            {"monitor_only": False, "severity": "error", "missing_data": "pass"},
            ["  Missing data: the check runs on no rows; without a value, it passes"],
        ),
    ],
)
def test_explain_says_how_missing_data_counts(check: dict, lines: list[str]) -> None:
    """`koality explain`'s text shows a missing_data other than fail, after monitor_only or severity."""
    assert _result_lines(check) == lines
