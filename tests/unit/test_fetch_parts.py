# Copyright (c) 2026 koality maintainers
"""Unit tests for a table's fetch in parts (`executor.fetch_parts`, https://github.com/ottogroup/koality/issues/669)."""

import math
from typing import Any

import pytest

from koality.executor import _days, fetch_parts, staged_parts

pytestmark = pytest.mark.unit


def _group(**filters: dict[str, Any]) -> frozenset:
    """Return a filter group as `data_requirements` keeps it."""
    return frozenset((name, frozenset(cfg.items())) for name, cfg in filters.items())


DAY = _group(day={"column": "d", "type": "date", "value": "2024-01-10"})
WINDOW = _group(
    __date_range__={"column": "d", "type": "date", "operator": "BETWEEN", "value": ("2023-12-11", "2024-01-10")},
)
SHOP_A = _group(
    day={"column": "d", "type": "date", "value": "2024-01-10"},
    shop={"column": "shop", "value": "A"},
)


def _requirements(*groups: tuple[frozenset, set[str]], **other: set) -> dict[str, set]:
    return {
        "columns": set().union(*(columns for _, columns in groups)),
        "filters": {group for group, _ in groups},
        "column_groups": {(group, frozenset(columns)) for group, columns in groups},
        **other,
    }


def test_groups_of_the_same_days_are_one_part() -> None:
    """Also with other filters and columns: their rows and columns are fetched together, as before."""
    requirements = _requirements((DAY, {"d", "amount"}), (SHOP_A, {"d", "shop", "note"}))

    (part,) = fetch_parts(requirements)

    assert set(part.filters) == {DAY, SHOP_A}
    assert part.columns == {"d", "amount", "shop", "note"}


def test_a_window_reading_other_columns_is_a_part_of_its_own() -> None:
    """The day's part first, staged under the table's name; the window's part has its own columns."""
    requirements = _requirements((SHOP_A, {"d", "shop", "amount", "note"}), (WINDOW, {"d"}))

    day, window = fetch_parts(requirements)

    assert (day.filters, day.columns) == ((SHOP_A,), {"d", "shop", "amount", "note"})
    assert (window.filters, window.columns) == ((WINDOW,), {"d"})
    assert staged_parts(requirements) == {SHOP_A: 1, WINDOW: 2}


@pytest.mark.parametrize(
    ("columns", "other"),
    [({"*"}, {}), ({"d"}, {"one_part": {"CustomSqlCheck"}}), ({"d", "shop", "amount", "note", "id"}, {})],
    ids=["all_columns", "one_part", "more_than_together"],
)
def test_one_part(columns: set[str], other: dict[str, set]) -> None:
    """All columns, a check whose SQL reads the table once, or a window that reads the day's columns too."""
    requirements = _requirements((SHOP_A, {"d", "shop", "amount", "note"}), (WINDOW, columns), **other)

    assert len(fetch_parts(requirements)) == 1


def test_days_that_aren_t_a_range_are_one_part() -> None:
    """E.g. `>=` or no date filter: how many days they read isn't known, so they're fetched with the others."""
    since = _group(day={"column": "d", "type": "date", "value": "2024-01-08", "operator": ">="})

    assert len(fetch_parts(_requirements((DAY, {"d", "a", "b"}), (since, {"d"})))) == 1
    assert len(fetch_parts(_requirements((DAY, {"d", "a", "b"}), (_group(), {"c"})))) == 1


def test_days_of_filter_groups() -> None:
    """From the first to the last day; infinite without a range of days, or of several date columns."""
    other_column = _group(day={"column": "e", "type": "date", "value": "2024-01-10"})

    assert _days([DAY]) == 1
    assert _days([WINDOW, SHOP_A]) == 31
    assert _days([_group()]) == math.inf
    assert _days([DAY, other_column]) == math.inf


def test_the_same_columns_are_one_part_whatever_their_days() -> None:
    """Days far apart, or of another date column: apart, they'd fetch as much, by one more query."""
    october = _group(day={"column": "d", "type": "date", "value": "2023-10-01"})
    created = _group(day={"column": "created", "type": "date", "value": "2024-01-10"})

    assert len(fetch_parts(_requirements((DAY, {"d", "amount"}), (october, {"d", "amount"})))) == 1
    assert (
        len(fetch_parts(_requirements((DAY, {"d", "created", "amount"}), (created, {"d", "created", "amount"})))) == 1
    )


def test_days_far_apart_count_as_their_days() -> None:
    """Not as the days from the first to the last."""
    october = _group(day={"column": "d", "type": "date", "value": "2023-10-01"})

    assert _days([DAY, october]) == 2


def test_fetch_in_parts_comes_from_the_defaults_a_bundle_s_or_the_check() -> None:
    """True by default; the check's own over its bundle's defaults over the global ones."""
    from koality.executor import create_checks  # noqa: PLC0415
    from koality.models import Config  # noqa: PLC0415

    check = {"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1}
    config = Config.model_validate(
        {
            "name": "parts",
            "defaults": {"fetch_in_parts": False},
            "check_bundles": [
                {"name": "global", "checks": [check]},
                {"name": "bundle", "defaults": {"fetch_in_parts": True}, "checks": [check]},
                {"name": "own", "defaults": {"fetch_in_parts": True}, "checks": [{**check, "fetch_in_parts": False}]},
            ],
        },
    )

    assert [created.fetch_in_parts for created in create_checks(config)] == [False, True, False]
    assert Config.model_validate(
        {"name": "parts", "check_bundles": [{"name": "b", "checks": [check]}]},
    ).defaults.fetch_in_parts
