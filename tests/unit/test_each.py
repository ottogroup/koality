# Copyright (c) 2026 koality maintainers
"""An identifier filter's `each` makes a check per listed value (https://github.com/ottogroup/koality/issues/538)."""

import datetime as dt
from typing import Any

import pytest
from pydantic import ValidationError

from koality.checks import MatchRateCheck
from koality.exceptions import KoalityError
from koality.executor import CheckExecutor, Selection, create_checks, day_configs
from koality.explain import explain
from koality.models import Config
from koality.report import check_records

pytestmark = pytest.mark.unit

SHOPS = {"shop": {"column": "shop", "value": ["A", "B"], "type": "identifier", "each": True}}
EVERY = {"shop": {"column": "shop", "value": "*", "type": "identifier", "each": True}}
COUNT = {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1}


def _config(*checks: dict[str, Any], filters: dict[str, Any] | None = None) -> Config:
    return Config.model_validate(
        {
            "name": "each",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": SHOPS if filters is None else filters},
            "check_bundles": [{"name": "first", "checks": [COUNT]}, {"name": "b", "checks": list(checks)}],
        },
    )


def test_a_check_per_value() -> None:
    """Each with its value alone (operator "="), its own identifier and the check's place in the config."""
    checks = create_checks(_config(COUNT, {**COUNT, "drop_filters": ["shop"]}))

    assert [(check.identifier, check.origin) for check in checks] == [
        ("shop=A", ("first", 0, 0)),
        ("shop=B", ("first", 0, 0)),
        ("shop=A", ("b", 1, 0)),
        ("shop=B", ("b", 1, 0)),
        ("ALL", ("b", 1, 1)),
    ]
    assert checks[0].filters["shop"] == {"column": "shop", "value": "A", "operator": "=", "type": "identifier"}


def test_a_value_listed_twice_gives_one_check() -> None:
    """A repeated value would only repeat its result; a single value (e.g. from `-o`) gives one check."""
    listed = {
        "shop": {"column": "shop", "value": ["A", "B", "A"], "operator": "IN", "type": "identifier", "each": True},
    }
    assert [check.identifier for check in create_checks(_config(filters=listed))] == ["shop=A", "shop=B"]
    single = {"shop": {"column": "shop", "value": "A", "operator": "IN", "type": "identifier", "each": True}}
    assert [check.identifier for check in create_checks(_config(filters=single))] == ["shop=A"]


def test_a_two_table_check_s_tables_take_each_value() -> None:
    """A table filter of the shared filter's name (e.g. its column in that table) gets the value too."""
    match = {
        "check_type": "MatchRateCheck",
        "left_table": "orders",
        "right_table": "shops",
        "join_columns": ["shop"],
        "check_column": "shop",
        "lower_threshold": 1,
        "filters_right": {"shop": {"column": "shop_code"}},
    }
    checks = [check for check in create_checks(_config(match)) if isinstance(check, MatchRateCheck)]

    assert [check.identifier for check in checks] == ["shop=A", "shop=B"]
    assert [(check.filters_left["shop"]["value"], check.filters_right["shop"]["value"]) for check in checks] == [
        ("A", "A"),
        ("B", "B"),
    ]
    assert checks[1].filters_right["shop"]["column"] == "shop_code"


@pytest.mark.parametrize(
    ("check", "filters", "error"),
    [
        (COUNT, {"shop": {"column": "shop", "value": ["A"], "each": True}}, "only an identifier filter"),
        (
            COUNT,
            {"shop": {"column": "shop", "type": "identifier", "each": True}},
            'no values to give a result each: list them in its value, or set value: "\\*"',
        ),
        (COUNT, {"shop": {"column": "shop", "value": [], "type": "identifier", "each": True}}, "no values"),
        (
            {"check_type": "FreshnessCheck", "table": "orders", "check_column": "d", "unit": "days"},
            EVERY,
            "which a FreshnessCheck doesn't take: it reads its source query's result",
        ),
        (
            {"check_type": "DateGapCheck", "table": "orders", "window_days": 3},
            {**EVERY, "day": {"column": "d", "value": "2024-01-10", "type": "date"}},
            "which a DateGapCheck doesn't take",
        ),
        (
            {
                "check_type": "RowDiffCheck",
                "left_table": "orders",
                "right_table": "shops",
                "join_columns": ["id"],
                "compare_columns": ["shop"],
                "right_accessor": "other",
            },
            EVERY,
            "with a table in another database",
        ),
        (COUNT, {"shop": {"value": "*", "type": "identifier", "each": True}}, "which needs the column of its values"),
        (COUNT, {"shop": {**EVERY["shop"], "max_identifiers": 0}}, "greater than or equal to 1"),
        (COUNT, {"shop": {**EVERY["shop"], "max_identifiers": True}}, "expected a number, not True"),
        (
            COUNT,
            {"shop": {"column": "shop", "value": ["A"], "operator": "NOT IN", "type": "identifier", "each": True}},
            'each takes the operator "=" or "IN"',
        ),
        (
            {"check_type": "SchemaCheck", "table": "orders", "expected": {"id": "INTEGER"}},
            SHOPS,
            "which a SchemaCheck doesn't take",
        ),
        (
            {
                "check_type": "MatchRateCheck",
                "left_table": "orders",
                "right_table": "shops",
                "join_columns": ["shop"],
                "check_column": "shop",
                "filters_left": {"shop": {"value": ["C"]}},
            },
            SHOPS,
            "sets its own value",
        ),
        (
            {
                "check_type": "MatchRateCheck",
                "left_table": "orders",
                "right_table": "shops",
                "join_columns": ["shop"],
                "check_column": "shop",
                "filters_left": {"shop": {"column": "shop", "value": ["A"], "type": "identifier", "each": True}},
            },
            {},
            "goes on the shared filter",
        ),
        (
            {
                "check_type": "MatchRateCheck",
                "left_table": "orders",
                "right_table": "shops",
                "join_columns": ["shop"],
                "check_column": "shop",
                "filters_left": {"shop": {"each": False, "operator": "IN", "value": ["X"]}},
            },
            SHOPS,
            "sets its own value or each",
        ),
        (
            {
                "check_type": "MatchRateCheck",
                "left_table": "orders",
                "right_table": "shops",
                "join_columns": ["shop"],
                "check_column": "shop",
                "filters_right": {"shop": {"each": False}},
            },
            SHOPS,
            "sets its own value or each",
        ),
        (
            COUNT,
            {"shop": {"column": "shop", "value": [1, "1"], "type": "identifier", "each": True}},
            "lists 1 and '1', whose results would both be named 'shop=1'",
        ),
        (
            COUNT,
            {"shop": {"column": "shop", "value": ["A", "*"], "type": "identifier", "each": True}},
            'lists "\\*", which names a result of every row',
        ),
        (
            COUNT,
            {"shop": {"column": "shop", "value": [0, False], "type": "identifier", "each": True}},
            "lists 0 and False: list values of one type",
        ),
    ],
)
def test_each_is_validated(check: dict[str, Any], filters: dict[str, Any], error: str) -> None:
    """On an identifier filter of listed values, shared by a two-table check's tables; not on a SchemaCheck."""
    with pytest.raises(ValidationError, match=error):
        Config.model_validate(
            {
                "name": "each",
                "database_setup": "",
                "database_accessor": "",
                "defaults": {},
                "check_bundles": [{"name": "b", "checks": [{**check, "filters": filters}]}],
            },
        )


def test_selection_and_days_take_every_value() -> None:
    """A selected check's values are all selected, and `--from/--to` move them (no pairing by position)."""
    filters = {**SHOPS, "day": {"column": "d", "value": "2024-01-10", "type": "date"}}
    config = _config({**COUNT, "tags": ["shops"]}, filters=filters)

    selected = CheckExecutor(config, selection=Selection(tags=["shops"]))._instantiate_checks()  # noqa: SLF001

    assert [(check.origin, check.identifier) for check in selected] == [
        (("b", 1, 0), "shop=A"),
        (("b", 1, 0), "shop=B"),
    ]
    ((moved, _),) = day_configs(config, [dt.date(2024, 1, 11)], Selection(tags=["shops"]))
    assert {str(check.result_date) for check in create_checks(moved)} == {"2024-01-11"}


def test_explain_lists_each_value() -> None:
    """With the check's bundle and index, and its value's filter."""
    explanation = explain(_config(COUNT), bundles=["b"])

    assert [
        (entry["bundle"], entry["index"], entry["filters"]["shop"]["value"]) for entry in explanation["checks"]
    ] == [
        ("b", 0, "A"),
        ("b", 0, "B"),
    ]


def test_each_false_gives_one_result_over_the_listed_values() -> None:
    """A check opts out of a default `each`, also a SchemaCheck, which doesn't take it; its list is then an IN."""
    schema = {"check_type": "SchemaCheck", "table": "orders", "expected": {"id": "INTEGER"}, "upper_threshold": 0}
    opt_out = {"filters": {"shop": {"each": False}}}
    checks = create_checks(_config({**COUNT, **opt_out}, {**schema, **opt_out}))

    assert [check.identifier for check in checks[2:]] == ["shop IN (A, B)"] * 2
    assert checks[2].filters["shop"]["operator"] == "IN"


def test_a_run_without_checks_reports_none() -> None:
    """The report of a run is its checks', none if its configuration has none.

    A selection of none is refused, as by the CLI (https://github.com/ottogroup/koality/issues/738).
    """
    config = _config()
    config.check_bundles = config.check_bundles[1:]
    executor = CheckExecutor(config)

    assert executor.run() == []
    assert check_records(executor) == []
    with pytest.raises(KoalityError, match="No check matches the selection"):
        CheckExecutor(_config(), selection=Selection(bundles=["b"]))


def test_every_value_is_one_check_until_it_runs() -> None:
    """`value: "*"` makes one check, named for every value, whose values the executor finds as it runs."""
    every = {"shop": {**EVERY["shop"], "max_identifiers": 5}}
    checks = create_checks(_config(COUNT, filters=every))

    assert [(check.identifier, check.each_distinct, check.origin) for check in checks] == [
        ("shop=*", ("shop", 5), ("first", 0, 0)),
        ("shop=*", ("shop", 5), ("b", 1, 0)),
    ]
    assert "shop" not in checks[0].query.split("FROM")[1]
    # Not a result's key: a check over every row, of the same metric, isn't one it measures otherwise
    create_checks(_config(COUNT, {**COUNT, "filters": {"shop": {"each": False}}}, filters=EVERY))


def test_max_identifiers_doesn_t_change_what_a_value_measures() -> None:
    """A listed value's check and a found one's are the same check, whatever their max_identifiers."""
    listed = {**COUNT, "filters": {"shop": {"value": ["A"], "max_identifiers": 3}}}

    assert [check.identifier for check in create_checks(_config(listed, filters=EVERY))] == ["shop=*", "shop=A"]


def test_checks_of_every_value_measuring_otherwise_under_one_key_are_an_error() -> None:
    """Every value's check of the second would be an error: the config is, as with listed values."""
    ranges = [
        {
            "check_type": "RangeRatioCheck",
            "table": "orders",
            "check_column": "x",
            "min_value": lower,
            "max_value": 9,
            "lower_threshold": 0.5,
        }
        for lower in (0, 1)
    ]

    with pytest.raises(KoalityError, match="measures another value than bundle 'b', check 0"):
        create_checks(_config(*ranges, filters=EVERY))


def test_a_check_of_every_value_measuring_otherwise_than_one_of_every_row_is_an_error() -> None:
    """Its own result (e.g. of missing data) is named `=*` too, as a check of `value: "*"` without each."""
    ranges = [
        {
            "check_type": "RangeRatioCheck",
            "table": "orders",
            "check_column": "x",
            "min_value": 0,
            "max_value": upper,
            "lower_threshold": 0.5,
            "filters": {"shop": {"each": each}},
        }
        for upper, each in ((9, True), (99, False))
    ]
    create_checks(_config(*[{**check, "max_value": 9} for check in ranges], filters=EVERY))

    with pytest.raises(KoalityError, match="measures another value than bundle 'b', check 0"):
        create_checks(_config(*ranges, filters=EVERY))
