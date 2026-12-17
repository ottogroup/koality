# Copyright (c) 2026 koality maintainers
"""ValueSetCheck: the values in the set, or whether the set's values occur; the set fixed or the days before's.

It replaces the deprecated ValuesInSetCheck (https://github.com/ottogroup/koality/issues/452).
"""

import datetime as dt
import logging
from pathlib import Path
from typing import Any

import duckdb
import pytest
from click.testing import CliRunner
from pydantic import ValidationError

from koality.checks import ValueSetCheck
from koality.cli import cli
from koality.executor import CheckExecutor, create_checks, data_requirements
from koality.models import Config

pytestmark = pytest.mark.integration

# DE and AT on the days before 2024-01-10; DE, CH and a NULL on it
ORDERS = """
CREATE TABLE {p}orders (d DATE, shop VARCHAR, n INTEGER);
INSERT INTO {p}orders VALUES
    (DATE '2024-01-07', 'DE', 1), (DATE '2024-01-08', 'AT', 2), (DATE '2024-01-08', 'AT', 2),
    (DATE '2024-01-09', 'DE', 1),
    (DATE '2024-01-10', 'DE', 1), (DATE '2024-01-10', 'CH', 3), (DATE '2024-01-10', NULL, NULL),
    -- Before the window of 3 days
    (DATE '2024-01-01', 'NL', 4);
"""


def _config(accessor: str, *checks: dict[str, Any], **defaults: object) -> Config:
    return Config.model_validate(
        {
            "name": "expected",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "orders",
                "check_column": "shop",
                "filters": {"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
                "lower_threshold": 1,
                **defaults,
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


@pytest.fixture(
    params=[("", False), ("src", False), ("src", True)],
    ids=["direct", "fetched", "at the source"],
)
def source(request: pytest.FixtureRequest) -> tuple[str, bool]:
    """Without a database_accessor, with one (rows fetched), and with aggregate_at_source."""
    return request.param


def _executor(source: tuple[str, bool], *checks: dict[str, Any]) -> CheckExecutor:
    accessor, at_source = source
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(ORDERS.format(p=f"{accessor}." if accessor else ""))
    config = _config(accessor, *checks, aggregate_at_source=at_source)
    return CheckExecutor(config, duckdb_client=conn, send_alerts=False)


SET = {"check_type": "ValueSetCheck", "value_set": ["DE", "AT", "CH", "NL"], "direction": "values_in_set"}
REFERENCE = {"check_type": "ValueSetCheck", "reference_days": 3, "direction": "set_in_values"}


def test_the_share_of_the_set_s_values_that_occur(source: tuple[str, bool]) -> None:
    """DE and CH of the set's 4 occur on the day; the diagnostics list AT and NL, in the set's order."""
    executor = _executor(source, {**SET, "direction": "set_in_values"})

    (result,) = executor.run()

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == ("shop_expected_values_ratio", 0.5, "FAIL")
    assert result["DIAGNOSTICS"] == {
        "description": "Values of the set that don't occur",
        "rows": [{"value": "AT"}, {"value": "NL"}],
    }
    assert "Values of the set that don't occur: 'AT', 'NL'." in str(executor.checks[0].message)


def test_both_directions_check_one_column(source: tuple[str, bool]) -> None:
    """Each direction has its own metric name, so their results don't share a key."""
    results = _executor(source, SET, {**SET, "direction": "set_in_values", "lower_threshold": 0}).run()

    # The day's DE and CH of its 3 rows are in the set (the NULL isn't); half of the set occurs
    assert [(result["METRIC_NAME"], result["VALUE"]) for result in results] == [
        ("shop_values_in_set_ratio", pytest.approx(2 / 3)),
        ("shop_expected_values_ratio", 0.5),
    ]


def test_too_many_of_the_set_s_values_list_those_that_occur() -> None:
    """Above the upper threshold, the diagnostics list the set's values that occur."""
    (result,) = _executor(
        ("", False),
        {**SET, "direction": "set_in_values", "lower_threshold": 0, "upper_threshold": 0.25},
    ).run()

    assert result["DIAGNOSTICS"] == {
        "description": "Values of the set that occur",
        "rows": [{"value": "CH"}, {"value": "DE"}],
    }


def test_a_set_of_several_types_is_listed_as_text() -> None:
    """VALUES needs one type: a set of numbers and text (which DuckDB compares with a number) is listed as text."""
    check = {**SET, "check_column": "n", "value_set": ["1", 2, 5], "direction": "set_in_values"}

    (result,) = _executor(("", False), check).run()

    # The day's 1 and 3: only "1" of the set
    assert result["VALUE"] == pytest.approx(1 / 3)
    assert result["DIAGNOSTICS"]["rows"] == [{"value": "2"}, {"value": "5"}]


@pytest.mark.parametrize("check_type", ["ValueSetCheck", "ValuesInSetCheck"])
def test_a_set_of_text_and_numbers_is_compared_as_text_on_a_text_column(
    source: tuple[str, bool],
    check_type: str,
) -> None:
    """DuckDB cast the text column to the numbers' type, which failed (https://github.com/ottogroup/koality/issues/484)."""
    value_set = ["DE", 5, 2.5, True]
    values_in_set = {"check_type": check_type, "value_set": value_set, "lower_threshold": 0}
    checks = [values_in_set]
    if check_type == "ValueSetCheck":
        values_in_set["direction"] = "values_in_set"
        checks.append({**values_in_set, "direction": "set_in_values"})

    results = _executor(source, *checks).run()

    # The day's DE of its 3 rows is in the set; DE of the set's 4 values occurs, the others are listed as text
    assert [(result["RESULT"], result["VALUE"]) for result in results] == [
        ("SUCCESS", pytest.approx(1 / 3)),
        ("SUCCESS", 0.25),
    ][: len(checks)]


def test_a_set_of_text_and_numbers_is_compared_as_text_on_an_enum_column(source: tuple[str, bool]) -> None:
    """E.g. a Postgres enum: DuckDB cast the text to the numbers' type too (https://github.com/ottogroup/koality/issues/509)."""
    accessor, at_source = source
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    p = f"{accessor}." if accessor else ""
    conn.execute(f"CREATE TABLE {p}orders (d DATE, shop ENUM('DE', 'AT', '5'))")
    conn.execute(f"INSERT INTO {p}orders VALUES ('2024-01-10', 'DE'), ('2024-01-10', '5'), ('2024-01-10', 'AT')")  # noqa: S608
    checks = [
        {**SET, "value_set": ["DE", 5], "lower_threshold": 0},
        {**SET, "value_set": ["DE", 5, 2.5], "direction": "set_in_values", "lower_threshold": 0},
    ]
    executor = CheckExecutor(_config(accessor, *checks, aggregate_at_source=at_source), duckdb_client=conn)

    results = executor.run()

    # DE and 5 of the 3 rows; DE and 5 of the set's 3 values occur
    assert [(result["RESULT"], result["VALUE"]) for result in results] == [
        ("SUCCESS", pytest.approx(2 / 3)),
        ("SUCCESS", pytest.approx(2 / 3)),
    ]


@pytest.mark.parametrize("column_type", ["VARCHAR", "ENUM('1', '2', '01', ' 2', 'n/a')"], ids=["text", "enum"])
def test_a_set_of_numbers_is_compared_as_text_on_a_text_column(source: tuple[str, bool], column_type: str) -> None:
    """DuckDB cast the column to the numbers' type: '01' was 1, and 'n/a' an error, not a failure.

    https://github.com/ottogroup/koality/issues/546
    """
    accessor, at_source = source
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    p = f"{accessor}." if accessor else ""
    conn.execute(f"CREATE TABLE {p}orders (d DATE, shop {column_type})")
    conn.execute(
        f"INSERT INTO {p}orders SELECT DATE '2024-01-10', unnest(['1', '01', ' 2', 'n/a'])",
    )
    checks = [
        {**SET, "value_set": [1, 2]},
        {**SET, "value_set": [1, 2], "direction": "set_in_values"},
    ]
    executor = CheckExecutor(_config(accessor, *checks, aggregate_at_source=at_source), duckdb_client=conn)

    results = executor.run()

    # Only '1' of the 4 rows is in the set; of the set's 1 and 2, only 1 occurs
    assert [(result["RESULT"], result["VALUE"]) for result in results] == [("FAIL", 0.25), ("FAIL", 0.5)]
    # Computed at the source, by DuckDB's typeof on the catalog's rows (https://github.com/ottogroup/koality/issues/585)
    assert [check.aggregate_table is not None for check in executor.checks] == [at_source, at_source]
    assert sorted(row["value"] for row in results[0]["DIAGNOSTICS"]["rows"]) == [" 2", "01", "n/a"]


def test_a_set_of_numbers_on_a_number_column_is_computed_at_the_source(source: tuple[str, bool]) -> None:
    """As written on a number column, also at the source (https://github.com/ottogroup/koality/issues/585)."""
    _, at_source = source
    checks = [
        {**SET, "check_column": "n", "value_set": [1, 2], "lower_threshold": 0},
        {**SET, "check_column": "n", "value_set": [1, 2], "direction": "set_in_values", "lower_threshold": 0},
    ]
    executor = _executor(source, *checks)

    results = executor.run()

    # The day's 1 of its 1, 3 and NULL; of the set's 1 and 2, only 1 occurs
    assert [(result["RESULT"], result["VALUE"]) for result in results] == [
        ("SUCCESS", pytest.approx(1 / 3)),
        ("SUCCESS", 0.5),
    ]
    assert [check.aggregate_table is not None for check in executor.checks] == [at_source, at_source]


def test_a_set_of_text_and_numbers_lists_the_numbers_as_text() -> None:
    """The set's values that don't occur on a text column."""
    check = {**SET, "value_set": ["DE", 5, 2.5, True], "direction": "set_in_values"}

    (result,) = _executor(("", False), check).run()

    assert result["DIAGNOSTICS"]["rows"] == [{"value": "true"}, {"value": "2.5"}, {"value": "5"}]


@pytest.mark.parametrize(("value_set", "value"), [(["1", 2.5], 1 / 3), ([True, "3"], 2 / 3)], ids=["2.5", "true"])
def test_a_set_of_text_and_numbers_is_compared_as_written_on_a_number_column(value_set: list, value: float) -> None:
    """Not as text, which DuckDB would cast to the column's type: "2.5" to the day's 3, "true" not at all."""
    check = {**SET, "check_column": "n", "value_set": value_set, "lower_threshold": 0}

    (result,) = _executor(("", False), check).run()

    assert (result["RESULT"], result["VALUE"]) == ("SUCCESS", pytest.approx(value))


def test_a_set_of_a_date_and_a_number_is_compared_as_text_on_a_text_column() -> None:
    """A date is written as text, so that a number with it cast the text column to the number's type too."""
    check = {**SET, "value_set": [dt.date(2024, 1, 10), 5], "lower_threshold": 0}

    (result,) = _executor(("", False), check).run()

    assert (result["RESULT"], result["VALUE"]) == ("SUCCESS", 0.0)


def test_a_none_in_a_set_of_text_is_null_not_text() -> None:
    """Created in code, a None stays NULL, which matches nothing, not the text "None"."""
    check = ValueSetCheck("", None, "orders", "shop", value_set=["DE", 5, None], direction="values_in_set")

    assert "'None'" not in check.transformation_statement()
    assert "CAST(shop AS VARCHAR) IN (NULL, '5', 'DE')" in check.transformation_statement()


def test_a_set_of_integers_and_fractions_is_compared_as_numbers() -> None:
    """1 and 2.5 are numbers, not text, so that the day's 1 occurs as 1.0 too, and only 2.5 is missing."""
    check = {**SET, "check_column": "n", "value_set": [1, 2.5], "direction": "set_in_values"}

    (result,) = _executor(("", False), check).run()

    assert result["VALUE"] == 0.5
    assert result["DIAGNOSTICS"]["rows"] == [{"value": 2.5}]


@pytest.mark.parametrize(
    ("column", "value_set"),
    [
        ("n", [1, "1"]),
        ("d", ["2024-01-10", dt.date(2024, 1, 10), dt.datetime(2024, 1, 10)]),  # noqa: DTZ001
    ],
    ids=["1", "date"],
)
def test_values_sql_compares_as_one_each_occur(column: str, value_set: list) -> None:
    """Each value of the set is compared with the column, so that values equal in SQL all occur: the share is 1."""
    (result,) = _executor(
        ("", False),
        {**SET, "check_column": column, "value_set": value_set, "direction": "set_in_values"},
    ).run()

    assert (result["VALUE"], result["RESULT"]) == (1.0, "SUCCESS")


@pytest.mark.parametrize(
    ("column", "value_set", "missing"),
    [("n", ["1", "5"], "5"), ("d", ["2024-01-10", "2024-01-11"], "2024-01-11")],
    ids=["text for a number", "text for a date"],
)
def test_the_set_s_values_are_listed_whatever_the_column_s_type(column: str, value_set: list, missing: str) -> None:
    """A value is compared with the column as the check's value compares it, not as text, so the diagnostics run."""
    check = {**SET, "check_column": column, "value_set": value_set, "direction": "set_in_values"}

    (result,) = _executor(("", False), check).run()

    assert result["VALUE"] == 0.5
    assert result["DIAGNOSTICS"] == {"description": "Values of the set that don't occur", "rows": [{"value": missing}]}


def test_set_in_values_fetches_no_key_columns() -> None:
    """Its rows don't fail one by one, so the diagnostics' key columns aren't fetched for it."""
    config = _config("src", {**SET, "direction": "set_in_values", "diagnostics": {"key_columns": ["n"]}})

    assert "key_columns" not in data_requirements(create_checks(config))["orders"]


def test_the_days_before_s_values_that_occur_on_the_day(source: tuple[str, bool]) -> None:
    """With reference_days, the 3 days before's DE and AT are expected: AT doesn't occur, with 2 rows before."""
    executor = _executor(source, REFERENCE)

    (result,) = executor.run()

    assert (result["METRIC_NAME"], result["VALUE"]) == ("shop_reference_values_ratio", 0.5)
    assert (executor.checks[0].aggregate_table is not None) == source[1]
    assert result["DIAGNOSTICS"] == {
        "description": "Values of the days before that don't occur on the day (their rows)",
        "rows": [{"value": "AT", "count": 2}],
    }


def test_the_day_s_rows_whose_value_occurred_before(source: tuple[str, bool]) -> None:
    """values_in_set with reference_days: of the day's DE, CH and NULL, only DE occurred in the 3 days before.

    Not computed at the source: each row's value is compared with the days before. The diagnostics and the failing
    rows' keys are the day's rows with a new value (or NULL).
    """
    check = {**REFERENCE, "direction": "values_in_set", "diagnostics": {"key_columns": ["n"]}}
    executor = _executor(source, check)

    (result,) = executor.run()

    assert (result["METRIC_NAME"], result["VALUE"]) == ("shop_known_values_ratio", pytest.approx(1 / 3))
    assert executor.checks[0].aggregate_table is None
    assert result["DIAGNOSTICS"] == {
        "description": "Values that didn't occur before",
        "rows": [{"value": None, "count": 1}, {"value": "CH", "count": 1}],
        "keys": [{"n": None}, {"n": 3}],
    }


def test_too_many_known_values_list_those_that_occurred_before() -> None:
    """Above the upper threshold, the diagnostics list the day's values that occurred before."""
    check = {**REFERENCE, "direction": "values_in_set", "lower_threshold": 0, "upper_threshold": 0.25}

    (result,) = _executor(("", False), check).run()

    assert result["DIAGNOSTICS"] == {
        "description": "Values that occurred before",
        "rows": [{"value": "DE", "count": 1}],
    }


def test_a_day_without_rows_is_missing_data_for_the_known_values() -> None:
    """The known values are a share of the day's rows: a day without any is missing data, also with rows before."""
    check = {**REFERENCE, "direction": "values_in_set", "filters": {"day": {"value": "2024-01-11"}}}

    (result,) = _executor(("", False), check).run()

    assert result["METRIC_NAME"] == "data_exists"


def test_a_day_without_rows_misses_all_of_the_days_before_s_values() -> None:
    """set_in_values with reference_days reads the window: a day without rows gives 0, not missing data."""
    (result,) = _executor(("", False), {**REFERENCE, "filters": {"day": {"value": "2024-01-11"}}}).run()

    assert (result["METRIC_NAME"], result["VALUE"]) == ("shop_reference_values_ratio", 0.0)


def test_without_values_before_nothing_is_expected(source: tuple[str, bool]) -> None:
    """A window whose rows are all on the day (e.g. of a new table) expects nothing: the value is 1."""
    (result,) = _executor(source, {**REFERENCE, "reference_days": 1, "filters": {"day": {"value": "2024-01-07"}}}).run()

    assert (result["VALUE"], result["RESULT"]) == (1.0, "SUCCESS")


def test_too_many_of_the_days_before_s_values_list_those_that_occur() -> None:
    """Above the upper threshold, the diagnostics list the days before's values that occur on the day."""
    (result,) = _executor(("", False), {**REFERENCE, "lower_threshold": 0, "upper_threshold": 0.25}).run()

    assert result["DIAGNOSTICS"] == {
        "description": "Values of the days before that occur on the day (their rows)",
        "rows": [{"value": "DE", "count": 3}],
    }


@pytest.mark.parametrize(
    "check",
    [
        {"check_type": "ValueSetCheck", "direction": "set_in_values"},
        {**SET, "reference_days": 3},
        {**SET, "value_set": []},
    ],
    ids=["neither", "both", "an empty set"],
)
def test_a_check_takes_exactly_one_set(check: dict[str, Any]) -> None:
    """A fixed value_set or reference_days, not both and not neither, naming the check; a set has values."""
    with pytest.raises(
        ValidationError,
        match=r"checks\.0\.ValueSetCheck\n\s+Value error, (ValueSetCheck takes exactly one|value_set)",
    ):
        _config("", check)


@pytest.mark.parametrize("check", [SET, REFERENCE], ids=["value_set", "reference_days"])
def test_a_check_without_a_direction_is_rejected(check: dict[str, Any]) -> None:
    """The direction has no default: each check names the one it checks."""
    without = {key: value for key, value in check.items() if key != "direction"}

    with pytest.raises(ValidationError, match=rf"checks\.0\.{check['check_type']}\.direction\n\s+Field required"):
        _config("", without)


def test_reference_days_replace_a_value_set_of_the_defaults() -> None:
    """A value_set in the defaults (e.g. for the other checks) doesn't reach a check with its own reference_days."""
    config = _config("", SET, REFERENCE, value_set=["DE"])

    fixed, reference = create_checks(config)

    assert (fixed.value_set, reference.value_set, reference.reference_days) == ({"DE", "AT", "CH", "NL"}, set(), 3)


def test_the_direction_is_not_taken_from_the_defaults() -> None:
    """A direction in the defaults would be a default direction: it's an unknown key there, said to be the check's.

    https://github.com/ottogroup/koality/issues/744
    """
    without = {key: value for key, value in SET.items() if key != "direction"}

    with pytest.raises(
        ValidationError,
        match=r"Unknown key.*'direction' \(an argument of ValueSetCheck that isn't taken from",
    ):
        _config("", without, direction="values_in_set")


def test_an_unknown_direction_is_a_configuration_error() -> None:
    """The direction is one of the two."""
    with pytest.raises(ValidationError, match="'values_in_set' or 'set_in_values'"):
        _config("", {**SET, "direction": "both"})


def test_a_values_in_set_check_is_a_value_set_check_with_values_in_set() -> None:
    """Its metric name and query are the ValueSetCheck's with direction values_in_set, so its history carries over."""
    deprecated = {"check_type": "ValuesInSetCheck", "value_set": ["DE"]}
    old, new = create_checks(_config("", deprecated, {**SET, "value_set": ["DE"], "monitor_only": True}))

    assert (old.name, old.query) == (new.name, new.query)
    assert old.name == "shop_values_in_set_ratio"
    with pytest.raises(ValidationError, match="direction"):
        _config("", {**deprecated, "direction": "set_in_values"})


def test_rolling_values_in_set_is_not_deprecated() -> None:
    """RollingValuesInSetCheck keeps its own window and name, without a warning."""
    rolling = {"check_type": "RollingValuesInSetCheck", "value_set": ["DE"], "rolling_days": 3}
    config = _config("", rolling)

    (check,) = create_checks(config)

    assert config.deprecations() == []
    assert check.name == "shop_rolling_values_in_set_ratio"


def test_run_and_validate_warn_about_a_deprecated_check(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """`koality run` logs, `koality validate` shows that a ValuesInSetCheck is deprecated, naming its replacement."""
    # The same value as the ValueSetCheck's: they may share its metric name
    config = _config("", SET, {"check_type": "ValuesInSetCheck", "value_set": SET["value_set"]})
    expected = (
        "Deprecated: bundle 'b', check 1: ValuesInSetCheck is deprecated and removed in koality 3.0; use ValueSetCheck "
        "with `direction: values_in_set`"
    )
    conn = duckdb.connect()
    conn.execute(ORDERS.format(p=""))

    with caplog.at_level(logging.WARNING, logger="koality.executor"):
        CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert [record.message for record in caplog.records if record.message.startswith(expected)] != []
    config_path = tmp_path / "checks.json"
    config_path.write_text(config.model_dump_json(exclude_defaults=True))
    result = CliRunner().invoke(cli, ["validate", "--config_path", str(config_path)])
    assert result.exit_code == 0, result.output
    assert expected in result.output
    assert "is valid" in result.output


def test_a_check_of_a_replacing_type_is_not_deprecated() -> None:
    """Only the deprecated types warn."""
    assert _config("", SET, REFERENCE).deprecations() == []
