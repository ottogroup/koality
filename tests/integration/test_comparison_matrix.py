# Copyright (c) 2026 koality maintainers
"""Every type of column compared with every spelling of a value, as a filter, bound and set, against Python's answer.

See `koality.comparison`: https://github.com/ottogroup/koality/issues/838,
https://github.com/ottogroup/koality/issues/841, https://github.com/ottogroup/koality/issues/842,
https://github.com/ottogroup/koality/issues/843.
"""

import datetime as dt
import operator as op
from collections.abc import Callable
from decimal import Decimal, localcontext
from typing import Any

import duckdb
import pytest

from koality.checks import MatchRateCheck, RowDiffCheck
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

#: How the checks read the table: without and with a database_accessor, and computed at the source
READS = pytest.mark.parametrize(
    ("accessor", "at_source"),
    [("", False), ("src", False), ("src", True)],
    ids=["direct", "fetched", "aggregated"],
)
ORDERS: dict[str, Callable[[Any, Any], bool]] = {"<": op.lt, "<=": op.le, ">": op.gt, ">=": op.ge}
OPERATORS = ("=", "!=", "IN", "NOT IN", *ORDERS)
ERROR = "ERROR"
DIRECT = ("", False)


def _run(accessor: str, at_source: bool, rows: str, checks: list[dict[str, Any]]) -> list[Any]:  # noqa: FBT001
    """Return the checks' values on a table of `rows` (SQL) and a NULL, "ERROR" for one that's an error."""
    conn = duckdb.connect()
    conn.execute("SET TimeZone = 'UTC'; ATTACH ':memory:' AS src")
    table = "src.t" if accessor else "t"
    conn.execute(f"CREATE TABLE {table} AS SELECT x FROM ({rows}) r(x)")  # noqa: S608
    conn.execute(f"INSERT INTO {table} VALUES (NULL)")  # noqa: S608
    base = {"table": "t", "lower_threshold": 0, "missing_data": "pass"}
    config = Config.model_validate(
        {
            "name": "matrix",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {"aggregate_at_source": at_source},
            "check_bundles": [
                {"name": "b", "checks": [{**base, "metric_name": f"m{i}", **c} for i, c in enumerate(checks)]},
            ],
        },
    )
    results = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
    return [ERROR if row["RESULT"] == "ERROR" else row["VALUE"] for row in results]


def _filter(operator: str, value: object) -> dict[str, Any]:
    listed = [value] if operator in ("IN", "NOT IN") else value
    filters = {"x": {"column": "x", "operator": operator, "value": listed}}
    return {"check_type": "CountCheck", "check_column": "*", "filters": filters}


def _checks(value: object) -> list[dict[str, Any]]:
    """Return the checks of a value: a filter per operator, both bounds and both directions of a set."""
    column = {"check_column": "x"}
    return [
        *(_filter(operator, value) for operator in OPERATORS),
        {"check_type": "RangeRatioCheck", **column, "min_value": value},
        {"check_type": "RangeRatioCheck", **column, "max_value": value},
        {"check_type": "ValueSetCheck", **column, "value_set": [value], "direction": "values_in_set"},
        {"check_type": "ValueSetCheck", **column, "value_set": [value], "direction": "set_in_values"},
    ]


def _expected(rows: list[Any], value: object, *, ordered: bool = True, in_set: object = None) -> list[Any]:
    """Return the values of `_checks`, of rows that compare with `value` in Python; without `ordered`, only equal."""
    equal = sum(row == value for row in rows)
    counts = [equal, len(rows) - equal] * 2
    orders = [sum(compare(row, value) for row in rows) if ordered else ERROR for compare in ORDERS.values()]
    # The ratios' rows have a NULL too, which is in no range and no set
    share = len(rows) + 1
    bounds = [orders[3] / share, orders[1] / share] if ordered else [ERROR, ERROR]
    found = equal if in_set is None else sum(row == in_set for row in rows)
    return [*counts, *orders, *bounds, found / share, float(found > 0)]


def _assert_matrix(
    read: tuple[str, bool],
    rows: str,
    expected: list[tuple[Any, list[Any]]],
) -> None:
    """Run the checks of every value of `expected` at once, as a run's checks share their table's fetch."""
    found = _run(*read, rows, [check for value, _ in expected for check in _checks(value)])
    size = len(_checks(None))
    by_value = {repr(value): found[i * size : (i + 1) * size] for i, (value, _) in enumerate(expected)}
    assert by_value == {repr(value): pytest.approx(values) for value, values in expected}


# The column's numbers, and the spellings of a number: the number, quoted, with more decimals and with an exponent
NUMBERS = ["9", "10", "10.4", "11"]
SPELLINGS: list[Any] = [
    10,
    10.0,
    10.4,
    10.44,
    10.5,
    1e1,
    "10",
    "10.0",
    " 10 ",
    "10.4",
    "10.44",
    "10.6",
    "1e1",
    "1.04e1",
]


def _sql(values: list[str], cast: str) -> str:
    return " UNION ALL ".join(f"SELECT {cast.format(value)}" for value in values)


@READS
@pytest.mark.parametrize(
    ("type_", "values"),
    [
        ("TINYINT", ["9", "10", "11"]),
        ("INTEGER", ["9", "10", "11"]),
        ("UBIGINT", ["9", "10", "11"]),
        ("HUGEINT", ["9", "10", "11"]),
        ("DECIMAL(4, 1)", NUMBERS),
        ("DECIMAL(38, 1)", NUMBERS),
        ("DOUBLE", NUMBERS),
    ],
)
def test_a_number_column_is_compared_with_the_number_whatever_its_spelling(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    type_: str,
    values: list[str],
) -> None:
    """11 is above "10.6", and 10.4 isn't "10.44"."""
    rows = [Decimal(value) for value in values]

    _assert_matrix(
        (accessor, at_source),
        _sql(values, f"{{}}::{type_}"),
        [(value, _expected(rows, Decimal(str(value).strip()))) for value in SPELLINGS],
    )


@READS
@pytest.mark.parametrize("type_", ["VARCHAR", "ENUM('9', '10', '10.4', '11')"])
def test_text_is_compared_with_text_as_text_and_with_a_number_as_one(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    type_: str,
) -> None:
    """But a set's numbers as text, and a number has no order with text: it's an error."""
    expected = []
    for value in SPELLINGS:
        if isinstance(value, str):
            expected.append((value, _expected(NUMBERS, value)))
        else:
            numbers = [Decimal(row) for row in NUMBERS]
            as_text = Decimal(str(value)) if str(value) in NUMBERS else Decimal(-1)
            expected.append((value, _expected(numbers, Decimal(str(value)), ordered=False, in_set=as_text)))

    _assert_matrix((accessor, at_source), _sql(NUMBERS, f"'{{}}'::{type_}"), expected)


@READS
def test_json_is_compared_with_a_number_as_one_and_ordered_by_numbers(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Text equals its JSON text (as `'"DE"'`), so 10 is "10", not "10.0"."""
    numbers = [Decimal(row) for row in NUMBERS]
    expected = []
    for value in SPELLINGS:
        counts = _expected(numbers, Decimal(str(value).strip()))
        if isinstance(value, str):
            as_text = _expected(NUMBERS, value)
            counts = [*as_text[:4], *counts[4:10], *as_text[10:]]
        expected.append((value, counts))

    _assert_matrix((accessor, at_source), _sql(NUMBERS, "'{}'::JSON"), expected)


@READS
def test_a_variant_s_numbers_are_compared_as_numbers_whatever_their_types(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Not by their types, by which DuckDB has a DOUBLE 10.4 above a decimal 10.5."""
    rows = "SELECT 9::TINYINT::VARIANT UNION ALL SELECT 10::DOUBLE::VARIANT UNION ALL SELECT 10.4::DOUBLE::VARIANT "
    rows += "UNION ALL SELECT 11.0::DECIMAL(5, 2)::VARIANT UNION ALL SELECT 10.4::FLOAT::VARIANT"
    numbers = [Decimal(row) for row in [*NUMBERS, "10.4"]]

    _assert_matrix(
        (accessor, at_source),
        rows,
        [(value, _expected(numbers, Decimal(str(value).strip()))) for value in SPELLINGS],
    )


@READS
def test_a_variant_s_other_values_equal_only_their_own_kind(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Text equals text, a day its ISO text; a number has no order with them: an error that names the cast."""
    rows = "SELECT 'DE'::VARIANT UNION ALL SELECT '10'::VARIANT UNION ALL SELECT DATE '2024-01-02'::VARIANT "
    rows += "UNION ALL SELECT TRUE::VARIANT UNION ALL SELECT 10::VARIANT"
    kinds = ["DE", "10", "2024-01-02", True, Decimal(10)]
    equal: dict[Any, int] = {10: 1, 10.4: 0, "DE": 1, "2024-01-02": 1, "10": 2, True: 1, "x": 0}

    for value, count in equal.items():
        checks = [_filter("=", value), _filter("!=", value), _filter(">=", value)]
        equals, differs, ordered = _run(accessor, at_source, rows, checks)
        assert (value, equals, differs) == (value, count, len(kinds) - count)
        # A boolean isn't a bound
        assert ordered == ERROR or value is True


def test_the_error_of_a_variant_names_the_cast() -> None:
    """And the type of the value that has no order with the bound."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT DATE '2024-01-02'::VARIANT AS x")
    config = {"name": "b", "checks": [{"check_type": "RangeRatioCheck", "table": "t", "check_column": "x"}]}
    config["checks"][0] |= {"min_value": 10, "lower_threshold": 1}  # ty: ignore[invalid-argument-type, unsupported-operator]
    executor = CheckExecutor(
        Config.model_validate({"name": "v", "database_setup": "", "database_accessor": "", "check_bundles": [config]}),
        duckdb_client=conn,
    )

    executor.run()

    message = str(executor.checks[0].message)
    assert "x is a VARIANT with a value of type DATE, which has no order with 10: set `cast` on the check" in message


def _moment(text: str) -> dt.datetime:
    """Return `text` as an instant, in UTC without a time zone."""
    moment = dt.datetime.fromisoformat(text.replace(" +", "+"))
    return moment if moment.tzinfo else moment.replace(tzinfo=dt.UTC)


DAYS = ["2024-01-01", "2024-01-02", "2024-01-03"]
TIMES = [
    "2024-01-01 12:00:00",
    "2024-01-02 00:00:00",
    "2024-01-02 12:00:00",
    "2024-01-02 12:00:01",
    "2024-01-03 01:00:00",
]
MOMENTS = [
    "2024-01-02",
    "2024-01-02 00:00:00",
    "2024-01-02 12:00:00",
    "2024-01-02T12:00:00",
    "2024-01-02 12:00:00.500",
    "2024-01-02 14:00:00+02:00",
    "2024-01-02 14:00:00 +02:00",
    "2024-01-02T12:00:00Z",
    "2024-01-03 01:00:00+01:00",
]


@READS
@pytest.mark.parametrize(
    ("type_", "values"),
    [
        ("DATE", DAYS),
        ("TIMESTAMP", TIMES),
        ("TIMESTAMP_S", TIMES),
        ("TIMESTAMP_MS", TIMES),
        ("TIMESTAMP_NS", TIMES),
        ("TIMESTAMPTZ", TIMES),
    ],
)
def test_a_day_or_timestamp_is_compared_with_the_point_in_time(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    type_: str,
    values: list[str],
) -> None:
    """A day is its midnight, before its noon; a time zone isn't dropped."""
    rows = [_moment(value) for value in values]

    _assert_matrix(
        (accessor, at_source),
        _sql(values, f"'{{}}'::{type_}"),
        [(value, _expected(rows, _moment(value))) for value in MOMENTS],
    )


@READS
def test_a_time_has_no_day(accessor: str, at_source: bool) -> None:  # noqa: FBT001
    """Compared with a timestamp, whose day DuckDB drops, it's an error."""
    rows = [dt.time(9), dt.time(12), dt.time(15)]
    error = [ERROR] * len(_checks(None))
    # DuckDB reads a day alone as 00:00:00 (https://github.com/ottogroup/koality/issues/868)
    expected = [("12:00:00", _expected(rows, dt.time(12))), ("2024-01-02 12:00:00", error), ("2024-01-02", error)]

    _assert_matrix((accessor, at_source), _sql(["09:00", "12:00", "15:00"], "'{}'::TIME"), expected)


@READS
@pytest.mark.parametrize(
    ("type_", "values"),
    [
        ("TINYINT", ["-128", "0", "127"]),
        ("USMALLINT", ["0", "65535"]),
        ("INTEGER", ["-2147483648", "5", "2147483647"]),
        ("BIGINT", [str(-(2**63)), "5", str(2**63 - 1)]),
        ("HUGEINT", [str(-(2**127)), "5", str(2**127 - 1)]),
        ("UHUGEINT", ["0", str(2**128 - 1)]),
        ("DECIMAL(4, 1)", ["-999.9", "5", "999.9"]),
        ("DECIMAL(38, 0)", ["-" + "9" * 38, "9" * 38]),
    ],
)
def test_a_quoted_number_beyond_a_columns_range_equals_none(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    type_: str,
    values: list[str],
) -> None:
    """It was DuckDB's Conversion Error (https://github.com/ottogroup/koality/issues/861)."""
    rows = [Decimal(value) for value in values]
    below, above = min(rows), max(rows)
    with localcontext(prec=60):
        beyond = [str(above + 1), str(below - 1), str(above), str(below), "1" + "0" * 45, "-1e45"]
        expected = [(value, _expected(rows, Decimal(value))) for value in beyond]

    _assert_matrix((accessor, at_source), _sql(values, f"'{{}}'::{type_}"), expected)


@READS
@pytest.mark.parametrize(("type_", "limit"), [("DOUBLE", 2**53), ("FLOAT", 2**24)])
def test_a_float_isnt_an_integer_it_cant_hold(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    type_: str,
    limit: int,
) -> None:
    """DuckDB rounds the value to the nearest one it can (https://github.com/ottogroup/koality/issues/861)."""
    rows = [Decimal(value) for value in (-limit - 2, -limit, 5, limit, limit + 2, 4 * limit)]
    near = [sign * (limit + step) for sign in (1, -1) for step in range(-1, 4)]
    values = [*near, *map(str, near), f"{limit + 1}.5", 4 * limit + 1, 4 * limit - 1]

    _assert_matrix(
        (accessor, at_source),
        _sql([str(row) for row in rows], f"{{}}::{type_}"),
        [(value, _expected(rows, Decimal(str(value)))) for value in values],
    )


@pytest.mark.parametrize(
    ("type_", "largest"),
    [("HUGEINT", str(2**127 - 1)), ("DECIMAL(38, 0)", "9" * 38), ("DECIMAL(38, 1)", "9" * 37 + ".5")],
)
def test_a_number_of_any_size_is_compared_with_a_fraction(type_: str, largest: str) -> None:
    """DuckDB converts the column to a DECIMAL with the fraction's decimals, which its largest doesn't fit."""
    rows = [Decimal(value) for value in ("-11", "10", "11", largest)]

    _assert_matrix(
        DIRECT,
        _sql(["-11", "10", "11", largest], f"'{{}}'::{type_}"),
        [(value, _expected(rows, Decimal(str(value)))) for value in ("10", "10.64", 10.64, "-10.55", "10.0")],
    )


def test_nanoseconds_are_compared_and_far_days_fit() -> None:
    """Of a column that has them; a day isn't converted to a TIMESTAMP_NS, which ends in 2262."""
    nanos = "2024-01-01 12:00:00.123456789"
    for type_ in ("TIMESTAMP_NS", "TIMESTAMPTZ_NS"):
        for value in (nanos, f"{nanos}Z", f"{nanos} z", "2024-01-01 14:00:00.123456789 +02"):
            assert _run(*DIRECT, f"SELECT '{nanos}'::{type_}", _checks(value)[:4]) == [1, 0, 1, 0], (type_, value)
    far = "SELECT '9999-12-31'::{} UNION ALL SELECT '2024-01-01'"
    for type_ in ("DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP_S"):
        assert _run(*DIRECT, far.format(type_), [_filter(">", "2024-01-01 12:00:00.5000001")]) == [1]


def test_a_variant_s_number_of_any_size_is_compared() -> None:
    """With a long id, which a DOUBLE doesn't tell from the next: not an error of those a DECIMAL doesn't fit."""
    rows = "SELECT unnest([9007199254740993::VARIANT, 1e30::DOUBLE::VARIANT, 'nan'::DOUBLE::VARIANT, 5::VARIANT])"
    checks = [_filter(operator, 2**53 + 1) for operator in ("=", "!=", "<=", ">")]

    assert _run(*DIRECT, rows, checks) == [1, 3, 2, 2]


def test_a_code_like_a_number_beyond_a_double_is_text() -> None:
    """E.g. "5E400", of a VARIANT next to a number."""
    rows = "SELECT unnest(['5E400'::VARIANT, 1::VARIANT])"

    assert _run(*DIRECT, rows, [_filter("=", "5E400"), _filter("!=", "5E400")]) == [1, 1]


# The numbers 9, 10, 10.4 and 11, or their days, of every type; keyed by kind
NUMBER_COLUMNS = {
    "VARCHAR": _sql(NUMBERS, "'{}'"),
    "ENUM": _sql(NUMBERS, "'{}'::ENUM('9', '10', '10.4', '11')"),
    "JSON": _sql(NUMBERS, "'{}'::JSON"),
    "VARIANT": _sql(NUMBERS, "{}::DOUBLE::VARIANT"),
    "INTEGER": _sql(["9", "10", "11"], "{}::INTEGER"),
    "BIGINT": _sql(["9", "10", "11"], "{}::BIGINT"),
    "HUGEINT": _sql(["9", "10", "11"], "{}::HUGEINT"),
    "DECIMAL(4,1)": _sql(NUMBERS, "{}::DECIMAL(4, 1)"),
    "DECIMAL(2,0)": _sql(["9", "10", "11"], "{}::DECIMAL(2, 0)"),
    "DECIMAL(38,0)": _sql(["9", "10", "11"], "{}::DECIMAL(38, 0)"),
    "DOUBLE": _sql(NUMBERS, "{}::DOUBLE"),
}
MOMENT_COLUMNS = {
    "VARCHAR": _sql(TIMES, "'{}'"),
    "VARIANT": _sql(TIMES, "'{}'::TIMESTAMP::VARIANT"),
    "JSON": _sql(TIMES, "to_json('{}')"),
    "DATE": _sql(DAYS, "'{}'::DATE"),
    "TIMESTAMP": _sql(TIMES, "'{}'::TIMESTAMP"),
    "TIMESTAMP_S": _sql(TIMES, "'{}'::TIMESTAMP_S"),
    "TIMESTAMPTZ": _sql(TIMES, "'{}'::TIMESTAMPTZ"),
}


def _joined(left: str, right: str) -> tuple[Any, Any, Any]:
    """Return the match rate and the row diff of the two columns as keys, and the row diff of them as values."""
    conn = duckdb.connect()
    conn.execute("SET TimeZone = 'UTC'")
    for name, rows in (("l", left), ("r", right)):
        conn.execute(f"CREATE TABLE {name} AS SELECT x, 1 AS one FROM ({rows}) v(x)")  # noqa: S608
        # Each row of one table with each of the other, by a key of its own
    conn.execute("CREATE TABLE pairs AS SELECT row_number() OVER () AS id, l.x AS a, r.x AS b FROM l, r")
    conn.execute("CREATE VIEW a AS SELECT id, a AS x FROM pairs; CREATE VIEW b AS SELECT id, b AS x FROM pairs")
    none = {"database_accessor": "", "database_provider": None}
    checks = [
        MatchRateCheck(**none, left_table="l", right_table="r", join_columns=["x"], check_column="one"),
        RowDiffCheck(
            **none,
            left_table="l",
            right_table="r",
            join_columns=["x"],
            compare_columns=["one"],
            count_missing=True,
        ),
        RowDiffCheck(**none, left_table="a", right_table="b", join_columns=["id"], compare_columns=["x"]),
    ]
    values = [check(conn)["VALUE"] for check in checks]
    assert all(value is not None for value in values), [check.message for check in checks]
    return values[0], values[1], values[2]


def _expected_join(left: list[Any], right: list[Any]) -> tuple[Any, Any, Any]:
    both, either = set(left) & set(right), set(left) | set(right)
    same = sum(a == b for a in left for b in right)
    return (
        pytest.approx(len(both) / len(left)),
        pytest.approx(1 - len(both) / len(either)),
        pytest.approx(1 - same / (len(left) * len(right))),
    )


def _values_of(kind: str, columns: dict[str, str]) -> list[Any]:
    conn = duckdb.connect()
    conn.execute("SET TimeZone = 'UTC'")
    rows = conn.execute(f"SELECT CAST(x AS VARCHAR) FROM ({columns[kind]}) v(x)").fetchall()  # noqa: S608
    texts = [str(text).strip('"') for (text,) in rows]
    return [Decimal(text) for text in texts] if columns is NUMBER_COLUMNS else [_moment(text) for text in texts]


@pytest.mark.parametrize("left", NUMBER_COLUMNS)
@pytest.mark.parametrize("right", NUMBER_COLUMNS)
def test_two_tables_numbers_are_compared_as_numbers(left: str, right: str) -> None:
    """Of every two types, e.g. text '10.4' isn't an INTEGER's 10."""
    # JSON's text is compared with text's, of which a DOUBLE in a VARIANT is written as 10.0
    expected = _expected_join(_values_of(left, NUMBER_COLUMNS), _values_of(right, NUMBER_COLUMNS))
    if {left, right} & {"VARIANT"} and {left, right} & {"VARCHAR", "ENUM"}:
        pytest.skip("a VARIANT is compared with text as text")
    if {left, right} == {"ENUM", "JSON"}:
        pytest.skip("DuckDB compares an ENUM with JSON's text, so '10' isn't the number 10")

    assert _joined(NUMBER_COLUMNS[left], NUMBER_COLUMNS[right]) == expected


@pytest.mark.parametrize(
    ("left", "right"),
    [
        ("1e16::DOUBLE::VARIANT", "10000000000000000::BIGINT"),
        ("0.00001::DOUBLE::VARIANT", "0.00001::DECIMAL(10, 5)"),
        ("'-0.0'::DOUBLE::VARIANT", "0::DOUBLE"),
        ("1.50::DECIMAL(5, 2)::VARIANT", "1.5::FLOAT"),
        ("'2024-01-01 12:00:00.123456789'::TIMESTAMP_NS::VARIANT", "'2024-01-01 12:00:00.123456789'::TIMESTAMP_NS"),
        ("'2024-01-01 12:00:00'::TIMESTAMP_NS::VARIANT", "'2024-01-01 12:00:00'::TIMESTAMP"),
        ("'9999-12-31'::DATE::VARIANT", "'9999-12-31'::DATE"),
        ("'#10'::VARIANT", "'#10'::VARIANT"),
        ("'2024-01-01 12:00:00+00'::TIMESTAMPTZ::VARIANT", "'2024-01-01 12:00:00'::TIMESTAMP"),
        ("'2024-01-01 14:00:00 +02:00'", "'2024-01-01 12:00:00'::TIMESTAMP"),
        ("'0x0A'", "10::INTEGER"),
        ("'10'", "10::HUGEINT"),
        # A DOUBLE or FLOAT, and a number it holds or is the nearest to
        ("9007199254740992::BIGINT", "9007199254740992::DOUBLE"),
        ("1152921504606846976::BIGINT", "1152921504606846976::DOUBLE"),
        (f"{2**120}::HUGEINT", f"{2**120}::DOUBLE"),
        (f"{2**200}::BIGNUM", f"{2**200}::DOUBLE"),
        ("0::BIGINT", "'-0.0'::DOUBLE"),
        ("0.1::DECIMAL(38, 2)", "0.1::DOUBLE"),
        ("-12345678901234.56::DECIMAL(18, 2)", "-12345678901234.56::DOUBLE"),
        ("9007199254740992.00::DECIMAL(38, 2)", "9007199254740992::DOUBLE"),
        ("16777216::INTEGER", "16777216::FLOAT"),
        ("0.1::DECIMAL(18, 2)", "0.1::FLOAT"),
        ("5::BIGNUM", "5::FLOAT"),
        (f"{2**100}::BIGNUM", f"{2**100}::FLOAT"),
        # Rounded up to where a FLOAT doesn't tell every integer
        ("16777215.6::DECIMAL(18, 2)", "16777215.6::FLOAT"),
        ("9007199254740991.99::DECIMAL(18, 2)", "9007199254740991.99::DOUBLE"),
    ],
)
def test_two_spellings_of_a_value_are_equal(left: str, right: str) -> None:
    """Whatever their types write it as."""
    assert _joined(f"SELECT {left}", f"SELECT {right}") == (1, 0, 0)
    assert _joined(f"SELECT {right}", f"SELECT {left}") == (1, 0, 0)


@pytest.mark.parametrize(
    ("left", "right"),
    [
        ("'10.0000001'", "10::BIGINT"),
        ("'10.4'", "10::HUGEINT"),
        ("'10.4'", "10::DECIMAL(38, 0)"),
        ("'2024-01-01 12:00:00.123456789'::TIMESTAMP_NS::VARIANT", "'2024-01-01 12:00:00.123456'::TIMESTAMP"),
        ("1.0000000001e-25::DOUBLE::VARIANT", "1.0000000002e-25::DOUBLE"),
        ("'10'::VARIANT", "10::INTEGER"),
        ("'10'::VARIANT", "10::VARIANT"),
        ("'#10'::VARIANT", "10::INTEGER"),
        ("'#10'::VARIANT", "10::VARIANT"),
        # Which DuckDB would round to the DOUBLE or FLOAT (https://github.com/ottogroup/koality/issues/861)
        ("9007199254740993::BIGINT", "9007199254740992::DOUBLE"),
        ("-9007199254740993::BIGINT", "-9007199254740992::DOUBLE"),
        ("9007199254740993::UBIGINT", "9007199254740992::DOUBLE"),
        ("9007199254740993::HUGEINT", "9007199254740992::DOUBLE"),
        ("9007199254740993::DECIMAL(38, 0)", "9007199254740992::DOUBLE"),
        ("9007199254740992.01::DECIMAL(18, 2)", "9007199254740992::DOUBLE"),
        ("16777217::INTEGER", "16777216::FLOAT"),
        ("16777217::DECIMAL(10, 0)", "16777216::FLOAT"),
        (f"'{-(2**63)}'::BIGINT", "'-inf'::DOUBLE"),
        ("5::BIGINT", "'nan'::DOUBLE"),
        ("5::BIGINT", "1e300::DOUBLE"),
    ],
)
def test_two_close_values_differ(left: str, right: str) -> None:
    """Neither is rounded to the other."""
    assert _joined(f"SELECT {left}", f"SELECT {right}") == (0, 1, 1)
    assert _joined(f"SELECT {right}", f"SELECT {left}") == (0, 1, 1)


@pytest.mark.parametrize(
    ("left", "right", "equal"),
    [
        ("1152921504606846976::BIGINT", "1152921504606846976::DOUBLE", True),
        (f"{2**120}::HUGEINT", f"{2**120}::DOUBLE", True),
        ("9007199254740992.00::DECIMAL(38, 2)", "9007199254740992::DOUBLE", True),
        ("1152921504606846976::DOUBLE", "1152921504606846976::BIGINT", True),
        ("1e30::DOUBLE", "1e30::DOUBLE", True),
        ("12345678848::BIGINT", "1.2345679e10::FLOAT", True),
        ("1.2345679e10::FLOAT", "12345678848::BIGINT", True),
        (f"{2**100}::FLOAT", f"{2**100}::HUGEINT", True),
        ("9007199254740993::BIGINT", "9007199254740992::DOUBLE", False),
        ("9007199254740992::DOUBLE", "9007199254740993::BIGINT", False),
        (f"{10**30}::DECIMAL(38, 0)", "1e30::DOUBLE", False),
        ("1e30::DOUBLE", f"{10**30}::DECIMAL(38, 0)", False),
        ("16777217::INTEGER", "16777216::FLOAT", False),
        ("1.2345679e10::FLOAT", "12345679000::BIGINT", False),
    ],
)
def test_a_variant_s_number_is_compared_with_a_float_as_one_of_its_type(left: str, right: str, equal: bool) -> None:  # noqa: FBT001
    """Exactly from where the float doesn't tell every integer (https://github.com/ottogroup/koality/issues/878)."""
    expected = (1, 0, 0) if equal else (0, 1, 1)

    assert _joined(f"SELECT {left}::VARIANT", f"SELECT {right}") == expected
    assert _joined(f"SELECT {right}", f"SELECT {left}::VARIANT") == expected
    assert _joined(f"SELECT {left}::VARIANT", f"SELECT {right}::VARIANT") == expected


@READS
@pytest.mark.parametrize(
    ("number", "value"),
    [
        ("1152921504606846976::DOUBLE", 1152921504606846976),
        ("1152921504606846976::DOUBLE", 1152921504606846977),
        ("1152921504606846976::DOUBLE", 1152921504606846975),
        ("1.2345679e10::FLOAT", 12345678848),
        ("1.2345679e10::FLOAT", 12345678849),
        ("1.2345679e10::FLOAT", 12345679000),
        ("1e30::DOUBLE", 10**30),
        ("1e30::DOUBLE", 1000000000000000019884624838657),
    ],
)
def test_a_variant_s_whole_float_is_compared_with_a_value_as_a_column_of_its_type(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    number: str,
    value: int,
) -> None:
    """By its exact digits, or those that DuckDB writes it with (https://github.com/ottogroup/koality/issues/878)."""
    as_variant = _run(accessor, at_source, f"SELECT {number}::VARIANT", _checks(value))

    assert as_variant == _run(accessor, at_source, f"SELECT {number}", _checks(value))


@READS
@pytest.mark.parametrize(
    ("number", "value"),
    [
        ("1234567890123456.78::DECIMAL(18, 2)", "1234567890123456.7"),
        ("1234567890123456.78::DECIMAL(18, 2)", "1234567890123456.78"),
        ("2.000000000001::DECIMAL(13, 12)", [9007199254740993, 2]),
        ("2.000000000001::DECIMAL(13, 12)", [9007199254740993, "2.000000000001"]),
        # Of more whole digits than the value, or more decimals than the type has
        ("10000000000000001::BIGINT", 9999999999999999),
        ("(-10000000000000001)::BIGINT", -9999999999999999),
        ("1e-40::DOUBLE", 0),
        ("(-1e-40)::DOUBLE", 0),
        ("2.000000000000000001::DECIMAL(19, 18)", 2),
        # Not the float that a number rounds to, but of a float
        ("2::INTEGER", "2.000000000001"),
        ("123456792::INTEGER", 123456790),
        ("0.12345679::DECIMAL(9, 8)", 0.123456789),
        # As a column of the row's type
        ("0.12345678901234568::DOUBLE", "0.1234567890123456789"),
        ("12345678901234567.25::DECIMAL(38, 2)", 1.2345678901234568e16),
        ("100000000000000000000.5::DECIMAL(38, 1)", 1e20),
        ("2.000000000001::DOUBLE", [9007199254740993, 2]),
        # Each value on its own, as `=` compares it
        ("2.0000000000000001::DECIMAL(17, 16)", [1e20, 2]),
        ("9999999999999999999999999999.9999999999::DECIMAL(38, 10)", 10**28),
        ("1.5e-32::DOUBLE", "0.000000000000000000000000000000015"),
    ],
)
def test_a_variant_s_decimal_is_compared_with_a_value_by_all_their_digits(
    accessor: str,
    at_source: bool,  # noqa: FBT001
    number: str,
    value: object,
) -> None:
    """As a DECIMAL column is, also of 16 digits, or next to a long id (https://github.com/ottogroup/koality/issues/921)."""
    checks = (
        _checks(value)
        if not isinstance(value, list)
        else [
            {
                "check_type": "CountCheck",
                "check_column": "*",
                "filters": {"x": {"column": "x", "operator": "IN", "value": value}},
            },
            {"check_type": "ValueSetCheck", "check_column": "x", "value_set": value, "direction": "values_in_set"},
        ]
    )

    assert _run(accessor, at_source, f"SELECT {number}::VARIANT", checks) == _run(
        accessor,
        at_source,
        f"SELECT {number}",
        checks,
    )


@pytest.mark.parametrize("real", ["DOUBLE", "FLOAT"])
@pytest.mark.parametrize(
    ("exact", "values"),
    [
        ("BIGINT", [-(2**63), 5, 2**63 - 1]),
        ("UBIGINT", [0, 5, 2**64 - 1]),
        ("HUGEINT", [-(2**127), 5, 2**127 - 1]),
        ("UHUGEINT", [0, 5, 2**128 - 1]),
        ("BIGNUM", [-(2**200) - 1, 5, 2**200 + 1]),
        ("DECIMAL(38, 0)", [-(10**38) + 1, 5, 10**38 - 1]),
    ],
)
def test_an_integer_column_up_to_its_largest_is_compared_with_a_float(exact: str, real: str, values: list[int]) -> None:
    """Without an overflow, of the rows of a table (https://github.com/ottogroup/koality/issues/861)."""
    left = _sql([str(value) for value in values], f"'{{}}'::{exact}")

    assert _joined(left, f"SELECT unnest([5, 7])::{real}")[0] == pytest.approx(1 / 3)


def test_text_in_the_hour_a_zone_skips_isnt_the_hour_after_it() -> None:
    """Text and a TIMESTAMP without a time zone are compared without one, whatever the session's."""
    conn = duckdb.connect()
    conn.execute("SET TimeZone = 'Europe/Berlin'")
    conn.execute("CREATE TABLE l AS SELECT '2024-03-31 02:30:00' AS x, 1 AS one")
    conn.execute("CREATE TABLE r AS SELECT TIMESTAMP '2024-03-31 03:30:00' AS x, 1 AS one")

    check = MatchRateCheck("", None, "l", "r", join_columns=["x"], check_column="one")

    assert check(conn)["VALUE"] == 0


def test_validate_binds_the_queries_a_run_sends() -> None:
    """Not those of columns whose types it doesn't know, which are an error (or none) that the run's aren't."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE l AS SELECT '1' AS k, 1 AS v, TIME '12:00' AS t")
    conn.execute("CREATE TABLE r AS SELECT 1 AS k, 1 AS v")
    tables = {"left_table": "l", "right_table": "r", "join_columns": ["k"], "compare_columns": ["v"]}
    checks = [
        {"check_type": "RowDiffCheck", **tables, "upper_threshold": 0},
        {"check_type": "RangeRatioCheck", "table": "l", "check_column": "t", "lower_threshold": 1}
        | {"min_value": "2024-01-02 12:00:00"},
    ]
    config = {"name": "v", "database_setup": "", "database_accessor": ""}
    config |= {"check_bundles": [{"name": "b", "checks": checks}]}
    executor = CheckExecutor(Config.model_validate(config), duckdb_client=conn)

    (problem,) = executor.find_missing_columns()

    assert "an explicit cast is required" in problem
    assert [row["RESULT"] for row in executor.run()] == ["SUCCESS", "ERROR"]


@pytest.mark.parametrize("left", MOMENT_COLUMNS)
@pytest.mark.parametrize("right", MOMENT_COLUMNS)
def test_two_tables_points_in_time_are_compared_as_such(left: str, right: str) -> None:
    """Of every two types, e.g. text with a time isn't a DATE's day."""
    if "VARIANT" in (left, right) and {left, right} & {"JSON"}:
        pytest.skip("JSON has no timestamp, so a VARIANT's isn't its text")
    if {left, right} == {"JSON", "VARCHAR"}:
        pytest.skip("JSON is compared with text's as JSON, an error for a timestamp's")

    expected = _expected_join(_values_of(left, MOMENT_COLUMNS), _values_of(right, MOMENT_COLUMNS))

    assert _joined(MOMENT_COLUMNS[left], MOMENT_COLUMNS[right]) == expected
