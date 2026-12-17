# Copyright (c) 2026 koality maintainers
"""Unit tests for `koality.comparison`: the SQL that compares a column with a value or a column of another type."""

import datetime as dt
from decimal import Decimal

import pytest

from koality.comparison import aligned, condition, needs_type
from koality.utils import DUCKDB_DIALECT, SqlDialect, TypedDialect

pytestmark = pytest.mark.unit

AS_DOUBLE = "COALESCE(TRY_CAST(x AS DOUBLE), CAST(x AS BIGINT))"
AS_DECIMAL = AS_DOUBLE.replace("DOUBLE", "DECIMAL(38, 9)")


def _typed(type_: str | None) -> SqlDialect:
    return TypedDialect({"x": type_}.get)


@pytest.mark.parametrize(
    ("type_", "operator", "value", "expected"),
    [
        # Text and JSON, which DuckDB converts to the number's type
        ("JSON", "<=", 10, f"{AS_DOUBLE} <= 10"),
        ("VARCHAR", "IN", [10, 10.5], f"{AS_DOUBLE} IN (10, 10.5)"),
        ("ENUM('10')", "=", 10, f"{AS_DOUBLE} = 10"),
        ("MSSQL_NVARCHAR(10)", "!=", 10, f"{AS_DOUBLE} != 10"),
        # A DOUBLE doesn't tell 2**53 from the next number
        ("VARCHAR", "=", 2**53 - 1, f"{AS_DOUBLE} = 9007199254740991"),
        ("VARCHAR", "IN", [10, -(2**53)], f"{AS_DECIMAL} IN (10, -9007199254740992)"),
        # Text next to a number is compared as one, too, but for one far beyond a DOUBLE
        ("VARCHAR", "IN", [10, "9007199254740993"], f"{AS_DECIMAL} IN (10, '9007199254740993')"),
        ("VARCHAR", "IN", [5, "12e4567890"], f"{AS_DOUBLE} IN (5, '12e4567890')"),
        ("JSON", "<=", float(2**53), f"{AS_DECIMAL} <= 9007199254740992.0"),
        # A quoted number orders a JSON column's numbers, not their text
        ("JSON", "<=", "9", f"{AS_DOUBLE} <= 9"),
        ("JSON", "=", "9", "x = '9'"),
        # A value between two of the column's steps is ordered as the one below it, and equals none
        ("INTEGER", "<=", "10.6", "x <= 10"),
        ("INTEGER", ">=", "10.6", "x > 10"),
        ("INTEGER", "<", "-10.6", "x <= -11"),
        ("UBIGINT", "IN", ["10", "10.60"], "x IN ('10')"),
        ("DECIMAL(4,1)", "=", "10.44", "x != x"),
        ("DECIMAL(4,1)", "!=", "10.44", "x = x"),
        ("DECIMAL(38,0)", ">", 10.6, "x > 10"),
        ("DATE", ">=", "2024-01-01T12:00:00", "x > '2024-01-01'"),
        ("DATE", "<", dt.datetime(2024, 1, 1, 12), "x <= '2024-01-01'"),  # noqa: DTZ001
        # An instant as DuckDB's session time zone has it
        ("DATE", "=", "2024-01-01 12:00 z", "x = CAST(TIMESTAMPTZ '2024-01-01 12:00Z' AS TIMESTAMP)"),
        ("TIMESTAMP", "=", "2024-01-01 12:00:00+02", "x = CAST(TIMESTAMPTZ '2024-01-01 12:00:00+02' AS TIMESTAMP)"),
        ("TIMESTAMP WITH TIME ZONE", "=", "2024-01-01 12:00 +02", "x = TIMESTAMPTZ '2024-01-01 12:00+02'"),
        ("TIMESTAMP_NS", "<", "2024-01-01 12:00Z", "x < CAST(TIMESTAMPTZ_NS '2024-01-01 12:00Z' AS TIMESTAMP_NS)"),
        ("TIMESTAMP_S", ">=", "2024-01-01 12:00:00.5", "x > '2024-01-01 12:00:00'"),
        ("TIMESTAMP", "<", "2024-01-01 12:00:00.1234567", "x <= '2024-01-01 12:00:00.123456'"),
        ("TIMESTAMP WITH TIME ZONE", "<", "2024-01-01 12:00:00.1234567Z", "x <= '2024-01-01 12:00:00.123456Z'"),
        # A DECIMAL, to which DuckDB converts it, may not fit a HUGEINT
        ("HUGEINT", "<", 10.6, "x <= 10"),
        ("BIGNUM", ">=", "-10.6", "x > -11"),
        ("UHUGEINT", "IN", ["10", "10.6"], "x IN ('10')"),
        ("HUGEINT", "=", "10.6", "x != x"),
        ("HUGEINT", "NOT IN", [10.6], "x = x"),
        # One beyond the type's range, to which DuckDB can't convert it
        ("INTEGER", "!=", "9007199254740993", "x = x"),
        ("INTEGER", "<", "9007199254740993", "x = x"),
        ("UTINYINT", "<=", "-1", "x != x"),
        ("SMALLINT", ">", "-32769", "x = x"),
        ("BIGINT", "IN", ["5", "1e30"], "x IN ('5')"),
        ("DECIMAL(4,1)", ">=", "1000", "x != x"),
        ("DECIMAL(4,1)", "<", 10**38, "x = x"),
        # One a DOUBLE or FLOAT doesn't tell from the next
        ("DOUBLE", "=", 2**53 + 1, "x != x"),
        ("DOUBLE", "<", "9007199254740993", "x <= 9007199254740992"),
        ("DOUBLE", ">=", -(2**53) - 1, "x > -9007199254740994"),
        ("FLOAT", "IN", [1, 2**24 + 1], "x IN (1)"),
        ("FLOAT", "<=", "16777217.5", "x <= 16777216"),
        ("FLOAT", ">", "1" + "0" * 39, f"x > {(10**39 >> 106) << 106}"),
        ("FLOAT", "=", 34028235 * 10**31 - 1, "x != x"),
        ("FLOAT", ">=", "4" + "0" * 38, f"x > {(4 * 10**38 >> 105) << 105}"),
        # As a check made in Python may spell them
        ("INTEGER", "<>", "10.6", "x = x"),
        ("VARCHAR", "==", 10, f"{AS_DOUBLE} = 10"),
        # A TIME has no day: DuckDB's error says that it needs a cast
        ("TIME", "<=", "2024-01-01 12:00:00", "x <= TIMESTAMP '2024-01-01 12:00:00'"),
        ("TIME", "<=", "2024-01-01", "x <= TIMESTAMP '2024-01-01'"),
    ],
)
def test_a_value_is_converted_where_duckdb_would_round_or_cut(
    type_: str,
    operator: str,
    value: object,
    expected: str,
) -> None:
    """https://github.com/ottogroup/koality/issues/838, https://github.com/ottogroup/koality/issues/843."""
    assert condition(_typed(type_), "x", operator, value) == expected


@pytest.mark.parametrize(
    ("type_", "operator", "value"),
    [
        # DuckDB refuses to order text with a number
        ("VARCHAR", "<=", 10),
        # No one type tells the two apart, or the column is converted to a HUGEINT or (with an exponent) a DOUBLE
        ("VARCHAR", "IN", [2**53, 0.30000000000000004]),
        ("VARCHAR", "=", 2**63),
        ("JSON", "<=", 1e18),
        ("JSON", "IN", [10, float("inf")]),
        ("VARCHAR", "=", "10"),
        ("VARCHAR[]", "=", 10),
        ("INTEGER", "=", 10),
        ("INTEGER", "<=", 10.5),
        ("INTEGER", "=", "10"),
        ("INTEGER", "=", "10.0"),
        ("INTEGER", "=", "x"),
        ("DECIMAL(4,1)", "IN", ["10.5", Decimal("10.50")]),
        ("DOUBLE", "<=", "10.6"),
        ("DATE", "=", "2024-01-01"),
        ("DATE", "=", "2024-01-01 00:00:00.000"),
        ("TIMESTAMP", "=", "2024-01-01 12:00:00.123456"),
        ("TIMESTAMP WITH TIME ZONE", "=", "2024-01-01 12:00:00+02"),
        ("TIME", "=", "12:00:00"),
        ("INTEGER", "<", 2**53 + 1),
        ("BIGNUM", "=", "1" * 40),
        # As DuckDB writes a value of the type, or an exponent, which is a DOUBLE's
        ("DOUBLE", "=", "0.1"),
        ("DOUBLE", "=", 2**53 + 2),
        ("DOUBLE", "=", 1152921504606847000),
        ("DOUBLE", "=", 1e23),
        ("FLOAT", "=", 0.1),
        ("FLOAT", "=", 123456790),
        ("FLOAT", "<=", 34028235 * 10**31),
        ("BOOLEAN", "=", True),
        ("UUID", "=", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        (None, "=", 10),
        ("JSON", "LIKE", "10.4%"),
        ("INTEGER", "IS DISTINCT FROM", "10.6"),
    ],
)
def test_any_other_comparison_is_as_configured(type_: str | None, operator: str, value: object) -> None:
    """Its SQL is that of a dialect that doesn't know the column's type."""
    plain = f"x {operator} {DUCKDB_DIALECT.format_filter_value(value, operator)}"

    assert condition(_typed(type_), "x", operator, value) == plain
    assert condition(DUCKDB_DIALECT, "x", operator, value) == plain


def test_an_in_is_written_as_equals_where_it_cant_be() -> None:
    """See `SqlDialect.is_in`."""
    assert condition(_typed("INTEGER"), "x", "IN", [1, "2.5"], without_in=True) == "(x = 1)"
    assert condition(DUCKDB_DIALECT, "x", "IN", [1, "2.5"], without_in=True) == "(x = 1 OR x = '2.5')"


@pytest.mark.parametrize(
    ("operator", "value", "needed"),
    [
        ("=", "DE", False),
        ("IN", ["DE", "AT", None], False),
        ("<=", "DE", True),
        ("=", "10", True),
        ("=", 10, True),
        ("=", True, True),
        ("=", "2024-01-01", True),
        ("LIKE", "10%", False),
        ("<", None, False),
        ("<>", 10, True),
    ],
)
def test_a_type_is_looked_up_only_where_it_matters(operator: str, value: object, needed: bool) -> None:  # noqa: FBT001
    """So that a filter on a shop's name needs no lookup."""
    assert needs_type(operator, value) is needed


@pytest.mark.parametrize(
    ("left", "right", "expected"),
    [
        ("VARCHAR", "BIGINT", (AS_DECIMAL.replace("x", "l").replace("9", "18"), "CAST(r AS DECIMAL(38, 18))")),
        ("VARIANT", "VARCHAR", ("CAST(l AS VARCHAR)", "CAST(r AS VARCHAR)")),
        ("VARCHAR", "VARCHAR", None),
        ("INTEGER", "DECIMAL(4,1)", None),
        ("INTEGER", "DOUBLE", None),
        ("SMALLINT", "FLOAT", None),
        ("DECIMAL(10,2)", "DOUBLE", None),
        ("VARCHAR", "DOUBLE", ("CAST(l AS DOUBLE)", "r")),
        ("DECIMAL(38,0)", "DECIMAL(4,1)", ("CAST(l AS DECIMAL(38, 1))", "CAST(r AS DECIMAL(38, 1))")),
        ("DECIMAL(10,0)", "DECIMAL(4,1)", None),
        ("JSON", "ENUM('a')", None),
        ("DATE", "TIMESTAMP", None),
        ("JSON", "JSON", None),
        ("VARCHAR", "BOOLEAN", None),
        (None, "INTEGER", None),
    ],
)  # fmt: skip
def test_columns_are_converted_where_duckdb_would_round_or_cut(
    left: str | None,
    right: str,
    expected: tuple[str, str] | None,
) -> None:
    """https://github.com/ottogroup/koality/issues/842."""
    assert aligned("l", left, "r", right) == expected
