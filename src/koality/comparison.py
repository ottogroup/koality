# Copyright (c) 2026 koality maintainers
"""How a column is compared with a value, or with another table's column, of another type.

One rule, for a filter's value, a `RangeRatioCheck`'s bound, a `ValueSetCheck`'s set and the columns of a
`MatchRateCheck` and a `RowDiffCheck`: a number is compared as a number, a point in time as one, and text as text,
without rounding or cutting either side. DuckDB converts one side to the other's type, which rounds 10.4 to an INTEGER's
10 and cuts a timestamp to a DATE's day, and orders a VARIANT's values by their types. Where it would, the SQL converts
otherwise; where the sides have nothing in common (e.g. a TIME and a timestamp), it's an error that asks for a cast. Any
other comparison is written as configured (https://github.com/ottogroup/koality/issues/838,
https://github.com/ottogroup/koality/issues/841, https://github.com/ottogroup/koality/issues/842,
https://github.com/ottogroup/koality/issues/843).
"""

import functools
import math
import re
import struct
from collections.abc import Callable, Iterable, Sequence
from decimal import ROUND_FLOOR, Context, Decimal, InvalidOperation
from typing import Literal, NamedTuple

import duckdb

from koality.utils import (
    TEXT_TIME_ZONE,
    TEXT_TYPE_NAME,
    SqlDialect,
    sorted_values,
    sql_literal,
    text_timestamptz,
)

#: The start of the error of a value that can't be compared, a value of the data (`checks._is_check_error`)
NOT_COMPARABLE = "Not comparable: "

_INTEGER = re.compile(r"U?(TINYINT|SMALLINT|INTEGER|BIGINT)")
#: Integers of more digits than a DECIMAL with decimals has, to which DuckDB converts them compared with one
_WIDE_INTEGERS = ("HUGEINT", "UHUGEINT", "BIGNUM")
_INTEGER_BITS = {"TINYINT": 8, "SMALLINT": 16, "INTEGER": 32, "BIGINT": 64, "HUGEINT": 128}
_DECIMAL = re.compile(r"DECIMAL\((\d+),\s*(\d+)\)")
#: The types of floating-point numbers, by the bits of the integers they tell from the next, and `struct`'s format
_FLOATS = {"DOUBLE": (53, "<d"), "FLOAT": (24, "<f")}
#: The types of a timestamp without a time zone, by their decimals of a second
_TIMESTAMPS = {"TIMESTAMP_S": 0, "TIMESTAMP_MS": 3, "TIMESTAMP": 6, "TIMESTAMP_NS": 9}
_ZONED = ("TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ_NS")
_TIMES = ("TIME", "TIME_NS", "TIME WITH TIME ZONE")

#: A text that starts with a day, and one with a time after it, as DuckDB reads them
_DAY = re.compile(r"\s*\d+[-/]\d{1,2}[-/]\d{1,2}")
_MOMENT = re.compile(
    rf"(?P<day>{_DAY.pattern})"
    r"(?:\s*T\s*|\s+)(?P<time>\d{1,2}(?::\d{1,2}(?::\d{1,2}(?:\.(?P<fraction>\d*))?)?)?)(?P<zone>.*)",
    re.IGNORECASE | re.DOTALL,
)

#: The first integer a DOUBLE doesn't tell from the next, and the first one that isn't a BIGINT
_DOUBLE_INTEGERS_END, _BIGINT_END = 2**53, 2**63
#: The first number from which on every FLOAT is an integer, whose shortest text may be that of another
_FLOAT_FRACTIONS_END = 2**23
#: The exponents of the numbers read from text: not those beyond a DOUBLE's, e.g. of a code '5E400'
_FAR_EXPONENT = 300
#: The digits of a DECIMAL
_DIGITS = 38
#: Below which a number has no more digits before its point than a DECIMAL(38, 18) holds, and a HUGEINT any sum of them
_SUMMED_END = "1e19"
#: The significant digits of a number that a DOUBLE, or a FLOAT, always tells from another
_FLOATING_DIGITS = {"DOUBLE": 15, "FLOAT": 6}

_EQUALITY = ("=", "!=", "IN", "NOT IN")
_ORDER = ("<", "<=", ">", ">=")
#: Other spellings, which a check made in Python may have
_SPELLINGS = {"<>": "!=", "==": "="}


def _is_text(type_: str) -> bool:
    return re.search(TEXT_TYPE_NAME, type_) is not None or type_.startswith("ENUM(")


def _number(text: str) -> Decimal | None:
    """Return the finite number `text` is, None if it's none (or one far beyond a DOUBLE)."""
    try:
        number = Decimal(text.strip())
    except InvalidOperation:
        return None
    return number if number.is_finite() and abs(number.adjusted()) < _FAR_EXPONENT else None


def _decimals(number: Decimal) -> int:
    """Return how many decimals `number` needs."""
    exponent = number.normalize(Context(prec=2 * _FAR_EXPONENT)).as_tuple().exponent
    return max(0, -int(exponent))


def numbers_of(values: Iterable[object]) -> list[Decimal]:
    """Return the numbers of `values` whose type DuckDB rounds a column to that it compares with them.

    Next to a number, text is one too (but for one far beyond a DOUBLE). None if `values` are only text, nor if one is
    written as a DOUBLE (with an exponent, NaN or infinite), to which DuckDB converts the column then. Not booleans.

    Examples:
        >>> numbers_of([10, "2.5", True, None]), numbers_of(["10", "2.5"]), numbers_of([10, 1e20])
        ([Decimal('10'), Decimal('2.5')], [], [])

    """
    values = list(values)
    numbers = [value for value in values if isinstance(value, int | float) and not isinstance(value, bool)]
    if not numbers or any("e" in repr(n) or not math.isfinite(n) for n in numbers if isinstance(n, float)):
        return []
    found = [Decimal(str(number)) for number in numbers]
    found += [number for value in values if isinstance(value, str) and (number := _number(value)) is not None]
    return [number for number in found if abs(number.adjusted()) < _FAR_EXPONENT]


def needs_type(operator: str, value: object) -> bool:
    """Return whether comparing a column with `value` depends on the column's type, which is then looked up.

    Not for `=` or `IN` with text that is neither a number nor a day: e.g. `shop = 'DE'` is compared as it is.
    """
    operator = _SPELLINGS.get(operator, operator)
    if operator not in _EQUALITY and operator not in _ORDER:
        return False
    values = [item for item in _values(operator, value) if item is not None]
    if operator not in _EQUALITY:
        return bool(values)
    return any(
        isinstance(item, int | float) or _number(str(item)) is not None or _DAY.match(str(item)) is not None
        for item in values
    )


def _values(operator: str, value: object) -> list[object]:
    """Return the values of a condition: the items of an `IN`'s list, else the one value."""
    if operator not in ("IN", "NOT IN") or not isinstance(value, list | tuple | set | frozenset):
        return [value]
    # A set's in the order `format_filter_value` writes them
    return sorted_values(value) if isinstance(value, set | frozenset) else list(value)


def condition(
    dialect: SqlDialect,
    column: str,
    operator: str,
    value: object,
    *,
    text_as_numbers: bool = True,
    without_in: bool = False,
) -> str:
    """Return the condition that `column` (SQL) is `operator` `value`, in `dialect`'s SQL: exactly (see the module).

    By the column's type, if `dialect` tells it (`SqlDialect.type_of`): only one whose SQL DuckDB runs does. Without
    `text_as_numbers`, a text column isn't compared with a number as one (a ValueSetCheck compares it as text). With
    `without_in`, an `IN` is written as `=`s (see `SqlDialect.is_in`).
    """
    values = _values(operator, value)

    def compared(side: str, literals: Sequence[str]) -> str:
        if operator not in ("IN", "NOT IN"):
            return f"{side} {operator} {literals[0]}"
        if without_in:
            return f"({' OR '.join(f'{side} = {literal}' for literal in literals)})"
        return f"{side} {operator} ({', '.join(literals)})"

    plain = (
        compared(column, [dialect.format_filter_value(item, "=") for item in values])
        if without_in
        else f"{column} {operator} {dialect.format_filter_value(value, operator)}"
    )
    if not needs_type(operator, value) or (type_ := dialect.type_of(column)) is None:
        return plain
    operator = _SPELLINGS.get(operator, operator)
    if type_ == "VARIANT":
        return _variant_condition(column, operator, values)
    if type_ == "JSON":
        return _json_condition(column, operator, values, compared) or plain
    if (unlike := _incomparable(column, type_, operator, values)) is not None:
        return f"CASE WHEN {column} IS NOT NULL THEN error({sql_literal(NOT_COMPARABLE + unlike)}) END"
    literals = [sql_literal(item) for item in values]
    if _is_text(type_):
        numbers = numbers_of(values) if operator in _EQUALITY and text_as_numbers else []
        return compared(_as_number(column, numbers), literals) if numbers else plain
    return _stepped_condition(column, type_, operator, values, compared) or plain


def _incomparable(column: str, type_: str, operator: str, values: Sequence[object]) -> str | None:
    """Return why `column` (SQL) of `type_` isn't compared by `operator` with `values`, as DuckDB errs; or None.

    Examples:
        >>> _incomparable("b", "BIT", "=", [5])[:50], _incomparable("b", "BIT", "=", ["101"])
        ("b is BIT, whose bits aren't compared with a number", None)

    """
    if type_.startswith("UNION(") and operator in _ORDER:
        # Which DuckDB orders by its members first (https://github.com/ottogroup/koality/issues/864)
        return (
            f"{column} is {type_}, whose values are in the order of its members, not of their numbers: compare one of "
            "them"
        )
    if type_ == "BIT" and any(isinstance(item, int | float) for item in values):
        # Which DuckDB converts to its 32 or 64 bits (a boolean to 8), so that `=` finds none and `<` is a Binder Error
        # (https://github.com/ottogroup/koality/issues/924)
        return (
            f"{column} is BIT, whose bits aren't compared with a number or a boolean: write them as text, e.g. "
            "'101', or cast the column to a number, e.g. HUGEINT"
        )
    return None


def _stepped_condition(
    column: str,
    type_: str,
    operator: str,
    values: Sequence[object],
    compared: Callable[[str, Sequence[str]], str],
) -> str | None:
    """Return the condition of `column`, whose `type_` has steps (e.g. an INTEGER's or a DATE's); None if as configured.

    A value between two steps equals no value of the column, and is ordered as the step below it: above it is above the
    value. So the column isn't converted, which its values may not fit. One beyond the type's range, which DuckDB can't
    convert to it, equals none either, and is above or below all of them.
    """
    beyond = [_beyond(type_, item) for item in values]
    if operator not in _EQUALITY and beyond[0]:
        return f"{column} {'=' if (beyond[0] > 0) == (operator in ('<', '<=')) else '!='} {column}"
    stepped = [("", True) if out else _step_below(type_, item) for out, item in zip(beyond, values, strict=True)]
    if all(step == (sql_literal(item), False) for step, item in zip(stepped, values, strict=True)):
        return None
    if operator not in _EQUALITY:
        ((literal, between),) = stepped
        if between:
            operator = "<=" if operator in ("<", "<=") else ">"
        return f"{column} {operator} {literal}"
    if steps := [literal for literal, between in stepped if not between]:
        return compared(column, steps)
    # It equals none: false, or NULL of a NULL
    return f"{column} {'!=' if operator in ('=', 'IN') else '='} {column}"


def _json_condition(
    column: str,
    operator: str,
    values: Sequence[object],
    compared: Callable[[str, Sequence[str]], str],
) -> str | None:
    """Return the condition that the JSON `column` is `operator` `values`, None if it's right as DuckDB compares it.

    With a number, its numbers; a quoted number orders them too. Other text is compared with its text (e.g. `'"DE"'`).
    """
    literals = [sql_literal(item) for item in values]
    if numbers := numbers_of(values):
        return compared(_as_number(column, numbers), literals)
    ordered = operator not in _EQUALITY and isinstance(values[0], str)
    if ordered and (number := _number(str(values[0]))) is not None:
        return compared(_as_number(column, [number]), [format(number, "f")])
    if operator not in _EQUALITY or not any(isinstance(item, bool) for item in values):
        return None
    # DuckDB takes any number but 0 for true
    is_number = f"json_type({column}) IN ('BIGINT', 'UBIGINT', 'DOUBLE')"
    as_number = compared(f"CAST(CAST({column} AS VARCHAR) AS DOUBLE)", literals)
    return f"CASE WHEN {is_number} THEN {as_number} ELSE {compared(column, literals)} END"


def _as_number(column: str, numbers: Sequence[Decimal]) -> str:
    """Return the text or JSON `column` as a number compared with `numbers`: as it is if DuckDB rounds it to none.

    DuckDB converts it to the number's type, for 10 to an INTEGER, for 10.5 to a DECIMAL(3,1). So to a DOUBLE instead,
    or to a DECIMAL if a DOUBLE doesn't tell one of the numbers (e.g. a long id) from the next.
    """
    largest = max((abs(number) for number in numbers), default=0)
    # Beyond a BIGINT, DuckDB converts the column to a HUGEINT, more digits than a DECIMAL with decimals has. And no one
    # type tells both a long id and many decimals
    if largest >= _BIGINT_END or (largest >= _DOUBLE_INTEGERS_END and any(_decimals(n) > 9 for n in numbers)):  # noqa: PLR2004
        return column
    return _converted(column, "DOUBLE" if largest < _DOUBLE_INTEGERS_END else "DECIMAL(38, 9)")


def _converted(column: str, type_: str) -> str:
    """Return the text or JSON `column` as the number type `type_`.

    Text that only an integer type reads, e.g. '0x0A', as one, as DuckDB reads it compared with an integer; other text
    is an error.
    """
    return f"COALESCE(TRY_CAST({column} AS {type_}), CAST({column} AS BIGINT))"


def _beyond(type_: str, value: object) -> int:
    """Return 1 or -1 if `value` is above or below every value of the integer or DECIMAL `type_`, else 0.

    Of an unquoted number, to whose type DuckDB converts an integer column, only for a DECIMAL.

    Examples:
        >>> [_beyond("TINYINT", value) for value in ("127", "128", "-129", 128)], _beyond("DECIMAL(4,1)", 1000)
        ([0, 1, -1, 0], 1)

    """
    decimal = _DECIMAL.fullmatch(type_)
    if isinstance(value, bool) or not isinstance(value, str if not decimal else str | int | float):
        return 0
    if (number := _number(str(value))) is None:
        return 0
    if decimal:
        largest = 10 ** (int(decimal[1]) - int(decimal[2]))
        return int(number >= largest) - int(number <= -largest)
    if (bits := _INTEGER_BITS.get(type_.removeprefix("U"))) is None:
        return 0
    smallest, end = (0, 2**bits) if type_.startswith("U") else (-(2 ** (bits - 1)), 2 ** (bits - 1))
    return int(number >= end) - int(number < smallest)


def _step_below(type_: str, value: object) -> tuple[str, bool]:  # noqa: PLR0911 - one per kind of type
    """Return the literal of the last step of `type_` up to `value`, and whether `value` is above it.

    As configured, with False, if `value` is on a step, isn't of the column's kind, or `type_` has none.

    Examples:
        >>> [_step_below("INTEGER", value) for value in (10, "10.0", "10.6", "-10.6", "x")]
        [('10', False), ("'10.0'", False), ('10', True), ('-11', True), ("'x'", False)]
        >>> _step_below("DATE", "2024-01-01 00:00"), _step_below("DATE", "2024-01-01T12:00:00")
        (("'2024-01-01 00:00'", False), ("'2024-01-01'", True))
        >>> _step_below("TIMESTAMP", "2024-01-01 12:00:00 +02")
        ("CAST(TIMESTAMPTZ '2024-01-01 12:00:00+02' AS TIMESTAMP)", False)

    """
    configured = (sql_literal(value), False)
    if value is None or isinstance(value, bool):
        return configured
    text = str(value)
    decimal = _DECIMAL.fullmatch(type_)
    if decimal or _INTEGER.fullmatch(type_) or type_ in _WIDE_INTEGERS:
        number, scale = _number(text), int(decimal[2]) if decimal else 0
        if number is None or (decimals := _decimals(number)) <= scale:
            return configured
        # DuckDB compares an unquoted fraction right, if a DECIMAL has the digits of both
        digits = int(decimal[1]) - scale if decimal else _DIGITS if type_ in _WIDE_INTEGERS else _DIGITS // 2 + 1
        if isinstance(value, int | float) and digits + decimals <= _DIGITS:
            return configured
        step = number.quantize(Decimal(1).scaleb(-scale), ROUND_FLOOR, Context(prec=2 * _FAR_EXPONENT))
        return format(step, "f"), True
    if type_ in _FLOATS:
        return _float_below(type_, text) or configured
    if type_ in _TIMES and _DAY.match(text) is not None and not isinstance(value, int | float):
        # An error, which says that it needs a cast: a TIME has no day, and DuckDB reads a day alone as 00:00:00
        # (https://github.com/ottogroup/koality/issues/868)
        return f"TIMESTAMP {sql_literal(text)}", False
    if isinstance(value, int | float) or (moment := _MOMENT.fullmatch(text)) is None:
        return configured
    if type_ == "DATE" or type_ in _TIMESTAMPS or type_ in _ZONED:
        return _moment_below(type_, text, moment)
    return configured


def _float_below(type_: str, text: str) -> tuple[str, bool] | None:
    """Return `_step_below` of the number `text` for a DOUBLE or FLOAT, if it's one the type can't hold; else None.

    An integer, or a number with decimals, from where the type doesn't tell every integer, to which DuckDB would round
    it (https://github.com/ottogroup/koality/issues/861). Not one written as DuckDB writes a value of the type, with the
    fewest digits that tell it, e.g. 0.1 or 123456790 of the FLOAT 123456792, nor with an exponent, a DOUBLE itself.

    Examples:
        >>> [_float_below("DOUBLE", text) for text in ("9007199254740993", "-9007199254740993")]
        [('9007199254740992', True), ('-9007199254740994', True)]
        >>> [_float_below("FLOAT", text) for text in ("0.1", "16777216", "123456790", "123456789")]
        [None, None, None, ('123456784', True)]

    """
    bits, code = _FLOATS[type_]
    number = _number(text)
    if number is None or "e" in text.lower() or abs(number) < 2**bits:
        return None
    whole = math.floor(number)
    shift = max(0, whole.bit_length() - bits)
    step = whole >> shift << shift
    if step == number:
        return None

    def held(value: float) -> float:
        try:
            return struct.unpack(code, struct.pack(code, value))[0]
        except OverflowError:
            # Beyond a FLOAT
            return math.inf

    nearest = held(float(number))
    shortest = next(t for digits in range(17) if held(float(t := f"{nearest:.{digits}e}")) == nearest)
    return None if Decimal(shortest) == number else (str(step), True)


def _moment_below(type_: str, text: str, moment: re.Match) -> tuple[str, bool]:
    """Return `_step_below` of `text`, a day with a time (`moment`, `_MOMENT`'s match)."""
    zone = moment["zone"].strip()
    if type_ == "DATE" and not zone:
        # Its midnight is the day
        between = bool(moment["time"].strip("0:."))
        return sql_literal(moment["day"].strip() if between else text), between
    # A time with a zone is compared with a day or a coarser timestamp to the microsecond
    nanoseconds = type_ in ("TIMESTAMP_NS", "TIMESTAMPTZ_NS")
    decimals = 9 if nanoseconds else 6 if zone or type_ in _ZONED else _TIMESTAMPS[type_]
    fraction = moment["fraction"] or ""
    between = bool(fraction[decimals:].strip("0"))
    cut = text
    if between:
        # Without the point, if no decimals are left
        cut = text[: moment.start("fraction") + (decimals or -1)] + text[moment.end("fraction") :]
    if not zone:
        return sql_literal(cut), between
    # DuckDB reads an offset only right after the time (as `text_timestamptz`)
    zoned = re.sub(r"\s+([+-][0-9]|Z$)", r"\1", cut.strip().upper())
    suffix = "_NS" if nanoseconds else ""
    if type_ in _ZONED:
        return (sql_literal(cut) if zoned == cut else f"TIMESTAMPTZ{suffix} {sql_literal(zoned)}"), between
    # Where DuckDB's session time zone has it
    return f"CAST(TIMESTAMPTZ{suffix} {sql_literal(zoned)} AS TIMESTAMP{suffix})", between


def _is_variant_number(variant: str) -> str:
    """Return whether the value of `variant` (SQL) is a number, as SQL."""
    return f"regexp_matches(variant_typeof({variant}), '^(U?INT[0-9]|DOUBLE|FLOAT|DECIMAL|BIGNUM)')"


def _variant_condition(column: str, operator: str, values: Sequence[object]) -> str:
    """Return the condition that the VARIANT `column` is `operator` `values`, by the type each row's value has.

    A number is compared with numbers, also quoted ones, another value's text with text. A value ordered with one of
    another kind is an error; with `=` or `IN` it's another value. A whole float by its exact digits, as a DOUBLE or
    FLOAT column (https://github.com/ottogroup/koality/issues/878), which also equals the fewest that tell it. Each
    value on its own (`=`s alike), another number with it as they're told apart (`_exact_number`), unless it's a float
    written with an exponent, with which a DECIMAL column is compared as a DOUBLE.
    """
    text = f"CAST({column} AS VARCHAR)"
    is_float = f"variant_typeof({column}) IN ('DOUBLE', 'FLOAT')"
    exact = _plain_number(column, is_float)
    quoted = [str(v) for v in values if v is not None and not isinstance(v, int | float)]
    numbers = [v for v in values if isinstance(v, int | float) and not isinstance(v, bool)]
    read = [number for item in quoted if (number := _number(item)) is not None]
    literals = [*(sql_literal(v) for v in numbers), *(format(v, "f") for v in read)]
    types = [*(_variant_number_type([n], []) for n in numbers), *(_variant_number_type([], [n]) for n in read)]
    # Not as DOUBLEs, nor by 9 decimals (https://github.com/ottogroup/koality/issues/921)
    # Nor of more digits than a DECIMAL has, which DuckDB reads as a DOUBLE
    spared = [
        None
        if (isinstance(n, float) and _as_doubles([n])) or len(Decimal(str(n)).as_tuple().digits) > _DIGITS
        else literal
        for n, literal in zip([*numbers, *read], literals, strict=True)
    ]
    keys = _literal_keys(tuple(spared))
    if operator in _EQUALITY:
        is_number = (
            _variant_equal(column, exact, list(zip(literals, types, keys, strict=True))) if literals else "FALSE"
        )
        others = [
            *([f"{text} IN ({', '.join(sql_literal(item) for item in quoted)})"] if quoted else []),
            *(f"{column} = {sql_literal(v)}" for v in values if isinstance(v, bool)),
        ]
        found = (
            f"CASE WHEN {column} IS NULL THEN NULL WHEN {_is_variant_number(column)} THEN {is_number} "
            f"ELSE {' OR '.join(others) or 'FALSE'} END"
        )
        if any(v is None for v in values):
            found = f"({found} OR NULL)"
        return f"NOT {found}" if operator in ("!=", "NOT IN") else found
    (value,) = values
    if isinstance(value, bool):
        return f"{column} {operator} {sql_literal(value)}"
    message = sql_literal(f"{NOT_COMPARABLE}{column} is a VARIANT with a value of type ")
    advice = sql_literal(
        f", which has no order with {sql_literal(value)}: set `cast` on the check, or for a filter, cast its column, "
        f"e.g. `CAST({column} AS DOUBLE)`",
    )
    branches = [f"WHEN {column} IS NULL THEN NULL"]
    if literals:
        (number_type,), (literal_key,) = types, keys
        # As equal if it's written so
        written = f"{is_float} AND TRY_CAST({text} AS {number_type}) = {literals[0]}"
        ordered = (
            f"CASE WHEN {written} THEN {str('=' in operator).upper()} "
            f"ELSE TRY_CAST({exact} AS {number_type}) {operator} {literals[0]} END"
        )
        if number_type != "DOUBLE":
            ordered = f"COALESCE({ordered}, CAST({text} AS DOUBLE) {operator} {literals[0]})"
        if literal_key:
            keyed = f"{_exact_number(column)} {operator} {literal_key[0]}"
            ordered = f"CASE WHEN {_as_before(column)} THEN {ordered} ELSE {keyed} END"
        branches.append(f"WHEN {_is_variant_number(column)} THEN {ordered}")
    if quoted:
        branches.append(f"WHEN variant_typeof({column}) = 'VARCHAR' THEN {text} {operator} {sql_literal(quoted[0])}")
    return f"CASE {' '.join(branches)} ELSE error({message} || variant_typeof({column}) || {advice}) END"


def told_apart(value: object) -> object:
    """Return a filter's value that selects the values of a VARIANT told apart as its `value` is (`distinct_key`).

    A whole float written with an exponent as the integer it is, which `_variant_condition` compares so, not as a
    DOUBLE, to which a DECIMAL of a fraction more is equal (https://github.com/ottogroup/koality/issues/928).

    Examples:
        >>> told_apart(1e20), told_apart(1.5), told_apart(1e-05), told_apart("1e20")
        (100000000000000000000, 1.5, 1e-05, '1e20')

    """
    if isinstance(value, float) and math.isfinite(value) and _as_doubles([value]) and value == math.trunc(value):
        return math.trunc(value)
    return value


def _variant_equal(column: str, exact: str, literals: Sequence[tuple[str, str, tuple[str, str] | None]]) -> str:
    """Return the condition that the number of the VARIANT `column` (SQL; `exact`: `_plain_number`) is in `literals`.

    Each a literal, the type in which a float is compared with it, and its `_literal_keys`, by which another number is;
    without one, also in that type. One that the type has no digits for equals none.
    """
    text = f"CAST({column} AS VARCHAR)"
    floats: dict[str, list[str]] = {}
    others: dict[str, list[str]] = {}
    for literal, type_, literal_key in literals:
        floats.setdefault(type_, []).append(literal)
        if literal_key is None:
            others.setdefault(type_, []).append(literal)
    of_floats = [
        f"TRY_CAST({side} AS {type_}) IN ({', '.join(listed)})"
        for type_, listed in floats.items()
        for side in (exact, text)
    ]
    of_others = [f"TRY_CAST({exact} AS {type_}) IN ({', '.join(listed)})" for type_, listed in others.items()]
    if keys := [literal_key[1] for _, _, literal_key in literals if literal_key]:
        # By their text, which DuckDB looks up faster than a ROW
        of_others.append(f"CAST({_exact_number(column)} AS VARCHAR) IN ({', '.join(keys)})")
    compared = f"CASE WHEN {_as_before(column)} THEN {' OR '.join(of_floats)} ELSE {' OR '.join(of_others)} END"
    return f"COALESCE({compared}, FALSE)"


def _as_before(column: str) -> str:
    """Return the condition that the number of the VARIANT `column` (SQL) is a float, or one beyond a DOUBLE.

    Which aren't compared by `_exact_number`, which can't read the latter.
    """
    return f"(variant_typeof({column}) IN ('DOUBLE', 'FLOAT') OR TRY_CAST({column} AS DOUBLE) IS NULL)"


@functools.cache
def _connection() -> duckdb.DuckDBPyConnection:
    """Return the connection that computes `_literal_keys`, made once; a cursor of it is one of its own, for threads."""
    return duckdb.connect()


@functools.lru_cache(maxsize=4096)
def _literal_keys(numbers: tuple[str | None, ...]) -> tuple[tuple[str, str] | None, ...]:
    """Return SQL of `_exact_number` of each constant of `numbers` (SQL) as a VARIANT, and of its text; None of None.

    Its value, computed once, not per row of a query.
    """
    listed = ", ".join(f"({index}, CAST({number} AS VARIANT))" for index, number in enumerate(numbers) if number)
    if not listed:
        return (None,) * len(numbers)
    with _connection().cursor() as connection:
        query = (
            f"SELECT i, k, CAST(k AS VARCHAR) FROM (SELECT i, {_exact_number('x')} AS k FROM (VALUES {listed}) t(i, x))"  # noqa: S608
        )
        try:
            rows = {index: (key, text) for index, key, text in connection.execute(query).fetchall()}
        except duckdb.Error:
            # As before
            return (None,) * len(numbers)
    types = ("DOUBLE", "DECIMAL(38, 18)", "HUGEINT", "DECIMAL(38, 37)")

    def constant(value: object, type_: str) -> str:
        text = (
            "NULL" if value is None else sql_literal(format(value, "f") if isinstance(value, Decimal) else str(value))
        )
        return f"CAST({text} AS {type_})"

    return tuple(
        (f"ROW({', '.join(constant(v, type_) for v, type_ in zip(row[0], types, strict=True))})", sql_literal(row[1]))
        if row
        else None
        for row in (rows.get(index) for index in range(len(numbers)))
    )


def extreme(function: Literal["MIN", "MAX"], column: str, type_: str | None, cast: str, where: str = "") -> str:
    """Return the smallest or largest value of `column` (SQL) of `type_`, a VARIANT's by its numbers, not their types.

    It stays the VARIANT's value, but a FLOAT's is the DOUBLE of its text, as it's compared (`float_as_double`). One
    that isn't a number is an error, which says to `cast` it; not of a row left out by `where`, the condition of the
    aggregate's FILTER, before which DuckDB computes its arguments.

    Examples:
        >>> extreme("MAX", "x", "INTEGER", "set `cast: DOUBLE`")
        'MAX(x)'

    """
    if type_ == "FLOAT":
        # As it's compared, 0.1 not 0.10000000149011612 (https://github.com/ottogroup/koality/issues/924)
        found = f"{function}({column})"
        return float_as_double(f"CAST({found} AS DOUBLE)", f"CAST({found} AS VARCHAR)")
    if type_ != "VARIANT":
        return f"{function}({column})"
    number = variant_number(column, cast)
    double = float_as_double(f"CAST({column} AS DOUBLE)", f"CAST({column} AS VARCHAR)")
    value = f"IF(variant_typeof({column}) = 'FLOAT', CAST({double} AS VARIANT), {column})"
    return f"{function}_BY({value}, {f'CASE WHEN ({where}) THEN {number} END' if where else number})"


def double_of(column: str, cast: str) -> str:
    """Return the VARIANT `column` (SQL) as a DOUBLE to calculate with, as DuckDB reads its value, but not rounded.

    Also text that is a number, and TRUE as 1; a FLOAT as the DOUBLE of its text, as it's compared
    (`float_as_double`). Another value is an error, which says to `cast` it.
    """
    number, text = f"TRY_CAST({column} AS DOUBLE)", f"CAST({column} AS VARCHAR)"
    number = f"IF(variant_typeof({column}) = 'FLOAT', {float_as_double(number, text)}, {number})"
    return f"CASE WHEN {column} IS NOT NULL THEN COALESCE({number}, {_not_a_number(column, cast)}) END"


def total_of(
    function: Literal["SUM", "AVG"],
    column: str,
    cast: str,
    where: str = "",
    *,
    checked: bool = False,
) -> str:
    """Return the SUM or AVG of the numbers of the VARIANT `column` (SQL), in a FILTER of the rows `where` is true.

    Of DOUBLEs (`double_of`), with `checked` an error of one that a DOUBLE rounds (`number_as`); of integers only, or
    with DECIMALs, exactly, so that 0.1 and 0.2 are 0.3 and a large one doesn't depend on the rows' order.
    """
    over = f" FILTER (WHERE {where})" if where else ""
    number = double_of(column, cast)
    # DuckDB computes the arguments of an aggregate before its FILTER
    number = f"CASE WHEN ({where}) THEN {number} END" if where else number
    exact = f"{function}(CASE WHEN {_is_summed_integer(column)} THEN CAST({column} AS HUGEINT) END){over}"
    # DuckDB computes every aggregate of the CASE, so the error is of the branch taken
    rounded = ""
    if checked:
        kind, text = number_kind(column), f"CAST({column} AS VARCHAR)"
        lost = f"BOOL_OR({kind} IN ('INTEGER', 'DECIMAL') AND NOT {_is_exact_double(text)}){over}"
        message = sql_literal(
            f"{NOT_COMPARABLE}{column} is a VARIANT with a number that isn't exact as DOUBLE, as which it's summed "
            f"next to numbers of other types here: {cast} to say how it's rounded",
        )
        rounded = f"WHEN {lost} THEN error({message}) "
    return (
        f"CASE WHEN {integers_only(column, where)} THEN {exact} "
        f"WHEN BOOL_AND({column} IS NULL OR ({_is_summed_decimal(column)})){over} "
        f"THEN {_decimal_total(function, column, over)} {rounded}ELSE {function}({number}){over} END"
    )


def _decimal_total(function: Literal["SUM", "AVG"], column: str, over: str) -> str:
    """Return the SUM or AVG of the DECIMALs and integers of the VARIANT `column` (`_is_summed_decimal`), as a DOUBLE.

    Their whole parts and their fractions, apart: DuckDB computes the sum whether it's taken or not, and a DECIMAL with
    18 decimals would overflow. By its text, as DuckDB's cast of a long DECIMAL to a DOUBLE rounds twice.
    """
    number = f"CASE WHEN {_is_summed_decimal(column)} THEN CAST({column} AS DECIMAL(38, 18)) END"
    whole = f"SUM(CAST(trunc({number}) AS HUGEINT)){over}"
    fraction = f"SUM({number} - trunc({number})){over}"
    both = f"CAST(CAST({whole} AS DECIMAL(38, 18)) + {fraction} AS VARCHAR)"
    total = (
        f"CASE WHEN ABS({whole}) < {_SUMMED_END} THEN CAST({both} AS DOUBLE) "
        f"ELSE CAST({whole} AS DOUBLE) + CAST({fraction} AS DOUBLE) END"
    )
    return total if function == "SUM" else f"({total}) / COUNT({column}){over}"


def integers_only(column: str, where: str = "") -> str:
    """Return the aggregate (SQL) of whether `total_of` the VARIANT `column` is of integers only, so exact."""
    over = f" FILTER (WHERE {where})" if where else ""
    return f"BOOL_AND({column} IS NULL OR ({_is_summed_integer(column)})){over}"


def _is_summed_integer(column: str) -> str:
    """Return whether the VARIANT `column` (SQL) has an integer small enough for a HUGEINT to hold any sum of them.

    DuckDB computes the sum whether it's taken or not.
    """
    is_small = f"ABS(TRY_CAST({column} AS DOUBLE)) < {_SUMMED_END}"
    return f"regexp_matches(variant_typeof({column}), '^U?INT[0-9]') AND {is_small}"


def _is_summed_decimal(column: str) -> str:
    """Return whether the VARIANT `column` (SQL) has an integer or a DECIMAL that fits a DECIMAL(38, 18)."""
    return (
        rf"regexp_matches(variant_typeof({column}), '^(U?INT[0-9]|DECIMAL\([0-9]+, ([0-9]|1[0-8])\)$)') "
        f"AND ABS(TRY_CAST({column} AS DOUBLE)) < {_SUMMED_END}"
    )


def farthest_of(
    function: Literal["GREATEST", "LEAST"],
    variants: Sequence[str],
    cast: str | None,
    *,
    numbers: bool = False,
    names: Sequence[str] | None = None,
) -> str:
    """Return the GREATEST or LEAST of the `variants` (SQL) that aren't NULL, by their numbers.

    With `cast`, one that isn't a number is an error, which says to `cast` it and names it by its SQL, or its `names`;
    without, it's ordered after the numbers, or if only `numbers` are wanted, the result is NULL. Each of `variants` is
    written once, so that a nested one's SQL grows with its depth, not exponentially
    (https://github.com/ottogroup/koality/issues/899).
    """

    def keyed(variant: str, name: str) -> str:
        def pair(value: str) -> str:
            key = distinct_key(value) if cast is None else variant_number(value, cast, name=name)
            other = f", koality_other := NOT {_is_variant_number(value)}" if numbers and cast is None else ""
            packed = f"struct_pack(koality_key := {key}, koality_value := {value}{other})"
            return f"CASE WHEN {value} IS NOT NULL THEN {packed} END"

        return _once(variant, pair)

    keys = [keyed(variant, name) for variant, name in zip(variants, names or variants, strict=True)]
    if cast is not None or not numbers:
        return f"({function}({', '.join(keys)})).koality_value"

    def chosen(listed: str) -> str:
        others = f"list_bool_or(list_transform({listed}, lambda koality_keyed: koality_keyed.koality_other))"
        farthest = f"({function}({', '.join(f'{listed}[{index}]' for index in range(1, len(keys) + 1))}))"
        return f"CASE WHEN {others} THEN NULL ELSE {farthest}.koality_value END"

    return _once(f"[{', '.join(keys)}]", chosen)


def _once(value: str, body: Callable[[str], str]) -> str:
    """Return the SQL `body` makes of the SQL that stands for `value` (SQL), which is computed once: written once.

    E.g. of a VARIANT, whose `distinct_key` repeats it, so that a nested one's SQL doesn't grow exponentially.
    """
    return f"list_transform([{value}], lambda koality_once: {body('koality_once')})[1]"


def compared_variants(left: str, operator: str, right: str, cast: str | None) -> str:
    """Return the condition that the VARIANT `left` (SQL) is `operator` `right`, another one, by their numbers.

    By `=` and the like, a number equals no other value. A number's order with one is an error, which says to `cast` it;
    NULL without `cast`.
    """
    if operator not in ("<", "<=", ">", ">="):
        return f"{distinct_key(left)} {operator} {distinct_key(right)}"
    numbers = [_is_variant_number(side) for side in (left, right)]
    others = (
        "NULL"
        if cast is None
        else f"CASE WHEN {numbers[0]} THEN {_not_a_number(right, cast)} ELSE {_not_a_number(left, cast)} END"
    )
    return (
        f"CASE WHEN {left} IS NULL OR {right} IS NULL THEN NULL "
        f"WHEN {numbers[0]} AND {numbers[1]} THEN {_exact_number(left)} {operator} {_exact_number(right)} "
        f"WHEN NOT {numbers[0]} AND NOT {numbers[1]} THEN {left} {operator} {right} ELSE {others} END"
    )


def distinct_key(column: str) -> str:
    """Return what is equal for equal values of the VARIANT `column` (SQL), for its numbers whatever their types."""
    return f"CASE WHEN {column} IS NOT NULL THEN {numbers_first(column)} END"


def number_as(column: str, type_: str, cast: str, *, checked: bool = False) -> str:
    """Return the VARIANT `column` (SQL) as the number `type_` to calculate with, exactly.

    As `double_of` reads its value; one that `type_` doesn't hold is an error, which says to `cast` it. A DOUBLE is the
    nearest one to a long integer or DECIMAL, unless `checked`.
    """
    if type_ == "DOUBLE" and not checked:
        return double_of(column, cast)
    kind, number = number_kind(column), f"TRY_CAST({column} AS DOUBLE)"
    message = sql_literal(f"{NOT_COMPARABLE}{column} is a VARIANT with a value of type ")
    advice = sql_literal(f" that isn't exact as {type_}, as which it's read here: {cast} to say how it's rounded")
    # NaN or an infinity, which only a DOUBLE holds (https://github.com/ottogroup/koality/issues/924)
    infinite = sql_literal(f", which {type_} doesn't hold, as which it's read here: {cast} to read it as a DOUBLE")
    advice = (
        f"CASE WHEN isfinite({number}) IS FALSE THEN ', ' || CAST({column} AS VARCHAR) || {infinite} ELSE {advice} END"
    )
    inexact = f"error({message} || variant_typeof({column}) || {advice})"
    if type_ == "DOUBLE":
        lost = f"{kind} IN ('INTEGER', 'DECIMAL') AND NOT ({_is_exact_double(f'CAST({column} AS VARCHAR)')})"
        return f"CASE WHEN {lost} THEN {inexact} ELSE {double_of(column, cast)} END"
    read = f"TRY_CAST({column} AS {type_})"
    # A fraction, which the DOUBLEs compared below may round away (https://github.com/ottogroup/koality/issues/923)
    fraction = rf"regexp_matches(CAST({column} AS VARCHAR), '^\s*-?[0-9]*[.][0-9]*[1-9][0-9]*\s*$')"
    own = (
        f"WHEN {kind} = 'INTEGER' THEN CAST({column} AS {type_}) "
        f"WHEN {kind} IN ('DECIMAL', 'OTHER') AND {fraction} THEN {inexact}"
    )
    if "DECIMAL" in type_:
        # A DOUBLE's or FLOAT's digits are those of its shortest text, but for a large FLOAT (`float_as_double`)
        text = f"CAST({column} AS VARCHAR)"
        is_text = f"{kind} IN ('DOUBLE', 'FLOAT') AND (ABS({number}) < {_FLOAT_FRACTIONS_END} OR {kind} = 'DOUBLE')"
        decimal = _DECIMAL.fullmatch(type_)
        scale = int(decimal[2]) if decimal else 0
        declared = f"CAST(regexp_extract(variant_typeof({column}), ', ([0-9]+)', 1) AS INTEGER)"
        # Of more decimals, e.g. of a row added since its type was looked up, unless they're zeros
        cut = f"{_digits(f'CAST(CAST({column} AS {type_}) AS VARCHAR)')} <> {_digits(text)}"
        own = (
            f"WHEN {kind} = 'DECIMAL' AND {declared} > {scale} AND {cut} THEN {inexact} "
            f"WHEN {kind} IN ('INTEGER', 'DECIMAL') THEN CAST({column} AS {type_}) WHEN {is_text} "
            f"AND CAST(TRY_CAST({text} AS {type_}) AS DOUBLE) = CAST({text} AS DOUBLE) THEN TRY_CAST({text} AS {type_})"
        )
    return (
        f"CASE WHEN {column} IS NULL THEN NULL {own} WHEN {number} IS NULL THEN {_not_a_number(column, cast)} "
        f"WHEN CAST({read} AS DOUBLE) = {number} THEN {read} ELSE {inexact} END"
    )


def number_kind(column: str) -> str:
    """Return the kind (SQL) of the VARIANT `column`'s value: INTEGER, DECIMAL, DOUBLE, FLOAT, NULL or OTHER."""
    type_ = f"variant_typeof({column})"
    return (
        f"CASE WHEN {column} IS NULL THEN 'NULL' WHEN regexp_matches({type_}, '^(U?INT[0-9]|BIGNUM)') THEN 'INTEGER' "
        f"WHEN starts_with({type_}, 'DECIMAL') THEN 'DECIMAL' WHEN {type_} IN ('DOUBLE', 'FLOAT') THEN {type_} "
        f"ELSE 'OTHER' END"
    )


class Numbers(NamedTuple):
    """What the numbers of a VARIANT's values are, in some rows (`numbers_query`)."""

    #: Each `number_kind` there is, None without any row; the others are None if none of them is a number
    kinds: list[str] | None
    #: The digits after the point that the DECIMAL types and the DOUBLEs' text have at most (more than a DECIMAL's of
    #: one without, e.g. 1e-30), and those before it that the numbers have
    scale: int | None
    digits: int | None
    #: Whether all are BIGINTs, HUGEINTs and whole, and whether a DOUBLE tells each integer and DECIMAL from any other
    bigint: bool | None
    hugeint: bool | None
    whole: bool | None
    told_by_double: bool | None
    #: The digits before the point of the sum of their sizes, more than 38 if a HUGEINT doesn't hold it
    total: int | None
    #: The `scale` of the decimals that aren't zeros
    decimals: int | None


def numbers_query(columns: Sequence[str], source: str) -> str:
    """Return the query of one row of the `Numbers` of each of the VARIANT `columns` (SQL) in the rows of `source`.

    Text that is a number is one of them, but of the kind OTHER, as a sum reads it (`double_of`).
    """
    read, selected = [], []
    for index, name in enumerate(columns):
        # One that is an error, e.g. `CAST(x AS JSON)::VARIANT`, may be left out by the SQL it's of
        column = name if re.fullmatch(r'\w+|"[^"]+"', name) else f"TRY({name})"
        kind, number, text = (f"koality_{part}_{index}" for part in ("kind", "number", "text"))
        integer, scale = f"koality_integer_{index}", f"koality_scale_{index}"
        fraction = f"koality_fraction_{index}"
        declared = f"CAST(regexp_extract(variant_typeof({column}), ', ([0-9]+)', 1) AS INTEGER)"
        decimals = f"length(regexp_extract({text}, '[.]([0-9]*[1-9])?', 1))"
        written = f"IF(regexp_matches({text}, '^-?[0-9]+([.][0-9]+)?$'), {decimals}, {_DIGITS + 1})"
        is_text = f"variant_typeof({column}) = 'VARCHAR'"
        significant = f"LEAST({declared}, {written})"
        # Not an infinity's or NaN's, which no type holds but a DOUBLE
        finite = f"FILTER (WHERE isfinite({number}))"
        as_double, total = f"TRY_CAST({column} AS DOUBLE)", f"SUM(ABS({number})) {finite}"
        whole_digits = f"COALESCE(length(CAST(TRY_CAST(trunc(ABS({number})) AS HUGEINT) AS VARCHAR)), {_DIGITS + 1})"
        read += [
            f"{number_kind(column)} AS {kind}",
            f"IF({kind} = 'NULL' OR ({kind} = 'OTHER' AND NOT {is_text}), NULL, {as_double}) AS {number}",
            f"IF({number} IS NULL, NULL, trim(CAST({column} AS VARCHAR))) AS {text}",
            f"TRY_CAST({column} AS HUGEINT) AS {integer}",
            f"IF({kind} = 'DECIMAL', {declared}, IF({kind} <> 'INTEGER', {written}, NULL)) AS {scale}",
            # A DECIMAL's that aren't zeros, e.g. 1.5 of a DECIMAL(38, 18)
            f"IF({kind} = 'DECIMAL', {significant}, {scale}) AS {fraction}",
        ]
        selected += [
            f"LIST(DISTINCT {kind})",
            f"MAX({scale}) {finite}",
            # Of a float written with an exponent, by its value
            f"MAX(IF(contains({text}, 'e'), {whole_digits}, length(regexp_extract({text}, '[0-9]+'))))",
            *(f"BOOL_AND(TRY_CAST({integer} AS {type_}) IS NOT NULL) {finite}" for type_ in ("BIGINT", "HUGEINT")),
            f"BOOL_AND({number} = trunc({number})) {finite}",
            f"BOOL_AND({_is_exact_double(text)}) FILTER (WHERE {kind} IN ('INTEGER', 'DECIMAL'))",
            f"COALESCE(length(CAST(TRY_CAST(trunc({total}) AS HUGEINT) AS VARCHAR)), {_DIGITS + 1})",
            f"MAX({fraction}) {finite}",
        ]
    return f"SELECT {', '.join(selected)} FROM (SELECT {', '.join(read)} FROM {source})"  # noqa: S608


def _is_exact_double(text: str) -> str:
    """Return whether a DOUBLE tells the integer or DECIMAL written as `text` (SQL) from any other.

    Up to where it tells every integer (https://github.com/ottogroup/koality/issues/861), not 10^24, and a DECIMAL
    of the digits it tells.
    """
    digits = f"trim(translate({text}, '-.', ''), '0')"
    # Of its exact value: 2^53 + 1 is the DOUBLE 2^53
    small = f"COALESCE(ABS(TRY_CAST({text} AS DECIMAL({_DIGITS}, 0))) <= {2**53}, FALSE)"
    return f"({small} AND (NOT contains({text}, '.') OR length({digits}) <= {_FLOATING_DIGITS['DOUBLE']}))"


def compares_exactly(one: str, other: str) -> bool:
    """Return whether DuckDB compares two numbers of the types `one` and `other` without rounding either.

    Examples:
        >>> compares_exactly("BIGINT", "DECIMAL(2,1)"), compares_exactly("BIGINT", "DOUBLE")
        (True, False)
        >>> compares_exactly("INTEGER", "DOUBLE"), compares_exactly("HUGEINT", "DECIMAL(2,1)")
        (True, False)

    """
    floating = [type_ for type_ in (one, other) if type_ in _FLOATING_DIGITS]
    exact = [_type_digits(type_) for type_ in (one, other) if type_ not in _FLOATING_DIGITS]
    if floating and exact:
        # 0.1 is the FLOAT 0.1, and a DECIMAL's digits are those it may have
        return sum(exact[0]) <= _FLOATING_DIGITS[floating[0]]
    if floating or one == other:
        # But not a DOUBLE's 0.1
        return one == other
    return max(whole for whole, _ in exact) + max(scale for _, scale in exact) <= _DIGITS


def _type_digits(type_: str) -> tuple[int, int]:
    """Return the digits before and after the point of the numbers of the integer or DECIMAL `type_`."""
    if decimal := _DECIMAL.fullmatch(type_):
        return int(decimal[1]) - int(decimal[2]), int(decimal[2])
    # DuckDB compares a HUGEINT with a UHUGEINT as DOUBLEs
    digits = {"TINYINT": 3, "SMALLINT": 5, "INTEGER": 10, "BIGINT": 19, "UBIGINT": 20, "UHUGEINT": _DIGITS + 1}
    return digits.get(type_, digits.get(type_.removeprefix("U"), _DIGITS)), 0


def is_number_type(type_: str | None) -> bool:
    """Return whether the DuckDB type `type_` is one of numbers.

    Examples:
        >>> [is_number_type(type_) for type_ in ("BIGINT", "DECIMAL(4,1)", "DOUBLE", "VARIANT", "DATE", None)]
        [True, True, True, False, False, False]

    """
    return type_ is not None and (type_ in ("DOUBLE", "FLOAT") or _pair_number_type(type_) is not None)


def _by_number(column: str, number: str, other: str) -> str:
    """Return `number` (SQL) of the VARIANT `column`, or `other` of a value that isn't one; NULL of a NULL."""
    return f"CASE WHEN {column} IS NULL THEN NULL WHEN {_is_variant_number(column)} THEN {number} ELSE {other} END"


def _not_a_number(column: str, cast: str, *, name: str | None = None) -> str:
    """Return the error (SQL) of a value of the VARIANT `column` that isn't a number, which says to `cast` it.

    It names `column` by its SQL, or `name`.
    """
    message = sql_literal(f"{NOT_COMPARABLE}{name or column} is a VARIANT with a value of type ")
    advice = sql_literal(f", which isn't a number: {cast} to compare its values as numbers")
    return f"error({message} || variant_typeof({column}) || {advice})"


def _exact_number(column: str) -> str:
    """Return what orders the numbers of the VARIANT `column` (SQL): as DOUBLEs, then those alike by their digits.

    A DOUBLE's or FLOAT's are those of its shortest text, so that 1234567890.11 is the DECIMAL and a FLOAT's 0.1 the
    DOUBLE's, but of an integer that a DOUBLE doesn't tell from the next all its own.
    """
    text, number = f"CAST({column} AS VARCHAR)", f"CAST({column} AS DOUBLE)"
    is_float = f"variant_typeof({column}) = 'FLOAT'"
    long = (
        f"regexp_matches(variant_typeof({column}), '^(DOUBLE|FLOAT)$') "
        f"AND ABS({number}) >= IF({is_float}, {_FLOAT_FRACTIONS_END}, {_DOUBLE_INTEGERS_END})"
    )
    whole = f"CASE WHEN {long} THEN TRY_CAST({column} AS HUGEINT) END"
    # The digits of a DECIMAL with 18 decimals, and the integers beyond
    beyond = f"ABS({number}) >= 1e19"
    # A long DOUBLE as an integer, as DuckDB's cast to a DECIMAL adds other digits
    decimal = f"COALESCE(TRY_CAST({whole} AS DECIMAL(38, 18)), TRY_CAST({text} AS DECIMAL(38, 18)))"
    # Its whole part and its fraction, which a cast to a HUGEINT would round to the next integer; a float's text with
    # an exponent as before (https://github.com/ottogroup/koality/issues/922)
    integer = f"COALESCE({whole}, TRY_CAST(regexp_extract({text}, '^(-?[0-9]+)([.][0-9]*)?$', 1) AS HUGEINT))"
    signed = f"regexp_extract({text}, '^-') || '0.' || regexp_extract({text}, '^-?[0-9]+[.]([0-9]+)$', 1)"
    fraction = f"TRY_CAST({signed} AS DECIMAL(38, 37))"
    number = f"CASE WHEN {is_float} THEN {float_as_double(number, text)} ELSE {number} END"
    beyond_parts = f"CASE WHEN {beyond} THEN {integer} END, CASE WHEN {beyond} THEN COALESCE({fraction}, 0) END"
    return f"ROW({number}, CASE WHEN {beyond} THEN NULL ELSE {decimal} END, {beyond_parts})"


def float_as_double(number: str, text: str) -> str:
    """Return a FLOAT as the DOUBLE of its shortest `text` (SQL), 0.1 as 0.1; a large whole one as its own `number`."""
    return f"IF(ABS({number}) < {_FLOAT_FRACTIONS_END}, CAST({text} AS DOUBLE), {number})"


def variant_number(column: str, cast: str, *, name: str | None = None) -> str:
    """Return what orders the numbers of the VARIANT `column` (SQL): an error, which says to `cast` it, if it's none.

    The error names it by its SQL, or `name`.
    """
    return _by_number(column, _exact_number(column), _not_a_number(column, cast, name=name))


def numbers_first(column: str) -> str:
    """Return what orders the VARIANT `column` (SQL) by its numbers, then its other values as DuckDB does."""
    is_number = _is_variant_number(column)
    return f"ROW(CASE WHEN {is_number} THEN {_exact_number(column)} END, CASE WHEN NOT {is_number} THEN {column} END)"


def same_kind_of_number(column: str) -> str:
    """Return the VARIANT `column` (SQL) with its numbers as DOUBLEs, which DuckDB then orders by value.

    A FLOAT as the DOUBLE of its text (`float_as_double`), as it's compared.
    """
    number, text = f"CAST({column} AS DOUBLE)", f"CAST({column} AS VARCHAR)"
    number = f"IF(variant_typeof({column}) = 'FLOAT', {float_as_double(number, text)}, {number})"
    return f"IF({_is_variant_number(column)}, CAST({number} AS VARIANT), {column})"


def _as_doubles(numbers: Sequence[float]) -> bool:
    """Return whether `numbers` has a float written with an exponent, or not finite."""
    return any(isinstance(n, float) and ("e" in repr(n) or not math.isfinite(n)) for n in numbers)


def _variant_number_type(numbers: Sequence[float], read: Sequence[Decimal]) -> str:
    """Return the type that tells a VARIANT's numbers from `numbers` and those `read` from text."""
    if _as_doubles(numbers):
        return "DOUBLE"
    exact = [*(Decimal(str(n)) for n in numbers), *read]
    largest = max((abs(n) for n in exact), default=0)
    if largest < _DOUBLE_INTEGERS_END:
        return "DOUBLE"
    decimals = max(_decimals(n) for n in exact)
    digits = len(str(int(largest)))
    # With decimals to spare, so that a value's aren't rounded to a number's
    return f"DECIMAL({_DIGITS}, {min(9, _DIGITS - digits)})" if digits + decimals <= _DIGITS else "DOUBLE"


def aligned(left: str, left_type: str | None, right: str, right_type: str | None) -> tuple[str, str] | None:
    """Return two columns (SQL) converted so that they're equal if their values are; None to compare them as they are.

    As `condition` compares a value: text or JSON with a number as numbers, with a day or a timestamp as points in time,
    and a VARIANT's value with a column by the type it has. None too if a type isn't known. Also where DuckDB compares
    them so, but has no type for a value of either (`COALESCE`), as a RowDiffCheck's keys are.

    Examples:
        >>> aligned("l.x", "INTEGER", "r.x", "DECIMAL(4,1)") is None
        True
        >>> aligned("l.x", "VARCHAR", "r.x", "INTEGER")[1]
        'CAST(r.x AS DECIMAL(38, 18))'

    """
    if left_type is None or right_type is None:
        return None
    if (found := _aligned(left, left_type, right, right_type)) is not None:
        return found
    found = _aligned(right, right_type, left, left_type)
    return None if found is None else (found[1], found[0])


def converts_first(left_type: str | None, right_type: str | None) -> bool:
    """Return whether the left column is text, JSON or a VARIANT that `aligned` converts to the right one's type.

    Examples:
        >>> converts_first("VARCHAR", "DATE"), converts_first("DATE", "VARCHAR"), converts_first("VARIANT", "VARCHAR")
        (True, False, True)

    """
    loose = ("VARIANT", "JSON")
    ranks = [loose.index(t) if t in loose else 2 if _is_text(t) else 3 for t in (str(left_type), str(right_type))]
    return ranks[0] < ranks[1]


def _aligned(  # noqa: PLR0911 - one per kind of type
    one: str,
    one_type: str,
    other: str,
    other_type: str,
) -> tuple[str, str] | None:
    """Return `aligned` of `one`, if it's text, JSON or a VARIANT, and `other`; None if not."""
    if one_type == "VARIANT":
        return _aligned_variant(one, other, other_type)
    if (wide := _wide_type(one_type, other_type)) is not None:
        return f"CAST({one} AS {wide})", f"CAST({other} AS {wide})"
    if other_type in _FLOATS and _outgrows(one_type, _FLOATS[other_type][0]):
        return _exact_and_float(one, one_type, other, other_type)
    if one_type != "JSON" and not _is_text(one_type):
        return None
    if other_type in ("DOUBLE", "FLOAT"):
        return f"CAST({one} AS {other_type})", other
    if (number_type := _pair_number_type(other_type)) is not None:
        if "38, 18" in number_type:
            return _converted(one, number_type), f"CAST({other} AS {number_type})"
        # With too many digits for one type to have decimals to spare: by their digits. As the other's type if it has
        # more than the first leaves
        as_text = (
            f"COALESCE(CAST(TRY_CAST({one} AS {number_type}) AS VARCHAR), CAST(CAST({one} AS {other_type}) AS VARCHAR))"
        )
        return _digits(as_text), _digits(f"CAST({other} AS VARCHAR)")
    if (moment_type := _pair_moment_type(other_type)) is not None:
        text = f"{one} ->> '$'" if one_type == "JSON" else f"CAST({one} AS VARCHAR)"
        return _as_moment(f"upper(trim({text}))", moment_type), f"CAST({other} AS {moment_type})"
    if one_type == "JSON" and other_type == "BOOLEAN":
        boolean = f"CAST(CAST({one} AS BOOLEAN) AS DOUBLE)"
        return f"COALESCE(TRY_CAST({one} AS DOUBLE), {boolean})", f"CAST({other} AS DOUBLE)"
    return None


def _outgrows(type_: str, bits: int) -> bool:
    """Return whether the integer or DECIMAL `type_` has values from `2**bits`, where a float doesn't tell integers.

    Examples:
        >>> [
        ...     _outgrows(type_, 53)
        ...     for type_ in ("INTEGER", "BIGINT", "BIGNUM", "DECIMAL(17,2)", "DECIMAL(18,2)", "DATE")
        ... ]
        [False, True, True, False, True, False]

    """
    if decimal := _DECIMAL.fullmatch(type_):
        return 10 ** (int(decimal[1]) - int(decimal[2])) > 2**bits
    return type_ == "BIGNUM" or _INTEGER_BITS.get(type_.removeprefix("U"), 0) - 1 > bits


def is_exact_and_float(one_type: str | None, other_type: str | None) -> bool:
    """Return whether `aligned` compares two columns of numbers of these types by their texts (`_exact_and_float`).

    Examples:
        >>> is_exact_and_float("BIGINT", "DOUBLE"), is_exact_and_float("FLOAT", "INTEGER")
        (True, True)
        >>> is_exact_and_float("INTEGER", "DOUBLE"), is_exact_and_float("VARCHAR", "DOUBLE")
        (False, False)

    """
    pairs = ((str(one_type), str(other_type)), (str(other_type), str(one_type)))
    return any(real in _FLOATS and _outgrows(exact, _FLOATS[real][0]) for exact, real in pairs)


def _exact_and_float(exact: str, exact_type: str, real: str, type_: str) -> tuple[str, str]:
    """Return the integer or DECIMAL `exact` and the DOUBLE or FLOAT (`type_`) `real` as texts of their values.

    Up to where the type tells every integer, as DuckDB compares them, converted to it (0.1 is 0.1); from there, each
    side by its own digits, as DuckDB would round the integer to the float
    (https://github.com/ottogroup/koality/issues/861).
    """
    limit = 2 ** _FLOATS[type_][0]

    def text(value: str, rounded: str, digits: str, *, signed: bool = True) -> str:
        small = _digits(f"CAST({rounded} AS VARCHAR)")
        # DuckDB converts a UHUGEINT to a HUGEINT to compare it with a negative number
        above = f"{value} > -{limit} AND " if signed else ""
        return f"CASE WHEN {above}{value} < {limit} THEN {small} ELSE {digits} END"

    # An infinity or NaN is no BIGNUM
    whole = f"CAST(TRY_CAST(CAST({real} AS DOUBLE) AS BIGNUM) AS VARCHAR)"
    # DuckDB converts a BIGNUM to a DOUBLE only
    number = f"CAST({exact} AS DOUBLE)" if exact_type == "BIGNUM" else exact
    return (
        text(
            exact,
            f"CAST({number} AS {type_})",
            _digits(f"CAST({exact} AS VARCHAR)"),
            signed=not exact_type.startswith("U"),
        ),
        text(real, real, f"COALESCE({whole}, CAST({real} AS VARCHAR))"),
    )


def _wide_type(one_type: str, other_type: str) -> str | None:
    """Return the type two DECIMALs are compared as, if DuckDB's common type of them (`COALESCE`) rounds one; else None.

    Of 38 digits, all before the decimal point of the one, it has none for the other's decimals.
    """
    one, other = _DECIMAL.fullmatch(one_type), _DECIMAL.fullmatch(other_type)
    if one is None or other is None or one[2] == other[2]:
        return None
    scale = max(int(one[2]), int(other[2]))
    digits = max(int(one[1]) - int(one[2]), int(other[1]) - int(other[2]))
    return f"DECIMAL({_DIGITS}, {scale})" if digits + scale > _DIGITS else None


def _pair_number_type(type_: str) -> str | None:
    """Return the type that text is converted to for a column of the integer or DECIMAL `type_`; None of another type.

    With decimals to spare, so that the text's aren't rounded to the column's.
    """
    decimal = _DECIMAL.fullmatch(type_)
    scale = int(decimal[2]) if decimal else 0
    # A (U)BIGINT has up to 20 digits
    if _INTEGER.fullmatch(type_) or (decimal and int(decimal[1]) - scale <= 20 and scale < 18):  # noqa: PLR2004
        return f"DECIMAL({_DIGITS}, 18)"
    if decimal or type_ in _WIDE_INTEGERS:
        return f"DECIMAL({_DIGITS}, {min(_DIGITS - 1, max(9, scale + 3))})"
    return None


def _digits(text: str) -> str:
    """Return the number `text` (SQL) without trailing zeros, one text of equal numbers of any types."""
    return rf"regexp_replace(regexp_replace({text}, '(\.[0-9]*[1-9])0+$|\.0+$', '\1'), '^-0$', '0')"


def _plain_number(number: str, is_float: str) -> str:
    """Return the text of the `number` (SQL) of any type without an exponent, if 38 digits tell it exactly.

    A whole float's (`is_float`, SQL) are its exact digits, as `_exact_and_float` compares it with an integer: 2^60's
    not 1152921504606847000 (https://github.com/ottogroup/koality/issues/878).
    """
    text = f"CAST({number} AS VARCHAR)"
    real = f"CAST({number} AS DOUBLE)"
    whole = f"{is_float} AND isfinite({real}) AND {real} = trunc({real})"
    plain = [f"CAST(TRY_CAST({text} AS DECIMAL({_DIGITS}, {scale})) AS VARCHAR)" for scale in (0, 30)]
    exact = " ".join(f"WHEN CAST({p} AS DOUBLE) = CAST({text} AS DOUBLE) THEN {p}" for p in plain)
    digits = f"CAST(CAST({real} AS BIGNUM) AS VARCHAR)"
    # Only a float's text has an exponent
    return f"CASE WHEN {whole} THEN {digits} WHEN NOT contains({text}, 'e') THEN {text} {exact} ELSE {text} END"


def _pair_moment_type(type_: str) -> str | None:
    """Return the type in which a day or timestamp of `type_` is compared with text; None of another type."""
    if type_ in (_ZONED[1], "TIMESTAMP_NS"):
        return type_
    return "TIMESTAMPTZ" if type_ == _ZONED[0] else "TIMESTAMP" if type_ == "DATE" or type_ in _TIMESTAMPS else None


def _as_moment(text: str, type_: str) -> str:
    """Return the timestamp `text` (SQL, trimmed and upper-cased) as `type_`, one of `_pair_moment_type`'s.

    Text without a time zone is in DuckDB's session's if `type_` has one; text with one has its time there if not.
    """
    suffix = "_NS" if type_.endswith("_NS") else ""
    zoned = text_timestamptz(text).replace("TIMESTAMPTZ", f"TIMESTAMPTZ{suffix}")
    if type_.startswith("TIMESTAMPTZ"):
        return zoned
    is_zoned = f"regexp_matches({text}, '{TEXT_TIME_ZONE}')"
    return f"CASE WHEN {is_zoned} THEN CAST({zoned} AS {type_}) ELSE CAST({text} AS {type_}) END"


def _aligned_variant(variant: str, other: str, other_type: str) -> tuple[str, str] | None:
    """Return the VARIANT `variant` and `other` converted to compare equal if they hold the same value."""
    text = f"CAST({variant} AS VARCHAR)"
    if _is_text(other_type):
        return text, f"CAST({other} AS VARCHAR)"
    if (moment_type := _pair_moment_type(other_type)) is not None:
        is_moment = f"regexp_matches(variant_typeof({variant}), '^(DATE|TIMESTAMP)')"
        if not moment_type.endswith("_NS"):
            # Nanoseconds differ from a coarser timestamp
            is_moment += rf" AND NOT regexp_matches({text}, '\.[0-9]{{6}}[0-9]*[1-9]')"
        # NULL of a day beyond a TIMESTAMP_NS, which differs from any
        moment = _as_moment(f"upper({text})", moment_type).replace("CAST(", "TRY_CAST(")
        of_kind = f"CASE WHEN {is_moment} THEN CAST({moment} AS VARCHAR) END"
        return f"COALESCE({of_kind}, '#' || {text})", f"CAST(CAST({other} AS {moment_type}) AS VARCHAR)"

    def tagged(number: str, is_float: str) -> str:
        return f"CAST('#' || {_digits(_plain_number(number, is_float))} AS VARIANT)"

    def by_number(value: str) -> str:
        # Text with another tag, so that '#10' isn't the number 10
        is_text = f"variant_typeof({value}) = 'VARCHAR'"
        tagged_text = f"CAST('=' || CAST({value} AS VARCHAR) AS VARIANT)"
        number = (
            f"WHEN {_is_variant_number(value)} THEN {tagged(value, f"variant_typeof({value}) IN ('DOUBLE', 'FLOAT')")}"
        )
        return f"CASE {number} WHEN {is_text} THEN {tagged_text} ELSE {value} END"

    if other_type in ("JSON", "VARIANT"):
        return by_number(variant), by_number(f"CAST({other} AS VARIANT)" if other_type == "JSON" else other)
    if other_type in ("DOUBLE", "FLOAT") or _pair_number_type(other_type) is not None:
        return by_number(variant), tagged(other, str(other_type in _FLOATS).upper())
    return None
