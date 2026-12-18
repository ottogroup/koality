# Copyright (c) 2026 koality maintainers
"""Module containing data quality check classes."""

import abc
import contextlib
import dataclasses
import datetime as dt
import functools
import hashlib
import math
import re
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from decimal import Decimal
from numbers import Integral, Real
from types import MappingProxyType
from typing import Any, ClassVar, Literal, NamedTuple, TypedDict, Unpack

import duckdb
from pydantic import ValidationError

from koality.comparison import (
    NOT_COMPARABLE,
    Numbers,
    aligned,
    condition,
    converts_first,
    distinct_key,
    double_of,
    extreme,
    is_exact_and_float,
    needs_type,
    numbers_query,
    same_kind_of_number,
    total_of,
    variant_number,
)
from koality.exceptions import CheckError, DatabaseError, KoalityError, detached
from koality.models import (
    CAST_TYPE_PATTERN,
    SCHEMA_CHANGES,
    WINDOW_NEEDS_A_DAY,
    AdaptiveThresholdsConfig,
    DatabaseProvider,
    DiagnosticsConfig,
    FilterConfig,
    _column_key,
    forbidden_columns,
    is_nan_bound,
    merge_table_filters,
)
from koality.utils import (
    DUCKDB_DIALECT,
    TEXT_TIME_ZONE,
    TEXT_TYPE_NAME,
    SqlDialect,
    TypedDialect,
    as_operand,
    bound_type,
    column_name_part,
    date_format_problem,
    day_of,
    day_start,
    escape_control,
    escaped_error,
    execute_query,
    fetch_rows,
    flat_column,
    format_filter_value,
    format_sql,
    identifier_name,
    identifier_selects,
    is_column_path,
    is_text_sql,
    is_zoned_sql,
    parse_date,
    qualify_table_name,
    quote_identifier,
    quote_reserved,
    run_day,
    run_time_zone,
    sorted_values,
    split_table_name,
    sql_literal,
    text_timestamptz,
    to_set,
    today,
)
from koality.variant import KindsOf, by_type, exact_total, parses, reads_numbers

FLOAT_PRECISION = 4
#: How many offending values a failed check's diagnostics list by default
DIAGNOSTICS_SAMPLE_SIZE = DiagnosticsConfig().sample_size
# A longer value is cut in a failure message
_MAX_DIAGNOSTIC_VALUE_LENGTH = 40
MAX_TABLE_NAME_PARTS = 3

# Of a user's SQL, as DuckDB reads it: a column placeholder (code, whatever its name holds), a string (also E'...' with
# backslash escapes, and $tag$...$tag$) or quoted identifier, a line or block comment; each also unterminated, to the
# end. With backslash escapes, as BigQuery reads it: triple-quoted strings, \' in a string, `...`, # comments
_SQL_STRINGS = {
    False: (
        r"(?<![\w$])[eE]'(?:[^'\\]|\\.|'')*'?|(?<![\w$])\$(?P<tag>(?:[A-Za-z_][A-Za-z0-9_]*)?)\$.*?(?:\$(?P=tag)\$|$)"
        r"|'(?:[^']|'')*'?|\"(?:[^\"]|\"\")*\"?"
    ),
    True: r"'''.*?(?:'''|$)|\"\"\".*?(?:\"\"\"|$)|'(?:[^'\\]|\\.)*'?|\"(?:[^\"\\]|\\.)*\"?|`[^`]*`?",
}
_SQL_TOKENS = {
    escapes: re.compile(
        rf"(?P<code>\{{column:[^{{}}]*\}})|(?P<literal>{strings})|(?P<comment>--[^\n]*"
        + (r"|#[^\n]*)" if escapes else ")"),
        re.DOTALL,
    )
    for escapes, strings in _SQL_STRINGS.items()
}
# A string or quoted identifier with its closing quote, as DuckDB and (with backslash escapes) BigQuery read it
_SQL_CLOSED = {
    False: re.compile(
        r"[eE]'(?:[^'\\]|\\.|'')*'|\$(?P<tag>(?:[A-Za-z_][A-Za-z0-9_]*)?)\$.*\$(?P=tag)\$|'(?:[^']|'')*'"
        r"|\"(?:[^\"]|\"\")*\"",
        re.DOTALL,
    ),
    True: re.compile(r"'''.*'''|\"\"\".*\"\"\"|'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"|`[^`]*`", re.DOTALL),
}
# As Snowflake reads it (`SqlDialect.sql_lexer`): \' and '' in a string, $$...$$, "..." without backslash escapes,
# -- and // comments, block comments not nested (https://github.com/ottogroup/koality/issues/932)
_SNOWFLAKE_TOKENS = re.compile(
    r"(?P<code>\{column:[^{}]*\})|(?P<literal>'(?:[^'\\]|\\.|'')*'?|(?<![\w$])\$\$.*?(?:\$\$|$)|\"(?:[^\"]|\"\")*\"?)"
    r"|(?P<comment>--[^\n]*|//[^\n]*)",
    re.DOTALL,
)


def _sql_parts(
    sql: str,
    *,
    backslash_escapes: bool | None = None,
    lexer: str | None = None,
) -> list[tuple[str, str]]:
    """Return `sql` as its parts: ("code", ...), ("literal", ...) (also a quoted identifier) and ("comment", ...).

    Without `backslash_escapes` given (the source's SQL unknown), as DuckDB reads it, or with backslash escapes (e.g.
    BigQuery's) if that reading closes its literals where DuckDB's doesn't, or finds more placeholders. With `lexer`
    (`SqlDialect.sql_lexer`), as that dialect reads it.
    """
    if lexer is not None and lexer != "snowflake":
        backslash_escapes = lexer == "bigquery"
    if lexer is None and backslash_escapes is None:
        # The reading whose literals all close, then whose code has more placeholders (a BigQuery 'it\\'s' may pair
        # under DuckDB's too, hiding one), then DuckDB's
        def score(escapes: bool) -> tuple[bool, int, bool]:  # noqa: FBT001
            parts = _sql_parts(sql, backslash_escapes=escapes)
            last_closed = not parts or parts[-1][0] != "literal" or bool(_SQL_CLOSED[escapes].fullmatch(parts[-1][1]))
            placeholders = sum(text.count("{") for kind, text in parts if kind == "code")
            return last_closed, placeholders, not escapes

        return _sql_parts(sql, backslash_escapes=max((False, True), key=score))
    tokens = _SNOWFLAKE_TOKENS if lexer == "snowflake" else _SQL_TOKENS[bool(backslash_escapes)]
    # DuckDB nests block comments, BigQuery and Snowflake don't
    nested = lexer != "snowflake" and not backslash_escapes
    parts: list[tuple[str, str]] = []
    position = 0
    while position < len(sql):
        match = tokens.search(sql, position)
        block = sql.find("/*", position)
        if block != -1 and (match is None or block < match.start()):
            start, end, kind = block, _block_comment_end(sql, block, nested=nested), "comment"
        elif match is not None:
            start, end = match.span()
            kind = next(kind for kind in ("code", "literal", "comment") if match.group(kind) is not None)
        else:
            break
        if start > position:
            parts.append(("code", sql[position:start]))
        parts.append((kind, sql[start:end]))
        position = end
    if position < len(sql):
        parts.append(("code", sql[position:]))
    return parts


def _block_comment_end(sql: str, start: int, *, nested: bool) -> int:
    """Return where the block comment starting at `start` (its /*) ends, also an unterminated one (the SQL's end)."""
    depth, position = 0, start
    while position < len(sql):
        if sql.startswith("/*", position):
            depth = depth + 1 if nested or depth == 0 else depth
            position += 2
        elif sql.startswith("*/", position):
            depth -= 1
            position += 2
            if depth == 0:
                return position
        else:
            position += 1
    return len(sql)


def strip_trailing_semicolons(sql: str, *, backslash_escapes: bool | None = None, lexer: str | None = None) -> str:
    """Return `sql` without its trailing semicolons (and comments after them), which would end an enclosing query.

    A semicolon in a string literal or a comment isn't one (https://github.com/ottogroup/koality/issues/426).

    Examples:
        >>> strip_trailing_semicolons("SELECT 1; -- done")
        'SELECT 1'
        >>> strip_trailing_semicolons("SELECT 'a; -- b'")
        "SELECT 'a; -- b'"

    """
    sql = sql.strip()
    cut, end = None, len(sql)
    for kind, text in reversed(_sql_parts(sql, backslash_escapes=backslash_escapes, lexer=lexer)):
        start = end - len(text)
        if kind == "literal":
            break
        if kind == "code":
            rest = text.rstrip("; \t\r\n")
            if ";" in text[len(rest) :]:
                cut = start + len(rest) + text[len(rest) :].index(";")
            if rest:
                break
        end = start
    return sql[:cut].rstrip() if cut is not None else sql


def in_sql_code(sql: str, replace: Callable[[str], str], *, backslash_escapes: bool | None = None) -> str:
    """Return `sql` with `replace` applied to its code, not to its string literals, quoted identifiers and comments.

    So a placeholder (e.g. `{table}`) in a literal or a comment stays as it is
    (https://github.com/ottogroup/koality/issues/426). `backslash_escapes`: as the source's SQL reads them (e.g.
    BigQuery's), by default guessed (see `_sql_parts`).
    """
    parts = _sql_parts(sql, backslash_escapes=backslash_escapes)
    return "".join(replace(text) if kind == "code" else text for kind, text in parts)


def sql_code(sql: str, *, backslash_escapes: bool | None = None) -> str:
    """Return the code of `sql`, its literals, quoted identifiers and comments left out."""
    return " ".join(text for kind, text in _sql_parts(sql, backslash_escapes=backslash_escapes) if kind == "code")


def staged_schema(table: str, part: int = 1) -> str:
    """Return the staging catalog's schema `table` is staged in: `main`, or one of its own if it isn't lower-case.

    DuckDB folds names differing only in case (orders, Orders) into one table, so their fetches would replace each
    other (https://github.com/ottogroup/koality/issues/427); in schemas of their own, they keep their names, which the
    user's SQL may qualify columns with (Orders.amount). A later `part` of a fetch in parts has a schema of its own too
    (https://github.com/ottogroup/koality/issues/669).
    """
    schema = "main" if table == table.lower() else f"koality_{hashlib.sha256(table.encode()).hexdigest()[:8]}"
    if part == 1:
        return schema
    return f"koality_part{part}" if schema == "main" else f"{schema}_part{part}"


def staged_table_ref(staging_catalog: str, table: str, part: int = 1) -> str:
    """Return the fully qualified reference of `table` (its `part`) in a staging catalog (in its `staged_schema`)."""
    schema = staged_schema(table, part)
    schema = schema if schema == "main" else quote_identifier(schema)
    return f"{quote_identifier(staging_catalog)}.{schema}.{quote_identifier(table)}"


def fetched_name(column: str, names: Mapping[str, str] | None) -> str:
    """Return the name of `column` in rows the executor fetched, whose struct fields have `names` (`fetched_names`).

    In any spelling of it (e.g. `"a".b` of `a.b`). An expression (e.g. `abs(a.b)`) is computed on its columns, not on
    one that has its field's flattened name (https://github.com/ottogroup/koality/issues/829): read as written, but a
    column whose quoted name has a dot, e.g. `"a.b"`, by its name there. With `names` None (rows the executor didn't
    fetch), its flattened name.

    Examples:
        >>> (
        ...     fetched_name('"a".b', {"a.b": "a_b_1"}),
        ...     fetched_name("abs(a.b)", {"a.b": "a_b_1"}),
        ...     fetched_name("a.b", None),
        ... )
        ('a_b_1', 'abs(a.b)', 'a_b')
        >>> fetched_name('"a.b"::INT', {'"a.b"': '"a_b"'})
        '"a_b"::INT'

    """
    if names is None:
        return flat_column(column)
    if column in names or "." not in column:
        return names.get(column, column)
    for other, name in names.items():
        if _column_key(other) == _column_key(column):
            return name
    for other, name in names.items():
        if other.startswith('"') and "\0" not in _column_key(other):
            # Not a field of another column, e.g. `info."a.b"`
            column = re.sub(rf"(?<!\.){re.escape(other)}", lambda _, name=name: name, column)
    return column


def validate_table_name(name: str, label: str = "table name") -> None:
    """Raise KoalityError if `name` cannot be parsed or has more than catalog.schema.table parts."""
    try:
        parts = split_table_name(name)
    except ValueError as e:
        msg = f"Invalid {label}: {name!r} cannot be parsed"
        raise KoalityError(msg) from e
    if len(parts) > MAX_TABLE_NAME_PARTS:
        msg = f"Invalid {label}: {name!r} has more than {MAX_TABLE_NAME_PARTS} parts (catalog.schema.table)"
        raise KoalityError(msg)


def cast_type_name(type_: str) -> str:
    """Return DuckDB's name of the type `type_` of a `cast`, the same for its aliases (e.g. INTEGER for INT).

    As written if DuckDB doesn't know it (e.g. an extension's type that isn't loaded).
    """
    try:
        return str(duckdb.sqltype(type_))
    except duckdb.Error:
        return type_


def _whole_number(value: object, name: str, minimum: int = 1, maximum: int | None = None) -> int:
    """Return the option `name` as an int, accepting a whole float such as 7.0 as the config does.

    Raises:
        KoalityError: If it isn't a whole number from `minimum` up to `maximum` (if any), or is a bool.

    """
    if isinstance(value, float) and value.is_integer():
        whole = int(value)
    else:
        # Integral, not int: also an int-like such as numpy's int64
        whole = int(value) if isinstance(value, Integral) and not isinstance(value, bool) else None
    if whole is None or whole < minimum or (maximum is not None and whole > maximum):
        bounds = f"of at least {minimum}" if maximum is None else f"from {minimum} to {maximum}"
        msg = f"{name} must be a whole number {bounds}, not {value!r}"
        raise KoalityError(msg)
    return whole


def _quantile(value: float) -> float:
    """Return the option `quantile` as a float, raising a KoalityError unless it's a number from 0 to 1."""
    # A Decimal NaN raises InvalidOperation in a comparison (https://github.com/ottogroup/koality/issues/478)
    if isinstance(value, bool) or not isinstance(value, Real | Decimal) or _is_nan(value) or not 0 <= value <= 1:
        msg = f"quantile must be a number between 0 and 1, not {value!r}"
        raise KoalityError(msg)
    return float(value)


def _quantile_name(quantile: float) -> str:
    """Return `quantile` as a metric name's part, e.g. quantile_0_95.

    Positional, as an exponent (1e-05) isn't valid in the name's identifier.
    """
    return f"quantile_{format(Decimal(repr(quantile)).normalize(), 'f').replace('.', '_')}"


def _epoch_us_utc(column: str, time_zone: str | None = None) -> str:
    """Return the microseconds since 1970 of the timestamp or date `column` (a BIGINT), as DuckDB SQL.

    A TIMESTAMPTZ as the instant it is, a timestamp without a time zone (or a date, from the start of its day) as UTC,
    or in `time_zone` (https://github.com/ottogroup/koality/issues/687), in any session time zone
    (https://github.com/ottogroup/koality/issues/422); text (e.g. from SQLite) as a timestamp without one, or in its
    time zone if it has one, which DuckDB's cast to TIMESTAMP would drop: one it can't read is an error. Each branch
    binds for any of these types.
    """
    text = f"upper(trim(CAST({column} AS VARCHAR)))"
    has_zone = f"{is_text_sql(column)} AND regexp_matches({text}, '{TEXT_TIME_ZONE}')"
    branches = [
        f"WHEN {is_zoned_sql(column)} THEN epoch_us(CAST({column} AS TIMESTAMPTZ))",
        f"WHEN {has_zone} THEN epoch_us({text_timestamptz(text)})",
        f"ELSE {_epoch_us_of_local(column, time_zone)}",
    ]
    return "CASE\n" + "".join(f"    {branch}\n" for branch in branches) + "END"


def _epoch_us_of_local(value: str, time_zone: str | None) -> str:
    """Return the microseconds since 1970 of the timestamp without a time zone (or date) `value`, in `time_zone`/UTC."""
    if time_zone is None:
        return f"epoch_us(CAST({value} AS TIMESTAMP))"
    return f"epoch_us(timezone({sql_literal(time_zone)}, CAST({value} AS TIMESTAMP)))"


def _is_nan(value: object) -> bool:
    """Return whether `value` is a NaN (a float, Decimal or other real one), which fails every comparison."""
    if isinstance(value, Decimal):
        return value.is_nan()
    return isinstance(value, Real) and value != value  # noqa: PLR0124


def _thresholds(lower_threshold: float, upper_threshold: float) -> tuple[float, float]:
    """Return the thresholds, rejecting a boolean, which Python would compare as 1 or 0, NaN and other non-numbers.

    Raises:
        KoalityError: If `lower_threshold` or `upper_threshold` is a bool, NaN or not a number (e.g. None or "5"), or
            `lower_threshold` is above `upper_threshold`, so that the check could never pass, or `lower_threshold` is
            `inf` or `upper_threshold` `-inf`, so that only an infinite value would pass.

    """
    for name, threshold in (("lower_threshold", lower_threshold), ("upper_threshold", upper_threshold)):
        if isinstance(threshold, bool) or not isinstance(threshold, Real | Decimal):
            msg = f"{name} must be a number, not {threshold!r}"
            raise KoalityError(msg)
        # NaN passes no comparison, so the check would fail whatever its value; -inf (lower) or inf (upper) is open
        if _is_nan(threshold):
            msg = f"{name} must be a number or (-)infinity, not NaN"
            raise KoalityError(msg)
    if lower_threshold > upper_threshold:
        msg = (
            f"lower_threshold ({lower_threshold!r}) is above upper_threshold ({upper_threshold!r}), "
            "so the check can never pass"
        )
        raise KoalityError(msg)
    if lower_threshold == math.inf or upper_threshold == -math.inf:
        msg = (
            f"lower_threshold must be below infinity and upper_threshold above -infinity, not {lower_threshold!r} and "
            f"{upper_threshold!r}: only an infinite value would pass"
        )
        raise KoalityError(msg)
    return lower_threshold, upper_threshold


#: A check's query's error: DuckDB's exception, or its text (e.g. from an extension's `_check`), or None
QueryError = duckdb.Error | str | None


# The start of strptime's error for a text that doesn't match a date filter's `format`, a value of the data; DuckDB
# raises other invalid input (e.g. a truncated Parquet file) as the same type
_STRPTIME_ERROR = "Invalid Input Error: Could not parse string "
# And koality's own, of a value of a type that has no order with a bound's or filter's (`koality.comparison`)
_NOT_COMPARABLE = f"Invalid Input Error: {NOT_COMPARABLE}"
# DuckDB's catalog error of a function or type an expression names that doesn't exist
_MISSING_FUNCTION_OR_TYPE = re.compile(
    r"\b(scalar function|aggregate function|type) with name \S+ does not exist",
    re.IGNORECASE,
)


def _is_check_error(error: object, *, sql_errors: bool = True) -> bool:
    """Return whether a DuckDB error of a check's query is the check's own `ERROR`, not one that stops the run.

    The rule for every query that reads or stages a check's data: its data-exists query and, with a
    `database_accessor`, its table's fetch, its source query (e.g. a latest value), a two-table check's side in
    another database and a SchemaCheck's column types (https://github.com/ottogroup/koality/issues/767). An error of
    the data is the check's, a value that can't be cast (DuckDB's `DataError`) or doesn't match a date filter's
    `format` (strptime's); with `sql_errors`, also one of its SQL, a misspelled or invalid filter column (binder,
    parser) or a function or type that doesn't exist; the other checks run. A missing table (`_is_missing_table`), an
    interruption and any other error, e.g. of the connection, the source's files, a table function of an extension
    that isn't loaded or the database itself (IO, HTTP, memory, other invalid input, an extension's plain
    `duckdb.Error`), stop the run (https://github.com/ottogroup/koality/issues/428,
    https://github.com/ottogroup/koality/issues/747, https://github.com/ottogroup/koality/issues/749).

    A table's fetch, which its checks share, asks first without `sql_errors`: its data's error is that of the checks
    whose rows fail with it fetched without the others' (https://github.com/ottogroup/koality/issues/804), or of all
    of them if that can't be told; one of its SQL is then the error of the checks whose own fetch fails with it, bound
    one by one (https://github.com/ottogroup/koality/issues/766). A source in its own SQL (e.g. BigQuery, Snowflake)
    raises its errors as types that don't tell what failed (e.g. a denied permission as a binder error): there, any
    error of a check's own query but a missing table is the check's (`koality.executor._is_checks_own`); a table's fetch
    takes only DuckDB's types of SQL errors for some checks', and the run stops if every check of the table fails.

    Examples:
        >>> _is_check_error(duckdb.ParserException("Parser Error: syntax error at or near ';'"))
        True
        >>> _is_check_error(duckdb.CatalogException("Catalog Error: Scalar Function with name nope does not exist!"))
        True
        >>> _is_check_error(
        ...     duckdb.InvalidInputException('Invalid Input Error: Could not parse string "0" according to')
        ... )
        True
        >>> _is_check_error(
        ...     duckdb.InvalidInputException("Invalid Input Error: File 'x' too small to be a Parquet file")
        ... )
        False
        >>> _is_check_error(duckdb.CatalogException("Catalog Error: Table with name orders does not exist!"))
        False
        >>> _is_check_error(
        ...     duckdb.CatalogException(
        ...         "Catalog Error: Table Function with name delta_scan is not in the "
        ...         "catalog, but it exists in the delta extension."
        ...     )
        ... )
        False
        >>> _is_check_error(duckdb.CatalogException("Catalog Error: Type with name decimla does not exist!"))
        True
        >>> _is_check_error(duckdb.BinderException("Binder Error: Not found: Dataset p:ds"))
        False
        >>> _is_check_error(duckdb.IOException("IO Error: Connection refused"))
        False
        >>> _is_check_error(duckdb.BinderException("Binder Error: Referenced column nope not found"), sql_errors=False)
        False

    """
    if isinstance(error, duckdb.DataError) or (
        isinstance(error, duckdb.InvalidInputException) and str(error).startswith((_STRPTIME_ERROR, _NOT_COMPARABLE))
    ):
        return True
    if not sql_errors:
        return False
    if isinstance(error, duckdb.CatalogException):
        # Of a function or type the SQL names, not of a missing table, or a table function (e.g. of an extension that
        # isn't loaded, whose message names the extension instead)
        return _MISSING_FUNCTION_OR_TYPE.search(str(error)) is not None
    # A source may raise a missing table as a binder error (e.g. BigQuery's "Not found: Dataset")
    return isinstance(error, duckdb.BinderException | duckdb.ParserException | duckdb.SyntaxException) and not (
        _is_missing_table(error)
    )


def _is_missing_table(error: object) -> bool:
    """Return whether a query's error says that its table doesn't exist (a check's `table_exists` failure).

    Judged by the exception's type, not its text alone, which may repeat a value of the data (e.g. a failed cast of
    the text 'not found', https://github.com/ottogroup/koality/issues/226): DuckDB's catalog error for a table or
    view (also of a missing schema or attached database), the bigquery extension's "Not found: Table" or
    "Not found: Dataset" (as `BigQueryBackend` reads it), Snowflake's "Object '...' does not exist or not authorized"
    (also of a table, schema or database), or Redshift's 'relation "..." does not exist' (or a schema's or
    database's). A misspelled column (a binder error) or function isn't.
    """
    lowered = str(error).lower()
    if isinstance(error, duckdb.CatalogException):
        return "table with name" in lowered and "does not exist" in lowered
    # Not of an error that may repeat a value of the data (e.g. a ConversionException); an extension may raise the
    # base class itself
    if isinstance(error, duckdb.BinderException | duckdb.IOException) or type(error) is duckdb.Error:
        return (
            re.search(
                r"not found: (table|dataset)|(object|table|schema|database) '.*?' does not exist or not authorized"
                r'|(?<!of )\b(relation|schema|database) ".*?" does not exist',
                lowered,
            )
            is not None
        )
    return False


def _filter_needs_type(config: Mapping[str, Any]) -> bool:
    """Return whether the filter `config` compares its column by its type (`koality.comparison`)."""
    return config.get("value") is not None and needs_type(str(config.get("operator", "=")), config["value"])


def source_filters(
    filters: dict[str, dict[str, Any]],
    dialect: SqlDialect,
    table: str | None = None,
) -> dict[str, dict[str, Any]]:
    """Return the `filters` (of a check on `table`) a source applies to the rows it sends; DuckDB filters them again.

    Those the source applies to select DuckDB's rows and maybe more (`SqlDialect.filter_at_source`); the others are
    applied in DuckDB only. E.g. at a source comparing text by a collation (`compares_text_exactly`, e.g. SQL Server's,
    case-insensitive and ignoring trailing spaces) a `!=`, `NOT IN`, `NOT LIKE` or range text filter would drop rows
    there that DuckDB keeps, e.g. 'OK' for `!= 'ok'`, also a range with a date as text (e.g. of `parse_as_date`) on a
    text column, e.g. '2024-01-10 ' for `> '2024-01-10'`, as koality doesn't know the column's type
    (https://github.com/ottogroup/koality/issues/526).
    """
    return {name: cfg for name, cfg in filters.items() if dialect.filter_at_source(cfg, table) != "none"}


def _date_format(filter_name: str, filter_type: str, date_format: object) -> str:
    """Return a filter's `format`, how the date filter's column holds its day, which the config model also checks.

    https://github.com/ottogroup/koality/issues/686

    Raises:
        KoalityError: If the filter isn't the date filter, or the format doesn't work (see `date_format_problem`).

    """
    problem = date_format_problem(str(date_format))
    if filter_type != "date" or problem:
        msg = f"The filter '{filter_name}' has the format {date_format!r}, which " + (
            problem or "only the date filter (type: date) takes"
        )
        raise KoalityError(msg)
    return str(date_format)


def _metric_name(metric_name: str | None) -> str | None:
    """Return a check's `metric_name` option, a name of letters, digits and _ (https://github.com/ottogroup/koality/issues/240).

    Raises:
        KoalityError: If it isn't such a name.

    """
    if metric_name is not None and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", metric_name):
        msg = f"metric_name must be a name of letters, digits and _, not {metric_name!r}"
        raise KoalityError(msg)
    if metric_name in ("data_exists", "table_exists"):
        msg = f"metric_name can't be {metric_name!r}, the metric name of missing data"
        raise KoalityError(msg)
    return metric_name


def _diagnostics_config(*, diagnostics: dict[str, Any] | bool | None) -> DiagnosticsConfig | None:
    """Return the diagnostics' settings, or None if they're off (`diagnostics` as in `CheckOptions`)."""
    if diagnostics is None or diagnostics is True:
        return DiagnosticsConfig(sample_size=DIAGNOSTICS_SAMPLE_SIZE)
    if diagnostics is False:
        return None
    try:
        config = DiagnosticsConfig.model_validate(diagnostics)
    except ValidationError as e:
        msg = f"Invalid diagnostics {diagnostics!r}: {e}"
        raise KoalityError(msg) from e
    return config if config.enabled else None


def _format_diagnostic_value(value: object, *, exact: bool = False) -> str:
    """Return `value` as a failure message shows it: NULL, a quoted (and shortened) text, or the value.

    A float with 15 significant digits, or with `exact`, where those aren't the value, its shortest text that is
    (e.g. 0.6000000000000001).

    >>> _format_diagnostic_value(40.0, exact=True), _format_diagnostic_value(0.1 + 0.2, exact=True)
    ('40', '0.30000000000000004')
    >>> _format_diagnostic_value(0.1 + 0.2)
    '0.3'
    """
    if value is None:
        return "NULL"
    if isinstance(value, str):
        if len(value) > _MAX_DIAGNOSTIC_VALUE_LENGTH:
            value = value[: _MAX_DIAGNOSTIC_VALUE_LENGTH - 1] + "…"
        return repr(value)
    if isinstance(value, float):
        text = f"{value:.15g}"
        return repr(value) if exact and float(text) != value else text
    return str(value)


def _diagnostics_names(columns: list[str]) -> list[str]:
    """Return the names of `columns` in diagnostics rows: as configured, `count` (the rows' count) suffixed.

    A configured column `count` would overwrite the count in a row (https://github.com/ottogroup/koality/issues/362),
    so it's `count_1` (or the first suffix no other column has), compared ignoring case as DuckDB does.

    Examples:
        >>> _diagnostics_names(["shop", "count"])
        ['shop', 'count_1']
        >>> _diagnostics_names(["Count", "count_1"])
        ['Count_2', 'count_1']

    """
    taken = {"count"} | {column.lower() for column in columns}
    names = []
    for column in columns:
        name = column
        if column.lower() == "count":
            index = 1
            while f"{column}_{index}".lower() in taken:
                index += 1
            name = f"{column}_{index}"
            taken.add(name.lower())
        names.append(name)
    return names


@dataclasses.dataclass(frozen=True)
class MissingRows:
    """The rows a check's filters don't find (see `DataQualityCheck.find_empty_table` and `missing_data`).

    Attributes:
        table: The table without rows, its `data_exists` result's TABLE (of a two-table check, the left one if both
            are without).
        no_own_rows: Whether the check has no rows of its own: a two-table check's left table has none.
        any_rows: Whether another table of the check has rows: a two-table check's left or right table.

    """

    table: str
    no_own_rows: bool = True
    any_rows: bool = False


class CheckOrigin(NamedTuple):
    """Where a check is in the config: its bundle's name and position in `check_bundles`, and its index in the bundle.

    Several checks share one when an identifier filter's `each` makes one per value
    (https://github.com/ottogroup/koality/issues/538).
    """

    bundle: str
    bundle_position: int
    index: int


class CheckOptions(TypedDict, total=False):
    """Keyword options shared by all checks, passed as `**options`.

    Attributes:
        filters: The check's filters by name, each with `column`, `value` and optionally `operator` and `type`
            (see [`FilterConfig`][koality.models.FilterConfig]).
        identifier_format: How the identifier filter appears in results: "identifier" (`column=value`), "filter_name"
            or "column_name" (see [`identifier_name`][koality.utils.identifier_name]).
        identifier_placeholder: The identifier shown when the identifier filter has no value (default "ALL").
        date_info: Text shown after the date in the failure message.
        extra_info: Text appended to the failure message.
        monitor_only: If True, the result isn't compared to the thresholds, so the check doesn't fail the run
            (missing data and query errors still do).
        severity: "error" (default): crossing the thresholds fails the check (FAIL) and the run; "warning": it's a
            warning (WARN), reported and alerted, which doesn't fail the run (missing data and query errors still
            do, https://github.com/ottogroup/koality/issues/239). A monitor_only check is never compared, so it
            doesn't warn either.
        missing_data: What filters that select no rows give (https://github.com/ottogroup/koality/issues/569):
            "fail" (default): the check fails as `data_exists`; "warn": a `data_exists` warning (WARN), which
            doesn't fail the run; "pass": the check runs, and a check whose value is defined without rows
            (`value_without_rows`, e.g. a CountCheck's 0) compares it with its thresholds, while a NULL value and any
            other check pass (SUCCESS) without a value; a two-table check with rows in one of its tables runs as
            usual, but without the value that isn't defined without rows on the left (see `MissingRows`). A missing
            table still fails (`table_exists`).
        diagnostics: What a failed check reports about its data: `{"enabled": bool, "sample_size": int}` (enabled,
            with 10 values, by default), or False to turn it off. See `DataQualityCheck.diagnose`.
        adaptive_thresholds: Thresholds from the check's history in `result_table`, which `CheckExecutor` sets
            before the check runs (see [`AdaptiveThresholdsConfig`][koality.models.AdaptiveThresholdsConfig] and
            `koality.adaptive`), e.g. `{"method": "iqr", "window_days": 28}`.
        metric_name: The check's metric name instead of the generated one (e.g. `price_range_ratio`), to tell apart
            two checks that would share it (https://github.com/ottogroup/koality/issues/240).
        cast: The types the check reads columns as, `TRY_CAST(column AS type)` (NULL where a value can't be
            converted), e.g. `{"amount": "DECIMAL(18, 2)"}`; a type alone (e.g. `"DATE"`) is that of the checked
            column(s). A column the check doesn't read is ignored, and filters' columns aren't cast. A cast column's
            part of the generated metric name says its type, e.g. `amount_as_decimal_18_2_range_ratio`
            (https://github.com/ottogroup/koality/issues/455).

    """

    filters: dict[str, Any] | None
    identifier_format: str
    identifier_placeholder: str
    date_info: str | None
    extra_info: str | None
    monitor_only: bool
    severity: Literal["error", "warning"]
    missing_data: Literal["fail", "warn", "pass"]
    diagnostics: dict[str, Any] | bool | None
    adaptive_thresholds: dict[str, Any] | AdaptiveThresholdsConfig | None
    metric_name: str | None
    cast: dict[str, str] | str | None


class ColumnCheckOptions(CheckOptions, total=False):
    """The options of [`CheckOptions`][koality.checks.CheckOptions] and a column check's `window_days`.

    Attributes:
        window_days: The days of the window the check reads, the date filter's day included (see
            [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck]).

    """

    window_days: int | None


def _with_columns(
    sql: str,
    name_of: Callable[[str], str],
    *,
    backslash_escapes: bool,
    lexer: str | None = None,
) -> str:
    """Return `sql` with each `{column:...}` of its code (see `in_sql_code`) as `name_of` names its column.

    Without the parentheses of an expression (`as_operand`) after a dot: `x.{column:id::TEXT}` of a table's alias `x`.
    """
    written, code = "", ""
    for kind, text in _sql_parts(sql, backslash_escapes=backslash_escapes, lexer=lexer):
        end = 0
        for match in CustomSqlCheck.COLUMN_PLACEHOLDER.finditer(text) if kind == "code" else ():
            column = match[1].strip()
            name = name_of(column)
            # By the code before it (or a quoted name, `"x".`), not a comment's text (`-- ids.`)
            code += text[end : match.start()]
            after_dot = code.rstrip().endswith(".") and as_operand(column) != column and name.startswith("(")
            written += text[end : match.start()] + (name[1:-1] if after_dot else name)
            code, end = name, match.end()
        written += text[end:]
        code += "" if kind == "comment" else text[end:]
    return written


class DataQualityCheck(abc.ABC):
    """Abstract class for all data quality checks.

    Provides generic methods relevant to all data quality check classes. `koality run` creates the checks from the
    YAML configuration (see [`create_checks`][koality.executor.create_checks]); the checks' examples create one
    directly, for a table in DuckDB itself (an empty `database_accessor`). A check with a `database_accessor` reads the
    data `CheckExecutor` fetches from that database, so it can't run on its own: its `check()` raises a `KoalityError`
    then (https://github.com/ottogroup/koality/issues/689).

    Args:
        database_accessor: The attached database the check reads from (e.g. "bq"); empty for tables in DuckDB itself.
        database_provider: The attached database, which picks the backend (None for DuckDB itself).
        table: The table to check, in the database_accessor's catalog (e.g. "orders"); in BigQuery, as BigQuery names
            it (e.g. "dataset.table").
        check_column: The column to check (e.g. "category").
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this.

    The keyword-only arguments are the options in [`CheckOptions`][koality.checks.CheckOptions].

    """

    #: Whether its query's error for a missing table (see `_is_missing_table`) is reported as `table_exists`; not
    #: for a CustomSqlCheck, whose own SQL names the missing table
    query_error_may_be_missing_table: ClassVar[bool] = True
    #: Whether its value is defined on filters that select no rows (e.g. a count's 0), so that with
    #: `missing_data: pass` it's computed and compared with the thresholds; other checks pass without a value
    value_without_rows: bool = False
    #: Whether a failure message shows its diagnostics' floats exactly, not with 15 significant digits
    exact_diagnostics: ClassVar[bool] = False
    #: Where the check is in the config, set by `create_checks` (None for a check created otherwise)
    origin: CheckOrigin | None = None
    #: With `aggregate_at_source`, its row in `aggregate_table` if that has one per identifier value
    #: (`koality_segment`), staged for checks differing only in that value (https://github.com/ottogroup/koality/issues/538)
    aggregate_segment: int | None = None
    #: Why its table's rows couldn't be fetched, for a value of the data (e.g. a date filter's text that isn't a date),
    #: set by the executor: the check's error, not the run's (https://github.com/ottogroup/koality/issues/683)
    fetch_error: str | None = None
    #: Why its identifier filter's `each` with `value: "*"` gives no check per value (e.g. more than
    #: `max_identifiers` values), or why this value's can't run, set by the executor: the check's error
    #: (https://github.com/ottogroup/koality/issues/538)
    each_error: str | None = None
    #: Without a database_accessor, per table, its rows the executor staged without the filters its source applies
    #: otherwise than DuckDB (see `direct_table_ref`)
    staged_copies: Mapping[str, str] = MappingProxyType({})
    #: Set by the executor: per table, the part of its fetch the check's rows are staged in, where it's fetched in parts
    #: (see `koality.executor.fetch_parts`, https://github.com/ottogroup/koality/issues/669)
    staged_parts: Mapping[str, int] = MappingProxyType({})
    #: Set by the executor: why its rows were fetched without one of its diagnostics' key columns, if they were, which
    #: another column could be read as (https://github.com/ottogroup/koality/issues/829)
    keys_error: str | None = None
    #: Whether its tables' fetches may be split into parts (`fetch_in_parts`, set by `koality.executor.create_checks`)
    fetch_in_parts: bool = True
    #: Of an identifier filter's `each` with `value: "*"`, set by `koality.executor.create_checks`: the filter's
    #: name and the most values it takes (`max_identifiers`). The executor replaces the check with one per distinct
    #: value of its rows once they're staged (https://github.com/ottogroup/koality/issues/538)
    each_distinct: tuple[str, int] | None = None
    #: Set by the executor: whether the source computed its value of numbers, but gives it as text (e.g. BigQuery's
    #: BIGNUMERIC, with the extension's `bq_bignumeric_as_varchar`)
    number_as_text: bool = False
    #: The types of the columns of each table that its queries compare with a value (`read_column_types`)
    _column_types: Mapping[str, Mapping[str, str | None]] = MappingProxyType({})
    #: The last query `_check` ran, and the types of its result's columns by their lower-cased names
    _result_types: tuple[str, Mapping[str, str]] | None = None
    #: The kinds of the values of the VARIANTs that its SQL of the user's reads, per side of a two-table check ("" of
    #: another's table) and the VARIANTs (`comparison.numbers_query`), looked up before its query is assembled
    variant_kinds: Mapping[tuple[str, tuple[str, ...]], tuple[Any, ...]] = MappingProxyType({})
    #: Returns the rows of a query for those kinds, set while they're looked up for a run; None where the check's
    #: queries are only bound or shown, which reads no rows
    read_rows: Callable[[str], Sequence[tuple[Any, ...]]] | None = None
    #: Whether the executor looked for the values of its `each_distinct` (then, found none, or the check's error)
    each_checked: bool = False
    #: Whether it found none: its day has no rows (`find_empty_table`), also where its window has some
    each_empty: bool = False

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str | None = None,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        filters: dict[str, Any] | None = None,
        identifier_format: str = "identifier",
        identifier_placeholder: str = "ALL",
        date_info: str | None = None,
        extra_info: str | None = None,
        monitor_only: bool = False,
        severity: Literal["error", "warning"] = "error",
        missing_data: Literal["fail", "warn", "pass"] = "fail",
        diagnostics: dict[str, Any] | bool | None = None,
        adaptive_thresholds: dict[str, Any] | AdaptiveThresholdsConfig | None = None,
        metric_name: str | None = None,
        cast: dict[str, str] | str | None = None,
    ) -> None:
        """Initialize the data quality check with configuration parameters."""
        if severity not in ("error", "warning"):
            msg = f'severity must be "error" or "warning", not {severity!r}'
            raise KoalityError(msg)
        self.severity = severity
        if missing_data not in ("fail", "warn", "pass"):
            msg = f'missing_data must be "fail", "warn" or "pass", not {missing_data!r}'
            raise KoalityError(msg)
        self.missing_data = missing_data
        #: The rows its filters don't find while it runs anyway (`missing_data: pass`, see `missing_data_result`)
        self.missing_rows: MissingRows | None = None
        self.database_provider = database_provider
        self.database_accessor = database_accessor
        self.table = table
        self._validate_table_names()
        self.lower_threshold, self.upper_threshold = _thresholds(lower_threshold, upper_threshold)
        self.monitor_only = monitor_only
        self.extra_info_string = f" {extra_info}" if extra_info else ""
        self.date_info_string = f" ({date_info})" if date_info else ""

        self.status = "NOT_EXECUTED"
        self.message: str | None = None
        #: The error of the data-exists query's filters or column, which is then the check's error (see `data_check`)
        self.data_check_error: duckdb.Error | None = None
        # How many offending values diagnostics list (None: no diagnostics), and what they found (see `diagnose`)
        diagnostics_config = _diagnostics_config(diagnostics=diagnostics)
        self.diagnostics_sample_size = diagnostics_config.sample_size if diagnostics_config else None
        #: The columns whose values identify a failing row in the diagnostics (`keys`), if configured
        self.diagnostics_key_columns: list[str] = (
            list(diagnostics_config.key_columns or []) if diagnostics_config else []
        )
        self.diagnostics: dict[str, Any] | None = None
        #: How many failing rows' keys a failed check collects for `keys_table` (None: none; set by the executor), and
        #: those it collected (https://github.com/ottogroup/koality/issues/368)
        self.keys_limit: int | None = None
        self.failing_keys: list[dict[str, Any]] = []
        #: With `aggregate_at_source`, set by the executor: the staged table holding the check's value as computed at
        #: the source (`source_aggregate`), and its column there (https://github.com/ottogroup/koality/issues/238)
        self.aggregate_table: str | None = None
        self.aggregate_column = ""
        #: The threshold a failed check's value crossed, so that its diagnostics explain that side (None otherwise)
        self.crossed: Literal["lower", "upper"] | None = None
        # Set into lower_threshold and upper_threshold by the executor (see `koality.adaptive`)
        self.adaptive_thresholds = (
            AdaptiveThresholdsConfig.model_validate(adaptive_thresholds) if adaptive_thresholds is not None else None
        )
        # Set by the executor once the check's data has been staged (see `table_ref`)
        self.staging_catalog: str | None = None
        # Set by the executor too: per table, the name each struct field was fetched under (see `in_memory_name`)
        self.fetched_names: dict[str, dict[str, str]] = {}

        # Identifier format configuration
        self.identifier_format = identifier_format
        self.identifier_placeholder = identifier_placeholder

        #: The day the check runs for (see `run_day`), which relative date filters are of: its result's DATE without a
        #: date filter's value (https://github.com/ottogroup/koality/issues/464); and the time zone of its days (None:
        #: UTC), of the config's `time_zone` (https://github.com/ottogroup/koality/issues/687)
        self.run_day, self.time_zone = run_day(), run_time_zone()
        # for where filter handling
        self.filters = self.get_filters(filters or {})

        self._set_identifier(self.filters)

        # Find date filter by type and store the filter dict
        date_filter_result = self.get_date_filter(self.filters)
        if date_filter_result:
            self.date_filter = date_filter_result[1]
        else:
            self.date_filter = None

        if check_column is None:
            self.check_column = "*"
        else:
            self.check_column = check_column

        #: The type each column the check reads is cast to (see `CheckOptions`), by its name as the check names it
        self.cast = self._read_cast(cast)
        self.name = _metric_name(metric_name) or self.assemble_name()
        self.result: dict[str, Any] | None = None

    def cast_columns(self) -> list[str]:
        """Return the columns the check reads that a `cast` converts: its check_column (none for rows, `*`)."""
        return [] if self.check_column == "*" else [self.check_column]

    def plain_cast_columns(self) -> list[str]:
        """Return the columns a `cast` written as a type alone converts: the checked column(s)."""
        return self.cast_columns()

    def _read_cast(self, cast: dict[str, str] | str | None) -> dict[str, str]:
        """Return `cast` as a type per column the check reads (see `cast_columns`), others left out.

        Raises:
            KoalityError: If a type isn't one (e.g. blank or with a semicolon), or a type alone is given to a check
                without a checked column (e.g. a CustomSqlCheck).

        """
        if not cast:
            return {}
        if isinstance(cast, str):
            if not (columns := self.plain_cast_columns()):
                msg = (
                    f"cast as a type ({cast!r}) is that of the checked column, which a {type(self).__name__} doesn't "
                    "have; map the columns it reads to their types, e.g. {amount: DOUBLE}"
                )
                raise KoalityError(msg)
            cast = dict.fromkeys(columns, cast)
        for column, type_ in cast.items():
            if not str(column).strip() or not isinstance(type_, str) or not CAST_TYPE_PATTERN.fullmatch(type_.strip()):
                msg = f"cast maps a column to a type, e.g. {{amount: DECIMAL(18, 2)}}, not {column!r} to {type_!r}"
                raise KoalityError(msg)
        # Each spelling the check reads a column in (e.g. `{column:Id}` and `{column:id}`), the last type of it winning
        types = {_column_key(column): type_.strip() for column, type_ in cast.items()}
        return {column: types[_column_key(column)] for column in self.cast_columns() if _column_key(column) in types}

    def read_name(self, column: str, table: str | None = None) -> str:
        """Return `column` as the check reads it in memory: its `in_memory_name`, TRY_CAST if `cast` names it."""
        name = self.in_memory_name(column, table)
        # Also in another spelling, e.g. a ConditionCheck's `columns` of a `{column:...}` it casts
        types = {_column_key(cast_column): type_ for cast_column, type_ in self.cast.items()}
        type_ = types.get(_column_key(column))
        return DUCKDB_DIALECT.try_cast(name, type_) if type_ else name

    def source_name(self, column: str, dialect: SqlDialect, *, exact: bool = True) -> str | None:
        """Return `column` as the source reads it in `dialect`'s SQL, cast with its `try_cast` if `cast` names it.

        None for a cast column if `exact` and the dialect doesn't cast as DuckDB does (`casts_like_duckdb`), and for an
        expression its scanned rows may give another value (`SqlDialect.evaluates`) or its SQL computes otherwise (e.g.
        `items[1]`, the second element in BigQuery; `SqlDialect.computes`,
        https://github.com/ottogroup/koality/issues/883): its check is then computed in DuckDB on fetched rows, not at
        the source.
        """
        name = dialect.operand(column)
        if exact and (not dialect.evaluates(name) or not dialect.computes(column, self.table)):
            return None
        if column not in self.cast:
            return name
        return dialect.try_cast(name, self.cast[column]) if dialect.casts_like_duckdb or not exact else None

    def name_part(self, column: str) -> str:
        """Return `column`'s part of a metric name, with its cast type if any (e.g. `amount_as_decimal_18_2`)."""
        part = column_name_part(column)
        if column in self.cast:
            type_ = cast_type_name(self.cast[column])
            part += "_as_" + "_".join(re.findall(r"[a-z0-9]+", type_.lower().replace("[]", " list ")))
        return part

    @property
    def in_memory_column(self) -> str:
        """Return the column name to reference in in-memory queries.

        If a configured column references a nested field (e.g. "value.shopId"):
        - When querying data loaded via database_accessor: uses underscores ("value_shopId")
          because the executor flattens struct columns with underscore aliases
        - When querying existing DuckDB tables (no accessor): keeps dots ("value.shopId")
          to support native DuckDB struct column syntax

        This property provides the appropriate name without modifying the original
        configured `self.check_column` which is still used for result writing. A column with a `cast` is read
        converted (see `read_name`).
        """
        if isinstance(self.check_column, str):
            return self.read_name(self.check_column)
        return self.check_column

    def in_memory_name(self, column: str, table: str | None = None) -> str:
        """Return `column` (of `table`, by default the check's) as in-memory queries name it.

        A struct field (`a.b`) fetched with a database_accessor is read under the name the executor fetched it under
        (`fetched_names`, `a_b` unless another column had it, https://github.com/ottogroup/koality/issues/225,
        see `fetched_name`);
        DuckDB's own tables keep the dotted notation (see `in_memory_column`). An expression with an operator is in
        parentheses (`as_operand`), so that it can be written next to another.
        """
        if not self.database_accessor:
            return DUCKDB_DIALECT.operand(column)
        return DUCKDB_DIALECT.operand(fetched_name(column, self._fetched(table)))

    def _where(self, filters: dict[str, dict[str, Any]], table: str | None = None) -> str:
        """Return the WHERE statement of `filters` on `table` (by default the check's), as named in memory."""
        return self.assemble_where_statement(
            filters,
            database_accessor=self.database_accessor,
            dialect=self.in_memory_dialect(table),
            names=self._fetched(table),
        )

    def _fetched(self, table: str | None = None) -> dict[str, str] | None:
        """Return the names `table`'s (by default the check's) struct fields were fetched under, None if it wasn't."""
        return self.fetched_names.get(table or self.table)

    @property
    def in_memory_date_column(self) -> str:
        """Return the date filter's column as in-memory queries name it (see `in_memory_name`), or "" without one."""
        return self.in_memory_name(str(self.date_filter["column"])) if self.date_filter else ""

    @property
    def date_format(self) -> str | None:
        """Return the date filter's `format`, how its column holds its day (see `SqlDialect.date_column`)."""
        return (self.date_filter or {}).get("format")

    @property
    def in_memory_day(self) -> str:
        """Return the day of the date filter's column in in-memory queries, as a DuckDB date (see `date_column`).

        By its type, as the queries read it (`in_memory_dialect`): a TIMESTAMP_NS's isn't its cast, which DuckDB rounds
        (https://github.com/ottogroup/koality/issues/951).
        """
        return day_of(self.in_memory_dialect(), self.in_memory_date_column, self.date_format)

    def _validate_table_names(self) -> None:
        """Fail at construction on malformed table names instead of when a query is assembled."""
        for name in self.source_tables():
            validate_table_name(name)

    def source_tables(self) -> list[str]:
        """Return the names of the tables this check reads."""
        return [self.table]

    def table_ref(self, table: str) -> str:
        """Return the reference to use for `table` in in-memory queries.

        Data fetched by the executor lives in the staging catalog (see
        `CheckExecutor.fetch_data_into_memory`); otherwise the table is queried as-is.
        """
        if self.staging_catalog:
            return staged_table_ref(self.staging_catalog, table, self.staged_parts.get(table, 1))
        return self.direct_table_ref(table)

    def direct_table_ref(self, table: str) -> str:
        """Return the reference to `table` in a query DuckDB runs on it without a database_accessor.

        The table as it is; or, where its source applies a filter of the check otherwise than DuckDB
        (`SqlDialect.filter_at_source`), into which DuckDB would push it, its rows staged without that filter, which the
        check's queries then apply (`staged_copies`, https://github.com/ottogroup/koality/issues/713).
        """
        return self.staged_copies.get(table) or qualify_table_name("", table)

    def _set_identifier(self, filters: dict[str, Any]) -> None:
        """Set `identifier` and `identifier_column` from the identifier filter of `filters`, formatted as configured."""
        identifier_filter_result = self.get_identifier_filter(filters)
        if identifier_filter_result:
            self.identifier_column, self.identifier = identifier_name(
                *identifier_filter_result,
                self.identifier_format,
                self.identifier_placeholder,
            )
        else:
            self.identifier = "ALL"
            self.identifier_column = "IDENTIFIER"

    @property
    def shown_identifier(self) -> str:
        """Return `identifier` for messages: its control characters escaped (`koality.utils.escape_control`).

        One that an identifier filter's `each` found in the data may have them
        (https://github.com/ottogroup/koality/issues/870).
        """
        return escape_control(str(self.identifier))

    @property
    def query(self) -> str:
        """Return the assembled SQL query for this check."""
        return self.assemble_query()

    @abc.abstractmethod
    def assemble_query(self) -> str:
        """Assemble and return the SQL query for this check."""

    @abc.abstractmethod
    def assemble_data_exists_query(self) -> str:
        """Assemble and return the SQL query to check if data exists."""

    @abc.abstractmethod
    def assemble_name(self) -> str:
        """Assemble and return the name for this check."""

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return a description and the query of what made the check fail, or None if the check type has none.

        The query runs on the check's data (as its own query does) only if the check fails, and returns at most
        `diagnostics_sample_size` rows, e.g. the most frequent values that don't match a pattern, with their counts.
        """
        return None

    def diagnostics_where(self) -> str:
        """Return the WHERE statement selecting the rows the check's value is computed from."""
        return self._where(self.filters)

    def identifier_sides(self) -> list[tuple[str, dict[str, dict[str, Any]]]]:
        """Return the tables whose values an `each` finds, with the filters of their rows on the check's day.

        Also the date filter's day of a check reading a window of days, whose `filters` leave it out.
        """
        filters = self.filters
        if (
            self.date_filter
            and self.date_filter.get("value") is not None
            and not any(spec.get("type") == "date" for spec in filters.values())
        ):
            filters = {**filters, "koality_day": self.date_filter}
        return [(self.table, filters)]

    def identifier_values_query(self, limit: int | None = None) -> str:
        """Return the query of the distinct values of the identifier column of `each_distinct`, NULL last.

        Those of the rows the check's other filters select on its day (a window's last day), at most `limit`, read in
        DuckDB (with a database_accessor, the staged rows), of a two-table check's left table (`identifier_sides`,
        https://github.com/ottogroup/koality/issues/538).
        """
        if self.each_distinct is None:
            msg = 'The check has no identifier filter with each and value: "*"'
            raise KoalityError(msg)
        name = self.each_distinct[0]
        selects = []
        for table, filters in self.identifier_sides():
            column = self.in_memory_name(str(filters[name]["column"]), table)
            others = {other: spec for other, spec in filters.items() if other != name}
            key = self._distinct(column, self.in_memory_dialect(table))
            # One of a VARIANT's equal numbers, whose filter selects them all
            distinct, group_by = (f"DISTINCT {column}", "") if key == column else (f"MIN({column})", f"GROUP BY {key}")
            selects.append(
                f"SELECT {distinct} AS koality_identifier FROM {self.table_ref(table)} "
                f"{self._where(others, table)} {group_by}".rstrip(),
            )
        values = "\nUNION\n".join(selects)
        return f"""
        SELECT koality_identifier
        FROM (
            {values}
        )
        ORDER BY koality_identifier NULLS LAST
        {f"LIMIT {limit}" if limit is not None else ""}
        """

    def source_aggregate(self, dialect: SqlDialect) -> str | None:  # noqa: ARG002
        """Return the check's value as an aggregate of its rows in `dialect`'s SQL, or None if it isn't one.

        With `aggregate_at_source`, the executor computes it at the source, next to the other checks' of the same
        table and filters, instead of fetching their rows (https://github.com/ottogroup/koality/issues/238). Written in
        SQL every source understands, e.g. `CASE` rather than `IF` or `COUNTIF`, which Snowflake lacks, and shares of
        floats (`dialect.float_one`), as Snowflake divides and averages integers to a scale of 6 digits (an average or a
        standard deviation too) (https://github.com/ottogroup/koality/issues/448,
        https://github.com/ottogroup/koality/issues/752); what differs goes through `dialect`.
        """
        return None

    def _aggregated(self) -> str | None:
        """Return the staged relation of the check's aggregate computed at the source, if it was."""
        if self.aggregate_table and self.staging_catalog:
            staged = staged_table_ref(self.staging_catalog, self.aggregate_table)
            if self.aggregate_segment is not None:
                return f"(SELECT * FROM {staged} WHERE koality_segment = {self.aggregate_segment})"
            return staged
        return None

    def failing_row_condition(self) -> str | None:
        """Return the condition of a row that makes the failed check fail, or None if its rows don't fail one by one.

        On the side of the threshold it crossed (`crossed`): e.g. a NULL for a NullRatioCheck above its upper
        threshold, a non-NULL value below its lower one. The diagnostics list such rows' `key_columns` (`keys`).
        """
        return None

    def keys_query(self, limit: int | None = None) -> str | None:
        """Return the query of up to `limit` (by default `diagnostics_sample_size`) failing rows' keys; None without.

        The diagnostics list the first `diagnostics_sample_size`; `keys_table` gets `keys_limit` of them.
        """
        condition = self.failing_row_condition()
        if not self.diagnostics_key_columns or condition is None:
            return None
        keys = [self.in_memory_name(column) for column in self.diagnostics_key_columns]
        # Named as configured; the condition may be a window function (e.g. a DuplicateCheck's), so it's computed on
        # the check's rows before they're filtered by it
        columns = ", ".join(
            f"{key} AS {quote_identifier(column)}"
            for key, column in zip(keys, self.diagnostics_key_columns, strict=True)
        )
        return f"""
        SELECT
            {columns}
        FROM (
            SELECT
                *,
                ({condition}) AS koality_failing_row
            FROM
                {self.table_ref(self.table)}
            {self.diagnostics_where()}
        )
        WHERE
            koality_failing_row
        ORDER BY {", ".join(f"{key} NULLS FIRST" for key in keys)}
        LIMIT {limit or self.diagnostics_sample_size}
        """

    def diagnose(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        error: str | None = None,
        *,
        query_failed: bool = True,
    ) -> dict[str, Any] | None:
        """Return what made the failed (or, with `error`, errored) check fail, as `diagnostics`; None if off or none.

        For a failed check, `{"description": ..., "rows": [...]}`: the rows of `diagnostics_query`. For an errored
        check, `{"description": ..., "query": ..., "error": ...}`: the check's query (none if what it reads couldn't be
        read at its source, `_unread`) and its error, described as the query's failure unless `query_failed` is False
        (the check's own error, e.g. a value that isn't a number). If the diagnostics query itself fails,
        `{"description": ..., "error": ...}`, so a failing diagnostics query never stops a run.
        """
        self._require_staged_data()
        if self.diagnostics_sample_size is None:
            return None
        if error is not None:
            description = "The check's query failed" if query_failed else "The check errored"
            # Of its `each`, not of its query, which didn't run; nor a query that didn't run, which would read the
            # connection's own table in place of the source's (https://github.com/ottogroup/koality/issues/723)
            query = {} if self.each_error is not None or self._unread() else {"query": format_sql(self.query)}
            return {"description": description, **query, "error": error}
        if self._aggregated():
            # Computed at the source: its rows weren't fetched (https://github.com/ottogroup/koality/issues/238)
            return None
        found = self._diagnostics_rows(duckdb_client)
        sample_size = self.diagnostics_sample_size
        keys_query = self.keys_query(max(sample_size, self.keys_limit or 0))
        if keys_query is None:
            return found
        if self.keys_error is not None:
            keys, query_error = [], self.keys_error
        else:
            keys, query_error = DataQualityCheck._check(self, duckdb_client, keys_query)
        found = found or {"description": "Failing rows"}
        if query_error is not None:
            return {**found, "keys_error": escaped_error(query_error)}
        if self.keys_limit:
            self.failing_keys = keys[: self.keys_limit]
        keys = keys[:sample_size]
        return {**found, "keys": keys} if keys else (found if "rows" in found or "error" in found else None)

    def _diagnostics_rows(self, duckdb_client: duckdb.DuckDBPyConnection) -> dict[str, Any] | None:
        """Return the rows of `diagnostics_query` with its description, its error, or None if there are none."""
        diagnostics = self.diagnostics_query()
        if diagnostics is None:
            return None
        description, query = diagnostics
        # The base class's: a subclass's _check may read its own query's result (e.g. IqrOutlierCheck's thresholds)
        rows, query_error = DataQualityCheck._check(self, duckdb_client, query)
        if query_error is not None:
            return {"description": description, "error": escaped_error(query_error)}
        # Nothing found (e.g. a MaxCheck that failed its lower threshold): nothing to report
        return {"description": description, "rows": rows} if rows else None

    def _diagnostics_string(self) -> str:
        """Return the diagnostics' rows for a failure message, e.g. " Values not in the set: 'x' (3), NULL (1)."."""
        if not self.diagnostics or not self.diagnostics.get("rows"):
            return ""
        rows = self.diagnostics["rows"]
        items = []
        for row in rows:
            values = [
                _format_diagnostic_value(value, exact=self.exact_diagnostics)
                for key, value in row.items()
                if key != "count"
            ]
            if "count" in row:
                items.append(f"{', '.join(values)} ({row['count']})")
            else:
                # e.g. a DriftCheck's value (share, reference share), so that the rows stay apart
                items.append(f"{values[0]} ({', '.join(values[1:])})" if len(values) > 1 else values[0])
        return f" {self.diagnostics['description']}: {', '.join(items)}."

    def __repr__(self) -> str:
        """Return string representation combining identifier and check name."""
        if not hasattr(self, "identifier"):
            return self.name

        return f"{self.shown_identifier}_{self.name}"

    def _require_staged_data(self) -> None:
        """Raise a KoalityError if the check reads an attached database whose data `CheckExecutor` didn't fetch.

        Its queries read the executor's staged copy (`staging_catalog`); without it they would read the same-named
        table of the connection's current database instead (https://github.com/ottogroup/koality/issues/689).
        """
        if self.database_accessor and not self.staging_catalog:
            self._refuse_unstaged([self.database_accessor], "an empty database_accessor")
        if self.each_distinct is not None and not self.each_checked:
            # Not one result over every value's rows (https://github.com/ottogroup/koality/issues/538)
            msg = (
                f'The check of {self.table} has an identifier filter with each: true and value: "*", a check per '
                "value of its data, which CheckExecutor makes: run it with CheckExecutor"
            )
            raise KoalityError(msg)

    def _refuse_unstaged(self, accessors: list[str], without: str) -> None:
        """Raise the KoalityError that the check reads `accessors`' data, which only `CheckExecutor` fetches."""
        tables = ", ".join(self.source_tables())
        names = ", ".join(map(repr, dict.fromkeys(accessors)))
        msg = (
            f"The check of {tables} reads the database {names}, whose data CheckExecutor fetches: run it with "
            f"CheckExecutor, or create it with {without} for a table of the connection itself"
        )
        raise KoalityError(msg)

    def data_check(self, duckdb_client: duckdb.DuckDBPyConnection) -> dict:
        """Check if database tables used in the actual check contain data.

        Note: The returned result dict and failure message will be later
        aggregated in order to avoid duplicates in the reported failures.

        Args:
            duckdb_client: DuckDB client for interacting with DuckDB

        Returns:
            If there is a table without data, a dict containing information about
            missing data will be returned (see `missing_data_result`), otherwise an
            empty dict indicating that data exists or that the check runs anyway.

        """
        return self.missing_data_result(self.find_empty_table(duckdb_client))

    def find_empty_table(self, duckdb_client: duckdb.DuckDBPyConnection) -> MissingRows | None:
        """Return the rows its filters don't find (with `assemble_data_exists_query`), or None if they find some.

        An error of its filters or column is kept as `data_check_error` (then None), the check's error.
        """
        self._require_staged_data()
        # Nothing of an earlier call's
        self.data_check_error = None
        if self.fetch_error is not None or self.each_error is not None:
            # Its rows weren't fetched, or its values can't each give a result, which is its error (`_query_result`)
            return None
        try:
            self.read_column_types(duckdb_client)
            rows = execute_query(
                self.assemble_data_exists_query(),
                duckdb_client,
                None,
                None,
            ).fetchall()
        except duckdb.InterruptException:
            # Not the check's error: the run stops (https://github.com/ottogroup/koality/issues/395)
            raise
        except duckdb.Error as e:
            if _is_check_error(e):
                # Of the check's filters or column (e.g. one misspelled, or a value that can't be cast): the check's
                # error, not the run's; kept, as its own query may not read them (e.g. a CustomSqlCheck without
                # {where}); without its traceback, which would keep the executor alive (`detached`)
                self.data_check_error = detached(e)
                return None
            msg = f"Error while executing data check query on {self.table}"
            raise DatabaseError(msg) from e
        missing = self._missing_rows(rows)
        if missing is None and self.each_empty:
            # Its `each` found no values on its day, whose rows are missing, though its window has some
            return MissingRows(self.table)
        return missing

    def _missing_rows(self, rows: list[tuple]) -> MissingRows | None:
        """Return the rows the data-exists query's result `rows` says are missing (its first column's table)."""
        empty_table = rows[0][0] if rows else self.table
        return MissingRows(empty_table) if empty_table else None

    def missing_data_result(self, missing: MissingRows | None) -> dict:
        """Return the `data_exists` result of its filters not finding the rows `missing`, by `missing_data`.

        An empty dict if `missing` is None, or with `missing_data: pass`, where the check runs anyway
        (`missing_rows`). A warning's result is a `WARN` (its RESULT); a failure's has no RESULT, as it always had.
        """
        self.missing_rows = None
        if missing is None:
            return {}
        if self.missing_data == "pass":
            self.missing_rows = missing
            return {}
        self.message = self.missing_data_message(missing.table)
        self.status = "WARN" if self.missing_data == "warn" else "FAIL"
        result = {
            "DATE": self.result_date,
            "METRIC_NAME": "data_exists",
            self.identifier_column: self.identifier,
            "TABLE": missing.table,
        }
        if self.status == "WARN":
            result["RESULT"] = "WARN"
        return result

    def _query_result(self, duckdb_client: duckdb.DuckDBPyConnection) -> tuple[list[dict], QueryError]:
        """Return the check query's rows and error; the data-exists query's error, if it couldn't read the filters."""
        if self.fetch_error is not None:
            # As its filters' error would be without a database_accessor
            raise CheckError(self.fetch_error)
        if self.each_error is not None:
            raise CheckError(self.each_error)
        if self.data_check_error is not None:
            # The same filters' or column's error, which the check's own query may not read (e.g. a CustomSqlCheck
            # without {where})
            return [], self.data_check_error
        self.variant_kinds = {}
        self.read_rows = lambda query: execute_query(query, duckdb_client, None, None).fetchall()
        try:
            self.read_column_types(duckdb_client)
        except duckdb.InterruptException:
            raise
        except duckdb.Error as e:
            return [], detached(e)
        finally:
            self.read_rows = None
        return self._check(duckdb_client, self.query)

    def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], QueryError]:
        """Run `query`, returning its rows and its error (None if it ran), e.g. a `duckdb.Error`.

        A subclass (e.g. of an extension) may return the error as text; only a `duckdb.Error` can be a missing table.
        """
        data = []
        error: QueryError = None
        try:
            result = execute_query(
                query,
                duckdb_client,
                None,
                None,
            )
            types = zip(result.columns, result.types, strict=True)
            self._result_types = (query, {name.lower(): str(type_) for name, type_ in types})
            # Some errors (e.g. a failed cast) are raised only while the rows are fetched
            data = [dict(zip(result.columns, row, strict=False)) for row in fetch_rows(result)]
        except duckdb.InterruptException:
            # Not the check's error: the run stops (https://github.com/ottogroup/koality/issues/395)
            raise
        except duckdb.Error as e:
            # The exception, not its text: its type tells a missing table (see `_is_missing_table`)
            error = detached(e)
        return data, error

    def column_type(self, duckdb_client: duckdb.DuckDBPyConnection, column: str, table_ref: str) -> str | None:
        """Return the type of `column` (SQL) of `table_ref`, bound without reading rows; None if it doesn't bind.

        Then (e.g. a misspelled column, a missing table) the check's query reports it.
        """
        try:
            return bound_type(duckdb_client, column, table_ref)
        except duckdb.InterruptException:
            raise
        except duckdb.Error:
            return None

    def typed_columns(self) -> list[str]:
        """Return the columns of the check's table, but its filters', whose types its queries depend on."""
        return []

    def _own_column(self) -> list[str]:
        """Return the check column, if it's a column (not `*`)."""
        return [self.check_column] if isinstance(self.check_column, str) and self.check_column != "*" else []

    @property
    def _is_variant(self) -> bool:
        """Return whether the check reads a VARIANT column, whose values DuckDB tells apart by their types."""
        return self.in_memory_dialect().type_of(self.in_memory_column) == "VARIANT"

    def _distinct(self, column: str, dialect: SqlDialect | None = None) -> str:
        """Return `column` (SQL), by default in memory, to tell its distinct values: a VARIANT's numbers by value."""
        return distinct_key(column) if (dialect or self.in_memory_dialect()).type_of(column) == "VARIANT" else column

    def _combinations(self, columns: list[str], names: list[str]) -> tuple[str, str, str]:
        """Return what to select, group and order by for the combinations of `columns` (SQL), as `names`.

        A VARIANT's numbers that are equal are one value, shown as one of them (see `_distinct`).
        """
        keys = [self._distinct(column) for column in columns]
        variants = [key != column for key, column in zip(keys, columns, strict=True)]
        shown = [f"MIN({column})" if variant else column for column, variant in zip(columns, variants, strict=True)]
        ordered = [key if variant else name for key, name, variant in zip(keys, names, variants, strict=True)]
        return (
            ", ".join(f"{column} AS {name}" for column, name in zip(shown, names, strict=True)),
            ", ".join(keys) if any(variants) else "ALL",
            ", ".join(f"{value} NULLS FIRST" for value in ordered),
        )

    @staticmethod
    def _total(function: Literal["SUM", "AVG"], column: str, dialect: SqlDialect) -> str:
        """Return the sum or average of `column` in `dialect`'s SQL: a VARIANT's of its numbers, not rounded."""
        variant = dialect.type_of(column) == "VARIANT"
        return total_of(function, column, "set `cast: DOUBLE` on the check") if variant else f"{function}({column})"

    @staticmethod
    def _number(column: str, dialect: SqlDialect) -> str:
        """Return `column` in `dialect`'s SQL to calculate with: a VARIANT's numbers, which DuckDB would round."""
        variant = dialect.type_of(column) == "VARIANT"
        return double_of(column, "set `cast: DOUBLE` on the check") if variant else column

    def read_column_types(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        type_of: Callable[[str, str], str | None] | None = None,
    ) -> None:
        """Look up the types of the columns that filters compare with a value, and of the check's (`typed_columns`).

        Of the tables as its queries read them, before they're assembled, as they compare them by their types
        (`koality.comparison`). Or with `type_of`, the types it
        returns of a table's column as configured: `koality explain` stages no rows.

        Raises:
            duckdb.Error: If a table can't be read for another reason than a query's SQL (`bound_type`).

        """
        column_types: dict[str, dict[str, str | None]] = {}
        sides = [(self.table, self.filters)]
        # Its value computed at the source: its queries read its staged aggregate, not its table's rows, which may not
        # be staged (https://github.com/ottogroup/koality/issues/892)
        aggregated = type_of is None and self._aggregated() is not None
        if isinstance(self, TwoTableCheck):
            # Not one in another database, filtered there: a table of its name here isn't what the check reads
            left, right = (self.left_table, self.filters_left), (self.right_table, self.filters_right)
            sides = [side for name, side in (("left", left), ("right", right)) if name not in self.remote_sides]
        for table, filters in sides:
            # As configured, by their names in the queries; a date filter's, compared as it is if a DATE
            # (`SqlDialect.date_column`)
            columns = {
                self.in_memory_name(str(config["column"]), table): str(config["column"])
                for config in filters.values()
                if config.get("column") is not None
                and (
                    _filter_needs_type(config)
                    if config.get("type") != "date"
                    else config.get("format") is None and config.get("value") is not None
                )
            }
            if table == self.table:
                columns |= {self.read_name(column): column for column in self.typed_columns()}
                # Also of a check that applies its date filter itself, by its day (`in_memory_day`), e.g. a window's
                if self.date_filter and self.date_filter.get("column") is not None and self.date_format is None:
                    columns[self.in_memory_date_column] = str(self.date_filter["column"])
            if self.each_distinct is not None and self.each_distinct[0] in filters:
                identifier = str(filters[self.each_distinct[0]]["column"])
                columns[self.in_memory_name(identifier, table)] = identifier
            types = column_types.setdefault(table, {})
            for read, column in sorted(columns.items()):
                if aggregated and table == self.table:
                    types[read] = None
                elif type_of is None:
                    types[read] = bound_type(duckdb_client, read, self.table_ref(table))
                elif read == self.in_memory_name(column, table):
                    # Not with a `cast`
                    types[read] = type_of(table, column)
        self._column_types = column_types

    @contextlib.contextmanager
    def _types_of_sql(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        table: str,
        configured: str,
        type_of: Callable[[str, str], str | None] | None,
    ) -> Generator[Callable[[str], str | None]]:
        """Give a function that returns the type of SQL on `table`, in memory, and keep what it found.

        Of SQL of `configured`, the user's. With `type_of`, as it finds it for the SQL with the columns as configured.
        """
        types = dict(self._column_types.get(table, {}))
        placeholders = CustomSqlCheck.COLUMN_PLACEHOLDER.findall(sql_code(configured, backslash_escapes=False))
        names = {self.in_memory_name(name.strip(), table): name.strip() for name in placeholders}

        def read(sql: str) -> str | None:
            if sql not in types:
                if type_of is None:
                    types[sql] = bound_type(duckdb_client, sql, self.table_ref(table))
                else:
                    types[sql] = type_of(table, functools.reduce(lambda text, n: text.replace(*n), names.items(), sql))
            return types[sql]

        yield read
        self._column_types = {**self._column_types, table: types}

    def _kinds_of(
        self,
        side: str,
        source: str | None = None,
    ) -> KindsOf:
        """Return the function that returns the kinds of the VARIANTs of a `side`'s SQL, None of rows not read.

        As looked up before; with `source`, its table with the WHERE clause of its filters, in it if `read_rows` is set.
        """

        def looked_up(columns: tuple[str, ...]) -> tuple[Any, ...] | None:
            if source is None or self.read_rows is None:
                return None
            try:
                (found,) = self.read_rows(numbers_query(columns, source))
            except duckdb.Error as e:
                # E.g. of a filter's value, which the check's query reports; not of a lost connection
                if not _is_check_error(e):
                    raise
                return None
            return found

        def read(columns: tuple[str, ...]) -> tuple[Any, ...] | None:
            if source is not None and self.read_rows is not None and (side, columns) not in self.variant_kinds:
                found = looked_up(columns)
                if found is None:
                    # Each on its own, e.g. next to one that is volatile
                    found = tuple(
                        value for column in columns for value in looked_up((column,)) or [None] * len(Numbers._fields)
                    )
                self.variant_kinds = {**self.variant_kinds, (side, columns): found}
            return self.variant_kinds.get((side, columns))

        return read

    def in_memory_dialect(self, table: str | None = None) -> SqlDialect:
        """Return DuckDB's SQL on `table` (by default the check's) as its queries read it (`read_column_types`)."""
        types = self._column_types.get(table or self.table)
        return TypedDialect(types.get) if types else DUCKDB_DIALECT

    def _order_error(self, type_: str | None) -> CheckError | None:
        """Return the error of comparing the check column's values as numbers, if those of its `type_` order otherwise.

        Text's, and a UNION's or BIT's (https://github.com/ottogroup/koality/issues/864).
        """
        if type_ is None or _is_text_type(type_):
            return None if type_ is None else self._text_order_error(type_)
        if (why := _misorder(type_)) is None:
            return None
        if member := re.match(r'UNION\(("(?:[^"]|"")+"|\w+)', type_):
            fix = f"check a member, e.g. {self.check_column}.{member[1]}"
        else:
            fix = "set `cast: HUGEINT` on the check"
        return CheckError(f"{self.check_column} is {type_}, {why}: {fix}, to compare its values as numbers")

    def _text_order_error(self, type_: str) -> CheckError:
        """Return the error of comparing the check column's values, text by its `type_`, as numbers.

        Not cast implicitly: a text that isn't a number would be left out silently
        (https://github.com/ottogroup/koality/issues/837).
        """
        # A `cast` the check has is the type it reads
        read_as = "cast to" if self.check_column in self.cast else "is"
        return CheckError(
            f"{self.check_column} {read_as} {type_}, {_TEXT_ORDER}: set `cast: DOUBLE` on the check to compare its "
            "values as numbers",
        )

    def _unread(self) -> bool:
        """Return whether what the check reads couldn't be read at its source: a side or a source query's result."""
        return (isinstance(self, TwoTableCheck) and self.remote_error is not None) or (
            isinstance(self, SourceQueryCheck) and self.source_error is not None
        )

    def read_types(self, duckdb_client: duckdb.DuckDBPyConnection) -> None:  # noqa: B027 - a hook
        """Set what the check's query depends on of its data's types, bound without reading rows; before `query` runs.

        Nothing, but for a check whose SQL depends on them (a FreshnessCheck's latest value read as text).
        """

    def query_error(self, duckdb_client: duckdb.DuckDBPyConnection) -> QueryError | CheckError:
        """Return the error a run of the check would get from its queries, None if they bind; no rows are read.

        For `koality validate --connect` (https://github.com/ottogroup/koality/issues/650): its data-exists query, then
        its own, each run as a `LIMIT 0` of it, which DuckDB plans as an empty result, and its error as the run's check
        reports it, e.g. a CheckError naming `cast: VARCHAR` for a RegexMatchCheck of a number, or a side that couldn't
        be read at its source. Refused, as a run is, for a check whose data the executor didn't stage
        (https://github.com/ottogroup/koality/issues/689).
        """
        # Before reading the connection's same-named table
        self._require_staged_data()
        try:
            # The queries of columns of other types differ, so may their errors
            self.read_column_types(duckdb_client)
        except duckdb.InterruptException:
            raise
        except duckdb.Error as e:
            return detached(e)
        self.read_types(duckdb_client)
        try:
            # The data-exists query as a run sends it (`find_empty_table`), its own through the check's `_check`; not
            # the former if a side or source query couldn't be read, which a run reports as the check's error
            queries = [] if self._unread() else [(self.assemble_data_exists_query(), DataQualityCheck._check)]
            for query, check in [*queries, (self.query, None)]:
                bound = f"SELECT * FROM ({query}\n) LIMIT 0"
                _, error = check(self, duckdb_client, bound) if check else self._check(duckdb_client, bound)
                if error is not None:
                    return error
        except (CheckError, KoalityError) as e:
            return detached(e) if isinstance(e, CheckError) else CheckError(str(e))
        return None

    def check(self, duckdb_client: duckdb.DuckDBPyConnection) -> dict:
        """Perform the data quality check and return results.

        If the check is set to `monitor_only`, the results of the
        check will be documented without comparison to the lower and
        upper thresholds.

        Args:
            duckdb_client: DuckDB client for interacting with DuckDB

        Returns:
            A dict containing all information and the result of the check

        """
        self._require_staged_data()
        self.diagnostics = None
        self.failing_keys = []
        self.crossed = None
        # Set below only for a failure, warning or error (https://github.com/ottogroup/koality/issues/602)
        self.message = None
        # With missing_data: pass, a check without rows of its own whose value isn't defined then passes without one
        missing = self.missing_rows
        skipped = missing is not None and missing.no_own_rows and not self.value_without_rows
        try:
            result, error = ([], None) if skipped else self._query_result(duckdb_client)
        except CheckError as e:
            result, error = [], detached(e)

        check_value = result[0][self.name] if result else None
        try:
            check_value = float(check_value) if check_value is not None else None
        except (TypeError, ValueError):
            # e.g. the maximum of a date column: an errored check, not a failed run
            error = CheckError(f"the value {check_value!r} is not a number")
            check_value = None
        # The check's own error (a CheckError), or its query's (DuckDB's exception, or a subclass's text)
        query_failed = not isinstance(error, CheckError)

        date = self.result_date

        if error:
            if query_failed and self.query_error_may_be_missing_table and _is_missing_table(error):
                self.status = "FAIL"
                # Logged and written to log_path with the other failures, grouped by table like missing data's
                self.message = f"Table {self.table} not found for: {self.shown_identifier}"
                result_dict = {
                    "DATE": date,
                    "METRIC_NAME": "table_exists",
                    self.identifier_column: self.identifier,
                    "TABLE": self.table,
                    "COLUMN": None,
                    "VALUE": None,
                    "LOWER_THRESHOLD": None,
                    "UPPER_THRESHOLD": None,
                    "RESULT": "FAIL",
                }
                self.result = result_dict
                return result_dict
            result = "ERROR"
            how = "query errored with" if query_failed else "errored:"
            # The error may quote the data, also its control characters
            error_text = escaped_error(error)
            self.message = f"{self.shown_identifier}: Metric {self.name} {how} {error_text}"
            self.diagnostics = self.diagnose(duckdb_client, error_text, query_failed=query_failed)
        elif self.monitor_only:
            result = "MONITOR_ONLY"
        else:
            # With missing_data: pass, no value passes if it isn't defined without rows, or no table has rows
            # (https://github.com/ottogroup/koality/issues/569)
            success = (check_value is None and missing is not None and (skipped or not missing.any_rows)) or (
                check_value is not None and self.lower_threshold <= check_value <= self.upper_threshold
            )
            result = "SUCCESS" if success else "WARN" if self.severity == "warning" else "FAIL"

        result_dict = {
            "DATE": date,
            "METRIC_NAME": self.name,
            self.identifier_column: self.identifier,
            "TABLE": self.table,
            "COLUMN": self.check_column,
            "VALUE": check_value,
            "LOWER_THRESHOLD": self.lower_threshold,
            "UPPER_THRESHOLD": self.upper_threshold,
            "RESULT": result,
        }

        if result_dict["RESULT"] in ("FAIL", "WARN"):
            # None for a NULL or NaN value, which crosses neither threshold
            if check_value is not None and check_value < self.lower_threshold:
                self.crossed = "lower"
            elif check_value is not None and check_value > self.upper_threshold:
                self.crossed = "upper"
            self.diagnostics = self.diagnose(duckdb_client)
            value_string = (
                _value_text(result_dict["VALUE"], self.lower_threshold, self.upper_threshold)
                if result_dict["VALUE"] is not None
                else "NULL"
            )
            self.message = (
                f"{self.shown_identifier}: Metric {self.name} {'failed' if result == 'FAIL' else 'warned'} on "
                f"{date}{self.date_info_string} "
                f"for {self.table}. Value {value_string} is not between {self.lower_threshold} and "
                f"{self.upper_threshold}.{self._diagnostics_string()}{self.extra_info_string}"
            )
        if self.diagnostics is not None:
            result_dict["DIAGNOSTICS"] = self.diagnostics
        self.status = result_dict["RESULT"]
        self.result = result_dict

        return result_dict

    def __call__(self, duckdb_client: duckdb.DuckDBPyConnection) -> dict:
        """Execute the data quality check and return results."""
        # Nothing of an earlier run's, also when the data is missing and the check doesn't run
        self.diagnostics, self.crossed, self.failing_keys = None, None, []
        self.data_check_error, self.message = None, None
        self.missing_rows = None
        data_check_result = self.data_check(duckdb_client)
        if data_check_result:
            return data_check_result

        return self.check(duckdb_client)

    @staticmethod
    def get_filters(filters_config: dict[str, Any]) -> dict[str, dict[str, Any]]:  # noqa: C901, PLR0912
        """Generate a filter dict from filter configurations.

        Args:
            filters_config: Dictionary containing filter configurations.

        Example:
            ```yaml
            filters:
              partition_date:
                column: BQ_PARTITIONTIME
                value: yesterday-2  # 2 days before yesterday
                type: date  # auto-parses value as date
              shop_id:
                column: shopId
                value: EC0601
                type: identifier
              revenue:
                column: total_revenue
                value: 1000
                operator: ">="
              category:
                column: category
                value: ["toys", "electronics"]
                operator: "IN"
            ```

        Returns:
            A dict of the format
                `{"partition_date": {"column": "DATE", "value": "2020-01-01", "operator": "=", "type": "date"}, ...}`

        """
        filters: dict[str, dict[str, Any]] = {}

        for filter_name, config in filters_config.items():
            if isinstance(config, FilterConfig):
                config_dict = config.model_dump()
            elif isinstance(config, dict):
                config_dict = config
            else:
                config_dict = {"value": config}

            column = config_dict.get("column")

            value = config_dict.get("value")
            filter_type = config_dict.get("type", "other")

            # Auto-parse date values when type is "date" or parse_as_date is True
            should_parse = filter_type == "date" or config_dict.get("parse_as_date", False)
            if isinstance(value, tuple | set | frozenset) and (
                filter_type == "date" or config_dict.get("operator") in ("IN", "NOT IN")
            ):
                # As format_filter_value takes them, e.g. from Python
                value = sorted_values(value) if isinstance(value, set | frozenset) else list(value)
            if filter_type == "date" and isinstance(value, list):
                # Its value is the results' DATE, which the config model also checks
                # (https://github.com/ottogroup/koality/issues/424)
                msg = (
                    f"The date filter '{filter_name}' takes one date, not a list: use parse_as_date for a list "
                    "(which, unlike the date filter, doesn't cast the column to DATE)"
                )
                raise KoalityError(msg)
            if filter_type == "date" and str(config_dict.get("operator")).upper() in ("LIKE", "NOT LIKE"):
                # A DATE can't be matched with LIKE, which the config model also checks
                # (https://github.com/ottogroup/koality/issues/547)
                msg = (
                    f"The date filter '{filter_name}' compares its column cast to DATE and can't take the operator "
                    f"{config_dict['operator']}: use =, != or a range"
                )
                raise KoalityError(msg)
            if should_parse and isinstance(value, list):
                # Each of an IN list's dates (https://github.com/ottogroup/koality/issues/424)
                value = [parse_date(str(item)) for item in value]
            elif should_parse and value is not None:
                value = parse_date(str(value))

            operator = config_dict.get("operator", "=")

            # If no column is provided, only allow identifier-type filters (used for naming);
            # otherwise skip the filter entirely.
            if column is None and filter_type != "identifier":
                continue

            # Build filter entry; omit 'column' key if column is not provided so
            # downstream code can distinguish filters intended only for naming.
            entry: dict[str, Any] = {
                "value": value,
                "operator": operator,
                "type": filter_type,
            }
            if column is not None:
                entry["column"] = column
            if config_dict.get("format") is not None:
                entry["format"] = _date_format(filter_name, filter_type, config_dict["format"])
            if filter_type == "identifier" and config_dict.get("is_null"):
                # The NULL value of an `each` with `value: "*"`: IS NULL, named `=NULL` (see `identifier_name`)
                entry["is_null"] = True

            filters[filter_name] = entry

        return filters

    @staticmethod
    def get_date_filter(filters: dict[str, dict[str, Any]]) -> tuple[str, dict[str, Any]] | None:
        """Find the date filter (type='date') from the filters dict.

        Args:
            filters: The filters dict from get_filters().

        Returns:
            A tuple of (filter_name, filter_config) if found, None otherwise.

        """
        for name, config in filters.items():
            if config.get("type") == "date":
                return name, config
        return None

    def missing_data_message(self, table: str, date: str | None = None) -> str:
        """Return the message that `table` has no data on `date` (the result's DATE, by default `result_date`).

        A date filter without a value (e.g. `operator: "!="`) read any date, though its result's DATE is its `run_day`.
        `_MISSING_DATA_MESSAGE` groups the messages by "on ...".
        """
        if self.date_filter and self.date_filter.get("value") is None:
            date = "any date"
        # Grouped apart from those that fail (see `CheckExecutor._aggregate_checks_msgs`)
        warning = " (warning)" if self.missing_data == "warn" else ""
        return f"No data in {table} on {date or self.result_date}{warning} for: {self.shown_identifier}"

    @property
    def result_date(self) -> str:
        """Return the date of the check's result: its date filter's value, or its `run_day`, as `check_date` does.

        Also its `run_day` for a date filter without a value, e.g. `operator: "!="`
        (https://github.com/ottogroup/koality/issues/429).
        """
        if self.date_filter and self.date_filter.get("value") is not None:
            return self.date_filter["value"]
        return self.run_day.isoformat()

    def _require_date_filter(self, check_name: str) -> None:
        """Raise unless the date filter selects one day, with a column and a value (rolling-window checks need it).

        Its window ends on that day: another operator (e.g. `>=`) would be replaced by the window silently
        (https://github.com/ottogroup/koality/issues/520).
        """
        if not self.date_filter or not self.date_filter.get("column") or self.date_filter.get("value") is None:
            msg = f"{check_name} requires a filter with type='date'"
            raise KoalityError(msg)
        if (operator := self.date_filter.get("operator", "=")) != "=":
            msg = (
                f"{check_name} requires a filter with type='date' of one day (operator '='), not {operator!r}: its "
                "window ends on that day"
            )
            raise KoalityError(msg)

    @staticmethod
    def get_identifier_filter(filters: dict[str, dict[str, Any]]) -> tuple[str, dict[str, Any]] | None:
        """Find the identifier filter (type='identifier') from the filters dict.

        Args:
            filters: The filters dict from get_filters().

        Returns:
            A tuple of (filter_name, filter_config) if found, None otherwise.

        """
        for name, config in filters.items():
            if config.get("type") == "identifier":
                return (name, config)
        return None

    @staticmethod
    def assemble_where_statement(  # noqa: C901
        filters: dict[str, dict[str, Any]],
        *,
        strip_dotted_columns: bool = True,
        database_accessor: str | None = None,
        dialect: SqlDialect = DUCKDB_DIALECT,
        names: dict[str, str] | None = None,
    ) -> str:
        """Generate the where statement for the check query using the specified filters.

        Args:
            filters: A dict containing filter specifications (see the example below).
            strip_dotted_columns: When True (default), dotted column names (e.g. "a.b") are
                transformed based on the data source:

                - With database_accessor: converted to underscores ("a_b") for flattened data
                - Without database_accessor: kept as dots ("a.b") for native DuckDB structs

                If False, the full dotted expression is preserved regardless (used when
                querying source databases that expect the original dotted column syntax).
            database_accessor: Optional database accessor string. When provided and non-empty,
                indicates data was loaded from external source and dotted columns should be
                converted to underscores.
            dialect: How values, date columns and date literals are written (DuckDB by default; the fetch
                query uses the source's backend, e.g. BigQuery literals).
            names: The names the executor fetched struct fields under (a check's `fetched_names` of its table),
                read instead of their flattened names (see `fetched_name`).

        Example:
            ```python
            from koality.checks import DataQualityCheck

            filters = {
                "identifier": {"column": "shop_code", "value": "SHOP01", "operator": "=", "type": "identifier"},
                "date": {"column": "date", "value": "2023-01-01", "operator": "=", "type": "date"},
                "revenue": {"column": "total_revenue", "value": 1000, "operator": ">="},
                "category": {"column": "category", "value": ["toys", "electronics"], "operator": "IN"},
            }
            DataQualityCheck.assemble_where_statement(filters)
            ```

        Returns:
            A WHERE statement to restrict the data being used for the check, e.g. for the example
                `WHERE shop_code = 'SHOP01' AND CAST(date AS DATE) = DATE '2023-01-01' AND total_revenue >= 1000
                AND category IN ('toys', 'electronics')`

        """
        if len(filters) == 0:
            return ""

        filters_statements = []
        for filter_dict in filters.values():
            column = filter_dict.get("column")
            value = filter_dict.get("value")
            # Skip identifier filters that do not specify a concrete value (used only for naming); one of value None
            # and "!=" selects IS NOT NULL (https://github.com/ottogroup/koality/issues/551). The rule names results
            # too (https://github.com/ottogroup/koality/issues/610)
            if filter_dict.get("type") == "identifier" and not identifier_selects(filter_dict):
                continue
            # If column is not provided we cannot build a WHERE condition
            if column is None:
                continue
            # If the column references a nested field (e.g. "value.shopId"):
            # - With database_accessor: convert to underscores (value_shopId) for flattened data
            # - Without database_accessor: keep dots (value.shopId) for native DuckDB structs
            # Callers can disable this by setting `strip_dotted_columns=False`
            # (used when querying source DBs where the original dotted expression is needed).
            if isinstance(column, str) and "." in column and strip_dotted_columns and database_accessor:
                # The name it was fetched under (see `fetched_names`)
                column = fetched_name(column, names)
                # else: keep dotted notation for native DuckDB struct support
            column = dialect.operand(column, strict=True)

            operator = filter_dict.get("operator", "=")

            # A date filter compares its column's day (a TIMESTAMP's as a range of it, `SqlDialect.day_condition`)
            is_date_filter = filter_dict.get("type") == "date"
            if is_date_filter and operator not in ("BETWEEN", "IN", "NOT IN"):
                day = dialect.day_condition(column, operator, value, filter_dict.get("format"))
                filters_statements.append(f"    {day}")
                continue
            if is_date_filter:
                column = day_of(dialect, column, filter_dict.get("format"))

            # Handle NULL values with IS NULL / IS NOT NULL
            if value is None:
                if operator == "!=":
                    filters_statements.append(f"    {column} IS NOT NULL")
                else:
                    filters_statements.append(f"    {column} IS NULL")
                continue

            filters_statements.append(f"    {condition(dialect, column, operator, value)}")

        if len(filters_statements) == 0:
            return ""

        return "WHERE\n" + "\nAND\n".join(filters_statements)


class ColumnTransformationCheck(DataQualityCheck, abc.ABC):
    """Abstract class for data quality checks performing checks on a specific column of a table.

    Subclasses set `transformation_name` as a class attribute and implement `transformation_statement`.

    Args:
        database_accessor: The attached database the check reads from (e.g. "bq"); empty for tables in DuckDB itself.
        database_provider: The attached database, which picks the backend (None for DuckDB itself).
        table: The table to check, in the database_accessor's catalog (e.g. "orders"); in BigQuery, as BigQuery names
            it (e.g. "dataset.table").
        check_column: The column to check (e.g. "category").
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this.
        transformation_name: Overrides the class's `transformation_name`.
        window_days: The days of the window the check reads, the date filter's day included (e.g. 7 for a week),
            instead of the day's rows alone; its metric name ends in `_<window_days>d` (e.g.
            `order_id_null_ratio_7d`). Needs a filter with `type: date`, with column and value
            (https://github.com/ottogroup/koality/issues/479). Not every check takes it (`takes_window_days`).

    Further keyword options: see [`CheckOptions`][koality.checks.CheckOptions].

    """

    #: Name of the metric (combined with check_column); set by subclasses or passed as `transformation_name`
    transformation_name: str
    #: Whether the check takes `window_days`: not a CountCheck, whose daily counts a RelCountChangeCheck compares, nor
    #: a check reading days before its day of its own (e.g. an IqrOutlierCheck's history)
    takes_window_days: ClassVar[bool] = True
    #: The longest window, ten years (as a DateGapCheck's)
    MAX_WINDOW_DAYS: ClassVar[int] = 3660
    #: Whether the check's value is one of its column's by their order (a maximum), which isn't a text's numbers'
    #: (https://github.com/ottogroup/koality/issues/837)
    orders_values: ClassVar[bool] = False

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        transformation_name: str | None = None,
        window_days: int | None = None,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the column transformation check."""
        if transformation_name is not None:
            self.transformation_name = transformation_name
        if not getattr(self, "transformation_name", None):
            msg = f"{type(self).__name__} must set 'transformation_name'"
            raise KoalityError(msg)
        if window_days is not None and not self.takes_window_days:
            msg = f"{type(self).__name__} takes no window_days"
            raise KoalityError(msg)
        #: The days of the window the check reads, its day included; None for the day's rows alone
        self.window_days = (
            _whole_number(window_days, "window_days", minimum=2, maximum=self.MAX_WINDOW_DAYS)
            if window_days is not None
            else None
        )

        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )
        if self.window_days and not _metric_name(options.get("metric_name")):
            # Not the key of the day's results of the column (https://github.com/ottogroup/koality/issues/479)
            self.name = f"{self.name}_{self.window_days}d"
        #: The filters of the date filter's day, also where the check reads a window of days
        self.day_filters = self.filters
        if self.window_days and (
            not self.date_filter
            or not self.date_filter.get("column")
            or self.date_filter.get("value") is None
            or self.date_filter.get("operator", "=") != "="
        ):
            raise KoalityError(WINDOW_NEEDS_A_DAY)
        if self.days_before:
            self._require_date_filter(type(self).__name__)
            # The window's days replace the date filter's day (see `diagnostics_where`)
            self.filters = {name: cfg for name, cfg in self.filters.items() if cfg.get("type") != "date"}

    @property
    def days_before(self) -> int:
        """Return how many days before the date filter's day the check reads rows of (0: the day's only).

        Read by `__init__`: a subclass's may only read what it sets before calling it.
        """
        return self.window_days - 1 if self.window_days else 0

    def assemble_name(self) -> str:
        """Return the check name combining column and transformation."""
        return f"{self.name_part(self.check_column)}_{self.transformation_name}"

    @abc.abstractmethod
    def transformation_statement(self) -> str:
        """Return the SQL transformation statement for this check."""

    @staticmethod
    def _extreme(function: Literal["MIN", "MAX"], column: str, dialect: SqlDialect) -> str:
        """Return the smallest or largest value of `column`, in `dialect`'s SQL (`comparison.extreme`)."""
        return extreme(function, column, dialect.type_of(column), "set `cast: DOUBLE` on the check")

    def _values_beyond(self, operator: Literal["<", ">"], threshold: float) -> str:
        """Return the query of the values beyond a `threshold`, the farthest first."""
        column, dialect = self.in_memory_column, self.in_memory_dialect()
        # A VARIANT's values as they are, ordered by their numbers
        is_variant = dialect.type_of(column) == "VARIANT"
        ordered = variant_number(column, "set `cast: DOUBLE` on the check") if is_variant else "value"
        return self.values_query(
            condition(dialect, column, operator, threshold),
            order=ordered,
            descending=operator == ">",
        )

    def typed_columns(self) -> list[str]:
        """Return the check column."""
        return self._own_column()

    def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], QueryError]:
        """Run the query; a check that `orders_values` refuses text, also as the source gave its value.

        Raises:
            CheckError: If such a check's value is text, naming its type and `cast: DOUBLE`; or of a UNION or BIT
                (`_order_error`); or a BLOB, whose bytes Python would read as text.

        """
        data, error = super()._check(duckdb_client, query)
        if error is None and self.orders_values:
            # Of the query's result, if it ran it, not bound again (https://github.com/ottogroup/koality/issues/892)
            query_run, types = self._result_types or ("", {})
            type_ = types.get(self.name.lower()) if query_run == query else None
            type_ = type_ or self.column_type(duckdb_client, quote_identifier(self.name), f"({query})")
            if not self.number_as_text and (order_error := self._order_error(type_)) is not None:
                raise order_error
            if type_ == "BLOB":
                msg = f"{self.check_column} is a BLOB, whose bytes aren't in the order of the numbers they hold"
                raise CheckError(msg)
        return data, error

    def source_column(self, dialect: SqlDialect) -> str | None:
        """Return the check column as the source reads it in `dialect`'s SQL (`*` for rows; see `source_name`)."""
        return "*" if self.check_column == "*" else self.source_name(self.check_column, dialect)

    def query_boilerplate(self, metric_statement: str) -> str:
        """Return the base SQL query structure with the given metric statement."""
        return f"""
        SELECT
            {metric_statement}
        FROM
            {self.table_ref(self.table)}
        """

    def assemble_query(self) -> str:
        """Assemble the complete SQL query for this check."""
        if aggregated := self._aggregated():
            return f"""
        SELECT
            {self.aggregate_column} AS {self.name}
        FROM
            {aggregated}
        """
        main_query = self.query_boilerplate(self.transformation_statement())

        if where_statement := self.diagnostics_where():
            return main_query + "\n" + where_statement

        return main_query

    def _shown(self, column: str) -> str:
        """Return the value shown of those grouped as one: `column`, or one of a VARIANT's equal numbers."""
        return f"MIN({column})" if self._is_variant else column

    def values_query(
        self,
        condition: str = "",
        *,
        column: str | None = None,
        having: str = "",
        order: str = "count",
        descending: bool = True,
    ) -> str:
        """Return a query of the values of `column` (the check column) with their counts, on the check's rows.

        Only rows meeting `condition` and groups meeting `having` (e.g. "COUNT(*) > 1") count; the
        `diagnostics_sample_size` first are returned, in `order` (the `count`, the `value` or SQL on it; then by value,
        NULL first). A VARIANT's numbers that are equal are one value, shown as one of them.
        """
        column = column or self.in_memory_column
        variant = self._is_variant and column == self.in_memory_column
        ordered = f"ANY_VALUE({order})" if variant and order not in ("count", "value") else order
        where = self.diagnostics_where()
        if condition:
            where = f"{where}\n    AND ({condition})" if where else f"WHERE\n    {condition}"
        return f"""
        SELECT
            {f"MIN({column})" if variant else column} AS value,
            COUNT(*) AS count
        FROM
            {self.table_ref(self.table)}
        {where}
        GROUP BY {distinct_key(column) if variant else 1}
        {f"HAVING {having}" if having else ""}
        ORDER BY {ordered} {"DESC" if descending else "ASC"}, {distinct_key(column) if variant else "value"} NULLS FIRST
        LIMIT {self.diagnostics_sample_size}
        """

    def assemble_data_exists_query(self) -> str:
        """Assemble the SQL query to check if data exists in the table."""
        if aggregated := self._aggregated():
            return f"""
        SELECT
            IF(koality_rows > 0, '', {sql_literal(self.table)}) AS empty_table
        FROM
            {aggregated}
        """
        data_exists_query = f"""
        SELECT
            IF(COUNT(*) > 0, '', {sql_literal(self.table)}) AS empty_table
        FROM
            {self.table_ref(self.table)}
        """

        # With a window, only its days, not the whole table (https://github.com/ottogroup/koality/issues/390), so it
        # reports missing data as when computed at the source, where its rows are its window's
        if where_statement := self.diagnostics_where():
            return f"{data_exists_query}\n{where_statement}"

        return data_exists_query

    def diagnostics_where(self) -> str:
        """Return the WHERE statement of the check's rows: with a window, its days (the day and the days before)."""
        if not self.days_before:
            return super().diagnostics_where()
        date_val = str((self.date_filter or {}).get("value"))
        where = (
            "WHERE\n    "
            f"{self.in_memory_day} BETWEEN (DATE '{date_val}' - INTERVAL {self.days_before} DAY) "
            f"AND DATE '{date_val}'"
        )
        if where_statement := self._where(self.filters):
            return where + "\nAND\n" + where_statement.removeprefix("WHERE\n")
        return where


class NullRatioCheck(ColumnTransformationCheck):
    """Check the share of NULL values in a specific column of a table.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] and the options in
    [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions].

    Example:
        ```python
        from koality.checks import NullRatioCheck

        NullRatioCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="order_id",
            filters={
                "identifier": {"column": "shop_code", "value": "SHOP01", "type": "identifier"},
                "date": {"column": "date", "value": "2023-01-01", "type": "date"},
            },
            lower_threshold=0.9,
            upper_threshold=1.0,
        )
        ```

    """

    transformation_name = "null_ratio"

    def transformation_statement(self) -> str:
        """Return the SQL statement for calculating null ratio."""
        return f"""
            CASE
                WHEN COUNT(*) = 0 THEN 0.0
                ELSE COUNTIF({self.in_memory_column} IS NULL) * 1e0 / COUNT(*)
            END AS {self.name}
        """

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the share of NULLs, as `transformation_statement`, in `dialect`'s SQL."""
        if (column := self.source_column(dialect)) is None:
            return None
        one = dialect.float_one
        return f"CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE (COUNT(*) - COUNT({column})) * {one} / COUNT(*) END"

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the NULL rows per identifier, if an identifier filter names a column but no value (all of them).

        Too few NULLs (the lower threshold crossed): the non-NULL rows per identifier.
        """
        identifier = self.get_identifier_filter(self.filters)
        if identifier is None:
            return None
        column = identifier[1].get("column")
        if not column or identifier[1].get("value") not in (None, "*") or identifier[1].get("is_null"):
            return None
        # Named as configured in the description (e.g. `order`, `info.shop`), as in the data in the query (`"order"`,
        # `info_shop`, or another name a struct field was fetched under, https://github.com/ottogroup/koality/issues/358)
        name = column
        column = self.in_memory_name(column)
        rows = "Non-NULL rows" if self.crossed == "lower" else "NULL rows"
        return f"{rows} per {name}", self.values_query(self.failing_row_condition(), column=column)

    def failing_row_condition(self) -> str:
        """Return a NULL value, or a non-NULL one if there are too few NULLs (the lower threshold crossed)."""
        return f"{self.in_memory_column} IS {'NOT ' if self.crossed == 'lower' else ''}NULL"


_HEX_GROUP = "[0-9A-Fa-f]{1,4}"
_OCTET = "(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])"
_IPV4 = f"{_OCTET}([.]{_OCTET}){{3}}"
_HOST_LABEL = "[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
# A host's last label: not only digits, which would be an IPv4 address's (https://github.com/ottogroup/koality/issues/868)
# One that starts and ends with a digit may be longer than 63 characters: no pattern without lookarounds tells both
_LAST_HOST_LABEL = (
    "([A-Za-z]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?|[0-9][A-Za-z0-9-]{0,61}[A-Za-z]"
    "|[0-9]{1,61}[A-Za-z-][A-Za-z0-9-]{0,60}[0-9])"
)
_ISO_DATE = "[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])"
_EMAIL_ATOM = "[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+"


def _ipv6_forms() -> str:
    """Return the forms of an IPv6 address as alternatives: 8 groups, `::` for 1 to 8 of them, an IPv4 address last."""
    forms = [f"({_HEX_GROUP}:){{7}}{_HEX_GROUP}", f":(:|(:{_HEX_GROUP}){{1,7}})", f"({_HEX_GROUP}:){{7}}:"]
    forms += [f"({_HEX_GROUP}:){{{n}}}(:|(:{_HEX_GROUP}){{1,{7 - n}}})" for n in range(1, 7)]
    forms += [f"({_HEX_GROUP}:){{6}}{_IPV4}", f"::({_HEX_GROUP}:){{0,5}}{_IPV4}"]
    forms += [f"({_HEX_GROUP}:){{{n}}}:({_HEX_GROUP}:){{0,{5 - n}}}{_IPV4}" for n in range(1, 6)]
    return "|".join(forms)


#: A RegexMatchCheck's `format`s, each an anchored pattern that every backend's regex dialect matches alike: DuckDB's
#: and BigQuery's RE2, Snowflake's POSIX ERE (https://github.com/ottogroup/koality/issues/542). So only bracket
#: expressions without backslashes (`[.]`, not `\.` or `\d`), no `.`, non-capturing groups, lookarounds, lazy
#: quantifiers or flags; tests/unit/test_regex_formats.py pins them in DuckDB, Python and POSIX ERE (grep -E).
REGEX_FORMATS: dict[str, str] = {
    # A dot-atom local part (RFC 5322) and a host name with at least one dot, as HTML's e-mail input checks it
    "email": f"^{_EMAIL_ATOM}([.]{_EMAIL_ATOM})*@{_HOST_LABEL}([.]{_HOST_LABEL})+$",
    # Any version, either case
    "uuid": "^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}$",
    # http(s) with a host name (or IPv4 address), an optional port, then the characters RFC 3986 allows
    "url": (
        f"^[Hh][Tt][Tt][Pp][Ss]?://(({_HOST_LABEL}[.])*{_LAST_HOST_LABEL}|{_IPV4})(:[0-9]{{1,5}})?"
        "([/?#][A-Za-z0-9._~:/?#@!$&'()*+,;=%-]*)?$"
    ),
    "ipv4": f"^{_IPV4}$",
    # Without a zone (`%eth0`)
    "ipv6": f"^({_ipv6_forms()})$",
    # A month's day up to 31, whatever the month
    "iso_date": f"^{_ISO_DATE}$",
    # T (or a space) between date and time, T and Z in either case as RFC 3339 allows, seconds and their fraction
    # optional, then optionally Z or an offset
    "iso_timestamp": (
        f"^{_ISO_DATE}[Tt ]([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9]([.][0-9]{{1,9}})?)?"
        "([Zz]|[+-]([01][0-9]|2[0-3])(:?[0-5][0-9])?)?$"
    ),
}


class RegexMatchCheck(ColumnTransformationCheck):
    """Check the share of values matching a regex in a specific column of a table.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] (except
    `transformation_name`) and the options in [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions].

    Args:
        regex_to_match: The regular expression to be checked on check_column (e.g.,
                        "SHOP[0-9]{2}-.*" to check for a shop code prefix like "SHOP01-")
        format: Instead of `regex_to_match`, a format whose vetted pattern (`REGEX_FORMATS`) values must match: one of
            `email`, `uuid`, `url`, `ipv4`, `ipv6`, `iso_date` or `iso_timestamp`. The metric is then named
            `<column>_<format>_format_ratio` (https://github.com/ottogroup/koality/issues/542).

    Example:
        ```python
        from koality.checks import RegexMatchCheck

        RegexMatchCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="order_id",
            regex_to_match="^SHOP[0-9]{2}-.*",
            filters={"date": {"column": "date", "value": "2023-01-01", "type": "date"}},
            lower_threshold=0.9,
            upper_threshold=1.0,
        )
        ```

    """

    transformation_name = "regex_match_ratio"

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        regex_to_match: str | None = None,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        format: str | None = None,  # noqa: A002
        **options: Unpack[ColumnCheckOptions],
    ) -> None:
        """Initialize the regex match check."""
        if (regex_to_match is None) == (format is None):
            msg = "RegexMatchCheck takes either regex_to_match or format"
            raise KoalityError(msg)
        if format is not None:
            if not isinstance(format, str) or format not in REGEX_FORMATS:
                msg = f"Unknown format {format!r}; one of {', '.join(REGEX_FORMATS)}"
                raise KoalityError(msg)
            # Not the name of a regex check of the column
            self.transformation_name = f"{format}_format_ratio"
        #: The format whose pattern values must match, None for a `regex_to_match` of the user's
        self.format = format
        self.regex_to_match = REGEX_FORMATS[format] if format is not None else regex_to_match

        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )

    def transformation_statement(self) -> str:
        """Return the SQL statement for calculating regex match ratio."""
        regex = sql_literal(self.regex_to_match)
        return f"""AVG(IF(regexp_matches({self.in_memory_column}, {regex}), 1, 0)) AS {self.name}"""

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the share of values matching the pattern in `dialect`'s SQL (its regex function and literal).

        None where `dialect` doesn't match the column as DuckDB does (`SqlDialect.regex_match`).
        """
        if (column := self.source_column(dialect)) is None:
            return None
        regex = dialect.format_filter_value(self.regex_to_match, "=")
        if (match := dialect.regex_match(column, regex)) is None:
            return None
        return f"AVG(CASE WHEN {match} THEN {dialect.float_one} ELSE {dialect.float_zero} END)"

    def diagnostics_query(self) -> tuple[str, str]:
        """Return the most frequent values that don't match the pattern (NULL included); if too many match, those."""
        pattern = f"the {self.format} format" if self.format else "the pattern"
        description = f"Values matching {pattern}" if self.crossed == "upper" else f"Values not matching {pattern}"
        return description, self.values_query(self.failing_row_condition() or "")

    def failing_row_condition(self) -> str:
        """Return a value not matching the pattern (NULL included), or matching it if too many do."""
        regex = sql_literal(self.regex_to_match)
        matches = f"COALESCE(regexp_matches({self.in_memory_column}, {regex}), FALSE)"
        return matches if self.crossed == "upper" else f"NOT {matches}"

    def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], QueryError]:
        """Run the query; if it failed, check for a column that isn't text, which `regexp_matches` doesn't take.

        Its text isn't matched implicitly, as a value's text differs by source and setting (e.g. a FLOAT64 1.0 is
        `1` in BigQuery, `1.0` in DuckDB; a TIMESTAMPTZ follows the session's time zone); a `cast` to VARCHAR
        matches DuckDB's text, also with `aggregate_at_source`.

        Raises:
            CheckError: If the column isn't text (e.g. a UUID, DATE or number), naming `cast: VARCHAR`, instead of
                the query's binder error (https://github.com/ottogroup/koality/issues/592).

        """
        data, error = super()._check(duckdb_client, query)
        if isinstance(error, duckdb.BinderException):
            column, table = self.in_memory_column, self.table_ref(self.table)
            try:
                # DESCRIBE binds the query without running it
                duckdb_client.query(f"DESCRIBE SELECT regexp_matches({column}, '') FROM {table}")
            except duckdb.BinderException as e:
                try:
                    rows = duckdb_client.query(f"DESCRIBE SELECT {column} FROM {table}").fetchall()
                except duckdb.InterruptException:
                    raise
                except duckdb.Error:
                    # E.g. a misspelled column, which the query reports
                    rows = []
                if rows:
                    # A `cast` the check has is the type it reads
                    read_as = "cast to" if self.check_column in self.cast else "is"
                    msg = (
                        f"{self.check_column} {read_as} {rows[0][1]}, not text, which a regex matches: set "
                        "`cast: VARCHAR` on the check to match its text as DuckDB writes it (e.g. a DATE as 2024-01-31)"
                    )
                    raise CheckError(msg) from e
            except duckdb.InterruptException:
                raise
            except duckdb.Error:
                # E.g. a missing table, which the query reports
                pass
        return data, error


def _is_text_type(type_: str) -> bool:
    """Return whether DuckDB's `type_` is text, whose values it doesn't order as numbers: also JSON or an ENUM.

    >>> [_is_text_type(type_) for type_ in ("VARCHAR", "ENUM('9', '10')", "DECIMAL(3,1)", "VARCHAR[]")]
    [True, True, False, False]
    """
    return re.search(TEXT_TYPE_NAME, type_) is not None or type_ == "JSON" or type_.startswith("ENUM(")


def _misorder(type_: str) -> str | None:
    """Return why DuckDB's order of the values of `type_`, not text, isn't that of the numbers they're read as; or None.

    >>> _misorder("UNION(num INTEGER, txt VARCHAR)"), _misorder("DOUBLE")
    ('whose values are in the order of its members, not of their numbers', None)
    """
    if type_.startswith("UNION("):
        return "whose values are in the order of its members, not of their numbers"
    return "whose digits ('100' of 4) aren't its number" if type_ == "BIT" else None


#: Why text isn't compared as the numbers it holds (https://github.com/ottogroup/koality/issues/837)
_TEXT_ORDER = "text, whose values aren't in the order of the numbers they hold ('9' is above '100')"


def _value_text(value: float, lower: float, upper: float) -> str:
    """Return a crossing value with `FLOAT_PRECISION` decimals, or more where those would put it between the thresholds.

    E.g. a ratio of 0.00001 against an `upper_threshold` of 0 is "0.00001", not "0.0000"
    (https://github.com/ottogroup/koality/issues/544).
    """
    text = f"{value:.{FLOAT_PRECISION}f}"
    if lower <= value <= upper:
        return text

    def crosses(text: str) -> bool:
        # On the side the value crossed, not e.g. above `upper` for a value below `lower`
        return float(text) < lower if value < lower else float(text) > upper if value > upper else True

    for decimals in range(FLOAT_PRECISION + 1, 16):
        if crosses(text):
            return text
        text = f"{value:.{decimals}f}"
    # E.g. 0.30000000000000004 against 0.3, or 1e-20 against 0: the shortest text that is the value
    return text if crosses(text) else repr(float(value))


def _as_text(value: object) -> object:
    """Return a set's value as text, as DuckDB casts it to VARCHAR and back (e.g. 5 as "5", true as "true")."""
    if value is None or isinstance(value, str | dt.date):
        # A None stays NULL, which matches nothing, not the text "None"; a date is written as text already
        return value
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, Integral):
        return str(int(value))
    if isinstance(value, float):
        return repr(float(value))
    return str(value)


def _value_kind(value: object) -> str:
    """Return the kind of a set's value whose values one SQL type holds: a number, a date or timestamp, or its type."""
    if isinstance(value, Real) and not isinstance(value, bool):
        return "number"
    if isinstance(value, dt.date):
        return "date"
    return type(value).__name__


class ValueSetCheck(ColumnTransformationCheck):
    """Check a column against a set of values: the share of its values in the set, or of the set's values that occur.

    The set is either fixed (`value_set`) or the column's values in the `reference_days` days before the date filter's
    day (https://github.com/ottogroup/koality/issues/452). Takes the arguments of
    [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] and the options in
    [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions]; with `reference_days`, `filters` must include a
    filter with `type: date`, with column and value.

    The value, by direction and set:

    - "values_in_set", `value_set`: the share of the day's rows whose value is in the set,
      `<column>_values_in_set_ratio`
    - "values_in_set", `reference_days`: the share of the day's rows whose value occurred in the days before,
      `<column>_known_values_ratio`
    - "set_in_values", `value_set`: the share of the set's values that occur on the day,
      `<column>_expected_values_ratio`
    - "set_in_values", `reference_days`: the share of the days before's values that occur on the day,
      `<column>_reference_values_ratio`

    Args:
        value_set: The set's values, as a list (or a string representation of one), or a single value, e.g.
            ["shoes", "clothing"], "clothing" or '("shoes", "toys")'; or None with `reference_days`. A set with
            numbers or booleans (e.g. [1, 2] or ["x", 5]) is compared as text with a text column.
        direction: "values_in_set" or "set_in_values" (see above).
        reference_days: The days before the date filter's day whose values are the set, instead of `value_set`.
            Without values in them, "set_in_values" expects nothing: its value is 1.

    Example:
        ```python
        from koality.checks import ValueSetCheck

        ValueSetCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="shop",
            value_set=["DE", "AT", "CH"],
            direction="set_in_values",
            filters={"date": {"column": "date", "value": "2023-01-01", "type": "date"}},
            lower_threshold=1.0,
        )
        ```

    """

    transformation_name = "values_in_set_ratio"
    #: The name of the metric by direction and whether the set is the days before's (`reference_days`)
    TRANSFORMATION_NAMES: ClassVar[dict[tuple[str, bool], str]] = {
        ("values_in_set", False): "values_in_set_ratio",
        ("set_in_values", False): "expected_values_ratio",
        ("values_in_set", True): "known_values_ratio",
        ("set_in_values", True): "reference_values_ratio",
    }

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        value_set: str | bytes | Iterable | None = None,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        direction: Literal["values_in_set", "set_in_values"],
        reference_days: int | None = None,
        transformation_name: str | None = None,
        window_days: int | None = None,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the value set check."""
        if direction not in ("values_in_set", "set_in_values"):
            msg = f'direction must be "values_in_set" or "set_in_values", not {direction!r}'
            raise KoalityError(msg)
        if (value_set is None) == (reference_days is None):
            msg = (
                "ValueSetCheck takes exactly one of value_set (a fixed set) and reference_days (the days before's "
                "values)"
            )
            raise KoalityError(msg)
        if reference_days is not None and window_days is not None:
            msg = "ValueSetCheck takes window_days with a value_set only: reference_days reads the days before already"
            raise KoalityError(msg)
        self.direction = direction
        self.reference_days = _whole_number(reference_days, "reference_days") if reference_days is not None else None
        self.value_set = to_set(value_set) if value_set is not None else set()
        if value_set is not None and not self.value_set:
            msg = "'value_set' must not be empty"
            raise KoalityError(msg)
        #: Whether the set has a number or boolean, e.g. `[1, 2]` or `[x, 5]`, which is compared as text with a text
        #: column (see `_matches`)
        self.compared_as_text = any(
            not isinstance(value, str | dt.date) for value in self.value_set if value is not None
        )
        # The set as written, kept for code that read it; the check's SQL compares with `_matches`
        self.value_set_string = format_filter_value(self.value_set, "IN") if self.value_set else ""
        # The direction's and set's name, unless a subclass names its metric (e.g. RollingValuesInSetCheck)
        own_name = type(self).transformation_name != ValueSetCheck.transformation_name
        name = None if own_name else self.TRANSFORMATION_NAMES[direction, self.reference_days is not None]

        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            transformation_name=transformation_name or name,
            window_days=window_days,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )

    @property
    def days_before(self) -> int:
        """Return how many days before the date filter's day the check reads rows of: its `reference_days`, if any."""
        return self.reference_days or super().days_before

    @property
    def _known(self) -> bool:
        """Return whether the value is the share of the day's rows whose value occurred in the days before."""
        return self.reference_days is not None and self.direction == "values_in_set"

    @property
    def date_filter_value(self) -> str:
        """Return the date filter's day (as an ISO date)."""
        return str((self.date_filter or {}).get("value"))

    def _day(self) -> tuple[str, str]:
        """Return a row's day and the date filter's day, as in-memory SQL dates."""
        return f"{self.in_memory_day}", f"DATE '{self.date_filter_value}'"

    def transformation_statement(self) -> str:
        """Return the SQL statement of the check's value (see the class's docstring)."""
        if self.reference_days is not None and self.direction == "set_in_values":
            day, date = self._day()
            return f"{self._history_share(self._distinct(self.in_memory_column), day, date)} AS {self.name}"
        if self.direction == "set_in_values":
            return f"{self._set_share(self.in_memory_column, self.in_memory_dialect())} AS {self.name}"
        in_set = self._matches(self.in_memory_column, sorted_values(self.value_set), self.in_memory_dialect())
        return f"""AVG(IF({in_set}, 1, 0)) AS {self.name}"""

    def _matches(self, column: str, values: object, dialect: SqlDialect) -> str:
        """Return whether `column` is one of `values` (a list of the set's) or the one value, in `dialect`.

        A set with a number or boolean (`compared_as_text`) is compared as text on a text column, also an ENUM's (e.g.
        a Postgres enum's) or the mssql extension's text types: as they are, DuckDB would cast the column to the
        numbers' type, which fails on text that isn't a number and matches "01" with 1
        (https://github.com/ottogroup/koality/issues/484, https://github.com/ottogroup/koality/issues/509,
        https://github.com/ottogroup/koality/issues/546). On another column, as they are, e.g. "1" and 2.5 with an
        integer column (see `koality.comparison`).
        Only where `dialect` tells text columns by their type (`SqlDialect.is_text`, DuckDB's `typeof`): elsewhere such
        a set isn't computed at the source (see `source_aggregate`).
        """

        def compared(value: str, values: object) -> str:
            if isinstance(values, list):
                return dialect.is_in(value, values)
            return f"{value} = {dialect.format_filter_value(values, '=')}"

        typed = condition(
            dialect,
            column,
            "IN" if isinstance(values, list) else "=",
            values,
            text_as_numbers=False,
            without_in=isinstance(values, list) and not dialect.evaluates_scans,
        )
        if not self.compared_as_text:
            return typed
        if (is_text := dialect.is_text(column)) is None:
            msg = f"{type(dialect).__name__} can't compare a set with numbers as text"
            raise KoalityError(msg)
        texts = [_as_text(value) for value in values] if isinstance(values, list) else _as_text(values)
        text = compared(f"CAST({column} AS VARCHAR)", texts)
        return f"CASE WHEN {is_text} THEN {text} ELSE {typed} END"

    def _occurrences(self, column: str, dialect: SqlDialect) -> list[str]:
        """Return per value of the set (in its order) whether `column` has it, 1 or 0, as an aggregate in `dialect`.

        Each value is compared with the column as the IN of values_in_set compares it, so that values SQL compares as
        equal (e.g. a date and its midnight timestamp, or 1 and "1") each occur: their share can reach 1.
        """
        return [
            f"MAX(CASE WHEN {self._matches(column, value, dialect)} THEN 1 ELSE 0 END)"
            for value in sorted_values(self.value_set)
        ]

    def _set_share(self, column: str, dialect: SqlDialect) -> str:
        """Return the share of the set's values that `column` has, in `dialect`'s SQL."""
        return f"({' + '.join(self._occurrences(column, dialect))}) * {dialect.float_one} / {len(self.value_set)}"

    @staticmethod
    def _history_share(column: str, day: str, date: str, dialect: SqlDialect = DUCKDB_DIALECT) -> str:
        """Return the share of the distinct values of the days before `date` that occur on it, 1 without any.

        `day` is a row's day, `date` the date filter's day (both as dates). On the window's rows, the values of both
        the days before and the day are those of the days before plus those of the day minus those of the window: one
        aggregate, also at the source.
        """
        before = f"COUNT(DISTINCT CASE WHEN {day} < {date} THEN {column} END)"
        on_day = f"COUNT(DISTINCT CASE WHEN {day} = {date} THEN {column} END)"
        both = f"({before} + {on_day} - COUNT(DISTINCT {column}))"
        one = dialect.float_one
        return f"CASE WHEN {before} = 0 THEN {one} ELSE {both} * {one} / {before} END"

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the check's value in `dialect`'s SQL; None for the known values, which aren't one aggregate.

        None too where the source compares text otherwise than DuckDB: with `reference_days`, distinct values
        (`counts_distinct_exactly`), else a text value of the set (`compares_text_exactly`); and for a set with a
        number or boolean, compared as text with a text column (`_matches`), where the source's SQL can't tell one
        (`SqlDialect.is_text`, e.g. BigQuery's, https://github.com/ottogroup/koality/issues/585).
        """
        if (column := self.source_column(dialect)) is None:
            return None
        if self.reference_days is not None:
            if self._known or not dialect.counts_distinct_exactly:
                return None
            date_column = str((self.date_filter or {}).get("column"))
            day = day_of(dialect, dialect.operand(date_column, strict=True), self.date_format)
            column = self._distinct(column, dialect)
            return self._history_share(column, day, dialect.date_literal(self.date_filter_value), dialect)
        # A set with a number or boolean is compared as text with a text column (see `_matches`)
        if (self.compared_as_text and dialect.is_text(column) is None) or (
            not dialect.compares_text_exactly and any(isinstance(value, str) for value in self.value_set)
        ):
            return None
        if self.direction == "set_in_values":
            return self._set_share(column, dialect)
        in_set = self._matches(column, sorted_values(self.value_set), dialect)
        return f"AVG(CASE WHEN {in_set} THEN {dialect.float_one} ELSE {dialect.float_zero} END)"

    def _known_rows(self) -> str:
        """Return the window's rows' value and day, and the first day of their value in the window."""
        day, _ = self._day()
        return f"""(
            SELECT
                {self.in_memory_column} AS koality_value,
                {day} AS koality_day,
                MIN({day}) OVER (PARTITION BY {self._distinct(self.in_memory_column)}) AS koality_first_day
            FROM
                {self.table_ref(self.table)}
            {self.diagnostics_where()}
        ) AS known_rows"""

    def _known_failing(self) -> str:
        """Return a row of the day whose value didn't occur before (NULL included), or did if too many did."""
        _, date = self._day()
        if self.crossed == "upper":
            return f"koality_value IS NOT NULL AND koality_first_day < {date}"
        return f"koality_value IS NULL OR koality_first_day = {date}"

    def assemble_query(self) -> str:
        """Assemble the check's query, on the window's rows with `reference_days`."""
        if self._aggregated():
            # Computed at the source, on its rows (https://github.com/ottogroup/koality/issues/238)
            return super().assemble_query()
        if self._known:
            _, date = self._day()
            return f"""
        SELECT
            AVG(IF(koality_value IS NOT NULL AND koality_first_day < {date}, 1, 0)) AS {self.name}
        FROM
            {self._known_rows()}
        WHERE
            koality_day = {date}
        """
        return super().assemble_query()

    def diagnostics_query(self) -> tuple[str, str]:
        """Return what made the check fail, on the side of the threshold it crossed.

        With a fixed set: the most frequent values that aren't in the set (NULL included), or the set's values that
        don't occur; with `reference_days`, the day's values that didn't occur before (NULL included), or the days
        before's values that don't occur on the day, with their rows before. If too many are or occur, the others.
        """
        upper = self.crossed == "upper"
        if self._known:
            _, date = self._day()
            description = "Values that occurred before" if upper else "Values that didn't occur before"
            return (
                description,
                f"""
        SELECT
            {self._shown("koality_value")} AS value,
            COUNT(*) AS count
        FROM
            {self._known_rows()}
        WHERE
            koality_day = {date}
            AND ({self._known_failing()})
        GROUP BY {distinct_key("koality_value") if self._is_variant else "1"}
        ORDER BY count DESC, {distinct_key("koality_value") if self._is_variant else "value"} NULLS FIRST
        LIMIT {self.diagnostics_sample_size}
        """,
            )
        if self.reference_days is not None:
            day, date = self._day()
            if upper:
                description = "Values of the days before that occur on the day (their rows)"
                having = f"MIN({day}) < {date} AND MAX({day}) = {date}"
            else:
                description = "Values of the days before that don't occur on the day (their rows)"
                having = f"MAX({day}) < {date}"
            return description, self.values_query(f"{self.in_memory_column} IS NOT NULL", having=having)
        if self.direction == "set_in_values":
            description = "Values of the set that occur" if upper else "Values of the set that don't occur"
            return description, self._set_values_query(occur=upper)
        description = "Values in the set" if upper else "Values not in the set"
        return description, self.values_query(self.failing_row_condition() or "")

    def _set_values_query(self, *, occur: bool) -> str:
        """Return the query of the set's values that the check's rows have (`occur`) or don't, in the set's order."""
        values = sorted_values(self.value_set)
        # A set of several kinds (e.g. 1 and "a") is listed as text; numbers (1 and 2.5), or dates and timestamps,
        # are of one type
        mixed = len({_value_kind(value) for value in values}) > 1
        occurrences = ",\n                ".join(
            f"{occurrence} AS koality_occurs_{ordinal}"
            for ordinal, occurrence in enumerate(self._occurrences(self.in_memory_column, self.in_memory_dialect()))
        )
        listed = "\n            UNION ALL\n            ".join(
            f"SELECT {ordinal} AS ordinal, {f'CAST({literal} AS VARCHAR)' if mixed else literal} AS value, "
            f"koality_occurs_{ordinal} AS occurs FROM occurrences"
            for ordinal, literal in enumerate(format_filter_value(value, "=") for value in values)
        )
        return f"""
        WITH occurrences AS (
            SELECT
                {occurrences}
            FROM
                {self.table_ref(self.table)}
            {self.diagnostics_where()}
        )
        SELECT
            value
        FROM (
            {listed}
        )
        WHERE
            occurs = {1 if occur else 0}
        ORDER BY ordinal
        LIMIT {self.diagnostics_sample_size}
        """

    def failing_row_condition(self) -> str | None:
        """Return a row whose value makes the check fail, on the side of the threshold it crossed; None if none does.

        With values_in_set: a value not in the set, or (`reference_days`) a row of the day whose value didn't occur
        before (NULL included); if too many are or did, those that are. With set_in_values, a value that doesn't occur
        has no row.
        """
        if self.direction == "set_in_values":
            return None
        if self._known:
            day, date = self._day()
            first_day = f"MIN({day}) OVER (PARTITION BY {self._distinct(self.in_memory_column)})"
            if self.crossed == "upper":
                return f"{day} = {date} AND {self.in_memory_column} IS NOT NULL AND {first_day} < {date}"
            return f"{day} = {date} AND ({self.in_memory_column} IS NULL OR {first_day} = {date})"
        matches = self._matches(self.in_memory_column, sorted_values(self.value_set), self.in_memory_dialect())
        in_set = f"COALESCE({matches}, FALSE)"
        return in_set if self.crossed == "upper" else f"NOT {in_set}"

    def assemble_data_exists_query(self) -> str:
        """Find missing data: the day without rows, or with a window, a window without rows (see the base's).

        The known values are the day's rows'.
        """
        if self._aggregated() or not self._known:
            return super().assemble_data_exists_query()
        where = self._where(self.day_filters)
        return f"""
        SELECT
            IF(COUNT(*) > 0, '', {sql_literal(self.table)}) AS empty_table
        FROM
            {self.table_ref(self.table)}
        {where}
        """


class ValuesInSetCheck(ValueSetCheck):
    """Deprecated: a [`ValueSetCheck`][koality.checks.ValueSetCheck] with `direction="values_in_set"`.

    The share of values that match any value of a value set in a column, named `<column>_values_in_set_ratio` as the
    ValueSetCheck's, so that its results' history carries over. Removed in koality 3.0
    (https://github.com/ottogroup/koality/issues/452).

    Example:
        ```python
        from koality.checks import ValuesInSetCheck

        ValuesInSetCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="category",
            value_set='("toys", "shoes")',
            filters={
                "identifier": {"column": "shop_code", "value": "SHOP01", "type": "identifier"},
                "date": {"column": "date", "value": "2023-01-01", "type": "date"},
            },
            lower_threshold=0.9,
            upper_threshold=1.0,
        )
        ```

    """

    #: Deprecated, as it was: a window is a ValueSetCheck's
    takes_window_days = False

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        value_set: str | bytes | Iterable,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        transformation_name: str | None = None,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the values in set check."""
        super().__init__(
            database_accessor,
            database_provider,
            table,
            check_column,
            value_set,
            lower_threshold,
            upper_threshold,
            direction="values_in_set",
            transformation_name=transformation_name,
            **options,
        )


class RollingValuesInSetCheck(ValueSetCheck):
    """Check share of values matching a value set over a rolling time period.

    Similar to a [`ValueSetCheck`][koality.checks.ValueSetCheck] with a `value_set` and `direction="values_in_set"`,
    but the share is computed for a longer time period: the date filter's day and the `rolling_days` days before it
    (14 by default). Takes its arguments (but `direction` and `reference_days`) and the options in
    [`CheckOptions`][koality.checks.CheckOptions]; `filters` must include a filter with `type: date`, with column and
    value.

    Example:
        ```python
        from koality.checks import RollingValuesInSetCheck

        RollingValuesInSetCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="category",
            value_set='("toys", "shoes")',
            rolling_days=7,
            filters={
                "partition_date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
                "identifier": {"column": "shop_code", "value": "SHOP01", "type": "identifier"},
            },
            lower_threshold=0.9,
            upper_threshold=1.0,
        )
        ```

    """

    transformation_name = "rolling_values_in_set_ratio"
    #: Its window is its `rolling_days`
    takes_window_days = False

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        value_set: str | bytes | Iterable,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        rolling_days: int = 14,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the rolling values in set check."""
        self.rolling_days = _whole_number(rolling_days, "rolling_days")
        super().__init__(
            database_accessor,
            database_provider,
            table,
            check_column,
            value_set,
            lower_threshold,
            upper_threshold,
            direction="values_in_set",
            **options,
        )

    @property
    def days_before(self) -> int:
        """Return the `rolling_days` days before the date filter's day, whose rows count too."""
        return self.rolling_days


class DuplicateCheck(ColumnTransformationCheck):
    """Check the number of duplicates of a column, or of a combination of columns (a composite key).

    Counts all rows minus the distinct values (or combinations). Takes the arguments of
    [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] and the options in
    [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions].

    Args:
        check_column: The column whose values must be unique; with `check_columns`, None.
        check_columns: The columns whose combinations must be unique (at least two), e.g. `["order_id", "line"]`;
            replaces `check_column`.

    Example:
        ```python
        from koality.checks import DuplicateCheck

        DuplicateCheck(
            database_accessor="",
            database_provider=None,
            table="skufeed_latest",
            check_column="sku_id",
            filters={
                "identifier": {"column": "shop_code", "value": "SHOP01", "type": "identifier"},
                "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
            },
            lower_threshold=0.0,
            upper_threshold=0.0,
        )
        ```

    """

    transformation_name = "duplicates"
    MIN_KEY_COLUMNS: ClassVar[int] = 2

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str | None = None,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        check_columns: list[str] | None = None,
        **options: Unpack[ColumnCheckOptions],
    ) -> None:
        """Initialize the duplicate check."""
        if check_columns is not None:
            if len(check_columns) < self.MIN_KEY_COLUMNS:
                msg = f"check_columns needs at least {self.MIN_KEY_COLUMNS} columns; name one as check_column"
                raise KoalityError(msg)
            # The results show the columns as check_column
            check_column = ", ".join(check_columns)
        elif check_column is None:
            msg = "DuplicateCheck needs check_column (or check_columns for a composite key)"
            raise KoalityError(msg)
        self.check_columns = list(check_columns) if check_columns is not None else None
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )

    def typed_columns(self) -> list[str]:
        """Return the key's columns."""
        return self._own_column() if self.check_columns is None else self.check_columns

    @property
    def key_columns(self) -> list[str]:
        """Return the in-memory names of the key's columns (one without `check_columns`)."""
        if self.check_columns is None:
            return [self.in_memory_column]
        # The executor flattens struct fields when it fetches them (see `in_memory_column`)
        return [self.read_name(column) for column in self.check_columns]

    def assemble_name(self) -> str:
        """Return the check name, e.g. `sku_id_duplicates`, or `order_id_line_duplicates` for a composite key."""
        if self.check_columns is None:
            return super().assemble_name()
        return "_".join(self.name_part(column) for column in self.check_columns) + f"_{self.transformation_name}"

    def transformation_statement(self) -> str:
        """Return the SQL statement for counting duplicates."""
        if self.check_columns is None:
            return f"COUNT(*) - COUNT(DISTINCT {self._distinct(self.in_memory_column)}) AS {self.name}"
        # A row of the key's values: NULLs in it compare as equal, as in GROUP BY
        keys = ", ".join(self._distinct(column) for column in self.key_columns)
        return f"COUNT(*) - COUNT(DISTINCT ({keys})) AS {self.name}"

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the number of duplicates in `dialect`'s SQL (a composite key as its `row_value`).

        None where distinct values are counted otherwise than in DuckDB (`counts_distinct_exactly`), and for a composite
        key where `dialect` has no `row_value`.
        """
        if not dialect.counts_distinct_exactly:
            return None
        columns = [self.source_name(column, dialect) for column in self.check_columns or [self.check_column]]
        if any(column is None for column in columns):
            return None
        keys = [self._distinct(str(column), dialect) for column in columns]
        if self.check_columns is None:
            return f"COUNT(*) - COUNT(DISTINCT {keys[0]})"
        row = dialect.row_value(keys)
        return None if row is None else f"COUNT(*) - COUNT(DISTINCT {row})"

    def cast_columns(self) -> list[str]:
        """Return the key's columns, which a `cast` converts."""
        return list(self.check_columns) if self.check_columns is not None else super().cast_columns()

    def failing_row_condition(self) -> str | None:
        """Return a row whose value (or combination) is repeated, or NULL; None below the lower threshold."""
        if self.crossed == "lower":
            return None
        keys = ", ".join(self._distinct(column) for column in self.key_columns)
        repeated = f"COUNT(*) OVER (PARTITION BY {keys}) > 1"
        return repeated if self.check_columns is not None else f"{repeated} OR {self.in_memory_column} IS NULL"

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the most repeated values (or combinations); a single column's NULLs count as duplicates.

        None if there are too few duplicates (the lower threshold crossed), which no rows explain.
        """
        if self.crossed == "lower":
            return None
        if self.check_columns is None:
            having = f"COUNT(*) > 1 OR {self._distinct(self.in_memory_column)} IS NULL"
            return "Repeated values", self.values_query(having=having)
        # Named as configured (a column `count` suffixed), so struct fields `a.id` and `b.id` stay apart in the rows
        names = [quote_identifier(name) for name in _diagnostics_names(self.check_columns)]
        columns, group_by, order_by = self._combinations(self.key_columns, names)
        return (
            "Repeated combinations",
            f"""
        SELECT
            {columns},
            COUNT(*) AS count
        FROM
            {self.table_ref(self.table)}
        {self.diagnostics_where()}
        GROUP BY {group_by}
        HAVING COUNT(*) > 1
        ORDER BY count DESC, {order_by}
        LIMIT {self.diagnostics_sample_size}
        """,
        )


class DistinctRatioCheck(ColumnTransformationCheck):
    """Check a column's distinct values divided by its values (NULLs left out), e.g. 1 for a key.

    Unlike a distinct count, it doesn't follow the day's volume; it drops when a column collapses to a default value or
    a join fans out rows (https://github.com/ottogroup/koality/issues/457). A day whose values are all NULL has no
    ratio (NULL), which fails the check. Takes the arguments of
    [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] and the options in
    [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions].

    Example:
        ```python
        from koality.checks import DistinctRatioCheck

        DistinctRatioCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="customer_id",
            filters={"date": {"column": "date", "value": "2023-01-01", "type": "date"}},
            lower_threshold=0.6,
        )
        ```

    """

    transformation_name = "distinct_ratio"

    def transformation_statement(self) -> str:
        """Return the SQL statement for the distinct values divided by the values."""
        return f"{self._ratio(self._distinct(self.in_memory_column))} AS {self.name}"

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the distinct values divided by the values in `dialect`'s SQL; None as in `DuplicateCheck`'s."""
        column = self.source_column(dialect)
        if column is None or not dialect.counts_distinct_exactly:
            return None
        return self._ratio(self._distinct(column, dialect), dialect)

    @staticmethod
    def _ratio(column: str, dialect: SqlDialect = DUCKDB_DIALECT) -> str:
        """Return the distinct values of `column` divided by its values, NULL without values."""
        return f"COUNT(DISTINCT {column}) * {dialect.float_one} / NULLIF(COUNT({column}), 0)"

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the most repeated values; None if there are too many distinct values, which no rows explain."""
        if self.crossed == "upper":
            return None
        return "Repeated values", self.values_query(f"{self.in_memory_column} IS NOT NULL", having="COUNT(*) > 1")


class CountCheck(ColumnTransformationCheck):
    """Check the number of rows or distinct values of a specific column.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] (except
    `transformation_name`) and the options in [`CheckOptions`][koality.checks.CheckOptions].

    Args:
        distinct: Indicates if the count should count all rows or only distinct values
            of a specific column.

            Note: distinct=True cannot be used with check_column="*".

    Example:
        ```python
        from koality.checks import CountCheck

        CountCheck(
            database_accessor="",
            database_provider=None,
            table="skufeed_latest",
            check_column="sku_id",
            distinct=True,
            filters={
                "identifier": {"column": "shop_code", "value": "SHOP01", "type": "identifier"},
                "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
            },
            lower_threshold=10000.0,
            upper_threshold=99999.0,
        )
        ```

    """

    #: Its daily counts are what a RelCountChangeCheck compares (https://github.com/ottogroup/koality/issues/479)
    takes_window_days = False
    #: No rows count 0 (see `missing_data`)
    value_without_rows = True

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        distinct: bool = False,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the count check."""
        if check_column == "*" and distinct:
            msg = "Cannot COUNT(DISTINCT *)! Either set check_column != '*' or distinct = False."
            raise KoalityError(msg)

        self.distinct = distinct

        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            transformation_name="distinct_count" if distinct else "count",
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )

    def transformation_statement(self) -> str:
        """Return the SQL statement for counting rows or distinct values."""
        if self.distinct:
            return f"COUNT(DISTINCT {self._distinct(self.in_memory_column)}) AS {self.name}"

        return f"COUNT({self.in_memory_column}) AS {self.name}"

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the count in `dialect`'s SQL; a distinct one None as in `DuplicateCheck`'s."""
        if self.distinct and not dialect.counts_distinct_exactly:
            return None
        if (column := self.source_column(dialect)) is None:
            return None
        return f"COUNT(DISTINCT {self._distinct(column, dialect)})" if self.distinct else f"COUNT({column})"

    def assemble_name(self) -> str:
        """Return the check name, using 'row_' prefix for wildcard columns."""
        if self.check_column == "*":
            return f"row_{self.transformation_name}"

        return super().assemble_name()


class AverageCheck(ColumnTransformationCheck):
    """Compute the average (AVG) of a numeric column for the filtered rows.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] and the options in
    [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions]. Thresholds apply to the computed average.
    """

    transformation_name = "avg"

    def transformation_statement(self) -> str:
        """Return the SQL statement for computing the average, as at the source (`average`)."""
        return f"{self.average(self._number(self.in_memory_column, self.in_memory_dialect()))} AS {self.name}"

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the average in `dialect`'s SQL."""
        column = self.source_column(dialect)
        return None if column is None else self.average(self._number(column, dialect), dialect)

    @staticmethod
    def average(column: str, dialect: SqlDialect = DUCKDB_DIALECT) -> str:
        """Return the average of `column` as DOUBLEs, in DuckDB as at the source.

        So that `aggregate_at_source` doesn't change it (https://github.com/ottogroup/koality/issues/666); of DOUBLEs,
        as a source's SUM of integers may overflow (e.g. BigQuery's INT64) and its AVG keep their type (SQL Server).
        """
        return f"AVG({column} * {dialect.float_one})"


class MaxCheck(ColumnTransformationCheck):
    """Compute the maximum (MAX) of a column for the filtered rows.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] and the options in
    [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions]. Thresholds apply to the computed maximum. Of a text
    column, the check is an error, unless it has a `cast` to a number.
    """

    transformation_name = "max"
    orders_values = True

    def transformation_statement(self) -> str:
        """Return the SQL statement for computing the maximum."""
        return f"{self._extreme('MAX', self.in_memory_column, self.in_memory_dialect())} AS {self.name}"

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the MAX in `dialect`'s SQL (NaN if any value is NaN, also where NaN isn't the largest value)."""
        column = self.source_column(dialect)
        return None if column is None else self._extreme("MAX", column, dialect)

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the largest values above the upper threshold."""
        if not math.isfinite(self.upper_threshold):
            return None
        return "Values above the upper threshold", self._values_beyond(">", self.upper_threshold)


class MinCheck(ColumnTransformationCheck):
    """Compute the minimum (MIN) of a column for the filtered rows.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] and the options in
    [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions]. Thresholds apply to the computed minimum. Of a text
    column, the check is an error, unless it has a `cast` to a number.
    """

    transformation_name = "min"
    orders_values = True

    def transformation_statement(self) -> str:
        """Return the SQL statement for computing the minimum."""
        return f"{self._extreme('MIN', self.in_memory_column, self.in_memory_dialect())} AS {self.name}"

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the MIN in `dialect`'s SQL; None where NaN orders otherwise than in DuckDB (`nan_is_largest`)."""
        column = self.source_column(dialect)
        return self._extreme("MIN", column, dialect) if dialect.nan_is_largest and column is not None else None

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the smallest values below the lower threshold."""
        if not math.isfinite(self.lower_threshold):
            return None
        return "Values below the lower threshold", self._values_beyond("<", self.lower_threshold)


class SumCheck(ColumnTransformationCheck):
    """Compute the sum (SUM) of a numeric column for the filtered rows, e.g. a day's revenue.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] and the options in
    [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions]. Thresholds apply to the sum; NULLs don't count, and
    without any value the sum is NULL (which fails).
    """

    transformation_name = "sum"

    def transformation_statement(self) -> str:
        """Return the SQL statement for computing the sum."""
        return f"{self._total('SUM', self.in_memory_column, self.in_memory_dialect())} AS {self.name}"

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the SUM in `dialect`'s SQL."""
        column = self.source_column(dialect)
        return None if column is None else self._total("SUM", column, dialect)


class StddevCheck(ColumnTransformationCheck):
    """Compute the (sample) standard deviation (STDDEV_SAMP) of a numeric column for the filtered rows.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] and the options in
    [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions]. Thresholds apply to the standard deviation; NULLs
    don't count, and with fewer than two values it is NULL (which fails).
    """

    transformation_name = "stddev"

    def transformation_statement(self) -> str:
        """Return the SQL statement for computing the sample standard deviation."""
        return f"STDDEV_SAMP({self._number(self.in_memory_column, self.in_memory_dialect())}) AS {self.name}"

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the sample standard deviation in `dialect`'s SQL."""
        column = self.source_column(dialect)
        return None if column is None else f"STDDEV_SAMP({self._number(column, dialect)} * {dialect.float_one})"


class QuantileCheck(ColumnTransformationCheck):
    """Compute a quantile (QUANTILE_CONT) of a numeric column for the filtered rows, e.g. the median.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] (except
    `transformation_name`) and the options in [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions].
    Thresholds apply to the quantile, interpolated between the two nearest values; NULLs don't count.

    Args:
        quantile: The quantile, from 0 to 1 (e.g. 0.5 for the median, 0.95 for the 95th percentile).

    Example:
        ```python
        from koality.checks import QuantileCheck

        QuantileCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="delivery_hours",
            quantile=0.95,
            upper_threshold=72,
        )
        ```

    """

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        quantile: float,
        **options: Unpack[ColumnCheckOptions],
    ) -> None:
        """Initialize the quantile check."""
        self.quantile = _quantile(quantile)
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            transformation_name=_quantile_name(self.quantile),
            **options,
        )

    def transformation_statement(self) -> str:
        """Return the SQL statement for computing the quantile.

        Of DOUBLEs: DuckDB interpolates a DECIMAL's in its own scale, cutting off e.g. the median 2.5 of 2 and 3 to 2,
        and a FLOAT's in 32 bits (https://github.com/ottogroup/koality/issues/664).
        """
        number = self._number(self.in_memory_column, self.in_memory_dialect())
        return f"QUANTILE_CONT({number} * 1e0, {self.quantile!r}) AS {self.name}"


class StringLengthCheck(ColumnTransformationCheck):
    """Check the shortest, longest or average length (in characters) of a text column's values.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] (except
    `transformation_name`) and the options in [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions]. NULLs don't
    count.

    Args:
        aggregate: Which length the thresholds apply to: "min", "max" or "avg".

    Example:
        ```python
        from koality.checks import StringLengthCheck

        StringLengthCheck(
            database_accessor="",
            database_provider=None,
            table="products",
            check_column="sku",
            aggregate="max",
            upper_threshold=32,
        )
        ```

    """

    AGGREGATES: ClassVar[tuple[str, ...]] = ("min", "max", "avg")

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        aggregate: Literal["min", "max", "avg"],
        **options: Unpack[ColumnCheckOptions],
    ) -> None:
        """Initialize the string length check."""
        if aggregate not in self.AGGREGATES:
            msg = f"aggregate must be one of {', '.join(self.AGGREGATES)}, not {aggregate!r}"
            raise KoalityError(msg)
        self.aggregate = aggregate
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            transformation_name=f"{aggregate}_length",
            **options,
        )

    def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], QueryError]:
        """Run the query, but for a column that isn't text, whose length is e.g. a LIST's or BIT's, or DuckDB's error.

        Raises:
            CheckError: If it isn't, naming its type and `cast: VARCHAR`
                (https://github.com/ottogroup/koality/issues/868).

        """
        type_ = self.column_type(duckdb_client, self.in_memory_column, self.table_ref(self.table))
        if not self._aggregated() and type_ is not None and not _is_text_type(type_) and type_ != '"NULL"':
            read_as = "cast to" if self.check_column in self.cast else "is"
            msg = (
                f"{self.check_column} {read_as} {type_}, not text, whose length is checked: set `cast: VARCHAR` on the "
                "check for the length of its text as DuckDB writes it"
            )
            raise CheckError(msg)
        return super()._check(duckdb_client, query)

    def transformation_statement(self) -> str:
        """Return the SQL statement for the aggregate of the values' lengths."""
        return f"{self.aggregate.upper()}(LENGTH({self.in_memory_column})) AS {self.name}"

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the aggregate of the values' lengths (in characters) in `dialect`'s SQL; an average of floats."""
        if (column := self.source_column(dialect)) is None:
            return None
        if (type_ := dialect.type_of(column)) is not None and not _is_text_type(type_):
            # Its error on the fetched rows (`_check`)
            return None
        length = f"LENGTH({column})"
        return f"{self.aggregate.upper()}({length}{f' * {dialect.float_one}' if self.aggregate == 'avg' else ''})"

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the longest values above the upper threshold (max) or the shortest below the lower one (min)."""
        length = f"LENGTH({self.in_memory_column})"
        if self.aggregate == "max" and math.isfinite(self.upper_threshold):
            condition = f"{length} > {self.upper_threshold}"
            # The grouped column, not the `value` alias: a table's own `value` column would shadow it
            return "Values longer than the upper threshold", self.values_query(condition, order=length)
        if self.aggregate == "min" and math.isfinite(self.lower_threshold):
            condition = f"{length} < {self.lower_threshold}"
            return "Values shorter than the lower threshold", self.values_query(
                condition,
                order=length,
                descending=False,
            )
        return None


class RangeRatioCheck(ColumnTransformationCheck):
    """Check the share of a column's values within a range, e.g. prices from 0 to 10000.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] (except
    `transformation_name`) and the options in [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions]. The
    thresholds apply to the share (0 to 1) of the rows whose value is within the range, bounds included; a NULL isn't.

    Args:
        min_value: The range's lower bound (a number, or e.g. a date as "2024-01-01"); None for no lower bound.
        max_value: The range's upper bound; None for no upper bound. At least one bound is needed.

    Example:
        ```python
        from koality.checks import RangeRatioCheck

        RangeRatioCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="price",
            min_value=0,
            max_value=10000,
            lower_threshold=0.999,
        )
        ```

    """

    transformation_name = "range_ratio"

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        min_value: float | str | dt.date | None = None,
        max_value: float | str | dt.date | None = None,
        **options: Unpack[ColumnCheckOptions],
    ) -> None:
        """Initialize the range ratio check."""
        if min_value is None and max_value is None:
            msg = "RangeRatioCheck needs min_value, max_value or both"
            raise KoalityError(msg)
        bounds = (min_value, max_value)
        if any(isinstance(bound, bool) for bound in bounds):
            msg = (
                f"RangeRatioCheck's bounds must be numbers, dates or text, not booleans ({min_value!r}, {max_value!r})"
            )
            raise KoalityError(msg)
        if any(is_nan_bound(bound) for bound in bounds):
            # DuckDB orders NaN above every number: only NaN is >= NaN, every value <= NaN (an empty or open range)
            msg = f"RangeRatioCheck's bounds must not be NaN ({min_value!r}, {max_value!r})"
            raise KoalityError(msg)
        try:
            inverted = not any(isinstance(bound, str | None) for bound in bounds) and bounds[0] > bounds[1]  # ty: ignore[unsupported-operator]
        except TypeError:
            # Bounds of different types (e.g. a number and a date) are compared by the database, as is text
            inverted = False
        if inverted:
            msg = f"RangeRatioCheck's min_value ({min_value!r}) is above its max_value ({max_value!r})"
            raise KoalityError(msg)
        self.min_value = min_value
        self.max_value = max_value
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )

    def _bounds(self) -> list[tuple[str, object]]:
        """Return the bounds with their operators, each compared on its own."""
        return [(operator, v) for operator, v in ((">=", self.min_value), ("<=", self.max_value)) if v is not None]

    def in_range(self) -> str:
        """Return the condition of a value within the range (NULL for a NULL value)."""
        return self._within(self.in_memory_column, self.in_memory_dialect())

    def _within(self, column: str, dialect: SqlDialect) -> str:
        """Return the condition of `column` within the range, in `dialect`'s SQL."""
        return " AND ".join(condition(dialect, column, operator, bound) for operator, bound in self._bounds())

    def transformation_statement(self) -> str:
        """Return the SQL statement for the share of values within the range."""
        return f"AVG(IF({self.in_range()}, 1, 0)) AS {self.name}"

    def source_aggregate(self, dialect: SqlDialect) -> str | None:
        """Return the share of values within the range in `dialect`'s SQL (its literals).

        None for a range without a maximum where NaN orders otherwise than in DuckDB (`nan_is_largest`), in which a
        NaN is within it; with a maximum, NaN is outside the range in either. None too for a text bound where the source
        compares text otherwise than DuckDB (`compares_text_exactly`).
        """
        if not dialect.compares_text_exactly and any(isinstance(b, str) for b in (self.min_value, self.max_value)):
            return None
        column = self.source_column(dialect)
        if column is None or (self.max_value is None and not dialect.nan_is_largest):
            return None
        in_range = self._within(column, dialect)
        return f"AVG(CASE WHEN {in_range} THEN {dialect.float_one} ELSE {dialect.float_zero} END)"

    def diagnostics_query(self) -> tuple[str, str]:
        """Return the most frequent values outside the range (NULL included); those in it if too many are."""
        description = "Values in the range" if self.crossed == "upper" else "Values outside the range"
        return description, self.values_query(self.failing_row_condition() or "")

    def failing_row_condition(self) -> str:
        """Return a value outside the range (NULL included), or in it if too many are."""
        if self.crossed == "upper":
            return f"COALESCE({self.in_range()}, FALSE)"
        return f"NOT ({self.in_range()}) OR {self.in_memory_column} IS NULL"


class OccurrenceCheck(ColumnTransformationCheck):
    """Check how often any value in a column occurs.

    Useful e.g. to check for a single product occurring unusually often (likely an error). Takes the arguments of
    [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] (except `transformation_name`) and the
    options in [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions].

    Args:
        max_or_min: Check either the maximum or minimum occurrence of any value.

            - If you want to check if any value occurs more than x times, use 'max' and upper_threshold=x
            - If you want to check if any value occurs less than y times, use 'min' and lower_threshold=y

    Example:
        ```python
        from koality.checks import OccurrenceCheck

        OccurrenceCheck(
            database_accessor="",
            database_provider=None,
            max_or_min="max",
            table="skufeed_latest",
            check_column="sku_id",
            filters={
                "identifier": {"column": "shop_code", "value": "SHOP01", "type": "identifier"},
                "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
            },
            lower_threshold=0,
            upper_threshold=500,
        )
        ```

    """

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        max_or_min: Literal["max", "min"],
        table: str,
        check_column: str,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        **options: Unpack[ColumnCheckOptions],
    ) -> None:
        """Initialize the occurrence check."""
        if max_or_min not in ("max", "min"):
            msg = "'max_or_min' must be one of supported modes 'min' or 'max'"
            raise KoalityError(msg)
        self.max_or_min = max_or_min
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            transformation_name=f"occurrence_{max_or_min}",
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )

    def transformation_statement(self) -> str:
        """Return the SQL statement for counting occurrences."""
        column = self.in_memory_column
        return f"{f'MIN({column})' if self._is_variant else column}, COUNT(*) AS {self.name}"

    def assemble_query(self) -> str:
        """Assemble query to find max or min occurrence of any value."""
        # Since koality checks only the first entry, the table with value + count_occurence is
        # ordered DESC/ASC depending on whether max/min occurence is supposed to be checked.
        order = {"max": "DESC", "min": "ASC"}[self.max_or_min]
        return f"""
            {self.query_boilerplate(self.transformation_statement())}
            {self.diagnostics_where()}
            GROUP BY {self._distinct(self.in_memory_column)}
            ORDER BY {quote_reserved(self.name)} {order}
            LIMIT 1  -- only the first entry is needed
        """

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the values beyond the mode's threshold: above `upper_threshold` (max), below `lower_threshold`."""
        if self.max_or_min == "max":
            if not math.isfinite(self.upper_threshold):
                return None
            having = f"COUNT(*) > {self.upper_threshold}"
            return "Values occurring too often", self.values_query(having=having)
        if not math.isfinite(self.lower_threshold):
            return None
        having = f"COUNT(*) < {self.lower_threshold}"
        return "Values occurring too rarely", self.values_query(having=having, descending=False)


class TwoTableCheck(DataQualityCheck, abc.ABC):
    """Base class of a check reading two tables, each with its own filters on top of the shared ones.

    Args:
        left_table: The left table (e.g. "pdp_views", or "dataset.pdp_views" in BigQuery).
        right_table: The right table (e.g. "skufeed_latest").
        table: A label of both in the results (`TABLE`), e.g. "pdp_views_JOIN_skufeed_latest".
        filters_left: Filters for the left table only, merged into `filters` (the shared ones) by name.
        filters_right: Filters for the right table only, merged into `filters` by name.
        left_accessor: The attached database the left table is read from, if not `database_accessor`: what the check
            reads of it (`remote_query`) is then read there, in its SQL, and staged (by a subclass that supports it,
            https://github.com/ottogroup/koality/issues/370).
        right_accessor: Likewise for the right table.

    The checked day (the result's DATE) is the left table's, else the right table's; the identifier that of the table
    whose identifier filter selects rows, the left one's first (`shop_l=DE vs shop_r=AT` if both select other rows).

    """

    #: What a table in another database is read for (see `remote_query`), in messages: the action and its result
    remote_action: ClassVar[str] = "read the rows of"
    remote_result: ClassVar[str] = "rows"
    remote_failure: ClassVar[str] = "a table's rows couldn't be read at its source"
    #: The types of each pair of `compared_columns`, None if not known (`read_column_types`)
    _pair_types: Sequence[tuple[str | None, str | None]] = ()

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        left_table: str,
        right_table: str,
        table: str,
        check_column: str | None,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        filters_left: dict[str, Any] | None = None,
        filters_right: dict[str, Any] | None = None,
        left_accessor: str | None = None,
        right_accessor: str | None = None,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the two-table check."""
        if options.get("cast"):
            msg = f"A {type(self).__name__} takes no cast: compare a view that casts its tables' columns"
            raise KoalityError(msg)
        self.left_table = left_table
        self.right_table = right_table
        #: The attached database each side's table is read from
        self.accessors: dict[str, str] = {
            "left": database_accessor if left_accessor is None else left_accessor,
            "right": database_accessor if right_accessor is None else right_accessor,
        }
        #: The sides ("left", "right") read from another database than `database_accessor`, whose rows aren't fetched:
        #: their `remote_query` is read there
        sides: tuple[Literal["left", "right"], ...] = ("left", "right")
        self.remote_sides: list[Literal["left", "right"]] = [
            side for side in sides if self.accessors[side].lower() != database_accessor.lower()
        ]
        #: Set by the executor: the staged table of each remote side's `remote_query`, the catalog it's staged in, and
        #: the error of reading one, which is then the check's own error
        self.remote_staged: dict[str, str] = {}
        self.remote_catalog: str | None = None
        self.remote_error: Exception | None = None
        if self.remote_sides and type(self).remote_query is TwoTableCheck.remote_query:
            msg = f"A {type(self).__name__} doesn't read a table in another database (left_accessor, right_accessor)"
            raise KoalityError(msg)
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )

        # Support table-specific filters via filters_left and filters_right, each merged into the shared filter of its
        # name key by key, as the config does (https://github.com/ottogroup/koality/issues/350)
        shared = options.get("filters")
        self.filters_left = self.filters | self.get_filters(merge_table_filters(shared, filters_left or {}))
        self.filters_right = self.filters | self.get_filters(merge_table_filters(shared, filters_right or {}))
        # The checked day (the result's DATE) is the left table's, else the right table's: also from a table's own date
        # filter, e.g. on the left only, as a dimension table on the right often has no date, or overriding the shared
        # one (https://github.com/ottogroup/koality/issues/201). A date filter without a value (e.g. `operator: "!="`,
        # any day) checks no day
        found = [
            named[1]
            for named in (self.get_date_filter(self.filters_left), self.get_date_filter(self.filters_right))
            if named and named[1].get("value") is not None
        ]
        if found:
            self.date_filter = found[0]
        # Likewise the identifier, also from a table's own filters, so the result isn't stored as ALL
        # (https://github.com/ottogroup/koality/issues/347): of the table whose identifier filter selects rows, not of
        # one whose filter only names the results (https://github.com/ottogroup/koality/issues/610), the left one's
        # first. Both selecting other rows (another operator or value), the result is named after both
        named_by = [
            named for named in map(self.get_identifier_filter, (self.filters_left, self.filters_right)) if named
        ]
        selecting = [named for named in named_by if identifier_selects(named[1])] or named_by[:1]
        names = [identifier_name(*named, self.identifier_format, self.identifier_placeholder) for named in selecting]
        if names:
            self.identifier_column, self.identifier = names[0]
        if len(names) > 1:
            # Compared without their columns (e.g. `shop_l=DE` and `shop_r=DE` select the same shop)
            conditions = {identifier_name(*named, "filter_name")[1] for named in selecting}
            if len(conditions) > 1:
                self.identifier = f"{names[0][1]} vs {names[1][1]}"

    def source_tables(self) -> list[str]:
        """Return the left and right tables; `table` is only a label for both."""
        return [self.left_table, self.right_table]

    def identifier_sides(self) -> list[tuple[str, dict[str, dict[str, Any]]]]:
        """Return the left table, whose day the check is of, with its filters: whose values an `each` finds.

        Not the right one's, e.g. a dimension table's every shop, which would each be a result of missing data.
        """
        return [(self.left_table, self.filters_left)]

    def cast_columns(self) -> list[str]:
        """Return no columns: a `cast` doesn't apply to the columns of two tables."""
        return []

    def remote_expressions(self, side: Literal["left", "right"], dialect: SqlDialect) -> list[str]:
        """Return the SQL of a side's columns or aggregate that its `remote_query` computes, in `dialect`'s SQL."""
        return [dialect.column(column) for column in self.side_columns(fetched=False)[0 if side == "left" else 1]]

    @abc.abstractmethod
    def side_columns(self, *, fetched: bool) -> tuple[list[str], list[str]]:
        """Return the columns the check reads from the left and the right table, but its filters' columns.

        With `fetched`, those the executor fetches, where `*` stands for all columns.
        """

    def remote_query(self, side: Literal["left", "right"], dialect: SqlDialect, table_ref: str) -> str:
        """Return the query of what the check reads of a side's table in another database, run there.

        In `dialect`'s SQL (its source's), with its filters; `table_ref` is how that source names the table.

        Raises:
            KoalityError: If the check type doesn't read tables in other databases.

        """
        msg = f"A {type(self).__name__} doesn't read a table in another database ({side}: {table_ref}, {dialect})"
        raise KoalityError(msg)

    def _remote(self, side: str) -> str | None:
        """Return the staged relation of a remote side's `remote_query`, if it was staged."""
        if side in self.remote_staged and self.remote_catalog:
            return staged_table_ref(self.remote_catalog, self.remote_staged[side])
        return None

    def compared_columns(self) -> tuple[list[str], list[str]]:
        """Return the columns of each table that the check's query compares with one another, in their order."""
        return [], []

    def staged_names(self) -> list[str]:
        """Return the names of `compared_columns` in the staged rows of a table in another database."""
        return []

    def _aligned(self, index: int, left: str, right: str) -> tuple[str, str] | None:
        """Return the pair `index` of `compared_columns` (SQL) to compare exactly, None as they are (`aligned`)."""
        return (
            aligned(left, self._pair_types[index][0], right, self._pair_types[index][1]) if self._pair_types else None
        )

    def read_column_types(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        type_of: Callable[[str, str], str | None] | None = None,
    ) -> None:
        """Look up the types also of the columns compared with one another (`compared_columns`)."""
        super().read_column_types(duckdb_client, type_of)
        sides = []
        for side, table, columns in zip(
            ("left", "right"),
            (self.left_table, self.right_table),
            self.compared_columns(),
            strict=True,
        ):
            remote = self._remote(side)
            if type_of is not None:
                # Staged by a run only, if in another database
                types = [None if side in self.remote_sides else type_of(table, column) for column in columns]
            elif remote is not None:
                types = [bound_type(duckdb_client, name, remote) for name in self.staged_names()]
            else:
                ref = self.table_ref(table)
                types = [bound_type(duckdb_client, self.in_memory_name(column, table), ref) for column in columns]
            sides.append(types)
        self._pair_types = list(zip(*sides, strict=True))

    def _remote_rows(self, remote: str) -> str:
        """Return the number of rows of a remote side's table, from its staged `remote_query` (`remote`)."""
        return f"(SELECT COUNT(*) FROM {remote})"

    def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], QueryError]:
        """Run the check's query, unless a side couldn't be read at its source (then its error)."""
        if self.remote_error is not None:
            msg = f"{self.remote_failure}: {self.remote_error}"
            raise CheckError(msg)
        return super()._check(duckdb_client, query)

    def _missing_rows(self, rows: list[tuple]) -> MissingRows | None:
        """Return the rows missing on the side the data-exists query's second column names: left, right or both.

        With rows on one side, e.g. a MatchRateCheck's match rate of an empty right table (0), the value is defined,
        which `missing_data: pass` compares with the thresholds as usual.
        """
        # A subclass's query may not say the side (one column, as before)
        if not rows or not rows[0][0] or len(rows[0]) < 2:  # noqa: PLR2004
            return super()._missing_rows(rows)
        empty_table, side = rows[0][:2]
        return MissingRows(empty_table, no_own_rows=side != "right", any_rows=side != "both")

    def _require_staged_data(self) -> None:
        """Also refuse a side in another database (`left_accessor`, `right_accessor`) that the executor didn't stage.

        The executor sets `remote_catalog` while it stages them, also when one fails (`remote_error`), and unsets it
        after the run.
        """
        super()._require_staged_data()
        if self.remote_sides and self.remote_catalog is None:
            accessors = [self.accessors[side] for side in self.remote_sides]
            self._refuse_unstaged(accessors, "neither left_accessor nor right_accessor")

    def find_empty_table(self, duckdb_client: duckdb.DuckDBPyConnection) -> MissingRows | None:
        """Check that both tables have rows, unless a side couldn't be read at its source: then that's its error."""
        self._require_staged_data()
        self.data_check_error = None
        if self.remote_error is not None:
            return None
        return super().find_empty_table(duckdb_client)

    def assemble_data_exists_query(self) -> str:
        """First checks left, then right table for data; a remote side's from its staged `remote_query`.

        Returns:
            Empty table name or empty string, and the side without rows (`left`, `right` or `both`, see
            `_missing_rows`), which tells them apart also with the same table on both sides

        """
        if self.remote_sides:
            counts = {}
            for side, table in (("left", self.left_table), ("right", self.right_table)):
                filters = self.filters_left if side == "left" else self.filters_right
                remote = self._remote(side)
                counts[side] = (
                    self._remote_rows(remote)
                    if remote
                    else f"(SELECT COUNT(*) FROM {self.table_ref(table)} {self._where(filters, table)})"
                )
            return f"""
        WITH counts AS (
            SELECT COALESCE({counts["left"]}, 0) AS left_counter, COALESCE({counts["right"]}, 0) AS right_counter
        )
        SELECT
            IF(
                left_counter > 0,
                IF(right_counter > 0, '', {sql_literal(self.right_table)}),
                {sql_literal(self.left_table)}
            ) AS empty_table,
            IF(left_counter > 0, 'right', IF(right_counter > 0, 'left', 'both')) AS empty_side
        FROM counts
        """
        return f"""
        WITH
        righty AS (
            SELECT
                COUNT(*) AS right_counter,
            FROM
                {self.table_ref(self.right_table)}
            {self._where(self.filters_right, self.right_table)}
        ),

        lefty AS (
            SELECT
                COUNT(*) AS left_counter,
            FROM
                {self.table_ref(self.left_table)}
            {self._where(self.filters_left, self.left_table)}
        )

        SELECT
            IF(
                (SELECT * FROM lefty) > 0,
                IF((SELECT * FROM righty) > 0, '', {sql_literal(self.right_table)}),
                {sql_literal(self.left_table)}
            ) AS empty_table,
            IF((SELECT * FROM lefty) > 0, 'right', IF((SELECT * FROM righty) > 0, 'left', 'both')) AS empty_side
        """


class MatchRateCheck(TwoTableCheck):
    """Checks the match rate between two tables after joining on specific columns.

    If left_join_columns (or right_join_columns) is defined, these columns will be
    used for joining the data. If not, join_columns will be used as fallback.

    Args:
        left_table: The table whose rows are matched, the left side of the join (e.g. "pdp_views", or
            "dataset.pdp_views" in BigQuery).
        right_table: The table they are matched against, the right side of the join (e.g. "skufeed_latest").
        check_column: Name of column to be checked (e.g., "product_number")
        join_columns: List of columns to join data on (e.g., ["PREDICTION_DATE", "product_number"])
        join_columns_left: List of columns of left table to join data on
                           (e.g., ["BQ_PARTITIONTIME", "productId"])
        join_columns_right: List of columns of right table to join data on
                            (e.g., ["PREDICTION_DATE", "product_number"])
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this.
        filters_left: Filters for the left table only, applied on top of `filters`.
        filters_right: Filters for the right table only, applied on top of `filters`.

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck].
    Further keyword options (e.g. `filters`, applied to both tables): see [`CheckOptions`][koality.checks.CheckOptions].

    Example:
        ```python
        from koality.checks import MatchRateCheck

        MatchRateCheck(
            database_accessor="",
            database_provider=None,
            left_table="pdp_views",
            right_table="skufeed_latest",
            join_columns_left=["DATE", "product_number_v2"],
            join_columns_right=["DATE", "product_number"],
            check_column="product_number",
            filters={
                "identifier": {"column": "shop_code", "value": "SHOP01", "type": "identifier"},
                "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
            },
            filters_left={
                "status": {"column": "order_status", "value": "completed"},
            },
            filters_right={
                "active": {"column": "is_active", "value": True},
            },
        )
        ```

    """

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        left_table: str,
        right_table: str,
        check_column: str,
        join_columns: list[str] | None = None,
        join_columns_left: list[str] | None = None,
        join_columns_right: list[str] | None = None,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        filters_left: dict[str, Any] | None = None,
        filters_right: dict[str, Any] | None = None,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the match rate check."""
        if not (join_columns or (join_columns_left and join_columns_right)):
            msg = "No join_columns was provided. Use either join_columns or join_columns_left and join_columns_right"
            raise KoalityError(msg)

        # mypy typing does not understand that None is not possible, thus, we
        # add `or []`
        self.join_columns_left: list[str] = join_columns_left or join_columns or []
        self.join_columns_right: list[str] = join_columns_right or join_columns or []

        if not self.join_columns_right or not self.join_columns_left:
            msg = "No join_columns was provided. Use join_columns, join_columns_left, and/or join_columns_right"
            raise KoalityError(msg)

        if len(self.join_columns_left) != len(self.join_columns_right):
            msg = (
                f"join_columns_left and join_columns_right need to have equal length"
                f" ({len(self.join_columns_left)} vs. {len(self.join_columns_right)})."
            )
            raise KoalityError(msg)

        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            left_table=left_table,
            right_table=right_table,
            table=f"{left_table}_JOIN_{right_table}",
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            filters_left=filters_left,
            filters_right=filters_right,
            **options,
        )

    def side_columns(self, *, fetched: bool) -> tuple[list[str], list[str]]:  # noqa: ARG002
        """Return the join columns of each table; not the check_column, which only names the result."""
        return list(self.join_columns_left), list(self.join_columns_right)

    def compared_columns(self) -> tuple[list[str], list[str]]:
        """Return the join columns."""
        return self.join_columns_left, self.join_columns_right

    def assemble_name(self) -> str:
        """Return the check name for match rate."""
        return f"{column_name_part(self.check_column)}_matchrate"

    def assemble_query(self) -> str:
        """Assemble the SQL query for calculating match rate between tables."""
        # The right table's join columns under fixed names, joined to the left table's by their names in memory
        # (a struct field fetched flattened, `meta_shop`, else as written, `meta.shop`), whatever their names
        # (https://github.com/ottogroup/koality/issues/293)
        pairs = []
        # An expression of the left table's columns, computed in `lefty`, whose columns may have the names of `righty`'s
        computed = []
        for index, columns in enumerate(zip(self.join_columns_left, self.join_columns_right, strict=True)):
            left = self.in_memory_name(columns[0], self.left_table)
            path = is_column_path(left)
            left = f"lefty.{left}" if path else left
            right = self.in_memory_name(columns[1], self.right_table)
            left, right = self._aligned(index, left, right) or (left, right)
            if not path:
                computed.append(f",\n                    {left} AS koality_left_{index}")
                left = f"lefty.koality_left_{index}"
            pairs.append((left, right))
        right_column_statement = ",\n    ".join(
            f"{right} AS koality_join_{index}" for index, (_, right) in enumerate(pairs)
        )
        join_on_statement = "\n    AND\n    ".join(
            f"{left} = righty.koality_join_{index}" for index, (left, _) in enumerate(pairs)
        )

        return f"""
        WITH
            righty AS (
                SELECT DISTINCT
                    {right_column_statement},
                    TRUE AS in_right_table
                FROM
                    {self.table_ref(self.right_table)}
                {self._where(self.filters_right, self.right_table)}
            ),
            lefty AS (
                SELECT
                    *{"".join(computed)}
                FROM
                    {self.table_ref(self.left_table)}
                {self._where(self.filters_left, self.left_table)}
            )

            SELECT
                CASE
                    WHEN COUNT(*) = 0 THEN 0.0
                    ELSE COUNTIF(righty.in_right_table IS TRUE) * 1e0 / COUNT(*)
                END AS {self.name}
            FROM
                lefty
            LEFT JOIN
                righty
            ON
                {join_on_statement}
        """


def _skeleton(aggregate: str, *, backslash_escapes: bool, lexer: str | None = None) -> str:
    """Return `aggregate`'s code, of its length: a literal's or placeholder's characters as `x`, a comment's blank."""
    return "".join(
        " " * len(text)
        if kind == "comment"
        else text
        if kind == "code" and not text.startswith("{column:")
        else "x" * len(text)
        for kind, text in _sql_parts(aggregate, backslash_escapes=backslash_escapes, lexer=lexer)
    )


def _closing(skeleton: str, opening: int) -> int | None:
    """Return the position after the parenthesis that closes the one at `opening`, None without one."""
    depth = 0
    for position in range(opening, len(skeleton)):
        depth += {"(": 1, ")": -1}.get(skeleton[position], 0)
        if depth == 0:
            return position + 1
    return None


#: A type of numbers, as DuckDB or another source names it, e.g. `DECIMAL(10, 2)` or BigQuery's `FLOAT64`
_NUMBER_TYPE = (
    r"(U?(TINY|SMALL|BIG|HUGE)?INT(EGER)?\d*|DOUBLE|FLOAT\d*|REAL|DEC(IMAL)?|(BIG)?NUMERIC|BIGNUM|NUMBER|LONG|SHORT)\b"
)


#: An opening parenthesis, also of a COALESCE, IFNULL or NULLIF, that isn't another function's
_VALUE_OF = re.compile(r"(\b(?:COALESCE|IFNULL|NULLIF)\s*|(?<!\w)(?<!\w\s))\($", re.IGNORECASE)


class _Extreme(NamedTuple):
    """A MIN or MAX call in an aggregate: its `function`, `value` (SQL), position and FILTER's condition (or "")."""

    function: Literal["MIN", "MAX"]
    value: str
    start: int
    end: int
    where: str


def _extremes_read_as_numbers(aggregate: str, *, whole: bool = False) -> list[_Extreme]:
    """Return the function and value (SQL) of each MIN and MAX in `aggregate` that it reads as a number if it's text.

    One that is the `whole` aggregate, whose value the check reads as a number, or cast to a number, also as the first
    value of a COALESCE, IFNULL or NULLIF; not one that another function or operator takes as text, e.g.
    `length(MAX(x))`, nor a subquery's, which may read another table (https://github.com/ottogroup/koality/issues/837).

    >>> [extreme[:2] for extreme in _extremes_read_as_numbers("max(DISTINCT x) FILTER (WHERE y)")]
    [('MAX', 'x')]
    >>> _extremes_read_as_numbers("length(MAX(x))")
    []
    >>> aggregate = "CAST(COALESCE(MAX(x), '0') AS INT) - MIN(z)::DOUBLE + epoch(MIN(d)::TIMESTAMP)"
    >>> [(extreme.value, aggregate[extreme.start : extreme.end]) for extreme in _extremes_read_as_numbers(aggregate)]
    [('x', 'MAX(x)'), ('z', 'MIN(z)')]
    """
    skeleton = _skeleton(aggregate, backslash_escapes=False)
    for subquery in re.finditer(r"\(\s*(SELECT|WITH|FROM)\b", skeleton, re.IGNORECASE):
        end = _closing(skeleton, subquery.start()) or len(skeleton)
        skeleton = skeleton[: subquery.start()] + "x" * (end - subquery.start()) + skeleton[end:]
    found = []
    for call in re.finditer(r"\b(MIN|MAX)\s*\(", skeleton, re.IGNORECASE):
        start, end = call.start(), _closing(skeleton, call.end() - 1)
        if end is None:
            continue
        call_end = end
        value = _without_keyword(aggregate[call.end() : end - 1], "DISTINCT|ALL")
        where = ""
        if filtered := re.match(r"\s*FILTER\s*\(", skeleton[end:], re.IGNORECASE):
            opening = end + filtered.end()
            end = _closing(skeleton, opening - 1) or end
            where = _without_keyword(aggregate[opening : end - 1], "WHERE")
        # In the parentheses and e.g. COALESCEs it is the (first) value of
        while (outer := _VALUE_OF.search(skeleton[:start].rstrip())) and re.match(
            r"\s*[,)]" if outer[1] else r"\s*\)",
            skeleton[end:],
        ):
            start, end = outer.start(), _closing(skeleton, outer.end() - 1) or len(skeleton)
        before, after = skeleton[:start], skeleton[end:]
        if (
            (not before.strip() and not after.strip())
            or (not whole and re.match(rf"\s*::\s*{_NUMBER_TYPE}", after, re.IGNORECASE))
            or (
                not whole
                and re.search(r"\b(TRY_|SAFE_)?CAST\s*\(\s*$", before, re.IGNORECASE)
                and re.match(rf"\s*AS\s+{_NUMBER_TYPE}", after, re.IGNORECASE)
            )
        ):
            function = "MIN" if call[1].upper() == "MIN" else "MAX"
            found.append(_Extreme(function, value, call.start(), call_end, where))
    return found


def _without_keyword(sql: str, keyword: str) -> str:
    """Return `sql` without its comments, which end at their line, and the `keyword` (a pattern) it starts with."""
    parts = _sql_parts(sql, backslash_escapes=False)
    code = "".join(" " if kind == "comment" else text for kind, text in parts)
    return re.sub(rf"^\s*({keyword})\b", "", code, flags=re.IGNORECASE).strip()


def _by_numbers(
    aggregate: str,
    type_of: Callable[[str], str | None],
    kinds_of: KindsOf | None = None,
) -> tuple[str, str, str | None]:
    """Return a ReconciliationCheck's `aggregate` with a VARIANT's numbers read as such (`koality.variant`).

    By its values' `type_of` and `kinds_of`. And as one SUM or AVG of DOUBLEs, if it is one, for its `_scale`; and
    whether it's exact (`exact_total`).
    """
    cast = "cast it in the aggregate, e.g. SUM(CAST(x AS DOUBLE)),"
    if (typed := by_type(aggregate, type_of, cast, kinds_of)) is not None:
        return typed, typed, None
    if not parses(aggregate):
        aggregate = _with_numeric_extremes(aggregate, type_of)
        return aggregate, aggregate, None
    extremes = [(found.function, found.value) for found in _extremes_read_as_numbers(aggregate)]
    read = functools.partial(reads_numbers, aggregate, type_of, cast, kinds_of=kinds_of, extremes=extremes)
    if (exact := read()) == aggregate:
        # Of no VARIANT column, but e.g. of a MAP's VARIANTs
        aggregate = _with_numeric_extremes(aggregate, type_of)
        return aggregate, aggregate, None
    return exact, read(exact=False), exact_total(aggregate, type_of, cast, kinds_of)


def _with_numeric_extremes(aggregate: str, type_of: Callable[[str], str | None]) -> str:
    """Return `aggregate` with each MIN and MAX of a VARIANT it reads as a number by its numbers (`extreme`).

    By the type of its value (`type_of`), which DuckDB would order by its values' types
    (https://github.com/ottogroup/koality/issues/850).

    >>> _with_numeric_extremes("MAX(x) FILTER (WHERE y)", {"x": "INTEGER"}.get)
    'MAX(x) FILTER (WHERE y)'
    >>> found = _with_numeric_extremes("MAX(v /* all */) FILTER (WHERE y)", {"v": "VARIANT"}.get)
    >>> found.startswith("MAX_BY("), ", CASE WHEN (y) THEN CASE WHEN v" in found
    (True, True)
    """
    for found in reversed(_extremes_read_as_numbers(aggregate)):
        if type_of(found.value) == "VARIANT":
            cast = f"cast it in the aggregate, e.g. {found.function}(CAST({found.value} AS DOUBLE)),"
            by_number = extreme(found.function, found.value, "VARIANT", cast, found.where)
            aggregate = f"{aggregate[: found.start]}{by_number}{aggregate[found.end :]}"
    return aggregate


class ReconciliationCheck(TwoTableCheck):
    """Check the difference of an aggregate between two tables, e.g. a load's target against its source.

    `aggregate` (e.g. `COUNT(*)` or `SUM(amount)`, in DuckDB's SQL) is computed on each table's rows, those of its
    filters, and the value is the difference of the right one from the left one: relative, `(right - left) / |left|`
    (0 if both are 0, NULL if only the left one is, which fails), or absolute, `right - left`. A NULL aggregate (e.g.
    the SUM of no values) also gives NULL. If an aggregate is a DOUBLE or FLOAT (e.g. a SUM of DOUBLEs, which depends on
    the rows' order), a relative difference up to 1e-12 of the larger aggregate is 0, as floating-point error; that of
    exact aggregates (e.g. COUNTs and DECIMAL SUMs) is as it is. The absolute difference isn't rounded, so that of
    DOUBLEs needs a tolerance (https://github.com/ottogroup/koality/issues/644). Of an aggregate that is one `SUM(x)`
    or `AVG(x)`, a difference within the rounding error the sides' sums can carry is 0 too: (n - 1) * 2^-53 of each
    side's `SUM(ABS(x))` (`AVG(ABS(x))`) of its n summed values, at most 1e-12 of it; so DOUBLEs netting to about 0
    differ by 0 (https://github.com/ottogroup/koality/issues/676).

    Args:
        left_table: The table compared against, e.g. the source (e.g. "staging.orders").
        right_table: The table compared, e.g. the target (e.g. "mart.orders").
        name: The metric's name in the results, a SQL identifier (e.g. "orders_amount_difference").
        aggregate: The aggregate of the left table's rows, and of the right table's without `aggregate_right`;
            `{column:info.shop}` stands for a column as in a [`CustomSqlCheck`][koality.checks.CustomSqlCheck].
        lower_threshold: The check fails if the difference is below this.
        upper_threshold: The check fails if the difference is above this.
        aggregate_right: The right table's aggregate, if it differs (e.g. other column names).
        difference: "relative" (default) or "absolute".
        columns_left: With a `database_accessor`, the columns `aggregate` reads from the left table, which are fetched
            (with the filters' columns); all columns by default.
        columns_right: Likewise for the right table.
        check_column: The column the results show (optional; the aggregates don't use it).
        filters_left: Filters for the left table only, merged into `filters` (the shared ones) by name.
        filters_right: Filters for the right table only.
        left_accessor: The attached database the left table is read from, if not `database_accessor` (e.g. "pg" for a
            Postgres source): its aggregate is then computed there, in its SQL, and its rows aren't fetched
            (https://github.com/ottogroup/koality/issues/370); but where it compares text by a collation (e.g. SQL
            Server), with a text filter, on its rows fetched from there (`executor.remote_fetch`).
        right_accessor: Likewise for the right table.

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck]; the
    tables are read through it unless `left_accessor` or `right_accessor` names another. Further keyword options: see
    [`CheckOptions`][koality.checks.CheckOptions].

    Example:
        ```python
        from koality.checks import ReconciliationCheck

        ReconciliationCheck(
            database_accessor="",
            database_provider=None,
            left_table="staging_orders",
            right_table="orders",
            name="orders_amount_difference",
            aggregate="SUM(amount)",
            lower_threshold=-0.001,
            upper_threshold=0.001,
            filters={"date": {"column": "order_date", "value": "2024-01-31", "type": "date"}},
        )
        ```

    """

    DIFFERENCES: ClassVar[tuple[str, ...]] = ("relative", "absolute")
    #: A relative difference of DOUBLE aggregates up to this is floating-point error, 0: about 4500 times a DOUBLE's
    #: precision
    FLOAT_TOLERANCE: ClassVar[str] = "1e-12"
    #: A DOUBLE's unit roundoff, 2^-53: a sum of n values carries at most (n - 1) times it of their absolute values
    UNIT_ROUNDOFF: ClassVar[str] = "1.1102230246251565e-16"
    remote_action: ClassVar[str] = "compute the aggregate of"
    remote_result: ClassVar[str] = "aggregate"
    remote_failure: ClassVar[str] = "an aggregate couldn't be computed at its source"
    #: Without rows on the left, the right one's aggregate may still differ, e.g. a COUNT(*) (see `missing_data`)
    value_without_rows = True
    #: Aggregates that differ in their last digits show apart (https://github.com/ottogroup/koality/issues/644)
    exact_diagnostics = True

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        left_table: str,
        right_table: str,
        name: str,
        aggregate: str,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        aggregate_right: str | None = None,
        difference: Literal["relative", "absolute"] = "relative",
        columns_left: list[str] | None = None,
        columns_right: list[str] | None = None,
        check_column: str | None = None,
        filters_left: dict[str, Any] | None = None,
        filters_right: dict[str, Any] | None = None,
        left_accessor: str | None = None,
        right_accessor: str | None = None,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the reconciliation check."""
        if not CustomSqlCheck.NAME_PATTERN.fullmatch(name):
            msg = f"name must be a SQL identifier (letters, digits and underscores), not {name!r}"
            raise KoalityError(msg)
        if name in CustomSqlCheck.RESERVED_NAMES:
            msg = f"name can't be {name!r}, the metric name of missing data"
            raise KoalityError(msg)
        if options.get("metric_name") is not None:
            msg = "a ReconciliationCheck's metric name is its name; set name instead of metric_name"
            raise KoalityError(msg)
        if difference not in self.DIFFERENCES:
            msg = f'difference must be "relative" or "absolute", not {difference!r}'
            raise KoalityError(msg)
        self.aggregate = self._aggregate(aggregate, "aggregate")
        self.aggregate_right = (
            self._aggregate(aggregate_right, "aggregate_right") if aggregate_right is not None else None
        )
        self.metric_name = name
        self.difference = difference
        self.columns_left = list(columns_left) if columns_left else None
        self.columns_right = list(columns_right) if columns_right else None
        #: Set by the executor: a remote side's `text_order_error` at its source, which is then the check's own error
        self.text_order_errors: dict[str, CheckError] = {}
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            left_table=left_table,
            right_table=right_table,
            table=f"{left_table}_VS_{right_table}",
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            filters_left=filters_left,
            filters_right=filters_right,
            left_accessor=left_accessor,
            right_accessor=right_accessor,
            **options,
        )

    def remote_expressions(self, side: Literal["left", "right"], dialect: SqlDialect) -> list[str]:
        """Return a side's aggregate, its placeholders' columns named in `dialect`'s SQL."""
        aggregate = self.aggregate if side == "left" else self.aggregate_right or self.aggregate
        # Also a semicolon only the source's reading finds trailing, e.g. before BigQuery's `# comment`
        # (https://github.com/ottogroup/koality/issues/472)
        lexer = dialect.sql_lexer
        aggregate = strip_trailing_semicolons(aggregate, backslash_escapes=dialect.backslash_escapes, lexer=lexer)
        return [
            _with_columns(aggregate, dialect.operand, backslash_escapes=dialect.backslash_escapes, lexer=lexer),
        ]

    def text_order_error(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        side: Literal["left", "right"],
        aggregate: str,
        table_ref: str,
    ) -> CheckError | None:
        """Return the error of a side's `aggregate` that reads the MIN or MAX of text as a number; None without one.

        By the types of their values (bound in DuckDB, where the aggregate runs on `table_ref`), e.g. of `MAX(x)` or
        `CAST(MIN(x) AS DOUBLE)`, not of one used otherwise, e.g. `epoch(MAX(x)::TIMESTAMP)`
        (https://github.com/ottogroup/koality/issues/837).
        """
        for found in _extremes_read_as_numbers(aggregate):
            type_ = self.column_type(duckdb_client, found.value, table_ref)
            if type_ is not None and (_is_text_type(type_) or _misorder(type_) is not None):
                return self.extreme_error(side, found.function, found.value, type_)
        return None

    def extreme_error(self, side: str, function: str, value: str, type_: str) -> CheckError:
        """Return the error of reading `function` (MIN or MAX) of a side's text (or UNION, BIT) `value` as a number."""
        table = self.left_table if side == "left" else self.right_table
        if (why := _misorder(type_)) is not None:
            return CheckError(
                f"{function} of {table} reads {value}, which is {type_}, {why}: convert it in the aggregate",
            )
        return CheckError(
            f"{function} of {table} reads {value}, which is {type_}, {_TEXT_ORDER}: cast it in the aggregate to "
            f"compare its values as numbers, e.g. {function}(CAST({value} AS DOUBLE))",
        )

    def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], QueryError]:
        """Run the query, but for a side whose aggregate reads the MIN or MAX of text as a number.

        Raises:
            CheckError: If a side's does, naming the type and the cast (`text_order_error`).

        """
        sides: tuple[Literal["left", "right"], ...] = ("left", "right")
        for side in sides if self.remote_error is None else ():
            if side in self.text_order_errors:
                raise self.text_order_errors[side]
            table = self.left_table if side == "left" else self.right_table
            if self._remote(side):
                # Read by the executor
                continue
            aggregate = self.aggregate if side == "left" else self.aggregate_right or self.aggregate
            aggregate = self._in_memory_sql(aggregate, table)
            if error := self.text_order_error(duckdb_client, side, aggregate, self.table_ref(table)):
                raise error
        return super()._check(duckdb_client, query)

    def read_column_types(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        type_of: Callable[[str, str], str | None] | None = None,
    ) -> None:
        """Look up the types also of what the aggregates compare and calculate with."""
        super().read_column_types(duckdb_client, type_of)
        for side, table, aggregate, filters in (
            ("left", self.left_table, self.aggregate, self.filters_left),
            ("right", self.right_table, self.aggregate_right or self.aggregate, self.filters_right),
        ):
            # Computed at its source, by the types there (`remote_query`)
            if side in self.remote_sides:
                continue
            kinds_of = self._kinds_of(side, f"{self.table_ref(table)} {self._where(filters, table)}")
            with self._types_of_sql(duckdb_client, table, aggregate, type_of) as read:
                _by_numbers(self._in_memory_sql(aggregate, table), read, kinds_of)

    def _in_memory_sql(self, sql: str, table: str) -> str:
        """Return `sql` with its `{column:...}` placeholders replaced with the names of `table`'s columns in memory."""
        return _with_columns(sql, lambda column: self.in_memory_name(column, table), backslash_escapes=False)

    def remote_query(self, side: Literal["left", "right"], dialect: SqlDialect, table_ref: str) -> str:
        """Return the query of a side's rows (`koality_rows`), aggregate (`koality_value`) and `_scale` at its source.

        The `_scale` as `koality_scale` and `koality_summed`.

        In `dialect`'s SQL (its source's), with its filters; `table_ref` is how that source names the table.
        """
        (aggregate,) = self.remote_expressions(side, dialect)
        filters = self.filters_left if side == "left" else self.filters_right
        where = self.assemble_where_statement(filters, strip_dotted_columns=False, dialect=dialect)
        kinds_of = self._kinds_of(side, f"{table_ref} {where}")
        aggregate, scaled, exact = _by_numbers(aggregate, dialect.type_of, kinds_of)
        scale, summed = self._scale(scaled, dialect)
        scale = self._scale_unless(exact, scale)
        # The aggregate on lines of its own: a trailing comment in it ends at its line
        return f"""
        SELECT
            COUNT(*) AS koality_rows,
            (
{aggregate}
            ) AS koality_value,
            (
{scale}
            ) AS koality_scale,
            (
{summed}
            ) AS koality_summed
        FROM
            {table_ref}
        {where}
        """

    def _remote_rows(self, remote: str) -> str:
        """Return the number of rows of a remote side's table, staged with its aggregate (`koality_rows`)."""
        return f"(SELECT koality_rows FROM {remote})"

    @staticmethod
    def _magnitude(aggregate: str, dialect: SqlDialect) -> tuple[str, str] | None:
        """Return the function (SUM or AVG) and `dialect.magnitude` of the values of an `aggregate` that is one of them.

        None of another aggregate, e.g. `COUNT(*)`, `SUM(DISTINCT x)`, `SUM(x) FILTER (...)` or `SUM(a) - SUM(b)`, or
        if `dialect` has no magnitude (https://github.com/ottogroup/koality/issues/676).
        """
        skeleton = _skeleton(aggregate, backslash_escapes=dialect.backslash_escapes, lexer=dialect.sql_lexer)
        if (call := re.match(r"\s*(SUM|AVG)\s*\(", skeleton, re.IGNORECASE)) is None:
            return None
        depth, end, top = 0, None, []
        for position in range(call.end() - 1, len(skeleton)):
            depth += {"(": 1, ")": -1}.get(skeleton[position], 0)
            if depth == 0:
                end = position
                break
            top.append(skeleton[position] if depth == 1 else " ")
        argument = "".join(top[1:])
        if (
            end is None
            or skeleton[end + 1 :].strip()
            or not argument.strip()
            or "," in argument
            # A modifier of the aggregate, e.g. BigQuery's `HAVING MAX d`, isn't part of a value
            or re.match(r"\s*(DISTINCT|ALL)\b", argument, re.IGNORECASE)
            or re.search(r"\b(ORDER\s+BY|(IGNORE|RESPECT)\s+NULLS|HAVING\s+(MAX|MIN)|LIMIT)\b", argument, re.IGNORECASE)
        ):
            return None
        magnitude = dialect.magnitude(f"({aggregate[call.end() : end]})")
        return None if magnitude is None else (call.group(1).upper(), magnitude)

    def _scale(self, aggregate: str, dialect: SqlDialect) -> tuple[str, str]:
        """Return the SUM (AVG) of the absolute values `aggregate` sums (averages), and how many aren't 0.

        What a DOUBLE one's rounding error is relative to, e.g. `SUM(ABS(x))` of `SUM(x)` (`_magnitude`); NULLs for a
        relative difference without one or for an absolute difference.
        """
        found = self._magnitude(aggregate, dialect) if self.difference == "relative" else None
        if found is None:
            return "NULL", "NULL"
        function, magnitude = found
        return f"{function}({magnitude})", f"COUNT(NULLIF({magnitude}, 0))"

    def _scale_unless(self, exact: str | None, scale: str) -> str:
        """Return `scale`, or -inf if the aggregate is `exact` (SQL), though a DOUBLE: a sum of a VARIANT's integers."""
        return (
            scale
            if exact is None or self.difference != "relative"
            else f"CASE WHEN {exact} THEN CAST('-inf' AS DOUBLE) ELSE {scale} END"
        )

    @staticmethod
    def _aggregate(aggregate: str, option: str) -> str:
        """Return `aggregate` without a trailing semicolon; a KoalityError if it's blank or names a blank column."""
        aggregate = strip_trailing_semicolons(aggregate)
        if not aggregate:
            msg = f"{option} can't be blank; write a SQL aggregate, e.g. COUNT(*) or SUM(amount)"
            raise KoalityError(msg)
        if any(not column.strip() for column in CustomSqlCheck.COLUMN_PLACEHOLDER.findall(sql_code(aggregate))):
            msg = f"{option} names a blank column as {{column:}}; name one, e.g. {{column:info.shop}}"
            raise KoalityError(msg)
        return aggregate

    def placeholder_columns(self, side: Literal["left", "right"]) -> list[str]:
        """Return the columns a side's aggregate names as `{column:...}`, which the executor fetches as well."""
        aggregate = self.aggregate if side == "left" else self.aggregate_right or self.aggregate
        placeholders = CustomSqlCheck.COLUMN_PLACEHOLDER.findall(sql_code(aggregate))
        return list(dict.fromkeys(column.strip() for column in placeholders))

    def side_columns(self, *, fetched: bool) -> tuple[list[str], list[str]]:
        """Return each table's `columns_left`/`columns_right` (fetched without them: all) and its placeholders'."""
        every = ["*"] if fetched else []
        return (
            [*(self.columns_left or every), *self.placeholder_columns("left")],
            [*(self.columns_right or every), *self.placeholder_columns("right")],
        )

    def assemble_name(self) -> str:
        """Return the configured metric name."""
        return self.metric_name

    def _side(self, side: Literal["left", "right"]) -> str:
        """Return the query of a side's aggregate, `koality_value`, on its table's rows (or staged at its source).

        And `koality_inexact`: whether it is a floating-point number (DOUBLE or FLOAT), with floating-point error,
        rather than an exact one (e.g. a COUNT or a DECIMAL SUM); and `koality_error`, the most rounding error a SUM
        (AVG) of its `koality_summed` values (not 0) whose absolute values sum (average) to its `_scale` can carry,
        (n - 1) * 2^-53 of that, at most `FLOAT_TOLERANCE` of it; NULL without a scale, or of an exact aggregate
        (https://github.com/ottogroup/koality/issues/676).
        """
        # TRY_CAST: a source may stage a NULL without a scale as text (e.g. Snowflake's)
        scale = "TRY_CAST(koality_scale AS DOUBLE)"
        inexact = "typeof(koality_value) IN ('DOUBLE', 'FLOAT')"
        # With a scale of `_scale_unless` there's no such error
        unless_exact = f"{inexact} AND COALESCE({scale}, 0) >= 0"
        summed = "TRY_CAST(koality_summed AS BIGINT)"
        bound = f"LEAST(GREATEST({summed} - 1, 0) * {self.UNIT_ROUNDOFF}, {self.FLOAT_TOLERANCE})"
        error = f"IF({inexact} AND isfinite({scale}), {bound} * {scale}, NULL) AS koality_error"
        if remote := self._remote(side):
            return f"""
                SELECT
                    CAST(koality_value AS DOUBLE) AS koality_value,
                    {unless_exact} AS koality_inexact,
                    {error}
                FROM
                    {remote}"""
        table = self.left_table if side == "left" else self.right_table
        aggregate = self.aggregate if side == "left" else self.aggregate_right or self.aggregate
        filters = self.filters_left if side == "left" else self.filters_right
        in_memory = self._in_memory_sql(aggregate, table)
        type_of, kinds_of = self.in_memory_dialect(table).type_of, self._kinds_of(side)
        by_numbers, scale_of, exact = _by_numbers(in_memory, type_of, kinds_of)
        scaled = self._scale(aggregate if by_numbers == in_memory else scale_of, DUCKDB_DIALECT)
        magnitude, summed = (self._in_memory_sql(sql, table) for sql in scaled)
        aggregate, magnitude = by_numbers, self._scale_unless(exact, magnitude)
        # On lines of its own: a trailing comment in the aggregate ends at its line. As a scalar subquery: DuckDB
        # rejects more than one row (e.g. of a column that isn't aggregated) instead of comparing an arbitrary one
        return f"""
                SELECT
                    CAST(koality_value AS DOUBLE) AS koality_value,
                    {inexact if exact is None else unless_exact} AS koality_inexact,
                    {error}
                FROM (
                    SELECT koality_side.* FROM (SELECT (
                        SELECT
                            struct_pack(
                                koality_summed := (
{summed}
                                ),
                                koality_value := (
{aggregate}
                                ),
                                koality_scale := (
{magnitude}
                                )
                            )
                        FROM
                            {self.table_ref(table)}
                        {self._where(filters, table)}
                    ) AS koality_side)
                )"""

    def assemble_query(self) -> str:
        """Return the difference of the right table's aggregate from the left one's (relative or absolute)."""
        if self.difference == "absolute":
            value = "righty.koality_value - lefty.koality_value"
        else:
            # 0 within floating-point error of a DOUBLE aggregate, e.g. of the same DOUBLEs summed in another order;
            # exact aggregates (e.g. COUNTs, DECIMAL SUMs) as they are (https://github.com/ottogroup/koality/issues/644)
            # Or within the rounding error the sides' sums can carry (`koality_error`), so also of DOUBLEs that net
            # to about 0 (https://github.com/ottogroup/koality/issues/676)
            value = f"""CASE
                    WHEN (lefty.koality_inexact OR righty.koality_inexact)
                        AND isfinite(lefty.koality_value) AND isfinite(righty.koality_value)
                        AND ABS(righty.koality_value - lefty.koality_value)
                        <= GREATEST(
                            {self.FLOAT_TOLERANCE} * GREATEST(ABS(lefty.koality_value), ABS(righty.koality_value)),
                            COALESCE(lefty.koality_error, 0) + COALESCE(righty.koality_error, 0)
                        )
                        THEN 0.0
                    WHEN lefty.koality_value = 0 THEN IF(righty.koality_value = 0, 0.0, NULL)
                    ELSE (righty.koality_value - lefty.koality_value) / ABS(lefty.koality_value)
                END"""
        return f"""
        WITH
            lefty AS ({self._side("left")}
            ),
            righty AS ({self._side("right")}
            )
        SELECT
            {value} AS {self.name}
        FROM
            lefty, righty
        """

    def diagnostics_query(self) -> tuple[str, str]:
        """Return the two aggregates, `left` and `right`."""
        return (
            "The left (right) aggregate",
            f"""
        WITH
            lefty AS ({self._side("left")}
            ),
            righty AS ({self._side("right")}
            )
        SELECT
            lefty.koality_value AS "left",
            righty.koality_value AS "right"
        FROM
            lefty, righty
        """,
        )


def _unique_columns(columns: list[str]) -> list[str]:
    """Return `columns` without a repeated one, each as first written, compared as DuckDB compares names."""
    unique: dict[str, str] = {}
    for column in columns:
        unique.setdefault(_column_key(str(column)), column)
    return list(unique.values())


class RowDiffCheck(TwoTableCheck):
    """Check the share of keys whose rows differ between two tables, e.g. a migrated or loaded table and its source.

    Each table's rows (those of its filters) are joined on `join_columns`, and a key whose rows differ in a column of
    `compare_columns` differs; values are compared NULL-safe (`IS DISTINCT FROM`, so a NULL equals a NULL). The value
    is the share of the differing keys among the keys in both tables, or with `count_missing`, among the keys of
    either table, of which one in only one table differs too; NULL without such a key, which fails. It isn't rounded,
    so that a single differing key of many crosses an `upper_threshold` of 0. A key with several rows in a table
    differs unless each of them equals each of the other table's (a DuplicateCheck finds such keys), and a key with a
    NULL matches none: each of its rows is a key of its own, in one table (https://github.com/ottogroup/koality/issues/454).

    Args:
        left_table: The table compared against, e.g. the source (e.g. "staging.orders").
        right_table: The table compared, e.g. the target (e.g. "mart.orders").
        join_columns: The columns identifying a row, in both tables (e.g. `["order_id"]`).
        compare_columns: The columns compared, in both tables (e.g. `["status", "amount"]`).
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this, e.g. 0 for no differing key.
        count_missing: Whether the keys in only one of the tables count, as differing (by default, a
            [`MatchRateCheck`][koality.checks.MatchRateCheck] counts them).
        check_column: The column the results show (optional; the check doesn't use it).
        filters_left: Filters for the left table only, merged into `filters` (the shared ones) by name.
        filters_right: Filters for the right table only.
        left_accessor: The attached database the left table is read from, if not `database_accessor` (e.g. "pg" for a
            Postgres source): its rows' join and compared columns are then read there, with its filters, and staged.
        right_accessor: Likewise for the right table.

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck].
    Further keyword options: see [`CheckOptions`][koality.checks.CheckOptions].

    Example:
        ```python
        from koality.checks import RowDiffCheck

        RowDiffCheck(
            database_accessor="",
            database_provider=None,
            left_table="staging_orders",
            right_table="orders",
            join_columns=["order_id"],
            compare_columns=["status", "amount"],
            upper_threshold=0,
            filters={"date": {"column": "order_date", "value": "2024-01-31", "type": "date"}},
        )
        ```

    """

    #: Without rows on the left, the right one's keys are still missing there (see `missing_data`)
    value_without_rows = True

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        left_table: str,
        right_table: str,
        join_columns: list[str],
        compare_columns: list[str],
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        count_missing: bool = False,
        check_column: str | None = None,
        filters_left: dict[str, Any] | None = None,
        filters_right: dict[str, Any] | None = None,
        left_accessor: str | None = None,
        right_accessor: str | None = None,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the row diff check."""
        # Each column once, as DuckDB names it (`Id` and `id` are one)
        self.join_columns = _unique_columns(join_columns or [])
        self.compare_columns = _unique_columns(compare_columns or [])
        if any(not str(column).strip() for column in [*self.join_columns, *self.compare_columns]):
            msg = "RowDiffCheck's join_columns and compare_columns can't be blank"
            raise KoalityError(msg)
        if not self.join_columns or not self.compare_columns:
            msg = "RowDiffCheck needs join_columns (identifying a row) and compare_columns (compared)"
            raise KoalityError(msg)
        if joined := sorted(
            {_column_key(c) for c in self.join_columns} & {_column_key(c) for c in self.compare_columns},
        ):
            msg = f"compare_columns can't name a join column, which is equal in the rows it joins: {joined}"
            raise KoalityError(msg)
        self.count_missing = count_missing
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            left_table=left_table,
            right_table=right_table,
            table=f"{left_table}_VS_{right_table}",
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            filters_left=filters_left,
            filters_right=filters_right,
            left_accessor=left_accessor,
            right_accessor=right_accessor,
            **options,
        )

    def assemble_name(self) -> str:
        """Return the check name, `row_diff_ratio`."""
        return "row_diff_ratio"

    def side_columns(self, *, fetched: bool) -> tuple[list[str], list[str]]:  # noqa: ARG002
        """Return the join and compared columns, of each table."""
        columns = [*self.join_columns, *self.compare_columns]
        return columns, list(columns)

    def compared_columns(self) -> tuple[list[str], list[str]]:
        """Return the join and compared columns."""
        return self.side_columns(fetched=False)

    def staged_names(self) -> list[str]:
        """Return the names `_selected` gives the join and compared columns."""
        keys = [f"koality_key_{index}" for index in range(len(self.join_columns))]
        return [*keys, *(f"koality_value_{index}" for index in range(len(self.compare_columns)))]

    def _converted_key(self, index: int) -> str | None:
        """Return how the key column `index` of `pairs` is shown, if its two columns are converted to compare them.

        As the table has it whose column isn't text, JSON or a VARIANT, as text. Of a BIGINT and a DOUBLE, or the like,
        the number either table has: in a VARIANT, as no one type holds both.
        """
        left, right = f"lefty.koality_key_{index}", f"righty.koality_key_{index}"
        if self._aligned(index, left, right) is None:
            return None
        if is_exact_and_float(*self._pair_types[index]):
            return f"COALESCE(CAST({left} AS VARIANT), CAST({right} AS VARIANT))"
        ordered = (right, left) if converts_first(*self._pair_types[index]) else (left, right)
        return f"COALESCE({', '.join(f'CAST({key} AS VARCHAR)' for key in ordered)})"

    def _selected(self, name: Callable[[str], str], indent: int) -> str:
        """Return the join and compared columns, each named by `name`, as `koality_key_<i>` and `koality_value_<i>`."""
        return (",\n" + " " * indent).join(
            [
                *(f"{name(column)} AS koality_key_{index}" for index, column in enumerate(self.join_columns)),
                *(f"{name(column)} AS koality_value_{index}" for index, column in enumerate(self.compare_columns)),
            ],
        )

    def remote_query(self, side: Literal["left", "right"], dialect: SqlDialect, table_ref: str) -> str:
        """Return the query of a side's join and compared columns (see `_selected`) at its own source.

        In `dialect`'s SQL (its source's), with its filters; `table_ref` is how that source names the table.
        """
        filters = self.filters_left if side == "left" else self.filters_right
        where = self.assemble_where_statement(filters, strip_dotted_columns=False, dialect=dialect)
        return f"""
        SELECT
            {self._selected(dialect.column, 12)}
        FROM
            {table_ref}
        {where}
        """

    def _side(self, side: Literal["left", "right"]) -> str:
        """Return the query of a side's rows: its join and compared columns, and `koality_in_<side>`."""
        if remote := self._remote(side):
            selected, source, where = "*", remote, ""
        else:
            table = self.left_table if side == "left" else self.right_table
            filters = self.filters_left if side == "left" else self.filters_right
            selected = self._selected(lambda column: self.in_memory_name(column, table), 20)
            source, where = self.table_ref(table), self._where(filters, table)
        # A row number, so that the rows whose key has a NULL, which match none, stay keys of their own
        return f"""
                SELECT
                    {selected},
                    TRUE AS koality_in_{side},
                    ROW_NUMBER() OVER () AS koality_row
                FROM
                    {source}
                {where}"""

    def _keys(self) -> str:
        """Return the CTEs up to `keys`: each key with whether it's in each table, in both, and differs per column."""
        keys = [f"koality_key_{index}" for index in range(len(self.join_columns))]
        values = range(len(self.compare_columns))
        names = [(f"lefty.{name}", f"righty.{name}") for name in self.staged_names()]
        # Of columns of two types, converted to compare them exactly (`koality.comparison`)
        compared = [self._aligned(index, *pair) or pair for index, pair in enumerate(names)]
        compared_keys, compared_values = compared[: len(keys)], compared[len(keys) :]
        shown = {index: key for index in range(len(keys)) if (key := self._converted_key(index)) is not None}
        on = "\n                    AND ".join(f"{left} = {right}" for left, right in compared_keys)
        key_values = [f"COALESCE({left}, {right})" for left, right in compared_keys]
        pairs = ",\n                    ".join(
            [
                *(f"{value} AS {key}" for key, value in zip(keys, key_values, strict=True)),
                *(f"{key} AS koality_shown_{index}" for index, key in shown.items()),
                # A row whose key has a NULL is a key of its own (the left table's rows numbered up, the right's down)
                (
                    f"IF({' OR '.join(f'{value} IS NULL' for value in key_values)}, "
                    "COALESCE(lefty.koality_row, -righty.koality_row), NULL) AS koality_null_key"
                ),
                "lefty.koality_in_left IS NOT NULL AS koality_in_left",
                "righty.koality_in_right IS NOT NULL AS koality_in_right",
                # A pair of rows, one of each table; a key with a NULL matches none
                "lefty.koality_in_left IS NOT NULL AND righty.koality_in_right IS NOT NULL AS koality_matched",
                *(
                    f"koality_matched AND {left} IS DISTINCT FROM {right} AS koality_differs_{index}"
                    for index, (left, right) in enumerate(compared_values)
                ),
            ],
        )
        per_key = ",\n                    ".join(
            [
                *keys,
                *(f"MIN(koality_shown_{index}) AS koality_shown_{index}" for index in shown),
                "koality_null_key",
                "BOOL_OR(koality_in_left) AS koality_in_left",
                "BOOL_OR(koality_in_right) AS koality_in_right",
                "BOOL_OR(koality_matched) AS koality_in_both",
                *(f"BOOL_OR(koality_differs_{index}) AS koality_differs_{index}" for index in values),
            ],
        )
        return f"""
        WITH
            lefty AS ({self._side("left")}
            ),
            righty AS ({self._side("right")}
            ),
            pairs AS (
                SELECT
                    {pairs}
                FROM
                    lefty
                FULL OUTER JOIN
                    righty
                ON
                    {on}
            ),
            keys AS (
                SELECT
                    {per_key}
                FROM
                    pairs
                GROUP BY
                    {", ".join(keys)}, koality_null_key
            )"""

    def _differs(self) -> str:
        """Return whether a key of `keys` differs in a compared column."""
        return " OR ".join(f"koality_differs_{index}" for index in range(len(self.compare_columns)))

    def failing_key_condition(self) -> str:
        """Return whether a key of `keys` fails: it differs, or with `count_missing`, is in only one table."""
        missing = "NOT koality_in_both OR " if self.count_missing else ""
        return f"{missing}{self._differs()}"

    def assemble_query(self) -> str:
        """Return the share of the differing keys among those in both tables (with `count_missing`, in either)."""
        keys = "COUNT(*)" if self.count_missing else "COUNTIF(koality_in_both)"
        return f"""
        {self._keys()}
        SELECT
            COUNTIF({self.failing_key_condition()}) * 1e0 / NULLIF({keys}, 0) AS {self.name}
        FROM
            keys
        """

    def _failing_keys(self, columns: list[str], limit: int) -> str:
        """Return the query of the first `limit` failing keys, with `columns` (expressions with their names)."""
        names = [
            # Numbers compared as text
            f"CAST(koality_shown_{index} AS DOUBLE) NULLS FIRST, koality_key_{index}"
            if self._pair_types and is_exact_and_float(*self._pair_types[index])
            else f"koality_key_{index} NULLS FIRST"
            for index in range(len(self.join_columns))
        ]
        order = ", ".join([*names, "koality_null_key"])
        return f"""
        {self._keys()}
        SELECT
            {", ".join(columns)}
        FROM
            keys
        WHERE
            {self.failing_key_condition()}
        ORDER BY {order}
        LIMIT {limit}
        """

    def _key_names(self) -> list[str]:
        """Return the join columns as named in the diagnostics' rows and keys: as configured, a `count` suffixed."""
        names = _diagnostics_names(self.join_columns)
        return [
            f"koality_{'key' if self._converted_key(index) is None else 'shown'}_{index} AS {quote_identifier(name)}"
            for index, name in enumerate(names)
        ]

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the first failing keys with the compared columns that differ (or the table a key is missing in).

        None if too few keys differ (the lower threshold crossed), which no key explains.
        """
        if self.crossed == "lower":
            return None
        differing = ", ".join(
            f"IF(koality_differs_{index}, {sql_literal(column)}, NULL)"
            for index, column in enumerate(self.compare_columns)
        )
        # Not a join column's name
        taken = {_column_key(column) for column in _diagnostics_names(self.join_columns)}
        name, index = "differences", 1
        while name in taken:
            name, index = f"differences_{index}", index + 1
        differences = f"""CASE
                WHEN koality_in_both THEN concat_ws(', ', {differing})
                WHEN koality_in_left THEN 'only in the left table'
                ELSE 'only in the right table'
            END AS {name}"""
        query = self._failing_keys([*self._key_names(), differences], self.diagnostics_sample_size or 0)
        return "Keys whose rows differ (the columns that differ)", query

    def diagnose(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        error: str | None = None,
        *,
        query_failed: bool = True,
    ) -> dict[str, Any] | None:
        """Return the diagnostics (see `DataQualityCheck.diagnose`), without keys_table's keys, which they list."""
        found = super().diagnose(duckdb_client, error, query_failed=query_failed)
        if found is not None and "rows" in found:
            found.pop("keys", None)
        return found

    def keys_query(self, limit: int | None = None) -> str | None:
        """Return the failing keys' join columns, for `keys_table` (only with it, as the diagnostics list them)."""
        if not self.keys_limit or self.crossed == "lower":
            return None
        return self._failing_keys(self._key_names(), limit or self.keys_limit)


class RelCountChangeCheck(DataQualityCheck):
    """Check the relative change of a count compared to historic average.

    Compares the count to the average counts of a number of historic days before
    the check date.

    Args:
        table: The table to check (e.g. "feature_category", or "dataset.feature_category" in BigQuery).
        check_column: The column whose distinct values are counted per day (e.g. "category"), or "*" to count rows.
        rolling_days: The number of historic days to be taken into account for
                      the historic average baseline for the comparison (e.g., 7).
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this.
        distinct: Whether the column's distinct values are counted (the default), or all its non-NULL values (`False`,
            named `<column>_value_count_change`); rows (`"*"`) are counted either way.

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck].
    Further keyword options: see [`CheckOptions`][koality.checks.CheckOptions]; `filters` must include a filter with
    `type: date`, with column and value.

    Example:
        ```python
        from koality.checks import RelCountChangeCheck

        RelCountChangeCheck(
            database_accessor="",
            database_provider=None,
            table="skufeed_latest",
            check_column="sku_id",
            rolling_days=7,
            filters={
                "partition_date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
                "identifier": {"column": "shop_code", "value": "SHOP01", "type": "identifier"},
            },
            lower_threshold=-0.15,
            upper_threshold=0.15,
        )
        ```

    """

    #: A day without rows is a change of -100% from the days before's average (see `missing_data`)
    value_without_rows = True

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        rolling_days: int,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        distinct: bool = True,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the relative count change check."""
        self.rolling_days = _whole_number(rolling_days, "rolling_days")
        self.distinct = distinct

        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )
        self._require_date_filter("RelCountChangeCheck")

        # Remove date filter from WHERE clause (it's used in the rolling window SQL, not WHERE)
        self.filters = {name: cfg for name, cfg in self.filters.items() if cfg.get("type") != "date"}

    def assemble_name(self) -> str:
        """Return the check name: `row_count_change` for rows ("*"), `<column>_value_count_change` without distinct."""
        if self.check_column == "*":
            return "row_count_change"
        return f"{self.name_part(self.check_column)}_{'' if self.distinct else 'value_'}count_change"

    def typed_columns(self) -> list[str]:
        """Return the check column."""
        return self._own_column()

    def count_statement(self) -> str:
        """Return the count per day: of rows, of the column's distinct values, or of its non-NULL values."""
        if self.check_column == "*":
            return "COUNT(*)"
        if self.distinct:
            return f"COUNT(DISTINCT {self._distinct(self.in_memory_column)})"
        return f"COUNT({self.in_memory_column})"

    def assemble_query(self) -> str:
        """Assemble the SQL query for calculating relative count change."""
        # The filters extend the WHERE below; only the leading keyword is replaced, not "WHERE" inside a value
        where_statement = self._where(self.filters)
        where_statement = "AND\n" + where_statement.removeprefix("WHERE\n") if where_statement else ""
        if not self.date_filter:
            msg = "RelCountChangeCheck requires a filter with type='date'"
            raise KoalityError(msg)

        date_val = self.date_filter["value"]

        # Without a count before, from none to some isn't no change: an unbounded increase, which an upper threshold
        # fails (https://github.com/ottogroup/koality/issues/443)
        return f"""
        WITH
            base AS (
                SELECT
                    {self.in_memory_day} AS date_col_cast,
                    {self.count_statement()} AS dist_cnt
                FROM
                    {self.table_ref(self.table)}
                WHERE
                    {self.in_memory_day} BETWEEN (DATE '{date_val}' - INTERVAL {self.rolling_days} DAY)
                    AND DATE '{date_val}'
                {where_statement}
                GROUP BY
                    {self.in_memory_day}
            ),
            rolling_avgs AS (
                SELECT
                    SUM(dist_cnt) AS rolling_sum,
                    COUNT(*) AS rolling_count
                FROM
                    base
                WHERE
                    date_col_cast BETWEEN (DATE '{date_val}' - INTERVAL {self.rolling_days} DAY)
                AND
                    (DATE '{date_val}' - INTERVAL 1 DAY)
            ),

            -- Helper is needed to cover case where no current data is available
            dist_cnt_helper AS (
                SELECT
                    MAX(dist_cnt) AS dist_cnt
                FROM
                    (
                        SELECT dist_cnt FROM base WHERE date_col_cast = DATE '{date_val}'
                        UNION ALL
                        SELECT 0 AS dist_cnt
                    )
            )

            SELECT
                CASE
                    WHEN rolling_sum = 0 THEN IF(dist_cnt = 0, 0.0, CAST('Infinity' AS DOUBLE))
                    -- (count - average) / average of whole numbers: one rounding, no floating-point error before it
                    ELSE (dist_cnt * rolling_count - rolling_sum) * 1e0 / rolling_sum
                END AS {self.name}
            FROM
                dist_cnt_helper
            JOIN
                rolling_avgs
            ON TRUE
        """

    def assemble_data_exists_query(self) -> str:
        """Assemble the SQL query to check if data exists for the check date."""
        data_exists_query = f"""
        SELECT
            IF(COUNT(*) > 0, '', {sql_literal(self.table)}) AS empty_table
        FROM
            {self.table_ref(self.table)}
        """
        if not self.date_filter:
            msg = "RelCountChangeCheck requires a filter with type='date'"
            raise KoalityError(msg)

        date_val = self.date_filter["value"]

        # Laid out as the other checks' WHERE, the day's condition first (https://github.com/ottogroup/koality/issues/197)
        where = f"WHERE\n    {self.in_memory_day} = DATE '{date_val}'"
        if where_statement := self._where(self.filters):
            where += "\nAND\n" + where_statement.removeprefix("WHERE\n")
        return f"{data_exists_query}\n{where}"


class RelChangeCheck(DataQualityCheck):
    """Check the relative change of a day's aggregate (e.g. its revenue) from the average of the days before.

    The value is (the day's aggregate - the average of the days before) / the absolute value of that average, rounded
    to 9 decimals to leave out floating-point error, so that a change below 5e-10 is 0
    (https://github.com/ottogroup/koality/issues/584); an increase is positive also from a negative average.
    With `period` (e.g. 7), only every `period`th day before counts (the same weekday). Days without rows (or with a
    NULL aggregate) are left out of the average. From an average of 0, the change is 0 if the day's aggregate is 0
    too, otherwise infinite, with the aggregate's sign (https://github.com/ottogroup/koality/issues/443); without
    history it is NULL, which fails. A day without rows has a `count` and `distinct_count` of 0, as in a
    [`RelCountChangeCheck`][koality.checks.RelCountChangeCheck], and a NULL `sum`, `avg`, `min` and `max`.

    Args:
        table: The table to check (e.g. "orders", or "dataset.orders" in BigQuery).
        check_column: The column aggregated per day (e.g. "revenue"), or "*" to count rows (`aggregate="count"`).
        rolling_days: How many days before the checked day the average covers (e.g. 28).
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this.
        aggregate: The aggregate per day: "count" (non-NULL values, or rows), "distinct_count", "sum", "avg", "min"
            or "max".
        period: Every how many days before the checked day count, e.g. 7 for the same weekday (by default 1, every
            day); at most `rolling_days`.

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck].
    Further keyword options: see [`CheckOptions`][koality.checks.CheckOptions]; `filters` must include a filter with
    `type: date`, with column and value.

    Example:
        ```python
        from koality.checks import RelChangeCheck

        RelChangeCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="revenue",
            rolling_days=28,
            aggregate="sum",
            period=7,
            filters={"partition_date": {"column": "order_date", "value": "2024-01-31", "type": "date"}},
            lower_threshold=-0.3,
            upper_threshold=0.3,
        )
        ```

    """

    #: The aggregate per day, of the in-memory column
    AGGREGATES: ClassVar[dict[str, str]] = {
        "count": "COUNT({})",
        "distinct_count": "COUNT(DISTINCT {})",
        "sum": "SUM({})",
        "avg": "AVG({})",
        "min": "MIN({})",
        "max": "MAX({})",
    }
    #: The aggregates that are 0 on a day without rows
    COUNTS: ClassVar[tuple[str, ...]] = ("count", "distinct_count")

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        rolling_days: int,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        aggregate: Literal["count", "distinct_count", "sum", "avg", "min", "max"],
        period: int = 1,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the relative change check."""
        if aggregate not in self.AGGREGATES:
            msg = f"aggregate must be one of {', '.join(self.AGGREGATES)}, not {aggregate!r}"
            raise KoalityError(msg)
        if check_column == "*" and aggregate != "count":
            msg = f'check_column "*" (rows) can only be counted (aggregate "count"), not with {aggregate!r}'
            raise KoalityError(msg)
        self.aggregate = aggregate
        #: A count is 0 on a day without rows, e.g. -100% from the days before, as a RelCountChangeCheck's (see
        #: `missing_data`); another aggregate is NULL (https://github.com/ottogroup/koality/issues/638)
        self.value_without_rows = aggregate in self.COUNTS
        self.rolling_days = _whole_number(rolling_days, "rolling_days")
        self.period = _whole_number(period, "period", maximum=self.rolling_days)
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )
        self._require_date_filter("RelChangeCheck")
        # The date filter selects the days of the window, not the WHERE's rows
        self.filters = {name: cfg for name, cfg in self.filters.items() if cfg.get("type") != "date"}

    def assemble_name(self) -> str:
        """Return the check name, e.g. `revenue_sum_rel_change`, or `row_count_rel_change` for rows ("*")."""
        if self.check_column == "*":
            return "row_count_rel_change"
        return f"{self.name_part(self.check_column)}_{self.aggregate}_rel_change"

    @property
    def _day(self) -> str:
        """Return the checked day as a DATE literal."""
        return f"DATE '{(self.date_filter or {})['value']}'"

    def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], QueryError]:
        """Run the query, but for the smallest or largest value of a column whose order isn't that of its numbers.

        Raises:
            CheckError: If it's of such a column, e.g. text, naming its type and `cast: DOUBLE` (`_order_error`).

        """
        if self.aggregate in ("min", "max"):
            type_ = self.column_type(duckdb_client, self.in_memory_column, self.table_ref(self.table))
            if (order_error := self._order_error(type_)) is not None:
                raise order_error
        return super()._check(duckdb_client, query)

    def typed_columns(self) -> list[str]:
        """Return the check column."""
        return self._own_column()

    def _days(self) -> str:
        """Return the CTE `days`: the aggregate (`koality_value`) of each day (`koality_day`) of the window."""
        column = "*" if self.check_column == "*" else self.in_memory_column
        aggregate = self.AGGREGATES[self.aggregate].format(column)
        if self.aggregate in ("min", "max"):
            type_ = self.in_memory_dialect().type_of(column)
            function: Literal["MIN", "MAX"] = "MIN" if self.aggregate == "min" else "MAX"
            aggregate = extreme(function, column, type_, "set `cast: DOUBLE` on the check")
        elif self.aggregate in ("sum", "avg"):
            total: Literal["SUM", "AVG"] = "SUM" if self.aggregate == "sum" else "AVG"
            aggregate = self._total(total, column, self.in_memory_dialect())
        elif self.aggregate == "distinct_count":
            aggregate = self.AGGREGATES[self.aggregate].format(self._distinct(column))
        date_column = f"{self.in_memory_day}"
        where = self._where(self.filters)
        where = "AND\n" + where.removeprefix("WHERE\n") if where else ""
        return f"""
            days AS (
                SELECT
                    {date_column} AS koality_day,
                    CAST({aggregate} AS DOUBLE) AS koality_value
                FROM
                    {self.table_ref(self.table)}
                WHERE
                    {date_column} BETWEEN ({self._day} - INTERVAL {self.rolling_days} DAY)
                    AND {self._day}
                {where}
                GROUP BY
                    {date_column}
            )"""

    def _compared(self, day: str = "koality_day") -> str:
        """Return whether `day` is one the checked day is compared with: before it, every `period`th day."""
        before = f"{day} < {self._day}"
        if self.period == 1:
            return before
        return f"{before}\n                    AND date_diff('day', {day}, {self._day}) % {self.period} = 0"

    def assemble_query(self) -> str:
        """Assemble the query of the day's aggregate's change from the average of the days compared with."""
        # The day has no row in `days` without rows: a count is 0 then
        checked = "COALESCE(MAX(koality_value), 0)" if self.aggregate in self.COUNTS else "MAX(koality_value)"
        return f"""
        WITH
            {self._days()},
            history AS (
                SELECT
                    AVG(koality_value) AS koality_average
                FROM
                    days
                WHERE
                    {self._compared()}
            ),
            checked AS (
                SELECT
                    {checked} AS koality_value
                FROM
                    days
                WHERE
                    koality_day = {self._day}
            )
        SELECT
            CASE
                WHEN koality_average = 0 AND koality_value = 0 THEN 0.0
                WHEN koality_average = 0 THEN SIGN(koality_value) * CAST('Infinity' AS DOUBLE)
                ELSE ROUND((koality_value - koality_average) / ABS(koality_average), 9)
            END AS {self.name}
        FROM
            checked
        JOIN
            history
        ON TRUE
        """

    def diagnostics_query(self) -> tuple[str, str]:
        """Return the aggregate of the checked day and of each day it is compared with, the latest first.

        Not of a day before whose aggregate is NULL, which the average leaves out; a count of a checked day without
        rows is 0.
        """
        empty_day = (
            f"""
        UNION ALL
        SELECT
            {self._day} AS day,
            0.0 AS value
        WHERE
            NOT EXISTS (SELECT 1 FROM days WHERE koality_day = {self._day})"""
            if self.aggregate in self.COUNTS
            else ""
        )
        return (
            f"The {self.aggregate} per day",
            f"""
        WITH
            {self._days()}
        SELECT
            koality_day AS day,
            koality_value AS value
        FROM
            days
        WHERE
            koality_day = {self._day}
            OR (koality_value IS NOT NULL AND {self._compared()}){empty_day}
        ORDER BY day DESC
        LIMIT {self.diagnostics_sample_size}
        """,
        )

    def assemble_data_exists_query(self) -> str:
        """Assemble the query that finds no rows on the checked day."""
        where = f"WHERE\n    {self.in_memory_day} = {self._day}"
        if where_statement := self._where(self.filters):
            where += "\nAND\n" + where_statement.removeprefix("WHERE\n")
        return f"""
        SELECT
            IF(COUNT(*) > 0, '', {sql_literal(self.table)}) AS empty_table
        FROM
            {self.table_ref(self.table)}
        {where}
        """


class IqrOutlierCheck(ColumnTransformationCheck):
    """Check if a column value is an outlier based on the interquartile range (IQR) method.

    Takes the arguments of [`ColumnTransformationCheck`][koality.checks.ColumnTransformationCheck] (except
    `lower_threshold`, `upper_threshold` and `transformation_name`) and the options in
    [`CheckOptions`][koality.checks.CheckOptions]. Its `filters` must include a filter with `type: date`.

    The IQR method is based on the 25th and 75th percentiles of the data. The
    thresholds are calculated as follows:

    - lower_threshold = q25 - iqr_factor * (q75 - q25)
    - upper_threshold = q75 + iqr_factor * (q75 - q25)

    Note: `lower_threshold` and `upper_threshold` are calculated internally and should
    not be provided directly in the configuration for IqrOutlierCheck.

    Args:
        interval_days: Number of historic days to use for IQR calculation.
        how: Check mode - 'both', 'upper', or 'lower' outliers.
        iqr_factor: Multiplier for IQR range, from 1.5 (Tukey's outliers) to 3 (far out).
        min_history: The values (non-NULL) the days before need at least, or the check is an `ERROR`: quartiles of a
            single value (or a few) fail any other one (https://github.com/ottogroup/koality/issues/268).

    Example:
        ```python
        from koality.checks import IqrOutlierCheck

        IqrOutlierCheck(
            database_accessor="",
            database_provider=None,
            check_column="num_orders",
            table="orders",
            interval_days=14,
            how="both",
            iqr_factor=1.5,
            min_history=7,
            filters={
                "partition_date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
                "identifier": {"column": "shop_code", "value": "SHOP01", "type": "identifier"},
            },
        )
        ```

    """

    #: It reads the `interval_days` days before as its history
    takes_window_days = False
    MIN_IQR_FACTOR = 1.5
    #: Tukey's far-out factor; a larger one flags hardly any row (https://github.com/ottogroup/koality/issues/444)
    MAX_IQR_FACTOR = 3.0

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        check_column: str,
        table: str,
        interval_days: int,
        how: Literal["both", "upper", "lower"],
        iqr_factor: float,
        *,
        min_history: int,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the IQR outlier check."""
        self.interval_days = _whole_number(interval_days, "interval_days")
        self.min_history = _whole_number(min_history, "min_history")
        if how not in ["both", "upper", "lower"]:
            msg = "how must be one of 'both', 'upper', 'lower'"
            raise KoalityError(msg)
        self.how = how
        is_number = not isinstance(iqr_factor, bool) and isinstance(iqr_factor, Real | Decimal)
        try:
            factor = float(iqr_factor) if is_number else math.nan
        except (ValueError, OverflowError):  # a signaling NaN, an int beyond a float's range
            factor = math.nan
        if not math.isfinite(factor) or not self.MIN_IQR_FACTOR <= factor <= self.MAX_IQR_FACTOR:
            msg = f"iqr_factor must be a number from {self.MIN_IQR_FACTOR} to {self.MAX_IQR_FACTOR}, not {iqr_factor!r}"
            raise KoalityError(msg)
        self.iqr_factor = factor

        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            transformation_name=f"outlier_iqr_{self.how}_{str(self.iqr_factor).replace('.', '_')}",
            table=table,
            check_column=check_column,
            lower_threshold=-math.inf,
            upper_threshold=math.inf,
            **options,
        )
        self._require_date_filter("IqrOutlierCheck")

    def transformation_statement(self) -> str:
        """Return the SQL statement for IQR-based outlier detection."""
        if not self.date_filter:
            msg = "IqrOutlierCheck requires a date filter for the IQR calculation."
            raise KoalityError(msg)

        day = self.in_memory_day
        date_val = self.date_filter["value"]

        filters = {k: v for k, v in self.filters.items() if v["type"] != "date"}

        if where_statement := self._where(filters):
            where_statement = "\nAND\n" + where_statement.removeprefix("WHERE\n")
        # The day's most extreme value on the checked side, so that an outlier in any of its rows fails the check, and
        # the result doesn't depend on the rows' order (https://github.com/ottogroup/koality/issues/195); a NaN first,
        # on every side, as it fails a day of one row
        value = "CAST(koality_value AS DOUBLE)"
        middle = "(percentiles.q25 + percentiles.q75) / 2"
        most_extreme = (
            f"isnan({value}) DESC NULLS LAST, "
            + {
                "upper": f"{value} DESC NULLS LAST",
                "lower": f"{value} ASC NULLS LAST",
                "both": f"ABS({value} - {middle}) DESC NULLS LAST, {value} DESC NULLS LAST",
            }[self.how]
        )
        # The day and the value as `koality_day` and `koality_value`: a struct field's dotted name (e.g. `meta.d`) isn't
        # a column name
        return f"""
        WITH
            base AS (
                SELECT
                    {day} AS koality_day,
                    {self.in_memory_column} AS koality_value
                FROM
                    {self.table_ref(self.table)}
                WHERE
                    {day} BETWEEN (DATE '{date_val}' - INTERVAL {self.interval_days} DAY)
                    AND DATE '{date_val}'
                    {where_statement}
            ),
            compare AS (
                SELECT * FROM base WHERE koality_day < DATE '{date_val}'
            ),
            slice AS (
                SELECT * FROM base WHERE koality_day = DATE '{date_val}'
            ),
            percentiles AS (
                SELECT
                  QUANTILE_CONT(CAST(koality_value AS DOUBLE), 0.25) AS q25,
                  QUANTILE_CONT(CAST(koality_value AS DOUBLE), 0.75) AS q75,
                  COUNT(koality_value) AS koality_history
                FROM
                  compare
            ),
            stats AS (
                SELECT
                  * exclude (koality_value),
                  koality_value AS {self.name},
                  (percentiles.q25 - {self.iqr_factor} * (percentiles.q75 - percentiles.q25)) AS lower_threshold,
                  (percentiles.q75 + {self.iqr_factor} * (percentiles.q75 - percentiles.q25)) AS upper_threshold,
                FROM
                  slice
                LEFT JOIN percentiles
                ON TRUE
                ORDER BY {most_extreme}
                LIMIT 1
            )
        """

    def assemble_query(self) -> str:
        """Assemble the query; its `base` applies the filters, so the result needs no WHERE of its own."""
        return self.query_boilerplate(self.transformation_statement())

    def query_boilerplate(self, metric_statement: str) -> str:
        """Return the query structure for IQR outlier detection."""
        return f"""
            {metric_statement}

            SELECT
                *
            FROM
                stats
        """

    def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], QueryError]:
        """Execute check and update thresholds from IQR calculation."""
        result, error = super()._check(duckdb_client, query)
        # overwrite the lower and upper thresholds as required
        if result and not error:
            bounds = {side: result[0][f"{side}_threshold"] for side in ("lower", "upper") if self.how in ("both", side)}
            days_before = f"the {self.interval_days} days before {(self.date_filter or {}).get('value')}"
            history = result[0]["koality_history"]
            msg = None
            # Quartiles of a single value (or a few) fail any other one
            if history < self.min_history:
                values = "value" if history == 1 else "values"
                msg = f"{days_before} have {history} {values}, fewer than min_history ({self.min_history})"
            # NaN or infinite with NaN or infinite ones among them, or finite ones so far apart that the thresholds
            # overflow a DOUBLE
            elif any(bound is None or not math.isfinite(bound) for bound in bounds.values()):
                msg = (
                    f"{days_before} have NaN or infinite values, so no finite interquartile range "
                    "(or ones so far apart that its thresholds overflow)"
                )
            if msg:
                if self.monitor_only:
                    # Nothing to compare to: record the value, with the thresholds left open
                    return result, error
                # The check's own error, not its query's: the result has no VALUE
                raise CheckError(msg)
            for side, bound in bounds.items():
                setattr(self, f"{side}_threshold", bound)
        return result, error

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the checked day's values outside the bounds computed from the days before.

        Compared and ordered as the check's query does, as numbers, also of a text column
        (https://github.com/ottogroup/koality/issues/839).
        """
        number = f"CAST({self.in_memory_column} AS DOUBLE)"
        bounds = [
            f"{number} {operator} {threshold}"
            for operator, threshold in (("<", self.lower_threshold), (">", self.upper_threshold))
            if isinstance(threshold, int | float) and math.isfinite(threshold)
        ]
        if not bounds:
            return None
        return "The day's values outside the bounds", self.values_query(
            " OR ".join(bounds),
            order=number,
            descending=False,
        )

    def assemble_data_exists_query(self) -> str:
        """Assemble the query to check if data exists for IQR outlier detection."""
        # Rows, also of only NULLs: a day without values fails as the check's own, NULL value
        # (https://github.com/ottogroup/koality/issues/886)
        data_exists_query = f"""
        SELECT
            IF(COUNT(*) > 0, '', {sql_literal(self.table)}) AS empty_table
        FROM
            {self.table_ref(self.table)}
        """
        filters = {k: v for k, v in self.filters.items() if v["type"] != "date"}

        where_statement = self._where(filters)
        if self.date_filter:
            # Laid out as the other checks' WHERE, the day's condition first
            # (https://github.com/ottogroup/koality/issues/197)
            where = f"WHERE\n    {self.in_memory_day} = DATE '{self.date_filter['value']}'"
            if where_statement:
                where += "\nAND\n" + where_statement.removeprefix("WHERE\n")
            where_statement = where
        return f"{data_exists_query}\n{where_statement}"


class SourceQueryCheck(DataQualityCheck, abc.ABC):
    """A check computed from the result of its own query on the source (`source_query`), not from its table's rows.

    The executor stages that result once per distinct query (see `executor.source_query_staging`): with a
    database_accessor fetched from the source, without one computed in DuckDB itself.
    """

    #: The staged table's name (`koality_<staged_name>_<n>`), and what the staged result is, for an error message
    staged_name: ClassVar[str]
    staged_description: ClassVar[str]
    #: Set by the executor to the staged table holding the result of `source_query`
    staged_table: str | None = None
    #: The error of fetching that result (with a database_accessor), which is then the check's own error
    source_error: Exception | None = None

    @abc.abstractmethod
    def source_query(self, dialect: SqlDialect = DUCKDB_DIALECT, table_ref: str | None = None) -> str:
        """Return the query whose result the check reads, in `dialect`'s SQL; `table_ref` names the table there."""

    def source_where(self, dialect: SqlDialect = DUCKDB_DIALECT) -> str | None:  # noqa: ARG002
        """Return the WHERE statement of the rows `source_query` reads, in `dialect`'s SQL; None if not known.

        The executor fetches those rows from a source comparing text by a collation (see `executor.source_fetch`), so a
        subclass leaves out the text filters it would apply otherwise (with `source_filters`); one returning None (e.g.
        of an extension) has its source query computed at the source then too.
        """
        return None

    def computed_at(self, dialect: SqlDialect) -> bool:
        """Return whether the source computes the check column as DuckDB does (`SqlDialect.computes`).

        Not e.g. `items[1]`, the second element in BigQuery: `source_where` doesn't filter on it then, and the executor
        fetches its rows (`executor.fetches_source_rows`, https://github.com/ottogroup/koality/issues/912). But the date
        filter's column, which every check sends to the source as it is.
        """
        date_column = (self.date_filter or {}).get("column")
        is_date_column = date_column is not None and _column_key(str(date_column)) == _column_key(self.check_column)
        return is_date_column or dialect.computes(self.check_column, self.table)

    @property
    @abc.abstractmethod
    def date_column(self) -> str | None:
        """Return the date filter's column that `source_query` bounds the rows by, if any."""

    @property
    @abc.abstractmethod
    def source_label(self) -> str:
        """Return what `source_query` reads, e.g. `latest updated_at`, as `koality explain` names its fetch."""

    def _staged(self) -> str | None:
        """Return the staged relation with the result of `source_query`, if it was staged."""
        if self.staging_catalog and self.staged_table:
            return staged_table_ref(self.staging_catalog, self.staged_table)
        return None

    def find_empty_table(self, duckdb_client: duckdb.DuckDBPyConnection) -> MissingRows | None:
        """Check for missing data; an error of its columns is the check's own error, as for other checks.

        Unlike other checks' data-exists queries, this one reads the source query's columns (e.g. a FreshnessCheck's
        check column): one the table lacks, or that isn't a date or timestamp (a conversion error), is the check's
        error, not the run's (https://github.com/ottogroup/koality/issues/327). So is a result that couldn't be
        fetched; a missing table stops the run, as for other checks.
        """
        self._require_staged_data()
        self.data_check_error = None
        if self.source_error is not None:
            return None
        # Its columns' errors are kept by the base class (`_is_check_error`)
        return super().find_empty_table(duckdb_client)

    def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], QueryError]:
        """Run the check's query, unless its source query's result couldn't be fetched: then that is its error."""
        if self.source_error is not None:
            msg = f"{self.staged_description} couldn't be fetched: {self.source_error}"
            raise CheckError(msg)
        return super()._check(duckdb_client, query)


class FreshnessCheck(SourceQueryCheck):
    """Check how long ago a table's latest data arrived: the time since the newest value of a timestamp column.

    The value is the time, in `unit`, from the latest value of `check_column` to the reference time: the end of the date
    filter's day (rows after that day don't count), or, with `reference="now"` or without a date filter, now (UTC) when
    the check runs, or the end of a past `run_day`, after which rows don't count
    (https://github.com/ottogroup/koality/issues/492). The date filter doesn't select the rows, so a table whose latest
    data is older than the checked day gives its age instead of missing data; the other filters (e.g. an identifier
    filter) do. A table without any value fails as missing data. Timestamps without a time zone are read as UTC; a DATE
    counts from the start of its day. A TIMESTAMPTZ's rows are cut at midnight UTC, in any session time zone. Read
    through DuckDB, text (e.g. from SQLite) with a time zone after its time (an offset or a name) is read in that zone,
    as a LagCheck reads it.

    Where rows of any day count, a latest value more than a day in the future is an error, as its negative age is below
    any `upper_threshold`, however old the other rows are; unless a `lower_threshold` or a negative `upper_threshold`
    says that it may be (https://github.com/ottogroup/koality/issues/865).

    Args:
        table: The table to check (e.g. "orders", or "dataset.orders" in BigQuery).
        check_column: The timestamp or date column whose latest value is checked (e.g. "updated_at").
        unit: The unit of the value and the thresholds: "minutes", "hours" or "days" (required, so that e.g. 24 is
            never read in the wrong one).
        reference: "date" (the end of the date filter's day, if there is one) or "now".
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this, e.g. 24 for at most a day old.

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck].
    Further keyword options: see [`CheckOptions`][koality.checks.CheckOptions]. With a `database_accessor`, the
    executor fetches only the latest value (`source_query`), not the table's rows.

    Example:
        ```python
        from koality.checks import FreshnessCheck

        FreshnessCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="updated_at",
            unit="hours",
            upper_threshold=24,
            filters={"partition_date": {"column": "order_date", "value": "2023-01-01", "type": "date"}},
        )
        ```

    """

    #: Seconds per unit
    UNITS: ClassVar[dict[str, int]] = {"minutes": 60, "hours": 3600, "days": 86400}
    #: How many seconds in the future a latest value may be, e.g. of a clock that is off or a local time read as UTC
    MAX_SECONDS_AHEAD: ClassVar[int] = 86400
    staged_name = "freshness"
    staged_description = "its latest value"

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        unit: Literal["minutes", "hours", "days"],
        reference: Literal["date", "now"] = "date",
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the freshness check."""
        if unit not in self.UNITS:
            msg = f"unit must be one of {', '.join(self.UNITS)}, not {unit!r}"
            raise KoalityError(msg)
        if reference not in ("date", "now"):
            msg = f"reference must be 'date' or 'now', not {reference!r}"
            raise KoalityError(msg)
        if check_column == "*":
            msg = "FreshnessCheck needs a timestamp or date column, not '*'"
            raise KoalityError(msg)
        self.unit = unit
        self.reference = reference
        self._latest_is_text = False
        self._latest_is_ns_instant = False
        #: The type of a latest value that is a time of day or an interval, which has no age
        self._dayless_type: str | None = None
        #: Whether a text latest value with a time zone is read as its instant, as DuckDB cuts the rows; the executor
        #: sets it from the backend that fetches the value (`Backend.reads_text_offsets`)
        self.text_as_instant = True
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )
        if self.date_format is not None and _column_key(str((self.date_filter or {}).get("column"))) == _column_key(
            check_column,
        ):
            # Its values aren't timestamps (https://github.com/ottogroup/koality/issues/686)
            msg = (
                f"FreshnessCheck can't check the date filter's own column {check_column!r} with a format "
                f"({self.date_format!r}): its values aren't timestamps; check a timestamp column of the table"
            )
            raise KoalityError(msg)
        #: Whether only an `upper_threshold` judges the age, as configured: not those of `adaptive_thresholds`, which
        #: replace them and may have learned negative ages
        self._refuses_future = (
            not self.monitor_only and self.lower_threshold == -math.inf and 0 <= self.upper_threshold < math.inf
        )
        #: The last day whose rows count, None for all: a row can't be further in the future than its end
        self.last_day: dt.date | None = None
        if reference == "date" and self.date_filter and self.date_filter.get("value") is not None:
            self.last_day = dt.date.fromisoformat(parse_date(str(self.date_filter["value"])))
        elif self.run_day < today(self.time_zone):
            # A run for a past day (`create_checks(config, day=...)`), whose results' DATE it is, measures as at its end
            # (https://github.com/ottogroup/koality/issues/492)
            self.last_day = self.run_day
        #: The time the age is measured to (naive UTC), taken again when the check runs (see `_reference_time`)
        self.reference_time = self._reference_time()

    def _reference_time(self) -> dt.datetime:
        """Return the time the age is measured to (naive UTC): now, at most the end of `last_day`.

        Taken when the check runs, after its latest value was fetched, not when it was created: a row loaded in between
        would be newer than it, a negative age (https://github.com/ottogroup/koality/issues/492); so would one loaded in
        its second if it were cut to the second.
        """
        now = dt.datetime.now(tz=dt.UTC).replace(tzinfo=None)
        if self.last_day is None:
            return now
        # The end of the day, or now while the day lasts (e.g. a date filter of today)
        return min(day_start(self.last_day + dt.timedelta(days=1), self.time_zone), now)

    @property
    def date_column(self) -> str | None:
        """Return the date filter's column, which bounds the rows with `reference="date"`."""
        return self.date_filter.get("column") if self.date_filter and self.last_day is not None else None

    def assemble_name(self) -> str:
        """Return the check name, e.g. `updated_at_freshness_hours`."""
        return f"{self.name_part(self.check_column)}_freshness_{self.unit}"

    def typed_columns(self) -> list[str]:
        """Return the check column, whose day bounds the rows (a TIMESTAMP_NS's isn't its rounded cast's)."""
        return self._own_column()

    def source_query(self, dialect: SqlDialect = DUCKDB_DIALECT, table_ref: str | None = None) -> str:
        """Return the query of the latest value (`latest`) in the source table, in `dialect`'s SQL.

        It applies the check's filters except the date filter, and only rows up to the date filter's day count (by the
        check column and the date filter's column): `source_where`.
        `table_ref` is how the source names the table (by default as in DuckDB itself).
        """
        latest = str(self.source_name(self.check_column, dialect, exact=False))
        raw = dialect.operand(self.check_column)
        # With a cast, also its values as they are: values that can't be converted are its failure, not missing data
        values = f",\n            COUNT({raw}) AS koality_values" if latest != raw else ""
        return f"""
        SELECT
            MAX({latest}) AS latest{values}
        FROM
            {table_ref or self.direct_table_ref(self.table)}
        {self.source_where(dialect)}
        """

    def source_where(self, dialect: SqlDialect = DUCKDB_DIALECT) -> str:
        """Return the WHERE statement of `source_query`'s rows, in `dialect`'s SQL."""
        filters = source_filters(
            {name: cfg for name, cfg in self.filters.items() if cfg.get("type") != "date"},
            dialect,
            self.table,
        )
        where = self.assemble_where_statement(filters, strip_dotted_columns=False, dialect=dialect)
        # Cast with the source's own safe cast, which may parse some text otherwise than DuckDB's: there are no rows
        # to compute it from in DuckDB (https://github.com/ottogroup/koality/issues/455)
        latest = str(self.source_name(self.check_column, dialect, exact=False))
        raw = dialect.operand(self.check_column)
        if self.last_day is not None:
            day = self.last_day.isoformat()
            other_date_column = self.date_column is not None and _column_key(self.date_column) != _column_key(
                self.check_column,
            )
            # Read as the latest value is (a text timestamp in its time zone)
            bound = self._through_day(dialect, latest, day)
            # A cast value that can't be converted is kept, so its rows count as data (`koality_values`), if another
            # column bounds them to the day: otherwise rows of any day would count
            conditions = [f"({bound} OR {latest} IS NULL)" if latest != raw and other_date_column else bound]
            if not self.computed_at(dialect):
                # Applied in DuckDB to the rows fetched without it
                conditions = []
            # Not on its check column as it is, if cast: a value that isn't a date would fail a conversion to a date
            if other_date_column:
                # Also on the date filter's column: rows of later days don't count, and a partitioned source (e.g.
                # BigQuery with require_partition_filter) gets a filter on its partition column; not cast
                date_column = dialect.operand(str(self.date_column), strict=True)
                conditions.append(
                    self._through_day(dialect, date_column, day)
                    if self.date_format is None
                    else f"{day_of(dialect, date_column, self.date_format)} <= {dialect.date_literal(day)}",
                )
            for condition in conditions:
                where = f"{where}\n    AND {condition}" if where else f"WHERE\n    {condition}"
        return where

    def _through_day(self, dialect: SqlDialect, column: str, day: str) -> str:
        """Return `dialect.through_day` of `column` and `day`, in the check's time zone.

        Only with the config's `time_zone`, which a third party's backend may not take
        (https://github.com/ottogroup/koality/issues/687).
        """
        return dialect.through_day(column, day, self.time_zone) if self.time_zone else dialect.through_day(column, day)

    @property
    def source_label(self) -> str:
        """Return what `source_query` reads, e.g. `latest updated_at`."""
        return f"latest {self.check_column}"

    def _latest(self) -> str:
        """Return the relation with the latest value: the staged one, or the source query in DuckDB itself."""
        return self._staged() or f"({self.source_query(self.in_memory_dialect())}) AS latest_value"

    def assemble_query(self) -> str:
        """Assemble the query of the time from the latest value to the reference time, in `unit`."""
        reference = f"TIMESTAMP '{self.reference_time.isoformat(sep=' ')}'"
        # A date or timestamp as it is (a TIMESTAMPTZ keeps its instant); text, e.g. from SQLite, read as a timestamp
        # in UTC, or in its time zone if it has one, which a cast to TIMESTAMP drops, as a LagCheck reads it: a zone
        # DuckDB can't read is an error (https://github.com/ottogroup/koality/issues/423,
        # https://github.com/ottogroup/koality/issues/481)
        text = "upper(trim(latest))"
        local = _epoch_us_of_local("latest", self.time_zone)
        latest = (
            f"CASE WHEN regexp_matches({text}, '{TEXT_TIME_ZONE}') THEN epoch_us({text_timestamptz(text)}) "
            f"ELSE {local} END"
            if self._latest_is_text and self.text_as_instant
            else local
            if self._latest_is_text
            # DuckDB's epoch_us doesn't take a TIMESTAMPTZ_NS (https://github.com/ottogroup/koality/issues/828)
            else f"epoch_us({'CAST(latest AS TIMESTAMPTZ)' if self._latest_is_ns_instant else 'latest'})"
            if self.time_zone is None
            # A date or timestamp without a time zone in the config's (https://github.com/ottogroup/koality/issues/687)
            else f"CASE WHEN {is_zoned_sql('latest')} THEN epoch_us(CAST(latest AS TIMESTAMPTZ)) ELSE {local} END"
        )
        # Unrounded, so that a second over a threshold fails in any unit: whole microseconds (as HUGEINTs, which
        # DuckDB's extreme timestamps don't overflow), divided once (`* 1e0`: also under `SET integer_division = true`)
        # (https://github.com/ottogroup/koality/issues/643)
        units = self.UNITS[self.unit] * 1_000_000
        return f"""
        SELECT
            (CAST(epoch_us({reference}) AS HUGEINT) - {latest}) * 1e0 / {units} AS {self.name}
        FROM
            {self._latest()}
        """

    def check(self, duckdb_client: duckdb.DuckDBPyConnection) -> dict:
        """Look up the latest value's type (`read_types`), then check it."""
        # Before reading the connection's same-named table
        self._require_staged_data()
        self.read_types(duckdb_client)
        self.reference_time = self._reference_time()
        return super().check(duckdb_client)

    def read_types(self, duckdb_client: duckdb.DuckDBPyConnection) -> None:
        """Look up whether the latest value is text (a source without date types, e.g. SQLite) or a TIMESTAMPTZ_NS."""
        types = []
        if self.source_error is None:
            try:
                types = execute_query(f"SELECT latest FROM {self._latest()} LIMIT 0", duckdb_client, None, None).types
            except duckdb.InterruptException:
                raise
            except duckdb.Error:
                # The check's own query reports it
                types = []
        # By the type's id, as an alias of VARCHAR is text too, e.g. the mssql extension's MSSQL_VARCHAR(30)
        # (https://github.com/ottogroup/koality/issues/477)
        self._latest_is_text = bool(types) and types[0].id == "varchar" and str(types[0]) != "JSON"
        self._latest_is_ns_instant = bool(types) and str(types[0]) == "TIMESTAMPTZ_NS"
        # DuckDB's epoch_us counts those from 1970 (https://github.com/ottogroup/koality/issues/868)
        dayless = bool(types) and re.match(r"(TIME|TIME_NS|INTERVAL)\b", str(types[0])) is not None
        self._dayless_type = str(types[0]) if dayless else None

    def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], QueryError]:
        """Run the query, but for a latest value without a day, and refuse one in the future that would pass.

        Raises:
            CheckError: If the column is a time of day or an interval; or if the latest value is more than
                `MAX_SECONDS_AHEAD` after the reference time, and only an `upper_threshold` judges its negative age.

        """
        if self.source_error is None and self._dayless_type is not None:
            msg = f"{self.check_column} is {self._dayless_type}, which has no day, so no age: check a timestamp or date"
            raise CheckError(msg)
        data, error = super()._check(duckdb_client, query)
        age = data[0].get(self.name) if data and error is None else None
        ahead = age is not None and self.last_day is None and self._refuses_future
        if ahead and age * self.UNITS[self.unit] < -self.MAX_SECONDS_AHEAD:
            msg = (
                f"the latest {self.check_column} is {-age:.1f} {self.unit} in the future, which doesn't tell how old "
                "the data is: leave such rows out with a filter, or set a lower_threshold to allow them"
            )
            raise CheckError(msg)
        return data, error

    def assemble_data_exists_query(self) -> str:
        """Assemble the query that finds a table without any value of the column (up to the date filter's day).

        With a `cast`, of its values as they are: if none can be converted, its latest value is NULL, which fails.
        """
        empty = "COALESCE(MAX(koality_values), 0) = 0" if self.cast else "MAX(latest) IS NULL"
        return f"""
        SELECT
            IF({empty}, {sql_literal(self.table)}, '') AS empty_table
        FROM
            {self._latest()}
        """


class LagCheck(ColumnTransformationCheck):
    """Check a quantile of the time between two timestamp columns of a row, e.g. from an event to its row's load.

    The value is the `quantile` (interpolated, `QUANTILE_CONT`) of `end_column - start_column` in `unit` over the
    filtered rows, unrounded; rows with a NULL in either column are left out, and an end before its start
    is a negative lag. A timestamp without a time zone is read as UTC, a TIMESTAMPTZ as the instant it is, in any
    session time zone (https://github.com/ottogroup/koality/issues/422); a date counts from the start of its day, and
    text (e.g. from SQLite) as a timestamp in UTC, or in its time zone (an offset or a name) if it has one after the
    time. The results show the columns as its check column (`start_column, end_column`).

    Args:
        table: The table to check (e.g. "events", or "dataset.events" in BigQuery).
        start_column: The timestamp the lag starts at, e.g. the event's time.
        end_column: The timestamp the lag ends at, e.g. the time the row was loaded.
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this, e.g. 30 for 95% of rows within 30 minutes.
        quantile: The quantile, from 0 to 1 (e.g. 0.5 for the median, 0.95 for the 95th percentile).
        unit: The unit of the value and the thresholds: "minutes", "hours" or "days".

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck].
    Further keyword options: see [`ColumnCheckOptions`][koality.checks.ColumnCheckOptions].

    Example:
        ```python
        from koality.checks import LagCheck

        LagCheck(
            database_accessor="",
            database_provider=None,
            table="events",
            start_column="event_time",
            end_column="loaded_at",
            quantile=0.95,
            unit="minutes",
            upper_threshold=30,
            filters={"partition_date": {"column": "event_date", "value": "2024-01-31", "type": "date"}},
        )
        ```

    """

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        start_column: str,
        end_column: str,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        quantile: float,
        unit: Literal["minutes", "hours", "days"],
        **options: Unpack[ColumnCheckOptions],
    ) -> None:
        """Initialize the lag check."""
        if unit not in FreshnessCheck.UNITS:
            msg = f"unit must be one of {', '.join(FreshnessCheck.UNITS)}, not {unit!r}"
            raise KoalityError(msg)
        for name, column in (("start_column", start_column), ("end_column", end_column)):
            if not isinstance(column, str) or column.strip() in ("", "*"):
                msg = f"LagCheck needs a timestamp or date column as {name}, not {column!r}"
                raise KoalityError(msg)
        self.start_column = start_column
        self.end_column = end_column
        self.quantile = _quantile(quantile)
        self.unit = unit
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            # The results show the columns as its check column, as a DuplicateCheck's composite key
            check_column=f"{start_column}, {end_column}",
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            transformation_name=f"lag_{_quantile_name(self.quantile)}_{unit}",
            **options,
        )

    def assemble_name(self) -> str:
        """Return the check name, e.g. `event_time_loaded_at_lag_quantile_0_95_minutes`."""
        columns = (self.name_part(self.start_column), self.name_part(self.end_column))
        return f"{'_'.join(columns)}_{self.transformation_name}"

    def cast_columns(self) -> list[str]:
        """Return its start and end columns, which a `cast` converts."""
        return [self.start_column, self.end_column]

    def plain_cast_columns(self) -> list[str]:
        """Return no columns: it has no checked column, so a `cast` names the columns it converts (as the config)."""
        return []

    def transformation_statement(self) -> str:
        """Return the SQL statement of the quantile of the lags in `unit`."""
        start = _epoch_us_utc(self.read_name(self.start_column), self.time_zone)
        end = _epoch_us_utc(self.read_name(self.end_column), self.time_zone)
        # Of whole microseconds (as HUGEINTs, which DuckDB's extreme timestamps don't overflow), divided once,
        # unrounded (https://github.com/ottogroup/koality/issues/643)
        lag = f"(\nCAST({end} AS HUGEINT)\n-\n{start}\n)"
        units = FreshnessCheck.UNITS[self.unit] * 1_000_000
        return f"QUANTILE_CONT({lag}, {self.quantile!r}) / {units} AS {self.name}"


class DateGapCheck(SourceQueryCheck):
    """Check the days of a window without rows: a hole that the checks of a day don't notice once its day has passed.

    The value is the number of days in the window (the date filter's day and the `window_days` - 1 days before it)
    without rows, or with fewer than `min_rows`, e.g. from a failed backfill, a reload that dropped a partition or a day
    that was never loaded (https://github.com/ottogroup/koality/issues/453). The date filter's column is the checked
    column; the other filters (e.g. an identifier filter) select the rows. A window without rows isn't missing data:
    each of its days is a gap.

    Args:
        table: The table to check (e.g. "orders", or "dataset.orders" in BigQuery).
        window_days: The days of the window, the date filter's day included (e.g. 90).
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this, e.g. 0 for no day without rows.
        min_rows: The rows a day needs not to be a gap (1 by default: a day without rows is one).

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck].
    Further keyword options: see [`CheckOptions`][koality.checks.CheckOptions]; `filters` must include a filter with
    `type: date`, with column and value. The executor reads only the rows per day (`source_query`), computed at the
    source with a `database_accessor`, not the window's rows.

    Example:
        ```python
        from koality.checks import DateGapCheck

        DateGapCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            window_days=90,
            upper_threshold=0,
            filters={"partition_date": {"column": "order_date", "value": "2023-01-01", "type": "date"}},
        )
        ```

    """

    staged_name = "date_gaps"
    staged_description = "its rows per day"
    #: The longest window, ten years
    MAX_WINDOW_DAYS: ClassVar[int] = 3660

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        window_days: int,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        min_rows: int = 1,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the date gap check."""
        self.window_days = _whole_number(window_days, "window_days", maximum=self.MAX_WINDOW_DAYS)
        self.min_rows = _whole_number(min_rows, "min_rows")
        # The date filter's column is the checked one, which names the check
        date_filter = self.get_date_filter(self.get_filters(options.get("filters") or {}))
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=date_filter[1].get("column") if date_filter else None,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )
        self._require_date_filter("DateGapCheck")
        # Parsed as a date by `get_filters`
        self.last_day = dt.date.fromisoformat(parse_date(str((self.date_filter or {}).get("value"))))
        self.first_day = self.last_day - dt.timedelta(days=self.window_days - 1)

    @property
    def date_column(self) -> str:
        """Return the date filter's column, whose days are checked."""
        return self.check_column

    def cast_columns(self) -> list[str]:
        """Return no columns: its column is the date filter's, which isn't cast."""
        return []

    @property
    def source_label(self) -> str:
        """Return what `source_query` reads, e.g. `rows per day of order_date`."""
        return f"rows per day of {self.check_column}"

    def assemble_name(self) -> str:
        """Return the check name, e.g. `order_date_gap_days`."""
        return f"{column_name_part(self.check_column)}_gap_days"

    def source_query(self, dialect: SqlDialect = DUCKDB_DIALECT, table_ref: str | None = None) -> str:
        """Return the query of the rows per day of the window (`koality_day`, `koality_rows`), in `dialect`'s SQL.

        It applies the check's filters, with the window's days instead of the date filter's day (`source_where`).
        `table_ref` is how the source names the table (by default as in DuckDB itself).
        """
        day = day_of(dialect, dialect.operand(self.check_column), self.date_format)
        return f"""
        SELECT
            {day} AS koality_day,
            COUNT(*) AS koality_rows
        FROM
            {table_ref or self.direct_table_ref(self.table)}
        {self.source_where(dialect)}
        GROUP BY
            {day}
        """

    def source_where(self, dialect: SqlDialect = DUCKDB_DIALECT) -> str:
        """Return the WHERE statement of `source_query`'s rows, in `dialect`'s SQL."""
        filters = source_filters(
            {name: cfg for name, cfg in self.filters.items() if cfg.get("type") != "date"},
            dialect,
            self.table,
        )
        where = self.assemble_where_statement(filters, strip_dotted_columns=False, dialect=dialect)
        days = (self.first_day.isoformat(), self.last_day.isoformat())
        window = dialect.day_condition(dialect.operand(self.check_column), "BETWEEN", days, self.date_format)
        return f"{where}\n    AND {window}" if where else f"WHERE\n    {window}"

    def _counts(self) -> str:
        """Return the relation of the rows per day: the staged one, or the source query in DuckDB itself."""
        return self._staged() or f"({self.source_query(self.in_memory_dialect())})"

    def _gaps(self) -> str:
        """Return the relation of the window's days (`day`) with fewer than `min_rows` rows (`count`)."""
        counts = self._counts()
        return f"""(
            SELECT
                CAST(window_days.day AS DATE) AS day,
                COALESCE(counts.koality_rows, 0) AS count
            FROM
                generate_series(DATE '{self.first_day}', DATE '{self.last_day}', INTERVAL 1 DAY) AS window_days(day)
                LEFT JOIN {counts} AS counts ON CAST(counts.koality_day AS DATE) = CAST(window_days.day AS DATE)
            WHERE
                COALESCE(counts.koality_rows, 0) < {self.min_rows}
        ) AS gaps"""

    def assemble_query(self) -> str:
        """Assemble the query that counts the window's days with fewer than `min_rows` rows."""
        return f"""
        SELECT
            COUNT(*) AS {self.name}
        FROM
            {self._gaps()}
        """

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the window's days without rows (with fewer than `min_rows`: with their rows), the earliest first.

        None if there are too few gaps (the lower threshold crossed), which no days explain.
        """
        if self.crossed == "lower":
            return None
        if self.min_rows == 1:
            description, columns = "Days without rows", "day"
        else:
            description, columns = f"Days with fewer than {self.min_rows} rows (their rows)", "day, count"
        query = f"""
        SELECT
            {columns}
        FROM
            {self._gaps()}
        ORDER BY
            day
        LIMIT {self.diagnostics_sample_size}
        """
        return description, query

    def assemble_data_exists_query(self) -> str:
        """Return a query that finds no missing data, a window without rows has only gaps, but reads the rows per day.

        So that a missing table stops the run, as for other checks.
        """
        return f"""
        SELECT
            '' AS empty_table
        FROM
            (SELECT COUNT(*) FROM {self._counts()} AS counts) AS rows_per_day
        """


class CustomSqlCheck(DataQualityCheck):
    """Check the single numeric value of your own SQL query, e.g. the share of orders with a negative revenue.

    In `sql`, `{table}` stands for the table (its fetched data with a `database_accessor`, and so without one where
    the executor copies its rows, see `direct_table_ref`, https://github.com/ottogroup/koality/issues/713), `{where}`
    for the WHERE clause of the check's filters (empty without filters) and `{column:info.shop}` for a column (here a
    struct field) as the data names it, which with a `database_accessor` is also fetched: a struct field is fetched
    under a name of its own (`info_shop`, or `info_shop_1` next to a column `info_shop`,
    https://github.com/ottogroup/koality/issues/357). The query must return one row with one numeric
    column (an empty result is NULL, which fails); the value is checked against the thresholds under the metric
    name `name`. As for other checks, a table without rows for the filters fails as missing data first.

    Args:
        table: The table `{table}` stands for (e.g. "orders", or "dataset.orders" in BigQuery).
        name: The metric's name in the results, a SQL identifier (e.g. "negative_revenue_share").
        sql: The query, e.g. `SELECT AVG(IF(revenue < 0, 1, 0)) FROM {table} {where}`.
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this.
        columns: With a `database_accessor`, the columns `sql` reads, which the executor fetches (with the filters'
            columns); all columns by default.
        check_column: The column the results show (optional; the query doesn't use it).

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck].
    Further keyword options: see [`CheckOptions`][koality.checks.CheckOptions].

    Example:
        ```python
        from koality.checks import CustomSqlCheck

        CustomSqlCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            name="negative_revenue_share",
            sql="SELECT AVG(IF(revenue < 0, 1, 0)) FROM {table} {where}",
            upper_threshold=0.01,
            columns=["revenue"],
            filters={"partition_date": {"column": "order_date", "value": "2023-01-01", "type": "date"}},
        )
        ```

    """

    #: What `name` must look like: it is the query's column alias and the result's METRIC_NAME
    NAME_PATTERN: ClassVar[re.Pattern[str]] = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
    #: The option its SQL comes from, for errors in it
    SQL_OPTION: ClassVar[str] = "sql"
    #: A column in `sql`, replaced with its name in the data (see `in_memory_name`)
    COLUMN_PLACEHOLDER: ClassVar[re.Pattern[str]] = re.compile(r"\{column:([^{}]*)\}")
    #: Metric names of a missing table or missing data, which the executor and reports treat as such
    RESERVED_NAMES: ClassVar[frozenset[str]] = frozenset({"data_exists", "table_exists"})
    # Its data_check has read its table: a missing name is in its own SQL, a query error
    query_error_may_be_missing_table: ClassVar[bool] = False
    #: Its own SQL decides what no rows give, e.g. a COUNT's 0 (see `missing_data`); a NULL passes
    value_without_rows = True

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        name: str,
        sql: str,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        columns: list[str] | None = None,
        check_column: str | None = None,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the custom SQL check."""
        if not self.NAME_PATTERN.fullmatch(name):
            msg = f"name must be a SQL identifier (letters, digits and underscores), not {name!r}"
            raise KoalityError(msg)
        if name in self.RESERVED_NAMES:
            msg = f"name can't be {name!r}, the metric name of missing data"
            raise KoalityError(msg)
        # In its code: one in a comment or a literal isn't replaced (https://github.com/ottogroup/koality/issues/426)
        if "{table}" not in sql_code(sql, backslash_escapes=False):
            msg = "sql must read the table as {table}, which stands for its data (fetched with a database_accessor)"
            raise KoalityError(msg)
        if options.get("metric_name") is not None:
            msg = f"a {type(self).__name__}'s metric name is its name; set name instead of metric_name"
            raise KoalityError(msg)
        self.metric_name = name
        # Run in DuckDB, so read as DuckDB reads it
        self.sql = strip_trailing_semicolons(sql, backslash_escapes=False)
        self.columns = list(columns) if columns else None
        #: The columns `sql` names as `{column:...}`, which the executor fetches as well
        self.sql_columns = list(
            dict.fromkeys(
                column.strip()
                for column in self.COLUMN_PLACEHOLDER.findall(sql_code(self.sql, backslash_escapes=False))
            ),
        )
        if "" in self.sql_columns:
            msg = f"{self.SQL_OPTION} names a blank column as {{column:}}; name one, e.g. {{column:info.shop}}"
            raise KoalityError(msg)
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )

    def assemble_name(self) -> str:
        """Return the configured metric name."""
        return self.metric_name

    def where_statement(self) -> str:
        """Return the WHERE clause of the check's filters, which `{where}` stands for ("" without filters)."""
        return self._where(self.filters)

    def cast_columns(self) -> list[str]:
        """Return the columns its SQL names as `{column:...}`, which a `cast` converts."""
        return self.sql_columns

    def plain_cast_columns(self) -> list[str]:
        """Return no columns: its check_column is only shown, so a `cast` must name the columns it converts."""
        return []

    def with_placeholders(self, sql: str) -> str:
        """Return `sql` with `{column:...}` (the column as read, see `read_name`), `{table}` and `{where}` replaced."""

        def replace(code: str) -> str:
            # str.replace, not str.format: the SQL may contain other braces, e.g. a struct literal
            return code.replace("{table}", self.table_ref(self.table)).replace("{where}", self.where_statement())

        # Not in a string literal or a comment (https://github.com/ottogroup/koality/issues/426)
        sql = _with_columns(sql, self.read_name, backslash_escapes=False)
        return in_sql_code(sql, replace, backslash_escapes=False)

    def assemble_query(self) -> str:
        """Return `sql` with its placeholders replaced, as one value cast to DOUBLE (non-numeric text errors)."""
        return self._as_value(self.with_placeholders(self.sql))

    def _as_value(self, sql: str) -> str:
        """Return the query of the value `sql` selects, as a DOUBLE."""
        # As a scalar subquery: DuckDB rejects more than one row or column
        return f"""
        SELECT
            CAST((
                {sql}
            ) AS DOUBLE) AS {self.name}
        """

    def assemble_data_exists_query(self) -> str:
        """Assemble the query that finds a table without rows for the check's filters."""
        return f"""
        SELECT
            IF(COUNT(*) > 0, '', {sql_literal(self.table)}) AS empty_table
        FROM
            {self.table_ref(self.table)}
        {self.where_statement()}
        """


class ConditionCheck(CustomSqlCheck):
    """Check the share of rows meeting a SQL condition across their columns, e.g. `delivered_at >= ordered_at`.

    The thresholds apply to the share (0 to 1) of the check's rows (those of its filters) meeting `condition`; a row
    whose condition is NULL (e.g. of a NULL column) doesn't meet it. `{column:info.shop}` in `condition` is a column
    as in a [`CustomSqlCheck`][koality.checks.CustomSqlCheck]'s `sql`.

    Args:
        table: The table to check (e.g. "orders", or "dataset.orders" in BigQuery).
        name: The metric's name in the results, a SQL identifier (e.g. "delivery_after_order").
        condition: A SQL boolean expression on a row's columns, in DuckDB's SQL (e.g. `delivered_at >= ordered_at`).
        lower_threshold: The check fails if the share is below this.
        upper_threshold: The check fails if the share is above this.
        columns: The columns `condition` reads, which a `database_accessor` fetches (all columns by default) and the
            diagnostics show: the most frequent combinations of their values among the rows that don't meet it.
        check_column: The column the results show (optional; the condition doesn't use it).

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck].
    Further keyword options: see [`CheckOptions`][koality.checks.CheckOptions].

    Example:
        ```python
        from koality.checks import ConditionCheck

        ConditionCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            name="delivery_after_order",
            condition="delivered_at >= ordered_at",
            lower_threshold=0.999,
            columns=["delivered_at", "ordered_at"],
        )
        ```

    """

    SQL_OPTION: ClassVar[str] = "condition"

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        name: str,
        condition: str,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        columns: list[str] | None = None,
        check_column: str | None = None,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the condition check."""
        # A trailing semicolon would end the query it is embedded in, as in a CustomSqlCheck's sql
        self.condition = strip_trailing_semicolons(condition, backslash_escapes=False)
        if not self.condition:
            msg = "condition can't be blank; write a SQL boolean expression, e.g. delivered_at >= ordered_at"
            raise KoalityError(msg)
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            name=name,
            # On lines of its own: a trailing comment in the condition ends at its line
            sql=f"SELECT AVG(IF(COALESCE((\n{self.condition}\n), FALSE), 1, 0)) FROM {{table}} {{where}}",
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            columns=columns,
            check_column=check_column,
            **options,
        )

    def failing_row_condition(self) -> str:
        """Return a row not meeting the condition (a NULL one included), or meeting it if too many do."""
        meets = self.meets()
        return meets if self.crossed == "upper" else f"NOT {meets}"

    def meets(self) -> str:
        """Return whether a row meets the condition, FALSE (not NULL) for a NULL condition."""
        condition = self._by_numbers(
            self.with_placeholders(self.condition),
            self.in_memory_dialect().type_of,
            self._kinds_of(""),
        )
        # On lines of its own: a trailing comment in the condition ends at its line
        return f"COALESCE((\n{condition}\n), FALSE)"

    @staticmethod
    def _by_numbers(condition: str, type_of: Callable[[str], str | None], kinds_of: KindsOf) -> str:
        """Return `condition` with a VARIANT's numbers read as such (`koality.variant`)."""
        cast = "cast it in the condition, e.g. CAST(x AS DOUBLE),"
        return reads_numbers(condition, type_of, cast, kinds_of=kinds_of)

    def assemble_query(self) -> str:
        """Assemble the query of the share of the rows that meet the condition."""
        share = f"SELECT AVG(IF({self.meets()}, 1, 0)) FROM {self.table_ref(self.table)} {self.where_statement()}"
        return self._as_value(share)

    def typed_columns(self) -> list[str]:
        """Return the columns listed with the failing rows."""
        return self.columns or []

    def read_column_types(
        self,
        duckdb_client: duckdb.DuckDBPyConnection,
        type_of: Callable[[str, str], str | None] | None = None,
    ) -> None:
        """Look up the types also of what the condition compares and calculates with."""
        super().read_column_types(duckdb_client, type_of)
        condition = self.with_placeholders(self.condition)
        kinds_of = self._kinds_of("", f"{self.table_ref(self.table)} {self.where_statement()}")
        with self._types_of_sql(duckdb_client, self.table, self.condition, type_of) as read:
            self._by_numbers(condition, read, kinds_of)

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the most frequent combinations of `columns` among the rows not meeting the condition.

        Those meeting it if too many do (the upper threshold crossed); None without `columns`.
        """
        if not self.columns:
            return None
        description = "Rows meeting the condition" if self.crossed == "upper" else "Rows not meeting the condition"
        condition = self.failing_row_condition()
        where = self.where_statement()
        where = f"{where}\n    AND {condition}" if where else f"WHERE\n    {condition}"
        # Named as configured (a column `count` suffixed), so struct fields `a.id` and `b.id` stay apart in the rows
        names = [quote_identifier(name) for name in _diagnostics_names(self.columns)]
        columns, group_by, order_by = self._combinations([self.read_name(column) for column in self.columns], names)
        return (
            description,
            f"""
        SELECT
            {columns},
            COUNT(*) AS count
        FROM
            {self.table_ref(self.table)}
        {where}
        GROUP BY {group_by}
        ORDER BY count DESC, {order_by}
        LIMIT {self.diagnostics_sample_size}
        """,
        )


class DriftCheck(DataQualityCheck):
    """Check how much a column's distribution on the checked day differs from the days before.

    The checked day's values are compared with those of the `reference_days` days before it (NULLs don't count):

    - `method="psi"`: the Population Stability Index, `SUM((actual - expected) * LN(actual / expected))` over the
      shares of each value (a category), or with `bins`, of each of `bins` quantile bins of the reference days'
      values (for a numeric, date or time column). A share below `PSI_EPSILON` (e.g. 0) counts as `PSI_EPSILON`.
      If one value alone fills the lowest bin, values below the reference days' smallest are a bin of their own;
      a repeated value with less than a bin's share can still be the lowest edge, so that values below it moving
      onto it go unseen (https://github.com/ottogroup/koality/issues/934).
      Below 0.1 is commonly read as stable, above 0.25 as a significant shift.
    - `method="ks"`: the Kolmogorov-Smirnov statistic, the largest difference of the two cumulative distributions
      (between 0 and 1), for a column whose values are ordered (e.g. numbers or dates).

    Without values on the reference days, or on the checked day (a day of only NULLs has rows, so it isn't missing
    data), the value is NULL and the check fails.

    Args:
        table: The table to check (e.g. "orders", or "dataset.orders" in BigQuery).
        check_column: The column whose distribution is compared (e.g. "category" or "revenue").
        reference_days: How many days before the checked day are the reference (e.g. 28).
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this, e.g. 0.2.
        method: "psi" or "ks" (required: the thresholds mean something else for each).
        bins: With `method="psi"`, the number of quantile bins of a numeric, date or time column (2 to 1000);
            without, each value is a category.

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck].
    Further keyword options: see [`CheckOptions`][koality.checks.CheckOptions]; `filters` must include a filter with
    `type: date`, with column and value.

    Example:
        ```python
        from koality.checks import DriftCheck

        DriftCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            check_column="payment_method",
            reference_days=28,
            method="psi",
            upper_threshold=0.2,
            filters={"partition_date": {"column": "order_date", "value": "2023-01-01", "type": "date"}},
        )
        ```

    """

    #: The share a value without rows (or with fewer) on one side counts as, so that its PSI term is finite
    PSI_EPSILON: ClassVar[float] = 0.0001
    MIN_BINS: ClassVar[int] = 2
    #: Each bin adds a quantile to the query
    MAX_BINS: ClassVar[int] = 1000

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        check_column: str,
        reference_days: int,
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        method: Literal["psi", "ks"],
        bins: int | None = None,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the drift check."""
        self.reference_days = _whole_number(reference_days, "reference_days")
        if method not in ("psi", "ks"):
            msg = f"method must be 'psi' or 'ks', not {method!r}"
            raise KoalityError(msg)
        if bins is not None and method != "psi":
            msg = "bins only apply to method 'psi'"
            raise KoalityError(msg)
        if check_column == "*":
            msg = "DriftCheck needs a column, not '*'"
            raise KoalityError(msg)
        self.method = method
        self.bins = None if bins is None else _whole_number(bins, "bins", self.MIN_BINS, self.MAX_BINS)
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )
        self._require_date_filter("DriftCheck")
        # The date filter selects the checked day and the reference days below, not the rows of one day
        self.filters = {name: cfg for name, cfg in self.filters.items() if cfg.get("type") != "date"}

    def assemble_name(self) -> str:
        """Return the check name, e.g. `category_psi`, `revenue_psi_10_bins` or `revenue_ks`."""
        # The bins in the name: a binned PSI's values (and their history in result_table) aren't a categorical one's
        bins = f"_{self.bins}_bins" if self.bins else ""
        return f"{self.name_part(self.check_column)}_{self.method}{bins}"

    def _day(self) -> str:
        """Return the checked day as a DuckDB date literal."""
        return f"DATE '{parse_date(str(self.date_filter['value']))}'" if self.date_filter else ""

    def _date_column(self) -> str:
        """Return the date filter's column cast to a date, flattened as fetched (see `in_memory_date_column`)."""
        return f"{self.in_memory_day}"

    def typed_columns(self) -> list[str]:
        """Return the check column."""
        return self._own_column()

    def _rows(self) -> str:
        """Return the CTEs `days` (the rows: `is_current` and `value`) and `counts` (each side's number of rows)."""
        date_column = self._date_column()
        day = self._day()
        value = self.in_memory_column
        shown = ""
        if self._is_variant:
            # Bins are of DOUBLEs
            value = same_kind_of_number(value) if self.bins else distinct_key(value)
            shown = f",\n                {self.in_memory_column} AS shown"
        where = self._where(self.filters)
        where = "AND " + where.removeprefix("WHERE\n") if where else ""
        return f"""
        days AS (
            SELECT
                {date_column} = {day} AS is_current,
                {value} AS value{shown}
            FROM
                {self.table_ref(self.table)}
            WHERE
                {date_column} BETWEEN {day} - INTERVAL {self.reference_days} DAY AND {day}
                AND {self.in_memory_column} IS NOT NULL
                {where}
        ),
        counts AS (
            SELECT
                NULLIF(COUNT(*) FILTER (WHERE is_current), 0) AS current_rows,
                NULLIF(COUNT(*) FILTER (WHERE NOT is_current), 0) AS reference_rows
            FROM
                days
        )"""

    def _psi_shares(self, *, unclamped: bool = False) -> str:
        """Return the CTEs up to `shares`: each value's (or bin's) share on the checked day and the reference days.

        With `unclamped`, also `share` and `reference_share`: the shares before a share below `PSI_EPSILON` counts
        as `PSI_EPSILON`.
        """
        groups = "days"
        if self.bins:
            # Exactly, so that an edge that is a value is it (https://github.com/ottogroup/koality/issues/665)
            quantiles = ", ".join(repr(i / self.bins) for i in range(1, self.bins))
            # A bin is the number of edges below a value; equal edges (a frequent value) are one. A number's edges
            # are of DOUBLEs (`number_edge`): DuckDB cuts off a DECIMAL's at its scale; a date's or time's are of its
            # values (https://github.com/ottogroup/koality/issues/664). An edge's position, (n - 1) * i / bins, is in
            # integers: whole, the value there; else a number's is interpolated between the values around it by the
            # remainder, a date's or time's by QUANTILE_CONT. QUANTILE_CONT computes the position in floating point,
            # e.g. 62.99999999999999 for 0.7 of 91 values, an edge just below the value (and so it in the bin above)
            # (https://github.com/ottogroup/koality/issues/703). Below a value that fills the lowest bin, others would
            # hide in its share: they are the bin -1, as values above a frequent largest edge have a bin of their own
            # (https://github.com/ottogroup/koality/issues/863, https://github.com/ottogroup/koality/issues/872)
            groups = "binned"
            binning = f"""
        quantiles AS (
            SELECT
                QUANTILE_CONT(value, [{quantiles}]) AS edges,
                COUNT(*) - 1 AS last
            FROM
                days
            WHERE
                NOT is_current
        ),
        positions AS (
            SELECT
                edges[i] AS edge,
                last * i // {self.bins} AS position,
                last * i % {self.bins} AS remainder
            FROM
                quantiles, range(1, {self.bins}) AS bins(i)
        ),
        ranked AS (
            SELECT
                value,
                TRY_CAST(value AS DOUBLE) AS number,
                ROW_NUMBER() OVER (ORDER BY value ASC) - 1 AS position
            FROM
                days
            WHERE
                NOT is_current
        ),
        edges AS (
            SELECT DISTINCT
                -- Also between two equal values: QUANTILE_CONT's of a TIMESTAMP_NS has no nanoseconds
                IF(remainder = 0 OR below.value = above.value, below.value, positions.edge) AS edge,
                CASE
                    WHEN remainder = 0 THEN below.number
                    WHEN isfinite(below.number) AND isfinite(above.number)
                        THEN below.number + (above.number - below.number) * remainder / {self.bins}
                    -- QUANTILE_CONT's next to an infinity (its, not the NaN of inf - inf)
                    ELSE TRY_CAST(positions.edge AS DOUBLE)
                END AS number_edge
            FROM
                positions
            LEFT JOIN
                ranked AS below
            ON
                below.position = positions.position
            LEFT JOIN
                ranked AS above
            ON
                remainder > 0 AND above.position = positions.position + 1
        ),
        lowest_bin AS (
            SELECT
                value,
                number,
                COUNT(*) AS value_rows,
                MIN(position) AS position
            FROM
                ranked,
                (SELECT edge, number_edge FROM edges ORDER BY number_edge ASC, edge ASC LIMIT 1) AS lowest_edge
            WHERE
                NOT COALESCE(number_edge < number, edge < value)
            GROUP BY
                value, number
        ),
        -- The lowest bin's largest value, if it alone has a bin's share, not as one of a few rows
        lowest AS (
            SELECT
                ARG_MAX(value, position) AS value,
                ARG_MAX(number, position) AS number
            FROM
                lowest_bin
            HAVING
                ARG_MAX(value_rows, position) * {self.bins} >= (SELECT COUNT(*) FROM ranked)
                AND (ARG_MAX(value_rows, position) > 1 OR (SELECT COUNT(*) FROM ranked) = 1)
        ),
        binned AS (
            SELECT
                is_current,
                (
                    SELECT COUNT(*) FROM edges WHERE COALESCE(number_edge < TRY_CAST(value AS DOUBLE), edge < value)
                ) - (
                    SELECT COUNT(*) FROM lowest
                    WHERE COALESCE(TRY_CAST(days.value AS DOUBLE) < lowest.number, days.value < lowest.value)
                ) AS value
            FROM
                days
        ),"""
        else:
            binning = ""
        # NULL without rows on a side (GREATEST would skip the NULL)
        actual, expected = (
            f"IF(ANY_VALUE({rows}) IS NULL, NULL, GREATEST(COUNT(*) FILTER (WHERE {side}) * 1e0 / ANY_VALUE({rows}), "
            f"{self.PSI_EPSILON}))"
            for side, rows in (("is_current", "current_rows"), ("NOT is_current", "reference_rows"))
        )
        raw = (
            """
                COUNT(*) FILTER (WHERE is_current) * 1e0 / ANY_VALUE(current_rows) AS share,
                COUNT(*) FILTER (WHERE NOT is_current) * 1e0 / ANY_VALUE(reference_rows) AS reference_share,"""
            if unclamped
            else ""
        )
        return f"""
        WITH
        {self._rows()},{binning}
        shares AS (
            SELECT
                value,{"MIN(shown) AS shown," if self._is_variant and not self.bins else ""}{raw}
                {actual} AS actual,
                {expected} AS expected
            FROM
                {groups}, counts
            GROUP BY
                value
        )"""

    def _check(self, duckdb_client: duckdb.DuckDBPyConnection, query: str) -> tuple[list[dict], QueryError]:
        """Run the query; with `bins`, if it failed, check for a column whose quantiles DuckDB can't compute.

        Raises:
            CheckError: If `bins` are set for a column without quantiles (e.g. VARCHAR or BOOLEAN), instead of the
                query's long binder error (https://github.com/ottogroup/koality/issues/231); or for the KS statistic of
                a text column with numbers in another order as text (https://github.com/ottogroup/koality/issues/837).

        """
        data, error = super()._check(duckdb_client, query)
        # Without rows only to bind the query (`query_error`)
        if data and error is None and self.method == "ks":
            type_ = self.column_type(duckdb_client, self.in_memory_column, self.table_ref(self.table))
            if type_ is not None and _is_text_type(type_) and self._misorders_numbers(duckdb_client):
                raise self._text_order_error(type_)
        if error and self.bins:
            column, table = self.in_memory_column, self.table_ref(self.table)
            try:
                # DESCRIBE binds the query without running it
                execute_query(f"DESCRIBE SELECT QUANTILE_CONT({column}, 0.5) FROM {table}", duckdb_client, None, None)
            except duckdb.BinderException as e:
                try:
                    rows = duckdb_client.query(f"DESCRIBE SELECT {column} FROM {table}").fetchall()
                except duckdb.InterruptException:
                    raise
                except duckdb.Error:
                    # E.g. a misspelled column, which the query reports
                    rows = []
                if rows:
                    msg = (
                        f"bins need a numeric, date or time column, and {self.check_column} is {rows[0][1]}: "
                        "without bins, each value is a category"
                    )
                    raise CheckError(msg) from e
            except duckdb.InterruptException:
                raise
            except duckdb.Error:
                # E.g. a missing table, which the query reports
                pass
        return data, error

    def _misorders_numbers(self, duckdb_client: duckdb.DuckDBPyConnection) -> bool:
        """Return whether two of the (text) values are numbers in another order than theirs, e.g. '10' and '9'.

        Not e.g. ISO dates or numbers of one length, whose text is in their order.
        """
        query = f"""
        WITH
        {self._rows()},
        numbers AS (
            SELECT
                TRY_CAST(value AS DOUBLE) AS number,
                MAX(number) OVER (ORDER BY value ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS largest_before
            FROM
                (SELECT DISTINCT value FROM days)
            WHERE
                isfinite(TRY_CAST(value AS DOUBLE))
        )
        SELECT COALESCE(BOOL_OR(number < largest_before), FALSE) FROM numbers
        """
        rows, error = super()._check(duckdb_client, query)
        return error is None and bool(next(iter(rows[0].values())))

    def assemble_query(self) -> str:
        """Assemble the query of the PSI or KS statistic of the checked day against the reference days.

        Unrounded, so that a drift just above a threshold fails it (https://github.com/ottogroup/koality/issues/643).
        """
        if self.method == "psi":
            return f"""
            {self._psi_shares()}
            SELECT
                SUM((actual - expected) * LN(actual / expected)) AS {self.name}
            FROM
                shares
            """
        # The largest difference of the cumulative shares, |actual / current_rows - expected / reference_rows|, of
        # whole numbers: no floating-point error before the division (`* 1e0`: also under integer_division)
        return f"""
        WITH
        {self._rows()},
        distributions AS (
            SELECT
                SUM(COUNT(*) FILTER (WHERE is_current)) OVER (ORDER BY value) AS actual,
                SUM(COUNT(*) FILTER (WHERE NOT is_current)) OVER (ORDER BY value) AS expected,
                ANY_VALUE(current_rows) AS current_rows,
                ANY_VALUE(reference_rows) AS reference_rows
            FROM
                days, counts
            GROUP BY
                value
        )
        SELECT
            MAX(ABS(actual * reference_rows - expected * current_rows)) * 1e0
                / (CAST(ANY_VALUE(current_rows) AS DOUBLE) * ANY_VALUE(reference_rows)) AS {self.name}
        FROM
            distributions
        """

    def diagnostics_query(self) -> tuple[str, str] | None:
        """Return the categories whose share changed the most (PSI without bins)."""
        if self.method != "psi" or self.bins:
            return None
        query = f"""
        {self._psi_shares(unclamped=True)}
        SELECT
            {"shown AS value" if self._is_variant else "value"},
            ROUND(share, 4) AS share,
            ROUND(reference_share, 4) AS reference_share
        FROM
            shares
        WHERE
            actual <> expected
        ORDER BY
            (actual - expected) * LN(actual / expected) DESC, {"shares.value" if self._is_variant else "value"}
        LIMIT {self.diagnostics_sample_size}
        """
        return "Values whose share changed the most (share, reference share)", query

    def assemble_data_exists_query(self) -> str:
        """Assemble the query that finds a table without rows on the checked day.

        A day of only NULLs has rows: its value is NULL, which fails (https://github.com/ottogroup/koality/issues/886).
        """
        date_column = self._date_column()
        where = self._where(self.filters)
        where = "AND " + where.removeprefix("WHERE\n") if where else ""
        return f"""
        SELECT
            IF(COUNT(*) > 0, '', {sql_literal(self.table)}) AS empty_table
        FROM
            {self.table_ref(self.table)}
        WHERE
            {date_column} = {self._day()}
            {where}
        """


def _like_pattern(pattern: str) -> str:
    r"""Return a forbidden column's name as a LIKE pattern escaped by `\`: `*` as `%`, `?` as `_`.

    >>> _like_pattern("*_ssn")
    '%\\_ssn'
    """
    escaped = pattern.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return escaped.replace("*", "%").replace("?", "_")


class SchemaCheck(DataQualityCheck):
    """Check that a table has the expected columns with the expected types: the number of those it lacks or mistypes.

    The value counts the columns of `expected` that the table doesn't have, or has with another type; its other
    columns count only with `allow_extra_columns: false` (each column not in `expected`) or when `forbidden` names
    them (https://github.com/ottogroup/koality/issues/540), so an `upper_threshold` of 0 requires all of them (and no
    other or forbidden one). Column names are compared ignoring case,
    types ignoring case and spaces, as the source names them: DuckDB's names for DuckDB and the databases it
    attaches (as `DESCRIBE` shows them, e.g. `VARCHAR`, `DECIMAL(18,3)` or `STRUCT(shop VARCHAR)`), BigQuery's for
    BigQuery (e.g. `STRING`, `INT64`; see `Backend.column_types`). The check reads no rows, so the filters only name
    the result (its date and identifier), and a day without rows isn't missing data.

    With `expected="previous"` (https://github.com/ottogroup/koality/issues/631), the expected columns are the table's
    at the last run, which the executor reads from `schema_table` into `previous` before the check runs and appends
    the current ones (`current_columns`) to after it: the value counts the changes since, those in `on` (a column
    `added`, `removed` or `retyped`; `allow_extra_columns=False` counts added ones too), and the forbidden columns.
    Without a last run, only those.

    Args:
        table: The table to check (e.g. "orders", or "dataset.orders" in BigQuery).
        expected: Each expected column with its type, e.g. `{"order_id": "BIGINT", "shop": "VARCHAR"}`, or
            `"previous"`: the table's columns at the last run.
        allow_extra_columns: Whether the table may have columns not in `expected` (default); if False, each counts.
        forbidden: Names of columns the table must not have, each counted, e.g. `["email", "*_ssn"]`; `*` stands for
            any characters and `?` for one, ignoring case. An expected column can't be forbidden by its name, and a
            name with wildcards doesn't count the expected columns it matches.
        lower_threshold: The check fails if its result is below this.
        upper_threshold: The check fails if its result is above this, e.g. 0 for no missing or mistyped column.
        check_column: The column the results show (optional; the check doesn't use it).
        on: With `expected="previous"`, the changes that count: `added`, `removed` and `retyped` (all by default).

    `database_accessor` and `database_provider` are as in [`DataQualityCheck`][koality.checks.DataQualityCheck].
    Further keyword options: see [`CheckOptions`][koality.checks.CheckOptions]. With a `database_accessor`, the
    executor fetches only the table's column types, not its rows.

    Example:
        ```python
        from koality.checks import SchemaCheck

        SchemaCheck(
            database_accessor="",
            database_provider=None,
            table="orders",
            expected={"order_id": "BIGINT", "shop": "VARCHAR", "revenue": "DECIMAL(18,2)"},
            upper_threshold=0,
        )
        ```

    """

    def __init__(
        self,
        database_accessor: str,
        database_provider: DatabaseProvider | None,
        table: str,
        expected: dict[str, str] | Literal["previous"],
        lower_threshold: float = -math.inf,
        upper_threshold: float = math.inf,
        *,
        allow_extra_columns: bool = True,
        forbidden: Iterable[str] | None = None,
        check_column: str | None = None,
        on: Iterable[str] | None = None,
        **options: Unpack[CheckOptions],
    ) -> None:
        """Initialize the schema check."""
        #: Whether `expected` are the table's columns at the last run (see `previous`)
        self.compares_previous = expected == "previous"
        #: The changes that count with `compares_previous`: `added`, `removed`, `retyped`
        self.on: tuple[str, ...] = ()
        #: Set by the executor to the table's columns and types at the last run, None without one
        self.previous: dict[str, str] | None = None
        #: The table's columns and types as the check found them, with `compares_previous` (None if it errored)
        self.current_columns: dict[str, str] | None = None
        if isinstance(expected, str):
            expected = self._previous_options(expected, on)
        elif on is not None:
            msg = "on (the changes that count) is for expected: previous"
            raise KoalityError(msg)
        elif not expected:
            msg = "expected needs at least one column with its type"
            raise KoalityError(msg)
        if any(not column.strip() or not type_.strip() for column, type_ in expected.items()):
            msg = "expected columns and types can't be blank"
            raise KoalityError(msg)
        if len({column.lower() for column in expected}) < len(expected):
            msg = "expected names a column twice (column names are compared ignoring case)"
            raise KoalityError(msg)
        self.expected = dict(expected)
        if isinstance(forbidden, str) or not all(isinstance(name, str) for name in forbidden or []):
            msg = "forbidden is a list of column names, e.g. ['email', '*_ssn']"
            raise KoalityError(msg)
        try:
            #: The names of forbidden columns (see `forbidden_columns`)
            self.forbidden = forbidden_columns(list(forbidden or []), self.expected)
        except ValueError as e:
            raise KoalityError(str(e)) from e
        self.allow_extra_columns = allow_extra_columns
        #: Set by the executor to its backend's columns that the table doesn't store (e.g. BigQuery's `_PARTITIONTIME`),
        #: upper-cased: they aren't unexpected, nor forbidden
        self.pseudo_columns: frozenset[str] = frozenset()
        #: Set by the executor to the staged table holding the column types, fetched by `Backend.column_types`
        self.staged_table: str | None = None
        super().__init__(
            database_accessor=database_accessor,
            database_provider=database_provider,
            table=table,
            check_column=check_column,
            lower_threshold=lower_threshold,
            upper_threshold=upper_threshold,
            **options,
        )

    def _previous_options(self, expected: str, on: Iterable[str] | None) -> dict[str, str]:
        """Set `on` for `expected="previous"`, rejecting another text."""
        if expected != "previous":
            msg = f"expected is the columns with their types, or 'previous', not {expected!r}"
            raise KoalityError(msg)
        if isinstance(on, str):
            msg = f"on is a list of changes, e.g. ['added'], not {on!r}"
            raise KoalityError(msg)
        self.on = tuple(SCHEMA_CHANGES if on is None else dict.fromkeys(on))
        if not self.on or any(change not in SCHEMA_CHANGES for change in self.on):
            msg = f"on is one or more of {', '.join(SCHEMA_CHANGES)}, not {list(self.on)}"
            raise KoalityError(msg)
        return {}

    def assemble_name(self) -> str:
        """Return the check name, `schema_mismatches`."""
        return "schema_mismatches"

    def check(self, duckdb_client: duckdb.DuckDBPyConnection) -> dict:
        """Check the table's columns; with `compares_previous`, against `previous`, keeping them (`current_columns`)."""
        if self.compares_previous:
            self.current_columns = None
        result = super().check(duckdb_client)
        # Not of a table that's missing (table_exists) or a query that errored: the next run compares with the last
        if self.compares_previous and self.status != "ERROR" and result.get("METRIC_NAME") == self.name:
            # Read where its query read them: staged, or DESCRIBE's
            try:
                rows = duckdb_client.sql(f"SELECT column_name, column_type FROM {self._columns()}").fetchall()
            except duckdb.InterruptException:
                raise
            except duckdb.Error:
                # Its query read them; none kept, so the next run compares with the last ones
                rows = None
            self.current_columns = None if rows is None else {str(column): str(type_) for column, type_ in rows}
        return result

    def cast_columns(self) -> list[str]:
        """Return no columns: the check reads the table's column types, not its values."""
        return []

    def _columns(self) -> str:
        """Return the relation of the table's columns (column_name, column_type): the staged one, or DESCRIBE's."""
        if self.staging_catalog and self.staged_table:
            return staged_table_ref(self.staging_catalog, self.staged_table)
        return f"(DESCRIBE {qualify_table_name('', self.table)})"

    def _other_columns(self) -> str:
        """Return the table's columns that count though not in `expected` (unexpected or forbidden ones), if any."""
        if self.allow_extra_columns and not self.forbidden:
            return ""
        # An expected column isn't forbidden, also not by a name with wildcards
        condition = "NOT EXISTS (SELECT 1 FROM expected WHERE LOWER(expected.column_name) = LOWER(actual.column_name))"
        if self.allow_extra_columns:
            forbidden = "\n                        OR ".join(
                f"LOWER(actual.column_name) LIKE LOWER({sql_literal(_like_pattern(pattern))}) ESCAPE '\\'"
                for pattern in self.forbidden
            )
            condition += f"\n                    AND ({forbidden})"
        if self.pseudo_columns:
            pseudo = ", ".join(sql_literal(column) for column in sorted(self.pseudo_columns))
            condition += f"\n                    AND UPPER(actual.column_name) NOT IN ({pseudo})"
        return f"""
                UNION ALL
                SELECT
                    {len(self.expected)} AS ordinal,
                    actual.column_name,
                    NULL AS expected_type,
                    actual.column_type AS actual_type
                FROM
                    {self._columns()} AS actual
                WHERE
                    {condition}"""

    def _mismatches(self) -> str:
        """Return the CTEs whose `mismatches` are the expected columns missing (without a type) or of another type.

        And the other columns that count (`allow_extra_columns`, `forbidden`), without an expected type. With
        `compares_previous`, the changes since the last run (`_changes`).
        """
        if self.compares_previous:
            return self._changes()
        expected = ",\n                ".join(
            f"({ordinal}, {sql_literal(column)}, {sql_literal(type_)})"
            for ordinal, (column, type_) in enumerate(self.expected.items())
        )
        return f"""
        WITH
            expected (ordinal, column_name, column_type) AS (
                VALUES
                {expected}
            ),
            mismatches AS (
                SELECT
                    expected.ordinal,
                    expected.column_name,
                    expected.column_type AS expected_type,
                    actual.column_type AS actual_type
                FROM
                    expected
                    LEFT JOIN {self._columns()} AS actual ON LOWER(actual.column_name) = LOWER(expected.column_name)
                WHERE
                    actual.column_type IS NULL
                    OR UPPER(REPLACE(actual.column_type, ' ', '')) <> UPPER(REPLACE(expected.column_type, ' ', '')){self._other_columns()}
            )
        """  # noqa: E501

    def _changes(self) -> str:
        """Return the CTEs whose `mismatches` are the changes in `on` since the last run's columns (`previous`).

        By exact name, as both are the table's own (which may have names that differ only in case): `removed` and
        `retyped` the last run's columns, `added` the table's others (also with `allow_extra_columns: false`), and
        the forbidden ones, every run. Without a last run, only the forbidden ones; still reading the table's
        columns, so that a missing table is `table_exists`.
        """
        previous = self.previous or {}
        if previous:
            rows = ",\n                    ".join(
                f"({ordinal}, {sql_literal(column)}, {sql_literal(type_)})"
                for ordinal, (column, type_) in enumerate(previous.items())
            )
            values = f"(VALUES\n                    {rows}\n                )"
            expected = f"SELECT * FROM {values} AS v(ordinal, column_name, column_type)"
        else:
            expected = "SELECT 0 AS ordinal, NULL::VARCHAR AS column_name, NULL::VARCHAR AS column_type WHERE FALSE"
        retyped = (
            "(actual.column_type IS NOT NULL AND UPPER(REPLACE(actual.column_type, ' ', '')) <> "
            "UPPER(REPLACE(expected.column_type, ' ', '')))"
        )
        changed = [
            *(["actual.column_type IS NULL"] if "removed" in self.on else []),
            *([retyped] if "retyped" in self.on else []),
        ]
        others = []
        if self.previous is not None and ("added" in self.on or not self.allow_extra_columns):
            others.append("NOT EXISTS (SELECT 1 FROM expected WHERE expected.column_name = actual.column_name)")
        others += [
            f"LOWER(actual.column_name) LIKE LOWER({sql_literal(_like_pattern(pattern))}) ESCAPE '\\'"
            for pattern in self.forbidden
        ]
        condition = "(" + " OR ".join(others) + ")" if others else "FALSE"
        if self.pseudo_columns:
            pseudo = ", ".join(sql_literal(column) for column in sorted(self.pseudo_columns))
            condition += f" AND UPPER(actual.column_name) NOT IN ({pseudo})"
        return f"""
        WITH
            expected AS (
                {expected}
            ),
            changes AS (
                SELECT
                    expected.ordinal,
                    expected.column_name,
                    expected.column_type AS expected_type,
                    actual.column_type AS actual_type
                FROM
                    expected
                    LEFT JOIN {self._columns()} AS actual ON actual.column_name = expected.column_name
                WHERE
                    {" OR ".join(changed) or "FALSE"}
                UNION ALL
                SELECT
                    {len(previous)} AS ordinal,
                    actual.column_name,
                    NULL AS expected_type,
                    actual.column_type AS actual_type
                FROM
                    {self._columns()} AS actual
                WHERE
                    {condition}
            ),
            -- A column once, e.g. one retyped that's forbidden too
            mismatches AS (
                SELECT * FROM changes QUALIFY ROW_NUMBER() OVER (PARTITION BY column_name ORDER BY ordinal) = 1
            )
        """

    def assemble_query(self) -> str:
        """Assemble the query that counts the expected columns missing or of another type."""
        return f"""
        {self._mismatches()}
        SELECT
            COUNT(*) AS {self.name}
        FROM
            mismatches
        """

    def diagnostics_query(self) -> tuple[str, str]:
        """Return the expected columns missing or of another type, in the order of `expected`; then the others."""
        query = f"""
        {self._mismatches()}
        SELECT
            column_name AS "column",
            expected_type,
            actual_type
        FROM
            mismatches
        ORDER BY
            ordinal,
            LOWER(column_name)
        LIMIT {self.diagnostics_sample_size}
        """
        if self.compares_previous:
            return "Columns changed since the last run (type then, type now)", query
        if self.allow_extra_columns and not self.forbidden:
            return "Columns missing or of another type (expected type, actual type)", query
        others = "unexpected" if not self.allow_extra_columns else "forbidden"
        return f"Columns missing, of another type or {others} (expected type, actual type)", query

    def assemble_data_exists_query(self) -> str:
        """Return a query that finds no missing data: the check reads the table's columns, not its rows."""
        return """
        SELECT
            '' AS empty_table
        """
