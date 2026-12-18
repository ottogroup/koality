# Copyright (c) 2026 koality maintainers
"""How SQL of the user's, a ReconciliationCheck's aggregate or a ConditionCheck's condition, reads a VARIANT's numbers.

DuckDB rounds a VARIANT's number to an integer to calculate with it (9.5 + 0 is 10), and compares it by its type
(https://github.com/ottogroup/koality/issues/851). So the VARIANT is cast to the type its numbers have, which is looked
up in the check's rows (`comparison.numbers_query`), and DuckDB runs the SQL as of a column of that type, whatever it
does with it: integers stay integers and DECIMALs DECIMALs (https://github.com/ottogroup/koality/issues/857,
https://github.com/ottogroup/koality/issues/858, https://github.com/ottogroup/koality/issues/859).

Numbers of several types are read as the one type that holds them all. Where there's none, or the column also has other
values (e.g. text), the parts of the SQL that calculate with the VARIANT, or compare it, are rewritten to do so by its
numbers (`_Rewriter.visit`), but what is computed per row of numbers only is so as above (`_Rewriter.by_kind`). What
checks write themselves is in `koality.comparison`.
"""

import copy
import functools
import json
import re
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from typing import Any, Literal

import duckdb

from koality.comparison import (
    NOT_COMPARABLE,
    Numbers,
    compared_variants,
    compares_exactly,
    distinct_key,
    extreme,
    farthest_of,
    integers_only,
    is_number_type,
    number_as,
    number_kind,
    same_kind_of_number,
    total_of,
)

#: Operators that calculate: with a number, and those that also take a day or an interval
_MULTIPLYING = frozenset({"*", "/", "//", "%", "^", "**"})
_ADDING = frozenset({"+", "-"})
#: Aggregates of numbers, and functions of one
_OF_NUMBERS = frozenset(
    {
        *("avg", "favg", "fsum", "kahan_sum", "kurtosis", "kurtosis_pop", "mad", "mean", "median", "product"),
        *("quantile", "quantile_cont", "quantile_disc", "sem", "skewness", "stddev", "stddev_pop", "stddev_samp"),
        *("sum", "sumkahan", "var_pop", "var_samp", "variance"),
    },
)
_FUNCTIONS = frozenset(
    {
        *("abs", "cbrt", "ceil", "ceiling", "even", "exp", "floor", "ln", "log", "log10", "log2", "mod", "pow"),
        *("power", "round", "round_even", "sign", "sqrt", "trunc", "truncate"),
    },
)
_OPERATORS = {
    "COMPARE_EQUAL": "=",
    "COMPARE_NOTEQUAL": "!=",
    "COMPARE_DISTINCT_FROM": "IS DISTINCT FROM",
    "COMPARE_NOT_DISTINCT_FROM": "IS NOT DISTINCT FROM",
    "COMPARE_GREATERTHAN": ">",
    "COMPARE_GREATERTHANOREQUALTO": ">=",
    "COMPARE_LESSTHAN": "<",
    "COMPARE_LESSTHANOREQUALTO": "<=",
}
#: The types of days, times and intervals, which are added to one another
_MOMENT = re.compile(r"DATE|TIME|INTERVAL")
_WHOLE = re.compile(r"U?(TINY|SMALL|BIG|HUGE)?INT(EGER)?")
#: Functions whose result is one of their arguments, and those that compare them to choose it
_PASSING = frozenset({"greatest", "if", "ifnull", "least", "nullif"})
_CHOOSING = frozenset({"greatest", "least", "nullif"})
#: Functions of a VARIANT's value as it is
_OF_ANY = frozenset({"typeof", "variant_typeof"})
#: Aggregates that order by their last argument, and those that tell the values of their one apart
_ORDERING = frozenset({"arg_max", "arg_max_null", "arg_min", "arg_min_null", "argmax", "argmin", "max_by", "min_by"})
_COUNTING, _GROUPING = frozenset({"approx_count_distinct", "entropy"}), frozenset({"histogram", "mode"})
#: Aggregates that interpolate between two numbers, of DECIMALs cut to their digits
_INTERPOLATING = frozenset({"mad", "median", "quantile_cont"})
#: The types of no number next to one, of which a choice is one: a NULL's
_NULL = '"NULL"'
#: The digits of a DECIMAL, and those its numbers are read with before the point beyond their own, for a product's
_DECIMAL_DIGITS, _SPARE_DIGITS = 38, 18

#: Reads the row of `comparison.numbers_query` of VARIANTs (SQL) in the rows a check reads; None if it reads none yet
type KindsOf = Callable[[tuple[str, ...]], tuple[Any, ...] | None]


@functools.cache
def _connection() -> duckdb.DuckDBPyConnection:
    return duckdb.connect()


def _run(sql: str, parameter: str) -> str:
    # A cursor is a connection of its own, for threads
    with _connection().cursor() as connection:
        ((result,),) = connection.execute(sql, [parameter]).fetchall()
    return result


@functools.lru_cache(maxsize=1024)
def _parsed(sql: str) -> str | None:
    """Return the expression `sql` as DuckDB parses it (JSON), None if it's no expression."""
    try:
        # On a line of its own: a trailing comment ends at its line
        parsed = json.loads(_run("SELECT json_serialize_sql(CAST(? AS VARCHAR))", f"SELECT (\n{sql}\n)"))
    except duckdb.Error:
        return None
    if parsed["error"] or len(parsed["statements"]) != 1:
        return None
    selected = parsed["statements"][0]["node"].get("select_list") or []
    return json.dumps(selected[0]) if len(selected) == 1 else None


@functools.lru_cache(maxsize=1024)
def _written(node: str) -> str:
    """Return the SQL of the expression `node` (JSON)."""
    query = json.loads(_query())
    query["statements"][0]["node"]["select_list"] = [json.loads(node)]
    return _run("SELECT json_deserialize_sql(CAST(? AS JSON))", json.dumps(query)).removeprefix("SELECT ")


@functools.cache
def _query() -> str:
    return _run("SELECT json_serialize_sql(CAST(? AS VARCHAR))", "SELECT 1")


@functools.cache
def _aggregates() -> frozenset[str]:
    """Return the names of DuckDB's aggregate functions."""
    with _connection().cursor() as connection:
        rows = connection.execute("SELECT function_name FROM duckdb_functions() WHERE function_type = 'aggregate'")
        return frozenset(name.lower() for (name,) in rows.fetchall())


class _Kinds:
    """The numbers the VARIANTs of a check's rows have (`comparison.numbers_query`), and the types to read them as.

    Examples:
        >>> _Kinds(("v",), (["INTEGER", "DECIMAL"], 1, 9, False, False, False, True, 10, 1)).types
        {'v': 'DECIMAL(28, 1)'}

    """

    def __init__(self, columns: Sequence[str], row: Sequence[Any]) -> None:
        size = len(Numbers._fields)
        #: The type that holds all numbers of each column that has any; None without one
        self.types: dict[str, str | None] = {}
        #: The columns whose values are all numbers, or NULL
        self.numeric: set[str] = set()
        #: The columns with an integer or a DECIMAL that a DOUBLE doesn't tell from the next, and with numbers of
        #: several kinds, which DuckDB tells apart
        self.inexact: set[str] = set()
        self.mixed: set[str] = set()
        for index, column in enumerate(columns):
            numbers = Numbers(*row[size * index : size * (index + 1)])
            kinds = set(numbers.kinds or [])
            if kinds - {"NULL", "OTHER"}:
                self.types[column] = _type_of_all(numbers)
            if "OTHER" not in kinds:
                self.numeric.add(column)
            if numbers.told_by_double is False:
                self.inexact.add(column)
            if len(kinds - {"NULL", "OTHER"}) > 1:
                self.mixed.add(column)

    def of_rows(self) -> dict[str, str | None]:
        """Return the type that holds all values of each column, None without one."""
        return {column: type_ if column in self.numeric else None for column, type_ in self.types.items()}


def _type_of_all(numbers: Numbers) -> str | None:
    """Return the type that holds all `numbers` exactly, None without one."""
    kinds = set(numbers.kinds or []) - {"NULL", "OTHER"}
    # Products of BIGINTs overflow, and a sum of HUGEINTs may
    integers = "HUGEINT" if numbers.hugeint and (numbers.total or 0) <= _DECIMAL_DIGITS else None
    if kinds & {"DOUBLE", "FLOAT"} and numbers.told_by_double is not False:
        return "DOUBLE"
    # Also e.g. ids of which some are DOUBLEs
    if "DECIMAL" not in kinds and numbers.whole:
        return integers
    digits = numbers.digits or 1
    # The DECIMALs' own scale, as their text has it, or if a sum of it would overflow, of the decimals that aren't zeros
    for scale in dict.fromkeys([numbers.scale or 0, numbers.decimals or 0]):
        if max(digits, numbers.total or 0) + scale <= _DECIMAL_DIGITS:
            # DuckDB's multiplication overflows in the type of its sides
            return f"DECIMAL({min(_DECIMAL_DIGITS, digits + scale + _SPARE_DIGITS)}, {scale})"
    return None


def _narrower(type_: str) -> list[str]:
    """Return `type_`, and the types to read its numbers as where SQL takes none of that type.

    Examples:
        >>> _narrower("HUGEINT"), _narrower("DECIMAL(38, 2)")[:2]
        (['HUGEINT', 'BIGINT', 'INTEGER'], ['DECIMAL(38, 2)', 'DOUBLE'])

    """
    # DECIMALs of many decimals have no product of their type
    return list(dict.fromkeys([type_, *(["DOUBLE"] if type_.startswith("DECIMAL") else []), "BIGINT", "INTEGER"]))


def by_type(sql: str, type_of: Callable[[str], str | None], cast: str, kinds_of: KindsOf | None) -> str | None:
    """Return the expression `sql` with its VARIANTs cast to the types their numbers have, for DuckDB to run as it is.

    By the kinds of the rows' values (`kinds_of`). None if they aren't known, if a VARIANT that an aggregate reads has
    no one type that holds them, e.g. as it also has text, or if DuckDB can't read `sql`; see `reads_numbers`.
    """
    if kinds_of is None or (parsed := _parsed(sql)) is None:
        return None
    rewriter = _Rewriter(type_of, cast, exact=True)
    root = json.loads(parsed)
    if (kinds := rewriter.read_kinds(root, kinds_of)) is None or not kinds.types:
        return None
    rewritten = rewriter.by_kind(root) if _is_scalar(root) else None
    if rewritten is None and all(kinds.of_rows().get(leaf) for leaf in rewriter.leaves(root)):
        rewritten = rewriter.typed(root)
    # Which binds (`typed`)
    return None if rewritten is None else rewriter.sql(rewritten)


def parses(sql: str) -> bool:
    """Return whether DuckDB reads `sql` as one expression, as which its VARIANTs are cast."""
    return _parsed(sql) is not None


def reads_numbers(
    sql: str,
    type_of: Callable[[str], str | None],
    cast: str,
    *,
    exact: bool = True,
    kinds_of: KindsOf | None = None,
    extremes: Collection[tuple[str, str]] = (),
) -> str:
    """Return the expression `sql`, which calculates with and compares the numbers of VARIANTs by value.

    As `by_type`, by the kinds of the rows' values (`kinds_of`), or where it returns None, by the types of its parts
    (`type_of`, of SQL). Then a value that isn't a number is an error where it's calculated with, or ordered with a
    number, which says to `cast` it; by `=` it's another value. In conditions joined by AND or OR, which DuckDB all
    evaluates, its order with a number is NULL, so that another condition can leave it out. Without `exact`, a SUM or
    AVG of integers is of DOUBLEs, too. `extremes` are the functions and values (SQL) of each MIN and MAX read as a
    number. SQL without a VARIANT, or that DuckDB can't read, is as it is; so is a subquery.
    """
    if (typed := by_type(sql, type_of, cast, kinds_of)) is not None:
        return typed
    if (parsed := _parsed(sql)) is None:
        return sql
    rewriter = _Rewriter(type_of, cast, exact=exact, extremes=extremes)
    root = json.loads(parsed)
    if not rewriter.has_variant(root):
        return sql
    rewriter.read_kinds(root, kinds_of)
    first = None
    for number in _narrower(rewriter.number_type()):
        rewriter.number, rewriter.slots = number, []
        rewritten = rewriter.visit(root)
        if not rewriter.slots:
            return sql
        result = rewriter.sql(rewritten)
        if type_of(result) is not None:
            return result
        first = first or result
    return first or sql


def exact_total(
    sql: str,
    type_of: Callable[[str], str | None],
    cast: str,
    kinds_of: KindsOf | None = None,
) -> str | None:
    """Return the aggregate (SQL) of whether `sql`, as `reads_numbers` returns it, has no rounding error.

    As it's one SUM, of integers only, also negative or with a constant instead of a NULL; None of other SQL.
    """
    root = json.loads(_parsed(sql) or "{}")
    while values := _wrapped(root):
        root = values[0]
    if root.get("class") != "FUNCTION" or str(root["function_name"]).lower() != "sum":
        return None
    rewriter = _Rewriter(type_of, cast, exact=True)
    rewriter.read_kinds(root, kinds_of)
    rewriter.visit(root)
    return None if rewriter.calculates else rewriter.integers


def _wrapped(node: Mapping[str, Any]) -> list[Any]:
    """Return the values of `node` if it's the first, its negative, or a constant if it's NULL; [] of another."""
    if node.get("class") == "FUNCTION" and node["function_name"] in ("-", "abs") and len(node["arguments"]) == 1:
        return [node["arguments"][0]["expression"]]
    values = node["children"] if node.get("type") == "OPERATOR_COALESCE" else []
    return values if all(value["class"] == "CONSTANT" for value in values[1:]) else []


def _is_scalar(node: object) -> bool:
    """Return whether `node` is computed per row: it has no aggregate and no window function, but in a subquery."""
    if isinstance(node, list):
        return all(_is_scalar(child) for child in node)
    if not isinstance(node, Mapping) or node.get("class") == "SUBQUERY":
        return True
    if node.get("class") == "WINDOW":
        return False
    if node.get("class") == "FUNCTION" and str(node["function_name"]).lower() in _aggregates() | {"count_star"}:
        return False
    return all(_is_scalar(child) for child in node.values())


class _UntypedError(Exception):
    """A VARIANT that the SQL reads as such, e.g. a CASE's result that is compared with text: `_Rewriter.visit` it."""


class _Rewriter:
    """Rewrites an expression (DuckDB's JSON), with a column that stands for each part it writes in SQL itself."""

    def __init__(
        self,
        type_of: Callable[[str], str | None],
        cast: str,
        *,
        exact: bool,
        extremes: Collection[tuple[str, str]] = (),
    ) -> None:
        self.type_of, self.cast, self.exact = type_of, cast, exact
        #: The MINs and MAXes read as numbers, as DuckDB writes their values
        self.extremes = {(name.lower(), _written(value)) for name, sql in extremes if (value := _parsed(sql))}
        #: The kinds of the rows' values, None if they aren't known; and the type a VARIANT is calculated with as
        self.kinds: _Kinds | None = None
        self.number = "DOUBLE"
        #: Whether `visit` is of a value that is no number, which conditions joined with another keep out of it
        self.keeps_out = False
        #: The SQL of the parts, by the number in their column's name
        self.slots: list[str] = []
        #: Whether the last total is of integers only (SQL), and whether anything is calculated as DOUBLEs
        self.integers: str | None = None
        self.calculates = False

    def sql(self, node: object) -> str:
        """Return the SQL of `node`, with that of the parts."""
        text = _written(json.dumps(node))
        # A part's SQL has its own parts' already
        return re.sub(r"koality_slot_(\d+)", lambda match: self.slots[int(match[1])], text)

    def slot(self, sql: str) -> dict[str, Any]:
        """Return the column that stands for `sql`."""
        self.slots.append(f"({sql})")
        name = f"koality_slot_{len(self.slots) - 1}"
        return {"class": "COLUMN_REF", "type": "COLUMN_REF", "alias": "", "column_names": [name]}

    def _is_leaf(self, node: Mapping[str, Any]) -> bool:
        """Return whether `node` is a VARIANT read per row: a column, or a part of one, e.g. `v['a']`."""
        kind = node.get("class")
        if kind == "FUNCTION" and str(node["function_name"]).lower() in _aggregates() | _PASSING:
            return False
        if kind not in ("COLUMN_REF", "FUNCTION", "OPERATOR", "CAST") or node.get("type") == "OPERATOR_COALESCE":
            return False
        return self.type_of(self.sql(node)) == "VARIANT" and _is_scalar(node)

    def leaves(self, node: object) -> list[str]:
        """Return the VARIANTs (SQL) that `node` reads, but for their type, as NULLs or with a cast; each once."""
        if isinstance(node, list):
            return list(dict.fromkeys(leaf for child in node for leaf in self.leaves(child)))
        if not isinstance(node, Mapping):
            return []
        if node.get("class") == "SUBQUERY":
            return self.leaves(node.get("child")) if self._selects_numbers(node) else []
        if self._is_leaf(node):
            return [self.sql(node)]
        read = [value for key, value in node.items() if key != "lhs"]
        if (own := _read_as_it_is(node)) is not None:
            read = [value for value in own if not self._is_leaf(value)]
        return self.leaves(read)

    def read_kinds(self, node: object, kinds_of: KindsOf | None) -> "_Kinds | None":
        """Return the `kinds` of the VARIANTs of `node`, read with `kinds_of`; None without any, or any row."""
        leaves = tuple(self.leaves(node)) if kinds_of is not None else ()
        row = kinds_of(leaves) if leaves and kinds_of is not None else None
        self.kinds = _Kinds(leaves, row) if row else None
        return self.kinds

    def number_type(self, leaves: Iterable[str] | None = None) -> str:
        """Return the type that holds the numbers of the VARIANTs `leaves` (by default all), DOUBLE without one."""
        if self.kinds is None:
            return "DOUBLE"
        types = {type_ for leaf, type_ in self.kinds.types.items() if leaves is None or leaf in leaves}
        if types and types <= {"BIGINT", "HUGEINT"}:
            return "HUGEINT" if "HUGEINT" in types else "BIGINT"
        (type_,) = types if len(types) == 1 else (None,)
        return "DOUBLE" if type_ in (None, "FLOAT") else type_

    def _rounds(self, node: Mapping[str, Any], index: int) -> bool:
        """Return whether the function `node` calculates with DOUBLEs of its argument `index`, also of integers."""
        if str(node["function_name"]).lower() in _OF_NUMBERS:
            return True
        arguments = [*node["arguments"]]
        arguments[index] = {**arguments[index], "expression": self.slot("CAST(NULL AS BIGINT)")}
        return self.type_of(self.sql({**node, "arguments": arguments})) == "DOUBLE"

    def _number_of(self, column: str, *, rounds: bool) -> str:
        """Return the VARIANT `column` (SQL) as a number to calculate with, the nearest DOUBLE if SQL `rounds` it."""
        checked = not rounds and self.kinds is not None and bool(self.kinds.inexact)
        return number_as(column, self.number, self.cast, checked=checked)

    def typed(self, node: Any) -> Any | None:  # noqa: ANN401 - JSON
        """Return `node` with each of its VARIANTs cast to the type that holds its numbers.

        Where DuckDB has no function of that type, cast to an integer type it has one of (`_narrower`), e.g. for
        `chr(65 + v)`; a number that isn't whole is an error then. None if it has none of numbers, e.g. `lower(v)`, or
        reads a VARIANT as such.
        """
        reads = self.kinds.types if self.kinds is not None else {}
        try:
            rewritten = self._cast(node, reads, 0)
            return rewritten if self._binds(rewritten) else self._cast(node, reads, 0, fits=True)
        except _UntypedError:
            return None

    def _binds(self, node: object) -> bool:
        return self.type_of(self.sql(node)) is not None

    def _read(self, leaf: str, type_: str, step: int) -> str:
        """Return the VARIANT `leaf` (SQL), whose numbers `type_` holds, as the type `step` of `_narrower(type_)`.

        One that it doesn't hold, e.g. of a row added since, is an error.
        """
        types = _narrower(type_)
        read_as = types[min(step, len(types) - 1)]
        # Not a DECIMAL rounded to a DOUBLE, nor a long id of a row added since (https://github.com/ottogroup/koality/issues/923)
        return number_as(leaf, read_as, self.cast, checked=read_as != type_ or read_as == "DOUBLE")

    def _cast(  # noqa: C901, PLR0911, PLR0912 - one per kind of node
        self,
        node: Any,  # noqa: ANN401 - JSON
        reads: Mapping[str, str | None],
        step: int,
        *,
        fits: bool = False,
    ) -> Any:  # noqa: ANN401 - JSON
        """Return `typed` of `node` with the types `step` of `_narrower`; with `fits`, each part the first it can."""

        def cast(part: Any, *, fits: bool = fits) -> Any:  # noqa: ANN401 - JSON
            return self._cast(part, reads, step, fits=fits)

        if isinstance(node, list):
            return [cast(child) for child in node]
        if not isinstance(node, Mapping):
            return node
        if node.get("class") == "SUBQUERY":
            if self.kinds is None or not self._selects_numbers(node):
                return node
            # DuckDB looks every row's up, also of those a CASE leaves out
            return {**node, "child": self._cast(node["child"], self.kinds.of_rows(), step, fits=fits)}
        kind = node.get("class")
        if self._is_leaf(node):
            leaf = self.sql(node)
            if (type_ := reads.get(leaf)) is None:
                return node
            return {**self.slot(self._read(leaf, type_, step)), "alias": node.get("alias", "")}
        if (own := _read_as_it_is(node)) is not None and all(self._is_leaf(value) for value in own):
            return node
        if kind == "LAMBDA":
            # Its parameters aren't the columns of their names
            names = set(map(self.sql, _columns(node["lhs"])))
            own_reads = {leaf: None if leaf in names else type_ for leaf, type_ in reads.items()}
            return {key: value if key == "lhs" else self._cast(value, own_reads, step) for key, value in node.items()}
        if kind == "WINDOW" and self.kinds is not None:
            # Of other rows than the node's, so as the type of all
            reads = self.kinds.of_rows()
        if not self._has_leaf(node):
            return node
        compared = self._compared(kind, str(node.get("type")), node)
        choice = [side for _, side in compared] or _results(node)
        choice_types = [self._type(part) for part in choice]
        if "VARIANT" in choice_types and any(
            type_ not in (None, "VARIANT", _NULL) and not is_number_type(type_) for type_ in choice_types
        ):
            # As DuckDB compares it with text, a day etc., or chooses one of them: not converted to a number
            raise _UntypedError
        if compared:
            sides = [cast(side) for _, side in compared]
            types = [self.type_of(self.sql(side)) for side in sides]
            if (
                "VARIANT" in choice_types
                and all(map(is_number_type, types))
                and not all(compares_exactly(str(types[0]), str(other)) for other in types[1:])
            ):
                operators = [(operator, self.sql(side)) for (operator, _), side in zip(compared, sides, strict=True)]
                return self.slot(self._comparison(operators, types, joined=False))
            parts = iter(sides)
            result = _mapped(node, lambda _: next(parts))
        else:
            result = {key: value if key == "type_expr" else cast(value) for key, value in node.items()}
        if kind == "CONJUNCTION":
            result = self._guarded(result)
        if kind == "FUNCTION":
            # A `//` of whole numbers, as DuckDB divides the integers it reads VARIANTs as
            result = (
                self._whole_division(node, result)
                if node["function_name"] == "//"
                else self._interpolating(node, result)
            )
            result = self._filtered(node, result)
        if not fits or kind is None or self._binds(result):
            return result
        for narrower in range(1, 4):
            if self._binds(other := self._cast(node, reads, narrower)):
                return other
        raise _UntypedError

    def _selects_numbers(self, node: Mapping[str, Any]) -> bool:
        """Return whether the subquery `node` is one of numbers that a value is compared with, e.g. by an IN."""
        if node.get("child") is None:
            return False
        selected = {**node, "subquery_type": "SCALAR", "child": None}
        return is_number_type(self.type_of(self.sql(selected)))

    def _has_leaf(self, node: object) -> bool:
        return bool(self.leaves(node))

    def _guarded(self, node: Mapping[str, Any], others: Mapping[str, Any] | None = None) -> Any:  # noqa: ANN401 - JSON
        """Return `node`, conditions joined by AND or OR, so that one of them keeps a value out of another's error.

        DuckDB evaluates them all, but not a CASE's: first those without an error. Nor of what `node` was before it was
        rewritten, `others`, those that read a VARIANT which is no number, but for its type.
        """
        conditions = [self.sql(child) for child in node["children"]]
        reads = [False] * len(conditions) if others is None else [self._converts(child) for child in others["children"]]
        safe = [
            condition
            for condition, converts in zip(conditions, reads, strict=True)
            if NOT_COMPARABLE not in condition and not converts
        ]
        if len(safe) in (0, len(conditions)):
            return node
        operator, decides = (" AND ", "FALSE") if node["type"] == "CONJUNCTION_AND" else (" OR ", "TRUE")
        return self.slot(
            f"CASE WHEN ({operator.join(safe)}) IS {decides} THEN {decides} ELSE {operator.join(conditions)} END",
        )

    def _converts(self, node: Any) -> bool:  # noqa: ANN401 - JSON
        """Return whether `node` reads a VARIANT otherwise than for its type, as a NULL or to count it."""
        return bool(self.leaves(node)) or self._has_cast(node)

    def _has_cast(self, node: Any) -> bool:  # noqa: ANN401 - JSON
        """Return whether `node` has a CAST of a VARIANT, an error of a value that isn't of its type."""
        if isinstance(node, list):
            return any(map(self._has_cast, node))
        if not isinstance(node, Mapping):
            return False
        is_cast = node.get("class") == "CAST" and not node["try_cast"] and self._is_leaf(node["child"])
        return is_cast or any(map(self._has_cast, node.values()))

    def _filtered(self, node: Mapping[str, Any], result: Mapping[str, Any]) -> Mapping[str, Any]:
        """Return the aggregate `result`, of `node`, with arguments that read a VARIANT computed in its FILTER's rows.

        DuckDB computes them before its FILTER, also of rows whose value is an error.
        """
        if not node.get("filter"):
            return result
        where = self.sql(result["filter"])
        arguments = [
            {**argument, "expression": self.slot(f"CASE WHEN ({where}) THEN {self.sql(argument['expression'])} END")}
            if self.leaves(original["expression"])
            else argument
            for argument, original in zip(result["arguments"], node["arguments"], strict=True)
        ]
        return {**result, "arguments": arguments}

    def _interpolating(self, node: Mapping[str, Any], result: Mapping[str, Any]) -> Mapping[str, Any]:
        """Return `result`, the function `node`, of DOUBLEs if it interpolates between DECIMALs of a VARIANT."""
        if str(node["function_name"]).lower() not in _INTERPOLATING or not self.leaves(node["arguments"][0]):
            return result
        first, *others = result["arguments"]
        value = self.sql(first["expression"])
        if not str(self.type_of(value)).startswith("DECIMAL"):
            return result
        return {**result, "arguments": [{**first, "expression": self.slot(f"CAST({value} AS DOUBLE)")}, *others]}

    def _whole_division(self, node: Mapping[str, Any], result: Mapping[str, Any]) -> Any:  # noqa: ANN401 - JSON
        """Return `result`, `node` (a `//`) of numbers, as DuckDB divides the integers it reads VARIANTs as.

        An integer, but of a side that is a DOUBLE or DECIMAL itself.
        """
        read = [self.type_of(self.sql(argument["expression"])) for argument in node["arguments"]]
        whole = all(type_ == "VARIANT" or _WHOLE.fullmatch(type_ or "") for type_ in read)
        type_ = self.type_of(self.sql(result))
        return self.slot(f"trunc({self.sql(result)})") if whole and not _WHOLE.fullmatch(type_ or "") else result

    def by_kind(self, node: Mapping[str, Any]) -> Any:  # noqa: ANN401 - JSON
        """Return `node`, computed per row, `typed` for a row whose VARIANTs are numbers (or NULL), else by `visit`.

        None if it reads none, if no one type holds a VARIANT's numbers, or if it's itself read as a VARIANT.
        """
        kinds, leaves = self.kinds, self.leaves(node)
        if kinds is None or not leaves or not all(map(kinds.types.get, leaves)) or self._type(node) == "VARIANT":
            return None
        typed = self.typed(node)
        if typed is None or (type_ := self.type_of(self.sql(typed))) is None:
            return None
        if are_numbers := [f"{number_kind(leaf)} <> 'OTHER'" for leaf in leaves if leaf not in kinds.numeric]:
            others, of_others = self._of_others(node, leaves)
            if of_others is None or (of_others != type_ and not (is_number_type(type_) and is_number_type(of_others))):
                return None
            # Not the other way round, e.g. long ids as DOUBLEs
            others = f"CAST({self.sql(others)} AS {type_})"
            typed = self.slot(f"CASE WHEN {' AND '.join(are_numbers)} THEN {self.sql(typed)} ELSE {others} END")
            # A macro may have an aggregate, e.g. DuckDB's geomean
            return typed if self._binds(typed) else None
        return typed

    def _of_others(self, node: Mapping[str, Any], leaves: Iterable[str]) -> tuple[Any, str | None]:
        """Return `node`, computed per row, for a row in which one of its VARIANTs `leaves` is no number; its type."""
        rewriter = copy.copy(self)
        rewriter.kinds, rewriter.keeps_out = None, True
        for number in _narrower(self.number_type(leaves)):
            rewriter.number = number
            if (type_ := self.type_of(self.sql(rewritten := rewriter.visit(node)))) is not None:
                return rewritten, type_
        return node, self.type_of(self.sql(node))

    def has_variant(self, node: object) -> bool:
        """Return whether a column in `node` is a VARIANT."""
        if isinstance(node, Mapping):
            if node.get("class") == "COLUMN_REF":
                return self._type(node) == "VARIANT"
            return any(self.has_variant(child) for child in node.values())
        return isinstance(node, list) and any(self.has_variant(child) for child in node)

    def visit(self, node: Any, *, joined: bool = False, number: bool = False) -> Any:  # noqa: ANN401 - JSON
        """Return `node` rewritten; `joined` with another condition by AND or OR, and whether read as a `number`."""
        if isinstance(node, list):
            return [self.visit(child, joined=joined, number=number) for child in node]
        if not isinstance(node, Mapping) or node.get("class") in ("SUBQUERY", "WINDOW", "LAMBDA"):
            return node
        if node.get("class") is not None and _is_scalar(node) and (found := self.by_kind(node)) is not None:
            return found
        kind, type_ = node.get("class"), str(node.get("type"))
        if kind == "FUNCTION":
            return self._function(node, joined=joined, number=number)
        compared = self._compared(kind, type_, node)
        types = [self._type(side) for _, side in compared]
        # A VARIANT with a number or another VARIANT
        if "VARIANT" in types and _are_numbers(types):
            with_number = any(type_ != "VARIANT" for type_ in types)
            # A GREATEST's NULL is the comparison's, but not in a COALESCE, in a CASE's condition or by IS DISTINCT FROM
            passed = joined and not type_.endswith("DISTINCT_FROM")
            sides = [
                (
                    operator,
                    self.sql(self.visit(side, joined=passed and side["class"] == "FUNCTION", number=with_number)),
                )
                for operator, side in compared
            ]
            return self.slot(self._comparison(sides, types, joined=joined))
        # Through which a comparison's NULL is the condition's, and the keys of a CASE's checks
        passing = kind in (None, "CASE") or type_ == "OPERATOR_NOT"
        joined = kind == "CONJUNCTION" or (joined and passing)
        # Whose result is one of its parts, but not of a CASE's conditions
        number = number and (kind == "CASE" or type_ == "OPERATOR_COALESCE" or "then_expr" in node)
        result = {
            key: self.visit(child, joined=joined and key != "when_expr", number=number and key != "when_expr")
            for key, child in node.items()
        }
        return self._guarded(result, node if self.keeps_out else None) if kind == "CONJUNCTION" else result

    @staticmethod
    def _compared(kind: object, type_: str, node: Mapping[str, Any]) -> list[tuple[str, Any]]:
        """Return the sides of a comparison: the first, and the others with how the first compares; [] of another."""
        if kind == "COMPARISON" and type_ in _OPERATORS:
            return [("", node["left"]), (_OPERATORS[type_], node["right"])]
        if kind == "BETWEEN":
            return [("", node["input"]), (">=", node["lower"]), ("<=", node["upper"])]
        if kind == "OPERATOR" and type_ in ("COMPARE_IN", "COMPARE_NOT_IN"):
            first, *others = node["children"]
            return [("", first), *(("=" if type_ == "COMPARE_IN" else "!=", other) for other in others)]
        return []

    @staticmethod
    def _variants(sides: list[str], types: list[str | None]) -> list[str]:
        """Return `sides` (SQL), of numbers or VARIANTs by their `types`, as VARIANTs."""
        return [
            side if type_ == "VARIANT" else f"CAST({side} AS VARIANT)" for side, type_ in zip(sides, types, strict=True)
        ]

    def _comparison(self, sides: list[tuple[str, str]], types: list[str | None], *, joined: bool) -> str:
        first, *others = self._variants([side for _, side in sides], types)
        conditions = [
            compared_variants(first, operator, other, None if joined else self.cast)
            for (operator, _), other in zip(sides[1:], others, strict=True)
        ]
        # An IN's, unlike a BETWEEN's
        return (" OR " if len(sides) > 1 and sides[1][0] == "=" else " AND ").join(conditions)

    def _chosen(
        self,
        name: str,
        sides: list[str],
        variants: list[str],
        names: list[str],
        *,
        joined: bool,
        number: bool,
    ) -> str:
        """Return the one of `sides` (SQL; as `variants`, written as `names`) that the function `name` gives.

        One of `_CHOOSING`.
        """
        if name == "nullif":
            equal = compared_variants(variants[0], "=", variants[1], None)
            return f"CASE WHEN {equal} THEN NULL ELSE {sides[0]} END"
        function: Literal["GREATEST", "LEAST"] = "GREATEST" if name == "greatest" else "LEAST"
        cast = self.cast if number and not joined else None
        return farthest_of(function, variants, cast, numbers=number, names=names)

    def _function(  # noqa: C901, PLR0912 - one per kind of function
        self,
        node: Mapping[str, Any],
        *,
        joined: bool,
        number: bool,
    ) -> Any:  # noqa: ANN401 - JSON
        """Return `visit` of the function or operator `node`."""
        name, operator = str(node["function_name"]).lower(), bool(node.get("is_operator"))
        values = [argument["expression"] for argument in node["arguments"]]
        types = [self._type(value) for value in values]
        takes = [self._takes_number(name, index, types, operator=operator) for index in range(len(values))]
        filtered = self.visit(node.get("filter"))
        where = "" if filtered is None else self.sql(filtered)
        numbers = [take or (number and name in _PASSING) for take in takes]
        distinct = bool(node.get("distinct"))
        if name == "count" and distinct and self.kinds is not None:
            values = [self._told_apart(value) for value in values]
        rewritten = []
        for index, value in enumerate(values):
            found = self.by_kind(value) if _is_scalar(value) else None
            if found is not None:
                types[index] = self.type_of(self.sql(found))
            # An IF's results, as a CASE's
            joins = joined and name == "if" and index > 0
            rewritten.append(self.visit(value, joined=joins, number=numbers[index]) if found is None else found)
        for index, value in enumerate(values):
            # DuckDB computes an aggregate's arguments before its FILTER
            if where and value.get("class") != "COLUMN_REF" and self.has_variant(value):
                rewritten[index] = self.slot(f"CASE WHEN ({where}) THEN {self.sql(rewritten[index])} END")
        columns = [self.sql(value) if type_ == "VARIANT" else "" for value, type_ in zip(rewritten, types, strict=True)]
        single = len(columns) == 1 and bool(columns[0])
        if name in _CHOOSING and "VARIANT" in types and _are_numbers(types):
            sides = [self.sql(value) for value in rewritten]
            variants, names = self._variants(sides, types), [self.sql(value) for value in values]
            return self.slot(self._chosen(name, sides, variants, names, joined=joined, number=number))
        # Of numbers that are all exact, as one type of them
        one_type = self.kinds is not None and self.number != "DOUBLE"
        if single and self.exact and not distinct and not one_type and name in ("sum", "avg", "mean"):
            self.integers = integers_only(columns[0], where)
            checked = self.kinds is not None and bool(self.kinds.inexact & set(self.leaves(values[0])))
            function = "SUM" if name == "sum" else "AVG"
            return self.slot(total_of(function, columns[0], self.cast, where, checked=checked))
        if single and name in ("min", "max"):
            number = number or (name, self.sql(values[0])) in self.extremes
            return self.slot(self._extreme(name, columns[0], where, number=number))
        for index, type_ in enumerate(types):
            if type_ == "VARIANT[]" and self._takes_any_number(node, index, self.sql(rewritten[index]), "[]"):
                rewritten[index] = self.slot(f"CAST({self.sql(rewritten[index])} AS {self.number}[])")
        for index, column in enumerate(columns):
            if column and distinct and name == "count":
                rewritten[index] = self.slot(distinct_key(column))
            elif column and (key := self._ordered(node, index, column, values[index])) is not None:
                rewritten[index] = self.slot(f"CASE WHEN ({where}) THEN {key} END" if where else key)
            elif column and (takes[index] or self._takes_any_number(node, index, column)):
                number_of = self._number_of(column, rounds=not distinct and self._rounds(node, index))
                rewritten[index] = self.slot(f"CASE WHEN ({where}) THEN {number_of} END" if where else number_of)
                self.calculates = True
        arguments = [
            {**argument, "expression": value} for argument, value in zip(node["arguments"], rewritten, strict=True)
        ]
        result = {**node, "arguments": arguments, "filter": filtered, "order_bys": self._orders(node)}
        if name == "//" and self.has_variant(values):
            return self._whole_division(node, result)
        return self._interpolating(node, result) if self.kinds is not None else result

    def _told_apart(self, node: Any) -> Any:  # noqa: ANN401 - JSON
        """Return the value `node` of a distinct count, with the VARIANTs of a ROW told apart by their numbers."""
        if node.get("class") != "FUNCTION" or node["function_name"] != "row":
            return node

        def told_apart(part: Any) -> Any:  # noqa: ANN401 - JSON
            return self.slot(distinct_key(self.sql(self.visit(part)))) if self._type(part) == "VARIANT" else part

        return _mapped(node, told_apart)

    def _orders(self, node: Mapping[str, Any]) -> Any:  # noqa: ANN401 - JSON
        """Return the ORDER BY of the aggregate `node`, of a VARIANT by its numbers, but of its value (WITHIN GROUP)."""
        orders = node.get("order_bys")
        if str(node["function_name"]).lower() in _OF_NUMBERS | _GROUPING or self.kinds is None or not self.kinds.types:
            return self.visit(orders)

        def by_number(expression: Any) -> Any:  # noqa: ANN401 - JSON
            visited = self.visit(expression)
            is_variant = self.type_of(self.sql(visited)) == "VARIANT"
            return self.slot(distinct_key(self.sql(visited))) if is_variant else visited

        return _mapped(orders, by_number) if orders else orders

    def _ordered(self, node: Mapping[str, Any], index: int, column: str, value: Any) -> str | None:  # noqa: ANN401 - JSON
        """Return what an aggregate that orders its values by the VARIANT `column`, or tells them apart, reads of it.

        `column` is the SQL of its argument `value` as rewritten.
        """
        name = str(node["function_name"]).lower()
        if self.kinds is None or not self.kinds.types:
            return None
        if (name in _ORDERING and index == 1) or name in _COUNTING:
            return distinct_key(column)
        if name not in _GROUPING or not self.kinds.mixed & set(self.leaves(value)):
            return None
        if self.number == "DOUBLE":
            return same_kind_of_number(column)
        # Its numbers of one type, which holds them; the result is one of them
        number = f"CAST({number_as(column, self.number, self.cast)} AS VARIANT)"
        return f"CASE WHEN {number_kind(column)} IN ('NULL', 'OTHER') THEN {column} ELSE {number} END"

    def _takes_any_number(self, node: Mapping[str, Any], index: int, column: str, of: str = "") -> bool:
        """Return whether a function takes a number (or a list `of` them) as its argument `index`, but no text.

        Of one that is the VARIANT `column` (SQL).
        """
        name = str(node["function_name"]).lower()
        if self.kinds is None or not self.kinds.types or name in _PASSING | _OF_ANY | {"count", "max", "min"}:
            return False

        def takes(type_: str) -> bool:
            arguments = [*node["arguments"]]
            arguments[index] = {**arguments[index], "expression": self.slot(f"CAST({column} AS {type_}{of})")}
            return self._binds({**node, "arguments": arguments})

        return any(map(takes, _narrower(self.number))) and not takes("VARCHAR")

    def _extreme(self, name: str, column: str, where: str, *, number: bool) -> str:
        """Return the MIN or MAX (`name`) of the VARIANT `column`, in a FILTER of the rows `where` is true.

        Of values that aren't numbers as DuckDB orders them, if it isn't read as a `number`, e.g. of days.
        """
        function: Literal["MIN", "MAX"] = "MIN" if name == "min" else "MAX"
        over = f" FILTER (WHERE {where})" if where else ""
        if number:
            # An aggregate's says how to cast a SUM's value
            cast = self.cast.replace("SUM(CAST(x ", f"{function}(CAST({column} ")
            return f"{extreme(function, column, 'VARIANT', cast, where)}{over}"
        return f"{function}_BY({column}, {distinct_key(column)}){over}"

    @staticmethod
    def _takes_number(name: str, index: int, types: list[str | None], *, operator: bool) -> bool:
        """Return whether the function or operator `name` takes a number as its argument `index`, of `types`."""
        if operator:
            # A day and an interval are added to one another, not calculated with
            moment = any(_MOMENT.match(type_ or "") for type_ in types)
            return name in _MULTIPLYING or (name in _ADDING and not moment)
        # Not e.g. the share of a quantile
        return index == 0 and (name in _OF_NUMBERS or name in _FUNCTIONS)

    def _type(self, node: Mapping[str, Any]) -> str | None:
        """Return the type of `node`, as it's rewritten: a number calculated with a VARIANT is one, e.g. a DOUBLE."""
        type_ = self.type_of(self.sql(node))
        if node.get("class") == "FUNCTION" and not _MOMENT.match(type_ or ""):
            name, operator = str(node["function_name"]).lower(), bool(node.get("is_operator"))
            types = [self._type(argument["expression"]) for argument in node["arguments"]]
            if name == "nullif":
                return types[0]
            if any(
                argument == "VARIANT" and self._takes_number(name, index, types, operator=operator)
                for index, argument in enumerate(types)
            ):
                return "DOUBLE"
        if type_ is not None or node.get("class") == "COLUMN_REF" or not self.has_variant(node):
            return type_
        # DuckDB can't bind e.g. `x * 1.5` of a VARIANT, so nor what it's in
        return "VARIANT" if any(self._type(part) == "VARIANT" for part in _results(node)) else "DOUBLE"


def _columns(node: object) -> list[Mapping[str, Any]]:
    """Return the columns `node` names."""
    if isinstance(node, list):
        return [column for child in node for column in _columns(child)]
    if not isinstance(node, Mapping):
        return []
    return [node] if node.get("class") == "COLUMN_REF" else _columns(list(node.values()))


def _mapped(node: Mapping[str, Any], function: Callable[[Any], Any]) -> dict[str, Any]:
    """Return `node` with each expression it's directly made of, in their order, replaced by its `function`."""
    return {key: _mapped_value(value, function) for key, value in node.items()}


def _mapped_value(value: Any, function: Callable[[Any], Any]) -> Any:  # noqa: ANN401 - JSON
    """Return `value` of `_mapped`'s node, its expressions replaced by their `function`.

    Not a closure calling itself, a reference cycle that would keep `function`, e.g. a check's reading its rows, until a
    garbage collection (https://github.com/ottogroup/koality/issues/943).
    """
    if isinstance(value, list):
        return [_mapped_value(item, function) for item in value]
    if not isinstance(value, Mapping):
        return value
    return function(value) if "class" in value else {key: _mapped_value(item, function) for key, item in value.items()}


def _read_as_it_is(node: Mapping[str, Any]) -> list[Any] | None:
    """Return the values `node` reads whatever their types: to cast or count them, or as NULLs; None of another."""
    if node.get("class") == "CAST":
        return [node["child"]]
    if node.get("type") in ("OPERATOR_IS_NULL", "OPERATOR_IS_NOT_NULL"):
        return node["children"]
    name = str(node.get("function_name")).lower()
    if node.get("class") == "FUNCTION" and (name in _OF_ANY or (name == "count" and not node.get("distinct"))):
        return [argument["expression"] for argument in node["arguments"]]
    return None


def _results(node: Mapping[str, Any]) -> list[Any]:
    """Return the parts of `node` of which one is its result, e.g. of a CASE; [] of another."""
    if node.get("class") == "CASE":
        return [*(check["then_expr"] for check in node["case_checks"]), node["else_expr"]]
    if node.get("type") == "OPERATOR_COALESCE":
        return node["children"]
    if node.get("class") == "FUNCTION" and str(node["function_name"]).lower() in _PASSING | {"max", "min"}:
        # Not an IF's condition
        first = 1 if str(node["function_name"]).lower() == "if" else 0
        return [argument["expression"] for argument in node["arguments"][first:]]
    return []


def _are_numbers(types: list[str | None]) -> bool:
    """Return whether `types` are those of numbers and VARIANTs."""
    return all(type_ == "VARIANT" or is_number_type(type_) for type_ in types)
