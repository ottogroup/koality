# Copyright (c) 2026 koality maintainers
"""How SQL of the user's, a ReconciliationCheck's aggregate or a ConditionCheck's condition, reads a VARIANT's numbers.

DuckDB rounds a VARIANT's number to an integer to calculate with it (9.5 + 0 is 10), and compares it by its type. So SQL
that calculates with a VARIANT, or compares one with a number or another, is rewritten to do so by its numbers
(https://github.com/ottogroup/koality/issues/851). What checks write themselves is in `koality.comparison`.
"""

import functools
import json
import re
from collections.abc import Callable, Mapping
from typing import Any, Literal

import duckdb

from koality.comparison import (
    compared_variants,
    distinct_key,
    double_of,
    extreme,
    farthest_of,
    integers_only,
    is_number_type,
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


def reads_numbers(sql: str, type_of: Callable[[str], str | None], cast: str, *, exact: bool = True) -> str:
    """Return the expression `sql`, which calculates with and compares the numbers of VARIANTs by value.

    By the types of its parts (`type_of`, of SQL). A value that isn't a number is an error where it's calculated with,
    or ordered with a number, which says to `cast` it; by `=` it's another value. In conditions joined by AND or OR,
    which DuckDB all evaluates, its order with a number is NULL, so that another condition can leave it out. Without
    `exact`, a SUM or AVG of integers is of DOUBLEs, too. SQL without a VARIANT, or that DuckDB can't read, is as it is;
    so is a subquery or a window function.
    """
    if (parsed := _parsed(sql)) is None:
        return sql
    rewriter = _Rewriter(type_of, cast, exact=exact)
    root = json.loads(parsed)
    if not rewriter.has_variant(root):
        return sql
    rewritten = rewriter.visit(root)
    return rewriter.sql(rewritten) if rewriter.slots else sql


def exact_total(sql: str, type_of: Callable[[str], str | None], cast: str) -> str | None:
    """Return the aggregate (SQL) of whether `sql`, as `reads_numbers` returns it, has no rounding error.

    As it's one SUM, of integers only, also negative or with a constant instead of a NULL; None of other SQL.
    """
    root = json.loads(_parsed(sql) or "{}")
    while values := _wrapped(root):
        root = values[0]
    if root.get("class") != "FUNCTION" or str(root["function_name"]).lower() != "sum":
        return None
    rewriter = _Rewriter(type_of, cast, exact=True)
    rewriter.visit(root)
    return None if rewriter.calculates else rewriter.integers


def _wrapped(node: Mapping[str, Any]) -> list[Any]:
    """Return the values of `node` if it's the first, its negative, or a constant if it's NULL; [] of another."""
    if node.get("class") == "FUNCTION" and node["function_name"] in ("-", "abs") and len(node["arguments"]) == 1:
        return [node["arguments"][0]["expression"]]
    values = node["children"] if node.get("type") == "OPERATOR_COALESCE" else []
    return values if all(value["class"] == "CONSTANT" for value in values[1:]) else []


class _Rewriter:
    """Rewrites an expression (DuckDB's JSON), with a column that stands for each part it writes in SQL itself."""

    def __init__(self, type_of: Callable[[str], str | None], cast: str, *, exact: bool) -> None:
        self.type_of, self.cast, self.exact = type_of, cast, exact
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
        return {
            key: self.visit(child, joined=joined and key != "when_expr", number=number and key != "when_expr")
            for key, child in node.items()
        }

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

    def _chosen(self, name: str, sides: list[str], variants: list[str], *, joined: bool, number: bool) -> str:
        """Return the one of `sides` (SQL; as `variants`) that the function `name` of `_CHOOSING` gives."""
        if name == "nullif":
            equal = compared_variants(variants[0], "=", variants[1], None)
            return f"CASE WHEN {equal} THEN NULL ELSE {sides[0]} END"
        function: Literal["GREATEST", "LEAST"] = "GREATEST" if name == "greatest" else "LEAST"
        return farthest_of(function, variants, self.cast if number and not joined else None, numbers=number)

    def _function(self, node: Mapping[str, Any], *, joined: bool, number: bool) -> Any:  # noqa: ANN401 - JSON
        name, operator = str(node["function_name"]).lower(), bool(node.get("is_operator"))
        values = [argument["expression"] for argument in node["arguments"]]
        types = [self._type(value) for value in values]
        takes = [self._takes_number(name, index, types, operator=operator) for index in range(len(values))]
        filtered = self.visit(node.get("filter"))
        where = "" if filtered is None else self.sql(filtered)
        numbers = [take or (number and name in _PASSING) for take in takes]
        rewritten = [
            # An IF's results, as a CASE's
            self.visit(value, joined=joined and name == "if" and index > 0, number=numbers[index])
            for index, value in enumerate(values)
        ]
        for index, value in enumerate(values):
            # DuckDB computes an aggregate's arguments before its FILTER
            if where and value.get("class") != "COLUMN_REF" and self.has_variant(value):
                rewritten[index] = self.slot(f"CASE WHEN ({where}) THEN {self.sql(rewritten[index])} END")
        columns = [self.sql(value) if type_ == "VARIANT" else "" for value, type_ in zip(rewritten, types, strict=True)]
        distinct = bool(node.get("distinct"))
        single = len(columns) == 1 and bool(columns[0])
        if name in _CHOOSING and "VARIANT" in types and _are_numbers(types):
            sides = [self.sql(value) for value in rewritten]
            return self.slot(self._chosen(name, sides, self._variants(sides, types), joined=joined, number=number))
        if single and self.exact and not distinct and name in ("sum", "avg", "mean"):
            self.integers = integers_only(columns[0], where)
            return self.slot(total_of("SUM" if name == "sum" else "AVG", columns[0], self.cast, where))
        if single and name in ("min", "max"):
            return self.slot(self._extreme(name, columns[0], where, number=number))
        for index, column in enumerate(columns):
            if column and distinct and name == "count":
                rewritten[index] = self.slot(distinct_key(column))
            elif column and takes[index]:
                number_of = double_of(column, self.cast)
                rewritten[index] = self.slot(f"CASE WHEN ({where}) THEN {number_of} END" if where else number_of)
                self.calculates = True
        arguments = [
            {**argument, "expression": value} for argument, value in zip(node["arguments"], rewritten, strict=True)
        ]
        result = {**node, "arguments": arguments, "filter": filtered, "order_bys": self.visit(node.get("order_bys"))}
        if name != "//" or not any(self.has_variant(value) for value in values):
            return result
        # An integer, as DuckDB divides the integers it reads VARIANTs as, but not DOUBLEs
        read = [self.type_of(_written(json.dumps(value))) for value in values]
        whole = all(type_ == "VARIANT" or _WHOLE.fullmatch(type_ or "") for type_ in read)
        return self.slot(f"trunc({self.sql(result)})") if whole else result

    def _extreme(self, name: str, column: str, where: str, *, number: bool) -> str:
        """Return the MIN or MAX (`name`) of the VARIANT `column`, in a FILTER of the rows `where` is true.

        Of values that aren't numbers as DuckDB orders them, if it isn't read as a `number`, e.g. of days.
        """
        function: Literal["MIN", "MAX"] = "MIN" if name == "min" else "MAX"
        over = f" FILTER (WHERE {where})" if where else ""
        if number:
            return f"{extreme(function, column, 'VARIANT', self.cast, where)}{over}"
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
        """Return the type of `node`, as it's rewritten: a number calculated with a VARIANT is a DOUBLE."""
        type_ = self.type_of(_written(json.dumps(node)))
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


def _results(node: Mapping[str, Any]) -> list[Any]:
    """Return the parts of `node` of which one is its result, e.g. of a CASE; [] of another."""
    if node.get("class") == "CASE":
        return [*(check["then_expr"] for check in node["case_checks"]), node["else_expr"]]
    if node.get("type") == "OPERATOR_COALESCE":
        return node["children"]
    if node.get("class") == "FUNCTION" and str(node["function_name"]).lower() in _PASSING | {"max", "min"}:
        return [argument["expression"] for argument in node["arguments"]]
    return []


def _are_numbers(types: list[str | None]) -> bool:
    """Return whether `types` are those of numbers and VARIANTs."""
    return all(type_ == "VARIANT" or is_number_type(type_) for type_ in types)
