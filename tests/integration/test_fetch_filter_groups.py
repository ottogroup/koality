# Copyright (c) 2026 koality maintainers
"""With a database_accessor, each check gets its own rows from the fetch, whatever the other checks filter."""

import os
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import duckdb
import pytest

from koality import executor as executor_module
from koality.backends import DuckDBBackend
from koality.executor import (
    CheckExecutor,
    FetchPart,
    create_checks,
    data_requirements,
    fetch_parts,
    fetch_query,
    fetched_columns,
)
from koality.models import Config

pytestmark = pytest.mark.integration

DAY = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
SHOP_A = {"shop": {"column": "shop", "value": "A"}}
SHOP_B = {"shop": {"column": "shop", "value": "B"}}
SHOP_NULL = {"shop": {"column": "shop", "value": None}}
ROWS = "*"


def _config(*checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> Config:
    return Config.model_validate(
        {
            "name": "groups",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {
                "table": "t",
                "upper_threshold": 1000,
                **(defaults if defaults is not None else {"filters": DAY}),
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _run(*checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> list[float | None]:
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.t AS SELECT * FROM (VALUES (DATE '2024-01-08', 'A'), (DATE '2024-01-09', 'B'),"
        " (DATE '2024-01-10', 'A'), (DATE '2024-01-10', 'B'), (DATE '2024-01-10', 'B')) AS t(d, shop)",
    )
    results = CheckExecutor(_config(*checks, defaults=defaults), duckdb_client=conn, send_alerts=False).run()
    return [result["VALUE"] for result in results]


def test_a_check_without_the_other_checks_filter_gets_all_rows_of_its_day() -> None:
    """The issue's case: a count of the day's rows next to a count of shop A's (previously both 1)."""
    values = _run(
        {"check_type": "CountCheck", "check_column": ROWS, "filters": SHOP_A, "metric_name": "shop_a_rows"},
        {"check_type": "CountCheck", "check_column": ROWS},
    )

    assert values == [1, 3]


def test_a_check_without_a_date_filter_gets_all_days() -> None:
    """A check without the date filter (its own filters only) counts every day's rows, not only the other's day."""
    values = _run(
        {"check_type": "CountCheck", "check_column": ROWS, "filters": DAY},
        {"check_type": "CountCheck", "check_column": ROWS, "filters": SHOP_A, "metric_name": "shop_a_rows"},
        defaults={},
    )

    assert values == [3, 2]


def test_a_rolling_check_gets_its_window_next_to_a_filtered_check() -> None:
    """A rolling check gets the days before its day, also without the other check's filter."""
    values = _run(
        {"check_type": "CountCheck", "check_column": ROWS, "filters": SHOP_A},
        {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 2},
    )

    # 3 rows on the day against 1 on each of the 2 days before
    assert values == [1, 2]


def test_the_fetch_ors_each_checks_conditions() -> None:
    """Each check's filters are ANDed and the checks' conditions ORed; a check without filters fetches all rows.

    The checks' days are also ANDed on their own, which a source prunes partitions by.
    """
    backend = DuckDBBackend(duckdb.connect(), "", None)
    checks = create_checks(
        _config(
            {"check_type": "CountCheck", "check_column": ROWS, "filters": SHOP_A},
            # The same columns as the other check's, so one query fetches both checks' rows (see `fetch_parts`)
            {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 2, "filters": SHOP_B},
        ),
    )

    query = " ".join(fetch_query("t", data_requirements(checks)["t"], backend).split())

    assert query.endswith(
        "WHERE (((CAST(d AS DATE) = DATE '2024-01-10')) OR ((CAST(d AS DATE) BETWEEN DATE '2024-01-08' AND DATE"
        " '2024-01-10'))) AND (((CAST(d AS DATE) = DATE '2024-01-10' AND shop = 'A'))"
        " OR ((CAST(d AS DATE) BETWEEN DATE '2024-01-08' AND DATE '2024-01-10') AND (shop = 'B')))",
    ), query
    unfiltered = create_checks(_config({"check_type": "CountCheck", "check_column": ROWS}, defaults={}))
    assert "WHERE" not in fetch_query("t", data_requirements([*checks, *unfiltered])["t"], backend)


def _parts(*checks: dict[str, Any], defaults: dict[str, Any] | None = None) -> list[str]:
    backend = DuckDBBackend(duckdb.connect(), "", None)
    requirements = data_requirements(create_checks(_config(*checks, defaults=defaults)))["t"]
    return [
        " ".join(fetch_query("t", requirements, backend, index=part).split())
        for part in range(len(fetch_parts(requirements)))
    ]


def test_a_window_reading_other_columns_is_fetched_by_a_part_of_its_own() -> None:
    """The issue's case: the day's columns of the day, the rolling check's column of its days.

    https://github.com/ottogroup/koality/issues/669
    """
    parts = _parts(
        {"check_type": "NullRatioCheck", "check_column": "amount"},
        {"check_type": "NullRatioCheck", "check_column": "note"},
        {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 30},
    )

    assert parts == [
        """SELECT amount, d, note FROM "t" WHERE (CAST(d AS DATE) = DATE '2024-01-10')""",
        """SELECT d FROM "t" WHERE (CAST(d AS DATE) BETWEEN DATE '2023-12-11' AND DATE '2024-01-10')""",
    ]


def test_parts_that_would_fetch_more_than_together_are_one() -> None:
    """Two windows reading the same columns but one: a part of their own would fetch the shorter window's days again."""
    iqr = {"check_type": "IqrOutlierCheck", "check_column": "amount", "how": "both", "iqr_factor": 1.5}
    checks = [
        {**iqr, "interval_days": 7, "min_history": 2},
        {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 9},
    ]

    (query,) = _parts(*checks)

    assert query.startswith('SELECT amount, d FROM "t" WHERE ')


EIGHTH = {"day": {**DAY["day"], "value": "2024-01-08"}}


def test_each_check_reads_the_part_of_its_days(monkeypatch: pytest.MonkeyPatch) -> None:
    """The day's checks the part staged under the table's name, the window's its own; the same values as one fetch."""
    checks = [
        {"check_type": "NullRatioCheck", "check_column": "amount", "filters": SHOP_A},
        {"check_type": "NullRatioCheck", "check_column": "note", "filters": SHOP_A},
        {"check_type": "CountCheck", "check_column": ROWS, "filters": SHOP_NULL},
        {"check_type": "IqrOutlierCheck", "check_column": "amount", "interval_days": 3, "how": "both"}
        | {"iqr_factor": 1.5, "min_history": 2},
        {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 5},
        {
            "check_type": "AverageCheck",
            "check_column": "amount",
            "filters": {"day": {**DAY["day"], "value": "2024-01-08"}},
        },
    ]

    values, queries, staged = _values_and_queries(checks, monkeypatch=monkeypatch)
    values_one, queries_one, _ = _values_and_queries(checks, split=False, monkeypatch=monkeypatch)

    assert (queries, queries_one) == (2, 1)
    assert values == pytest.approx(values_one)
    # Shop A's 6 rows of the day, 3 of them without an amount
    assert values[0] == pytest.approx(0.5)
    # The windows and the 8th in one part: in parts of their own, the 8th's and the shorter window's days would be
    # fetched again
    assert staged == [1, 1, 1, 2, 2, 2]


def _one_part(requirements: Mapping[str, set]) -> list[FetchPart]:
    """Return the fetch as one query, as before parts (https://github.com/ottogroup/koality/issues/669)."""
    return [FetchPart(tuple(requirements["filters"]), frozenset(fetched_columns(requirements)))]


def _values_and_queries(
    checks: list[dict[str, Any]],
    *,
    monkeypatch: pytest.MonkeyPatch,
    split: bool = True,
) -> tuple[list[float | None], int, list[int]]:
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    # Shop NULL in some rows
    conn.execute(
        "CREATE TABLE src.t AS SELECT DATE '2024-01-01' + (i % 10)::INT AS d, i AS id,"
        " CASE WHEN i % 7 = 0 THEN NULL WHEN i % 3 = 0 THEN 'A' ELSE 'B' END AS shop,"
        " CASE WHEN i % 4 = 1 THEN NULL ELSE i * 1.5 END AS amount,"
        " CASE WHEN i % 6 = 2 THEN NULL ELSE 'n' || (i % 3) END AS note FROM range(200) r(i)",
    )
    queries: list[str] = []
    query = DuckDBBackend.query
    with monkeypatch.context() as patch:
        patch.setattr(DuckDBBackend, "query", lambda self, sql: queries.append(sql) or query(self, sql))
        if not split:
            patch.setattr(executor_module, "fetch_parts", _one_part)
        executor = CheckExecutor(_config(*checks), duckdb_client=conn, send_alerts=False)
        staged: list[int] = []
        detach = CheckExecutor._detach_staging_catalog  # noqa: SLF001

        def recording(self: CheckExecutor) -> None:
            staged.extend(check.staged_parts.get("t", 1) for check in self.checks)
            detach(self)

        patch.setattr(CheckExecutor, "_detach_staging_catalog", recording)
        results = executor.run()
    return [result.get("VALUE") for result in results], len(queries), staged


def test_rows_fetched_again_replace_a_fetch_in_parts() -> None:
    """A failed check computed at the source fetches its rows for its diagnostics, in place of the parts' view."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.t AS SELECT DATE '2024-01-01' + (i % 10)::INT AS d, i AS id,"
        " CASE WHEN i % 4 = 1 THEN NULL ELSE i * 1.5 END AS amount, i % 3 AS note FROM range(200) r(i)",
    )
    checks = [
        # Computed at the source; it fails, and its diagnostics list its rows' keys
        {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 0}
        | {"diagnostics": {"key_columns": ["id"]}},
        # Not computed at the source: fetched, in two parts
        {"check_type": "QuantileCheck", "check_column": "note", "quantile": 0.5, "lower_threshold": -1},
        {"check_type": "IqrOutlierCheck", "check_column": "amount", "interval_days": 3, "how": "both"}
        | {"iqr_factor": 1.5, "min_history": 2},
    ]
    config = _config(*checks, defaults={"filters": DAY, "aggregate_at_source": True, "upper_threshold": 1000})
    executor = CheckExecutor(config, duckdb_client=conn, send_alerts=False)

    results = executor.run()

    assert not executor.check_errored, results
    assert results[0]["RESULT"] == "FAIL"
    assert results[0]["DIAGNOSTICS"]["keys"]


@pytest.mark.parametrize(
    "checks",
    [
        # The day's checks select rows by shop IS NULL, of which the window's part has others
        [
            {"check_type": "CountCheck", "check_column": ROWS, "filters": {"shop": {"column": "shop", "value": None}}},
            {
                "check_type": "NullRatioCheck",
                "check_column": "amount",
                "filters": {"shop": {"column": "shop", "value": None}},
            },
            {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 5},
        ],
        # The window's check selects rows by shop IS NULL
        [
            {"check_type": "NullRatioCheck", "check_column": "amount"},
            {"check_type": "NullRatioCheck", "check_column": "note"},
            {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 5} | {"filters": SHOP_NULL},
        ],
        # A column of two later parts, spelled two ways
        [
            {"check_type": "NullRatioCheck", "check_column": "id"},
            {"check_type": "NullRatioCheck", "check_column": "amount"},
            {"check_type": "NullRatioCheck", "check_column": "shop"},
            {"check_type": "NullRatioCheck", "check_column": "Note", "window_days": 3, "filters": SHOP_A},
            {"check_type": "NullRatioCheck", "check_column": "note", "window_days": 4, "filters": SHOP_B},
        ],
    ],
    ids=["day_is_null", "window_is_null", "spellings"],
)
def test_the_parts_give_the_values_of_one_fetch_also_for(
    checks: list[dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each check's part has its rows with all their columns, as a fetch of the table for its checks alone.

    https://github.com/ottogroup/koality/issues/669
    """
    values, queries, _ = _values_and_queries(checks, monkeypatch=monkeypatch)
    values_one, _, _ = _values_and_queries(checks, split=False, monkeypatch=monkeypatch)

    assert queries > 1
    assert values == pytest.approx(values_one)


def test_a_custom_sql_check_s_table_is_one_part() -> None:
    """Its SQL may read rows of other days than its filters select (or `{where}`), so it reads all of the fetch."""
    checks = [
        {"check_type": "NullRatioCheck", "check_column": "note"},
        {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 3},
    ]
    custom = {"check_type": "CustomSqlCheck", "name": "rows", "columns": ["d"], "sql": "SELECT COUNT(*) FROM {table}"}

    assert len(_parts(*checks)) == 2
    assert len(_parts(*checks, custom)) == 1


def test_a_fetch_in_parts_is_staged_anew() -> None:
    """A table fetched again (e.g. for a check computed at the source's diagnostics) leaves no earlier part behind."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.t AS SELECT DATE '2024-01-01' + (i % 10)::INT AS d, 1.5 AS amount FROM range(50) r(i)",
    )
    checks = [
        {"check_type": "NullRatioCheck", "check_column": "amount"},
        {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 3},
    ]
    executor = CheckExecutor(_config(*checks), duckdb_client=conn, send_alerts=False)
    executor._attach_staging_catalog()  # noqa: SLF001
    requirements = data_requirements(create_checks(_config(*checks)))["t"]
    tables = (
        f"SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = '{executor.staging_catalog}' "  # noqa: S608
        "ORDER BY schema_name DESC"
    )

    executor._fetch_table("t", requirements, executor.backend)  # noqa: SLF001
    assert conn.execute(tables).fetchall() == [("main", "t"), ("koality_part2", "t")]
    executor._fetch_table("t", {**requirements, "column_groups": set()}, executor.backend)  # noqa: SLF001
    assert conn.execute(tables).fetchall() == [("main", "t")]


def test_a_part_is_staged_under_the_table_s_name() -> None:
    """In a schema of its own, so that SQL qualifying columns with the table's name reads a later part too."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.t AS SELECT DATE '2024-01-01' + (i % 10)::INT AS d, 1 AS amount, i AS zz FROM range(20) r(i)",
    )
    conn.execute("CREATE TABLE src.u AS SELECT DATE '2024-01-10' AS d, 15 AS zz")
    checks = [
        {"check_type": "NullRatioCheck", "check_column": "amount"},
        {"check_type": "ReconciliationCheck", "left_table": "t", "right_table": "u", "name": "zz_difference"}
        | {"aggregate": "SUM(t.zz)", "aggregate_right": "SUM(zz)", "columns_left": ["zz"], "columns_right": ["zz"]}
        | {"filters_left": {"day": {**DAY["day"], "value": "2024-01-05"}}, "filters_right": {}, "upper_threshold": 0},
    ]
    executor = CheckExecutor(_config(*checks), duckdb_client=conn, send_alerts=False)

    results = executor.run()

    assert not executor.check_errored, results
    # zz of the 5th's rows 4 and 14, 18, against 15: their relative difference
    assert results[1]["VALUE"] == pytest.approx((15 - 18) / 18)
    assert [check.staged_parts for check in executor.checks] == [{"t": 1}, {"t": 2, "u": 1}]


SEEDED_PARTS = """
from koality.executor import fetch_parts

def window(first, last):
    cfg = {"column": "d", "type": "date", "operator": "BETWEEN", "value": (first, last)}
    return frozenset({("__date_range__", frozenset(cfg.items()))})

groups = [
    (window("2024-01-03", "2024-01-05"), {"a", "b", "c", "e"}),
    (window("2024-01-04", "2024-01-05"), {"c"}),
    (window("2024-01-04", "2024-01-06"), {"c"}),
]
requirements = {
    "columns": {"a", "b", "c", "e"},
    "filters": {group for group, _ in groups},
    "column_groups": {(group, frozenset(columns)) for group, columns in groups},
}
print([sorted(dict(next(iter(group))[1])["value"] for group in part.filters) for part in fetch_parts(requirements)])
"""


def test_the_parts_are_the_same_whatever_the_hash_seed() -> None:
    """Merges that fetch as much are made in the same order: Python's set order changes with the hash seed."""
    outputs = {
        subprocess.run(  # noqa: S603
            [sys.executable, "-c", SEEDED_PARTS],
            capture_output=True,
            text=True,
            check=True,
            env={**os.environ, "PYTHONHASHSEED": seed},
        ).stdout
        for seed in ("1", "2", "3", "4")
    }

    assert len(outputs) == 1


@pytest.mark.parametrize("where", ["defaults", "check"])
def test_fetch_in_parts_false_keeps_the_table_s_one_fetch(where: str) -> None:
    """In the defaults (also a bundle's) or on any check of the table, e.g. of a source read whole by each query."""
    checks = [
        {"check_type": "NullRatioCheck", "check_column": "amount"},
        {"check_type": "RelCountChangeCheck", "check_column": ROWS, "rolling_days": 30},
    ]
    assert len(_parts(*checks)) == 2
    if where == "check":
        checks[1] = {**checks[1], "fetch_in_parts": False}
    defaults = {"filters": DAY, **({"fetch_in_parts": False} if where == "defaults" else {})}

    (query,) = _parts(*checks, defaults=defaults)

    assert query == (
        "SELECT amount, d FROM \"t\" WHERE (((CAST(d AS DATE) = DATE '2024-01-10')) OR ((CAST(d AS DATE) BETWEEN DATE "
        "'2023-12-11' AND DATE '2024-01-10'))) AND (((CAST(d AS DATE) = DATE '2024-01-10')) OR ((CAST(d AS DATE) "
        "BETWEEN DATE '2023-12-11' AND DATE '2024-01-10')))"
    )


def _shops_where(*values: object) -> str:
    """Return the fetch's WHERE clause of a CountCheck per identifier value."""
    checks = create_checks(
        _config(
            *(
                {
                    "check_type": "CountCheck",
                    "check_column": ROWS,
                    "filters": {"shop": {"column": "shop", "value": value, "type": "identifier"}},
                }
                for value in values
            ),
        ),
    )
    query = fetch_query("t", data_requirements(checks)["t"], DuckDBBackend(duckdb.connect(), "src", None))
    return query.split("WHERE", 1)[1].strip()


def test_identifier_values_are_one_list_not_a_group_each() -> None:
    """Of at most 1,000 values each, which neither DuckDB's parser nor a SQLite source nests a level per value.

    https://github.com/ottogroup/koality/issues/894
    """
    day = "(CAST(d AS DATE) = DATE '2024-01-10')"

    assert _shops_where("B", "A", "C") == f"{day} AND (shop IN ('A', 'B', 'C'))"
    assert _shops_where(*(f"S{i:04d}" for i in range(1500))).count(" IN (") == 2
    # Values of two types aren't one list, whose values would be compared as one type
    assert _shops_where("B", 2, "A", 1) == f"{day} AND (shop IN ('A', 'B') OR shop IN (1, 2))"
    assert _shops_where(1, 2**40, 2, 2**41) == f"{day} AND (shop IN (1, 2) OR shop IN (1099511627776, 2199023255552))"
    # A float's literal is a DECIMAL or a DOUBLE, compared as their common type in one list
    assert " IN (" not in _shops_where(0.1, 0.00001)
    mixed = _shops_where("A", 1)
    assert " IN (" not in mixed
    assert all(condition in mixed for condition in ("shop = 'A'", "shop = 1", ") OR ("))


@pytest.mark.parametrize("source", ["duckdb", "sqlite"])
def test_checks_of_more_than_a_thousand_identifier_values_run(tmp_path: Path, source: str) -> None:
    """A SQLite source refused the filter of an OR per value, which DuckDB pushes into it, from 999 values.

    https://github.com/ottogroup/koality/issues/894
    """
    conn = duckdb.connect()
    if source == "sqlite":
        try:
            conn.execute("INSTALL sqlite; LOAD sqlite")
        except duckdb.Error as e:
            pytest.skip(f"DuckDB's sqlite extension is not available: {e}")
        conn.execute(f"ATTACH '{(tmp_path / 'src.db').as_posix()}' AS src (TYPE sqlite)")
    else:
        conn.execute("ATTACH ':memory:' AS src")
    conn.execute("CREATE TABLE src.t AS SELECT DATE '2024-01-10' AS d, 'S' || (i % 1200) AS shop FROM range(3600) r(i)")
    shops = {"shop": {"column": "shop", "type": "identifier", "each": True, "value": [f"S{i}" for i in range(1200)]}}
    config = _config({"check_type": "CountCheck", "check_column": ROWS, "filters": shops})

    results = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert [result["VALUE"] for result in results] == [3] * 1200


@pytest.mark.parametrize(
    ("column", "values", "counts"),
    [
        # IN binds as tightly as LIKE: the expression in parentheses
        ("shop LIKE 'A%'", [True, False], [3, 2]),
        # Not in one list, as DOUBLEs (2**-17's literal is one), which a FLOAT's 0.1 isn't
        ("f", [0.1, 2**-17], [3, 2]),
    ],
)
@pytest.mark.parametrize("aggregate_at_source", [False, True])
def test_identifier_values_of_an_expression_or_floats_select_their_rows(
    column: str,
    values: list[object],
    counts: list[int],
    *,
    aggregate_at_source: bool,
) -> None:
    """As each value's own condition does (https://github.com/ottogroup/koality/issues/894)."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.t AS SELECT DATE '2024-01-10' AS d, shop, f::FLOAT AS f FROM (VALUES ('A1', 0.1),"
        " ('A2', 0.1), ('A3', 0.1), ('B1', 2 ** -17), ('B2', 2 ** -17)) AS t(shop, f)",
    )
    each = {"k": {"column": column, "type": "identifier", "each": True, "value": values}}
    defaults = {"filters": DAY, "aggregate_at_source": aggregate_at_source}
    config = _config({"check_type": "CountCheck", "check_column": ROWS, "filters": each}, defaults=defaults)

    results = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert [result.get("VALUE") for result in results] == counts
