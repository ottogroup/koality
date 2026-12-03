# Copyright (c) 2026 koality maintainers
"""Contract suite: every check type gives the same results on every local backend.

The same fixture data and check configs run through `CheckExecutor` once per backend that needs no service:
the session's in-memory DuckDB database, an attached DuckDB file and an attached SQLite file. The data is
adversarial on purpose: quotes in values and filter values, NULLs, a mixed-case table and column, an empty
table and (where the backend has structs) a dotted struct column.
"""

import difflib
import functools
import os
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

import duckdb
import pytest

from koality.executor import CHECK_MAP, CheckExecutor
from koality.models import Config

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("no_installed_plugins")]

DATE = "2024-01-10"
DATE_FILTER = {"d": {"column": "d", "value": DATE, "type": "date"}}

# `{p}` is the catalog prefix ("" for the session's database, "src." for an attached one)
FIXTURE_SQL = """
CREATE TABLE {p}"ShopOrders" (d DATE, shop VARCHAR, amount DOUBLE, "skuCode" VARCHAR, status VARCHAR);
INSERT INTO {p}"ShopOrders"
    SELECT DATE '2024-01-01' + CAST(i AS INTEGER), s.shop, s.amount, s.sku, 'ok'
    FROM range(9) t(i), (VALUES ('A', 10.0, 'A-1'), ('B', 20.0, 'B-1')) s(shop, amount, sku);
INSERT INTO {p}"ShopOrders" VALUES
    (DATE '2024-01-10', 'A', 10.0, 'A-1', 'ok'),
    (DATE '2024-01-10', 'O''Brien', NULL, 'X 1', 'ok'),
    (DATE '2024-01-10', 'O''Brien', 30.0, 'O-2', NULL),
    (DATE '2024-01-10', 'B', 40.0, 'A-1', 'cancelled');
CREATE TABLE {p}shops (shop VARCHAR);
INSERT INTO {p}shops VALUES ('A'), ('O''Brien');
CREATE TABLE {p}daily_metrics (d DATE, revenue DOUBLE);
INSERT INTO {p}daily_metrics VALUES
    (DATE '2024-01-01', 100), (DATE '2024-01-02', 102), (DATE '2024-01-03', 98), (DATE '2024-01-04', 101),
    (DATE '2024-01-05', 99), (DATE '2024-01-06', 100), (DATE '2024-01-07', 103), (DATE '2024-01-08', 97),
    (DATE '2024-01-09', 100), (DATE '2024-01-10', 150);
CREATE TABLE {p}empty_orders (d DATE, shop VARCHAR);
"""

STRUCT_SQL = """
CREATE TABLE {p}events (d DATE, info STRUCT(shop VARCHAR));
INSERT INTO {p}events VALUES
    (DATE '2024-01-10', {{'shop': 'A'}}), (DATE '2024-01-10', {{'shop': NULL}}),
    (DATE '2024-01-10', NULL), (DATE '2024-01-10', {{'shop': 'O''Brien'}});
"""


@dataclass(frozen=True)
class Backend:
    """A local backend: how to set up the fixture data and how a config reaches it."""

    name: str
    accessor: str
    has_structs: bool
    database_setup: Callable[[Path], str] = field(repr=False)


def _setup_attached(attach: str, *, structs: bool) -> Callable[[Path], str]:
    def setup(tmp_path: Path) -> str:
        statement = attach.format(path=tmp_path / "source.db")
        conn = duckdb.connect()
        conn.execute(statement)
        conn.execute(FIXTURE_SQL.format(p="src."))
        if structs:
            conn.execute(STRUCT_SQL.format(p="src."))
        conn.close()
        return statement

    return setup


BACKENDS = [
    Backend(
        "duckdb_memory",
        accessor="",
        has_structs=True,
        database_setup=lambda _: FIXTURE_SQL.format(p="") + STRUCT_SQL.format(p=""),
    ),
    Backend(
        "duckdb_file",
        accessor="src",
        has_structs=True,
        database_setup=_setup_attached("ATTACH '{path}' AS src", structs=True),
    ),
    Backend(
        "sqlite",
        accessor="src",
        has_structs=False,
        database_setup=_setup_attached("ATTACH '{path}' AS src (TYPE sqlite)", structs=False),
    ),
]


@dataclass(frozen=True)
class Case:
    """One check config and the result it must give on every backend."""

    id: str
    check: dict
    value: float
    result: str = "SUCCESS"
    needs_structs: bool = False


CASES = [
    Case("count", {"check_type": "CountCheck", "table": "ShopOrders", "check_column": "*", "lower_threshold": 1}, 4),
    Case(
        "count_distinct",
        {
            "check_type": "CountCheck",
            "table": "ShopOrders",
            "check_column": "shop",
            "distinct": True,
            "upper_threshold": 2,
        },
        3,
        "FAIL",
    ),
    Case(
        "count_quoted_identifier",
        {
            "check_type": "CountCheck",
            "table": "ShopOrders",
            "check_column": "*",
            "filters": {"shop": {"column": "shop", "value": "O'Brien", "type": "identifier"}},
        },
        2,
    ),
    Case(
        "count_quoted_in_filter",
        {
            "check_type": "CountCheck",
            "table": "ShopOrders",
            "check_column": "*",
            "filters": {"shop": {"column": "shop", "value": ["O'Brien", "B"], "operator": "IN"}},
        },
        3,
    ),
    Case(
        "null_ratio",
        {"check_type": "NullRatioCheck", "table": "ShopOrders", "check_column": "amount", "upper_threshold": 0.1},
        0.25,
        "FAIL",
    ),
    Case(
        "regex_match_mixed_case_column",
        {
            "check_type": "RegexMatchCheck",
            "table": "ShopOrders",
            "check_column": "skuCode",
            "regex_to_match": "^[A-Z]-[0-9]$",
            "lower_threshold": 0.5,
        },
        0.75,
    ),
    Case(
        "values_in_set",
        {"check_type": "ValuesInSetCheck", "table": "ShopOrders", "check_column": "status", "value_set": ["ok"]},
        0.5,
    ),
    Case(
        "rolling_values_in_set",
        {
            "check_type": "RollingValuesInSetCheck",
            "table": "ShopOrders",
            "check_column": "status",
            "value_set": ["ok"],
        },
        20 / 22,
    ),
    Case("duplicates", {"check_type": "DuplicateCheck", "table": "ShopOrders", "check_column": "skuCode"}, 1),
    Case("average", {"check_type": "AverageCheck", "table": "ShopOrders", "check_column": "amount"}, 80 / 3),
    Case("max", {"check_type": "MaxCheck", "table": "ShopOrders", "check_column": "amount"}, 40),
    Case("min", {"check_type": "MinCheck", "table": "ShopOrders", "check_column": "amount"}, 10),
    Case(
        "occurrence_max",
        {"check_type": "OccurrenceCheck", "table": "ShopOrders", "check_column": "shop", "max_or_min": "max"},
        2,
    ),
    Case(
        "occurrence_min",
        {"check_type": "OccurrenceCheck", "table": "ShopOrders", "check_column": "shop", "max_or_min": "min"},
        1,
    ),
    Case(
        "match_rate",
        {
            "check_type": "MatchRateCheck",
            "left_table": "ShopOrders",
            "right_table": "shops",
            "check_column": "shop",
            "join_columns": ["shop"],
            "filters_left": DATE_FILTER,
        },
        0.75,
    ),
    Case(
        "rel_count_change",
        {"check_type": "RelCountChangeCheck", "table": "ShopOrders", "check_column": "shop", "rolling_days": 7},
        0.5,
    ),
    Case(
        "iqr_outlier",
        {
            "check_type": "IqrOutlierCheck",
            "table": "daily_metrics",
            "check_column": "revenue",
            "interval_days": 9,
            "how": "both",
            "iqr_factor": 1.5,
        },
        150,
        "FAIL",
    ),
    Case(
        "null_ratio_struct_field",
        {"check_type": "NullRatioCheck", "table": "events", "check_column": "info.shop"},
        0.5,
        needs_structs=True,
    ),
]


def _config(backend: Backend, database_setup: str, check: dict) -> Config:
    # MatchRateCheck filters its left table only; its right table is a dimension table without a date
    if check["check_type"] != "MatchRateCheck":
        check = {**check, "filters": {**DATE_FILTER, **check.get("filters", {})}}
    return Config.model_validate(
        {
            "name": "contract",
            "database_setup": database_setup,
            "database_accessor": backend.accessor,
            "defaults": {},
            "check_bundles": [{"name": "bundle", "checks": [check]}],
        },
    )


@functools.cache
def _sqlite_unavailable() -> str | None:
    """Return why DuckDB cannot load its sqlite extension (e.g. offline without it installed), or None."""
    conn = duckdb.connect()
    try:
        conn.execute("INSTALL sqlite; LOAD sqlite")
    except duckdb.Error as e:
        return str(e)
    finally:
        conn.close()
    return None


@pytest.fixture(params=BACKENDS, ids=lambda backend: backend.name)
def backend(request: pytest.FixtureRequest) -> Backend:
    """Each local backend, skipped if DuckDB cannot load its extension."""
    backend: Backend = request.param
    if backend.name == "sqlite" and (reason := _sqlite_unavailable()):
        pytest.skip(f"DuckDB's sqlite extension is not available: {reason}")
    return backend


@pytest.fixture
def make_executor() -> Iterator[Callable[[Config], CheckExecutor]]:
    """Create executors, closing their connections (and so the attached database files) after the test."""
    executors: list[CheckExecutor] = []

    def make(config: Config) -> CheckExecutor:
        executors.append(CheckExecutor(config))
        return executors[-1]

    yield make
    for executor in executors:
        executor.duckdb_client.close()


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.id)
def test_check_gives_the_same_result_on_every_backend(
    backend: Backend,
    case: Case,
    tmp_path: Path,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """The check's value and result match the expectation computed by hand from the fixture data."""
    if case.needs_structs and not backend.has_structs:
        pytest.skip(f"{backend.name} has no STRUCT type")
    executor = make_executor(_config(backend, backend.database_setup(tmp_path), case.check))

    results = executor()

    assert not executor.check_errored, executor.result_dicts
    assert len(results) == 1
    (result,) = results
    assert result["VALUE"] == pytest.approx(case.value), result
    assert result["RESULT"] == case.result, result


def test_empty_table_reports_missing_data(
    backend: Backend,
    tmp_path: Path,
    make_executor: Callable[[Config], CheckExecutor],
) -> None:
    """A check on a table without rows for the date gives a data_exists record (no value) and fails the run."""
    check = {"check_type": "CountCheck", "table": "empty_orders", "check_column": "*"}
    executor = make_executor(_config(backend, backend.database_setup(tmp_path), check))

    results = executor()

    assert results == [
        {"DATE": DATE, "METRIC_NAME": "data_exists", "IDENTIFIER": "ALL", "TABLE": "empty_orders"},
    ]
    assert executor.check_failed
    assert not executor.check_errored


def test_every_check_type_is_covered() -> None:
    """The suite has a case for every registered check type."""
    assert {case.check["check_type"] for case in CASES} == set(CHECK_MAP)


SNAPSHOTS = Path(__file__).parent / "snapshots" / "check_sql"


def _rendered_sql(case: Case) -> str:
    """Return the SQL the case's check runs on the staged data of an attached database (not the fetch query)."""
    # An attached DuckDB file: filters, dotted columns and quoting as for any source
    backend = next(backend for backend in BACKENDS if backend.name == "duckdb_file")
    executor = CheckExecutor(_config(backend, "ATTACH ':memory:' AS src", case.check))
    try:
        (check,) = executor._instantiate_checks()  # noqa: SLF001
    finally:
        executor.duckdb_client.close()
    # A fixed name instead of the executor's random one, so the staged table references are pinned too
    check.staging_catalog = "koality_stage"
    sections = {"query": check.query, "data exists query": check.assemble_data_exists_query()}
    text = "".join(f"-- {name}\n{sql.strip()}\n\n" for name, sql in sections.items())
    return "\n".join(line.rstrip() for line in text.splitlines()).strip() + "\n"


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.id)
def test_generated_sql_matches_snapshot(case: Case) -> None:
    """Each check's SQL is pinned, so any change to it shows up as a diff (KOALITY_UPDATE_SNAPSHOTS=1 rewrites)."""
    snapshot = SNAPSHOTS / f"{case.id}.sql"
    rendered = _rendered_sql(case)
    if os.environ.get("KOALITY_UPDATE_SNAPSHOTS") == "1":
        snapshot.parent.mkdir(parents=True, exist_ok=True)
        snapshot.write_text(rendered)
    assert snapshot.exists(), f"No snapshot {snapshot.name}; run with KOALITY_UPDATE_SNAPSHOTS=1 to create it"
    expected = snapshot.read_text()
    diff = "".join(
        difflib.unified_diff(
            expected.splitlines(keepends=True),
            rendered.splitlines(keepends=True),
            "snapshot",
            "generated",
        ),
    )
    assert rendered == expected, f"SQL of {case.id} changed (KOALITY_UPDATE_SNAPSHOTS=1 to accept):\n{diff}"


def test_every_snapshot_belongs_to_a_case() -> None:
    """A renamed or removed case leaves no stale snapshot behind."""
    assert {path.stem for path in SNAPSHOTS.glob("*.sql")} == {case.id for case in CASES}
