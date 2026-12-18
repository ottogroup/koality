# Copyright (c) 2026 koality maintainers
"""The day of a timestamp with nanoseconds, DuckDB's `TIMESTAMP_NS` (e.g. of a Parquet file or SQL Server's datetime2).

DuckDB rounds one to microseconds to cast it to DATE, so that 23:59:59.9999995 is the next day's: koality compares it
with its day's midnights, and groups it by its text's day (https://github.com/ottogroup/koality/issues/951).
"""

import datetime as dt
import itertools
from typing import Any

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.models import Config
from koality.utils import TypedDialect

pytestmark = pytest.mark.integration

_NS_PER_DAY = 86_400 * 10**9
#: The first and the last instant a TIMESTAMP_NS holds, as nanoseconds since 1970
_NS_MIN, _NS_MAX = -(2**63) + 2, 2**63 - 2
_EPOCH = dt.date(1970, 1, 1)


def _ns_of(day: dt.date) -> int:
    return (day - _EPOCH).days * _NS_PER_DAY


# Around each midnight: a second, a microsecond and the nanoseconds before and after it, those DuckDB rounds to the
# next microsecond (from 500 before) and those it doesn't, noon; around 1970, and the ends of the TIMESTAMP_NS
_EDGE_DAYS = [
    dt.date(2024, 1, 10),
    dt.date(2024, 1, 11),
    dt.date(1970, 1, 1),
    dt.date(1677, 9, 22),
    dt.date(2262, 4, 11),
]
_OFFSETS = [-(10**9), -1000, -600, -500, -499, -1, 0, 1, 499, 500, 43_200 * 10**9]
_INSTANTS = sorted(
    {
        ns
        for day, offset in itertools.product(_EDGE_DAYS, _OFFSETS)
        if _NS_MIN <= (ns := _ns_of(day) + offset) <= _NS_MAX
    }
    | {_NS_MIN, _NS_MAX},
)


def _day(ns: int | str | None) -> object:
    """Return the true day of `ns` (nanoseconds since 1970, or `infinity`/`-infinity`), as a sortable value."""
    if ns is None or isinstance(ns, str):
        return ns
    return _EPOCH + dt.timedelta(days=ns // _NS_PER_DAY)


def _holds(day: object, operator: str, value: object) -> bool:
    """Return whether the true `day` of a row (a date, `infinity`, `-infinity` or None) is `operator` `value`."""
    if value is None:
        return (day is None) != (operator == "!=")
    if day is None:
        return False
    first, last = value if operator == "BETWEEN" else (value, value)
    rank = {"-infinity": -1, "infinity": 1}

    def compare(date: str | None) -> int:
        if date is None:
            return 1
        if isinstance(day, str):
            return rank[day]
        other = dt.date.fromisoformat(date)
        return (day > other) - (day < other)

    if operator == "BETWEEN":
        return compare(first) >= 0 >= compare(last) if first is not None else compare(last) <= 0
    return {
        "=": lambda c: c == 0,
        "!=": lambda c: c != 0,
        "<": lambda c: c < 0,
        "<=": lambda c: c <= 0,
        ">": lambda c: c > 0,
        ">=": lambda c: c >= 0,
    }[operator](compare(value))  # ty: ignore[invalid-argument-type]


@pytest.fixture(scope="module")
def stamps() -> tuple[duckdb.DuckDBPyConnection, list[tuple[int, Any]]]:
    """Return a connection with the table `stamps` (an `id` and its TIMESTAMP_NS `ts`) and each row's `id` and value."""
    client = duckdb.connect()
    rows: list[tuple[int, Any]] = [*enumerate(_INSTANTS), (-1, "infinity"), (-2, "-infinity"), (-3, None)]
    client.execute("CREATE TABLE stamps (id INTEGER, ts TIMESTAMP_NS)")
    client.executemany(
        "INSERT INTO stamps SELECT ?, CASE WHEN ? THEN CAST(? AS TIMESTAMP_NS) ELSE make_timestamp_ns(?) END",
        [(id_, isinstance(ns, str) or ns is None, ns if isinstance(ns, str) else None, ns) for id_, ns in rows],
    )
    return client, rows


_DAYS = [
    "2024-01-10",
    "2024-01-11",
    "1969-12-31",
    "1970-01-01",
    "1677-09-21",
    "1677-09-22",
    "1600-01-01",
    "2262-04-10",
    "2262-04-11",
    "2262-04-12",
    "3000-01-01",
    "0001-01-01",
    "9999-12-31",
]
_COMPARISONS = [
    *itertools.product(["=", "!=", "<", "<=", ">", ">="], _DAYS),
    ("=", None),
    ("!=", None),
    ("BETWEEN", ("2024-01-10", "2024-01-11")),
    ("BETWEEN", ("2024-01-11", "2024-01-10")),
    ("BETWEEN", ("1969-12-31", "1970-01-01")),
    ("BETWEEN", (None, "2024-01-10")),
    ("BETWEEN", ("1600-01-01", "1677-09-21")),
    ("BETWEEN", ("2262-04-11", "9999-12-31")),
    ("BETWEEN", ("0001-01-01", "9999-12-31")),
]


@pytest.mark.parametrize("time_zone", ["UTC", "America/Santiago"])
@pytest.mark.parametrize(("operator", "value"), _COMPARISONS)
def test_a_timestamp_ns_day_selects_the_rows_of_its_day(
    stamps: tuple[duckdb.DuckDBPyConnection, list[tuple[int, Any]]],
    time_zone: str,
    operator: str,
    value: object,
) -> None:
    """A date filter on a TIMESTAMP_NS selects the rows of its days, also its last nanoseconds and at its range's ends.

    Each operator's, a NULL value's and a window's BETWEEN, as a range of the column; on a day beyond the range, as
    its first instant or infinity, which DuckDB doesn't fail to convert (https://github.com/ottogroup/koality/issues/951).
    """
    client, rows = stamps
    client.execute(f"SET TimeZone = '{time_zone}'")
    condition = TypedDialect({"ts": "TIMESTAMP_NS"}.get).day_condition("ts", operator, value)

    selected = client.execute(f"SELECT list(id ORDER BY id) FROM stamps WHERE {condition}").fetchone()  # noqa: S608

    assert sorted(selected[0] or []) == sorted(id_ for id_, ns in rows if _holds(_day(ns), operator, value)), condition
    # A range also of the last day, whose next midnight is infinity's
    assert "CAST(" not in condition, condition


def test_a_timestamp_ns_day_is_its_day(stamps: tuple[duckdb.DuckDBPyConnection, list[tuple[int, Any]]]) -> None:
    """A TIMESTAMP_NS's day (`date_column`), which koality groups rows by, isn't rounded to the next day."""
    client, rows = stamps
    day = TypedDialect({"ts": "TIMESTAMP_NS"}.get).date_column("ts")

    found = dict(client.execute(f"SELECT id, CAST({day} AS VARCHAR) FROM stamps").fetchall())  # noqa: S608

    assert found == {id_: None if ns is None else str(_day(ns)) for id_, ns in rows}


def test_a_timestamp_ns_from_23_59_59_9999995_on_is_of_its_day() -> None:
    """The issue's reproduction: both rows are of 2024-01-10 (https://github.com/ottogroup/koality/issues/951)."""
    client = duckdb.connect()
    client.execute(
        "CREATE TABLE t AS SELECT * FROM (VALUES (TIMESTAMP_NS '2024-01-10 23:59:59.9999996'), "
        "(TIMESTAMP_NS '2024-01-10 12:00:00')) v(ts)",
    )
    config = {
        "name": "n",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {"table": "t", "filters": {"d": {"column": "ts", "value": "2024-01-10", "type": "date"}}},
        "check_bundles": [
            {"name": "b", "checks": [{"check_type": "CountCheck", "check_column": "*", "upper_threshold": 9}]},
        ],
    }

    results = CheckExecutor(Config.model_validate(config), duckdb_client=client).run()

    assert [(result["METRIC_NAME"], result["VALUE"]) for result in results] == [("row_count", 2.0)]


# Rows of 2024-01-04 to 2024-01-09, some in a day's last nanoseconds, which DuckDB's cast would count on the next day,
# of their own shop and categories (a Drift's, a value set's, an `each` value's); 2024-01-06 has only such a row
_DAYTIME = [("00:00:00", "A", "card", 4), ("12:00:00", "B", "card", 8), ("12:30:00", "A", "invoice", 3)]
_ROWS = [
    *[(f"2024-01-0{day} {time}", *row) for day in (4, 5, 7, 8, 9) for time, *row in _DAYTIME],
    *[(f"2024-01-0{day} 23:59:59.9999996", "L", "late", 10 * day) for day in (4, 8)],
    ("2024-01-06 23:59:59.999999999", "L", "late", 7),
    ("2024-01-08 23:59:59.999999999", "L", "night", 9),
]
_SHOP = {"column": "shop", "type": "identifier"}
_CHECKS: list[dict[str, Any]] = [
    {"check_type": "CountCheck", "check_column": "*"},
    {"check_type": "AverageCheck", "check_column": "n"},
    {"check_type": "CountCheck", "check_column": "*", "filters": {"shop": {**_SHOP, "value": "*", "each": True}}},
    {"check_type": "RelCountChangeCheck", "check_column": "*", "rolling_days": 3},
    {"check_type": "RelChangeCheck", "check_column": "n", "aggregate": "sum", "rolling_days": 3},
    {"check_type": "DateGapCheck", "window_days": 5},
    {
        "check_type": "IqrOutlierCheck",
        "check_column": "n",
        "how": "both",
        "iqr_factor": 1.5,
        "interval_days": 4,
        "min_history": 1,
    },
    {"check_type": "DriftCheck", "check_column": "category", "reference_days": 3, "method": "psi"},
    {"check_type": "ValueSetCheck", "check_column": "category", "direction": "values_in_set", "reference_days": 3},
    {"check_type": "RollingValuesInSetCheck", "check_column": "category", "value_set": ["late"], "rolling_days": 3},
    {"check_type": "FreshnessCheck", "check_column": "ts", "unit": "hours"},
    {"check_type": "FreshnessCheck", "check_column": "loaded", "unit": "hours"},
]


def _results(type_: str, accessor: str, *, aggregate_at_source: bool) -> list[tuple[Any, ...]]:
    """Return each check's name and value on the rows, their date filter's column `ts` of `type_`."""
    client = duckdb.connect()
    client.execute("ATTACH ':memory:' AS src")
    table = "src.main.events" if accessor else "events"
    client.execute(f"CREATE TABLE {table} (ts {type_}, shop VARCHAR, category VARCHAR, n INTEGER, loaded {type_})")
    # As a TIMESTAMP, its microseconds without rounding: of the same day
    stamps = [(stamp if type_ == "TIMESTAMP_NS" else stamp[:26], *row) for stamp, *row in _ROWS]
    client.executemany(f"INSERT INTO {table} VALUES (?, ?, ?, ?, ?)", [(*row, row[0]) for row in stamps])  # noqa: S608
    config = {
        "name": "ns",
        "database_setup": "",
        "database_accessor": accessor,
        "defaults": {
            "table": "events",
            "filters": {"day": {"column": "ts", "value": "2024-01-08", "type": "date"}},
            "aggregate_at_source": aggregate_at_source,
            "monitor_only": True,
        },
        "check_bundles": [{"name": "b", "checks": _CHECKS}],
    }
    executor = CheckExecutor(Config.model_validate(config), duckdb_client=client)
    results = executor.run()
    assert not executor.check_errored, executor.result_dicts
    return [(result["METRIC_NAME"], result["IDENTIFIER"], result["VALUE"]) for result in results]


@pytest.mark.parametrize("aggregate_at_source", [False, True])
@pytest.mark.parametrize("accessor", ["", "src"])
def test_a_check_counts_a_timestamp_ns_on_its_day(accessor: str, *, aggregate_at_source: bool) -> None:
    """Each check of days gives on TIMESTAMP_NS values what it does on their microseconds as TIMESTAMPs.

    Its date filter, a window's days, the days it groups rows by and an `each` value's rows: a row in a day's last
    nanoseconds counts on its day, not the next (https://github.com/ottogroup/koality/issues/951).
    """
    found = _results("TIMESTAMP_NS", accessor, aggregate_at_source=aggregate_at_source)
    expected = _results("TIMESTAMP", accessor, aggregate_at_source=aggregate_at_source)

    # A freshness of nanoseconds differs from the microseconds' by less than a microsecond
    assert found == [(*result[:2], pytest.approx(result[2], abs=1e-9)) for result in expected]
    # The late rows' shop of the day, which DuckDB's cast would count on the next
    assert ("row_count", "shop=L", 2.0) in found
