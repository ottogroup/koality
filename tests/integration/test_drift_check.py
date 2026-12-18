# Copyright (c) 2026 koality maintainers
"""DriftCheck: the PSI or KS statistic of the checked day's values against the days before."""

import math
from collections import Counter
from fractions import Fraction
from operator import gt, lt
from typing import Any

import duckdb
import pytest

from koality.checks import DriftCheck
from koality.executor import CheckExecutor
from koality.explain import explain
from koality.models import Config

pytestmark = pytest.mark.integration

# Shop A: each reference day (2024-01-07 to 2024-01-09) has a, a, b, b with x 1 to 4; the checked day (2024-01-10)
# has a, b, b, b with x 3 to 6 and a NULL. Shop B's rows and a row before the reference days don't count.
EVENTS = """
CREATE TABLE {p}events (d DATE, shop VARCHAR, cat VARCHAR, x DOUBLE);
INSERT INTO {p}events
    SELECT DATE '2024-01-07' + CAST(day AS INTEGER), 'A', v.cat, v.x
    FROM range(3) t(day), (VALUES ('a', 1.0), ('a', 2.0), ('b', 3.0), ('b', 4.0)) v(cat, x);
INSERT INTO {p}events VALUES
    (DATE '2024-01-10', 'A', 'a', 3.0), (DATE '2024-01-10', 'A', 'b', 4.0), (DATE '2024-01-10', 'A', 'b', 5.0),
    (DATE '2024-01-10', 'A', 'b', 6.0), (DATE '2024-01-10', 'A', NULL, NULL),
    (DATE '2024-01-10', 'B', 'c', 100.0), (DATE '2024-01-10', 'B', 'c', 100.0),
    (DATE '2024-01-01', 'A', 'z', 1000.0);
"""


def _psi(pairs: list[tuple[float, float]]) -> float:
    """Return the PSI of (actual, expected) shares, with a share of 0 counted as 0.0001."""
    return sum((a - e) * math.log(a / e) for a, e in ((max(a, 1e-4), max(e, 1e-4)) for a, e in pairs))


def _config(accessor: str, *checks: dict[str, Any], day: str = "2024-01-10") -> Config:
    return Config.model_validate(
        {
            "name": "drift",
            "database_setup": "",
            "database_accessor": accessor,
            "defaults": {
                "table": "events",
                "filters": {
                    "day": {"column": "d", "value": day, "type": "date"},
                    "shop": {"column": "shop", "value": "A", "type": "identifier"},
                },
            },
            "check_bundles": [{"name": "b", "checks": list(checks)}],
        },
    )


def _drift(**options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {
        "check_type": "DriftCheck",
        "check_column": "cat",
        "reference_days": 3,
        "method": "psi",
        "upper_threshold": 0.1,
        **options,
    }


@pytest.fixture(params=["", "src"], ids=["direct", "fetched"])
def accessor(request: pytest.FixtureRequest) -> str:
    """Run without a database_accessor (the check reads DuckDB), and with one (koality fetches the rows)."""
    return request.param


def _run(accessor: str, *checks: dict[str, Any], day: str = "2024-01-10", more_rows: str = "") -> list[dict]:
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute((EVENTS + more_rows).format(p=f"{accessor}." if accessor else ""))
    return CheckExecutor(_config(accessor, *checks, day=day), duckdb_client=conn, send_alerts=False).run()


@pytest.mark.parametrize(
    ("check", "name", "value"),
    [
        # a: 1/4 against 1/2, b: 3/4 against 1/2
        ({}, "cat_psi", _psi([(0.25, 0.5), (0.75, 0.5)])),
        # The median of the reference days' 1 to 4 is 2.5: the checked day's 3 to 6 are all in the upper bin
        ({"check_column": "x", "bins": 2}, "x_psi_2_bins", _psi([(0, 0.5), (1, 0.5)])),
        # Up to 2, the reference days have 1/2 of their values and the checked day none
        ({"check_column": "x", "method": "ks"}, "x_ks", 0.5),
    ],
)
def test_value_against_the_reference_days(accessor: str, check: dict[str, Any], name: str, value: float) -> None:
    """The checked day's values of shop A (without NULLs) against those of the 3 days before."""
    (result,) = _run(accessor, _drift(upper_threshold=0.1, **check))

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == (name, pytest.approx(value), "FAIL")


@pytest.mark.parametrize("check", [{}, {"check_column": "x", "bins": 4}, {"check_column": "x", "method": "ks"}])
def test_the_same_distribution_doesnt_drift(check: dict[str, Any]) -> None:
    """A reference day against the days before it, with the same values: 0."""
    (result,) = _run("", _drift(reference_days=1, upper_threshold=0, **check), day="2024-01-09")

    assert (result["VALUE"], result["RESULT"]) == (0, "SUCCESS")


def test_a_new_value_counts_with_a_small_share(accessor: str) -> None:
    """A value the reference days don't have counts with a share of 0.0001 there, so the PSI is large but finite."""
    new_value = "INSERT INTO {p}events VALUES (DATE '2024-01-10', 'A', 'new', 7.0);"

    (result,) = _run(accessor, _drift(reference_days=1, upper_threshold=0.2), more_rows=new_value)

    assert result["VALUE"] == pytest.approx(_psi([(0.2, 0.5), (0.6, 0.5), (0.2, 0)]))


def test_diagnostics_list_the_values_whose_share_changed_most() -> None:
    """A failed categorical PSI lists the values with their share and reference share, the largest change first."""
    (result,) = _run("", _drift(upper_threshold=0.1))

    assert result["DIAGNOSTICS"]["rows"] == [
        {"value": "a", "share": 0.25, "reference_share": 0.5},
        {"value": "b", "share": 0.75, "reference_share": 0.5},
    ]


def test_without_reference_values_the_value_is_null() -> None:
    """Without values on the reference days (e.g. a new table), the value is NULL and the check fails."""
    (result,) = _run("", _drift(reference_days=1), day="2024-01-07")

    assert (result["VALUE"], result["RESULT"]) == (None, "FAIL")


def test_a_day_without_values_is_missing_data(accessor: str) -> None:
    """Without values of the column on the checked day, the check fails as missing data."""
    (result,) = _run(accessor, _drift(), day="2024-01-11")

    assert (result["METRIC_NAME"], result["TABLE"]) == ("data_exists", "events")


@pytest.mark.parametrize("method", ["psi", "ks"])
@pytest.mark.parametrize("missing_data", ["fail", "pass"])
def test_a_day_of_only_nulls_fails(accessor: str, method: str, missing_data: str) -> None:
    """A day whose rows are all NULL has rows: its value is NULL, not missing data that may pass.

    https://github.com/ottogroup/koality/issues/886.
    """
    nulls = "INSERT INTO {p}events VALUES (DATE '2024-01-11', 'A', NULL, NULL), (DATE '2024-01-11', 'A', NULL, NULL);"
    check = _drift(check_column="x", method=method, missing_data=missing_data)

    (result,) = _run(accessor, check, day="2024-01-11", more_rows=nulls)

    assert (result["METRIC_NAME"], result["VALUE"], result["RESULT"]) == (f"x_{method}", None, "FAIL")


def test_fetches_the_reference_days_too() -> None:
    """With an accessor, the rows of the checked day and the reference days are fetched."""
    (fetch,) = explain(_config("src", _drift()))["fetch_queries"]

    assert "BETWEEN DATE '2024-01-07' AND DATE '2024-01-10'" in fetch["query"]


def test_diagnostics_show_a_vanished_values_share_as_0() -> None:
    """A value without rows on the checked day has a share of 0 there, not the 0.0001 its PSI term counts it as."""
    (result,) = _run("", _drift(check_column="x", upper_threshold=0.1))

    assert {"value": 1.0, "share": 0.0, "reference_share": 0.25} in result["DIAGNOSTICS"]["rows"]


def test_a_struct_fields_date_column_when_fetched() -> None:
    """With a database_accessor, a struct field date column is read flattened, as the executor fetches it."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS src")
    conn.execute(
        "CREATE TABLE src.events (meta STRUCT(d DATE), cat VARCHAR);"
        "INSERT INTO src.events VALUES ({'d': '2024-01-09'}, 'a'), ({'d': '2024-01-10'}, 'a');",
    )
    config = Config.model_validate(
        {
            "name": "drift",
            "database_setup": "",
            "database_accessor": "src",
            "defaults": {
                "table": "events",
                "filters": {"day": {"column": "meta.d", "value": "2024-01-10", "type": "date"}},
            },
            "check_bundles": [{"name": "b", "checks": [_drift(reference_days=1)]}],
        },
    )

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert (result["METRIC_NAME"], result["VALUE"]) == ("cat_psi", 0)


def test_bins_on_a_column_without_quantiles_are_a_short_error(accessor: str) -> None:
    """Bins of a VARCHAR column are the check's own ERROR naming its type, not DuckDB's long binder error."""
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    conn.execute(EVENTS.format(p=f"{accessor}." if accessor else ""))
    executor = CheckExecutor(_config(accessor, _drift(bins=3)), duckdb_client=conn, send_alerts=False)

    (result,) = executor.run()

    assert (result["RESULT"], result["VALUE"]) == ("ERROR", None)
    message = str(executor.checks[0].message)
    assert message.endswith(
        "Metric cat_psi_3_bins errored: bins need a numeric, date or time column, and cat is VARCHAR: "
        "without bins, each value is a category",
    )
    assert "Binder Error" not in message
    assert result["DIAGNOSTICS"]["description"] == "The check errored"


def test_bins_on_a_date_column() -> None:
    """A date column has quantiles, so its values can be binned."""
    (result,) = _run("", _drift(check_column="d", bins=2, upper_threshold=100))

    assert result["RESULT"] == "SUCCESS"


def test_bins_on_a_misspelled_column_are_the_querys_error() -> None:
    """A column that doesn't exist is the query's error naming it, not one about its type."""
    conn = duckdb.connect()
    conn.execute(EVENTS.format(p=""))
    check = DriftCheck(
        "",
        None,
        "events",
        "catt",
        3,
        upper_threshold=1,
        method="psi",
        bins=3,
        filters={"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
    )

    result = check.check(conn)

    assert result["RESULT"] == "ERROR"
    assert 'Referenced column "catt" not found' in str(check.message)
    assert "bins need" not in str(check.message)


def _run_on(accessor: str, rows: str, *checks: dict[str, Any]) -> list[dict]:
    """Run the checks on shop A's `rows` (a query of d, cat and x) as the table events."""
    conn = duckdb.connect()
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    table = f"{accessor}.events" if accessor else "events"
    conn.execute(f"CREATE TABLE {table} AS SELECT d, 'A' AS shop, cat, CAST(x AS DOUBLE) AS x FROM ({rows})")  # noqa: S608
    return CheckExecutor(_config(accessor, *checks), duckdb_client=conn, send_alerts=False).run()


def _day(day: str, first: int, rows: int) -> str:
    """Return a query of `rows` rows of `day`: the `first` ones with cat 'a' and x 1, the others 'b' and 2."""
    return (
        f"SELECT DATE '{day}' AS d, IF(i < {first}, 'a', 'b') AS cat, IF(i < {first}, 1, 2) AS x "  # noqa: S608
        f"FROM range({rows}) t(i)"
    )


@pytest.mark.parametrize("method", ["psi", "ks"])
def test_a_drift_just_above_the_threshold_fails(accessor: str, method: str) -> None:
    """Unrounded: 30001 of 100000 rows against 30000 of 100000 the day before is a drift above 0.

    https://github.com/ottogroup/koality/issues/643
    """
    rows = f"{_day('2024-01-09', 30000, 100000)} UNION ALL {_day('2024-01-10', 30001, 100000)}"
    check = _drift(check_column="cat" if method == "psi" else "x", method=method, reference_days=1, upper_threshold=0)

    (result,) = _run_on(accessor, rows, check)

    assert result["RESULT"] == "FAIL"
    assert 0 < result["VALUE"] < 1e-4


@pytest.mark.parametrize(("threshold", "status"), [(0.1, "SUCCESS"), (0.0999999, "FAIL")])
def test_a_ks_statistic_is_exact(accessor: str, threshold: float, status: str) -> None:
    """4 of 10 values up to 1 against 3 of 10 is a KS statistic of 0.1, not 0.4 - 0.3 (0.10000000000000003).

    https://github.com/ottogroup/koality/issues/643
    """
    rows = f"{_day('2024-01-09', 3, 10)} UNION ALL {_day('2024-01-10', 4, 10)}"

    check = _drift(check_column="x", method="ks", reference_days=1, upper_threshold=threshold)

    (result,) = _run_on(accessor, rows, check)

    assert (result["VALUE"], result["RESULT"]) == (0.1, status)


@pytest.mark.parametrize(("bins", "value"), [(3, 5.0298), (6, 4.7155)])
def test_bin_edges_are_the_exact_quantiles(bins: int, value: float) -> None:
    """Tertiles of 1 to 7 are 3 and 5, not 2.999998 and 5.000002 (https://github.com/ottogroup/koality/issues/665)."""
    reference = " UNION ALL ".join(f"SELECT DATE '2024-01-09' AS d, 'a' AS cat, {x} AS x" for x in range(1, 8))
    checked = " UNION ALL ".join(f"SELECT DATE '2024-01-10', 'a', {x}" for x in (1, 2, 3, 3))
    check = _drift(check_column="x", bins=bins, reference_days=1, upper_threshold=3)

    (result,) = _run_on("", f"{reference} UNION ALL {checked}", check)

    assert result["VALUE"] == pytest.approx(value, abs=1e-4)


@pytest.mark.parametrize("column_type", ["DECIMAL(10, 0)", "DECIMAL(10, 1)", "FLOAT", "DATE"])
def test_bin_edges_of_any_column_type_are_its_quantiles(column_type: str) -> None:
    """A DECIMAL's edges aren't cut off at its scale: -1 to -4 split at -2.5, not -2, as INTEGERs and dates do.

    https://github.com/ottogroup/koality/issues/664
    """
    as_type = "DATE '2024-01-01' + CAST(x AS INTEGER)" if column_type == "DATE" else f"CAST(x AS {column_type})"
    rows = (
        f"SELECT d, cat, {as_type} AS x FROM ("  # noqa: S608
        "SELECT DATE '2024-01-09' AS d, 'a' AS cat, -1 - i AS x FROM range(4) t(i) "
        "UNION ALL SELECT DATE '2024-01-10', 'a', -2 FROM range(2))"
    )
    conn = duckdb.connect()
    conn.execute(f"CREATE TABLE events AS SELECT d, 'A' AS shop, cat, x FROM ({rows})")  # noqa: S608
    check = _drift(check_column="x", bins=2, reference_days=1, upper_threshold=3)

    (result,) = CheckExecutor(_config("", check), duckdb_client=conn, send_alerts=False).run()

    # Both of the checked day's -2 are in the upper bin, against half of the reference days' values
    assert result["VALUE"] == pytest.approx(_psi([(0, 0.5), (1, 0.5)]))


@pytest.mark.parametrize(
    ("check", "value"),
    [
        # a: 9/10 against 5/10, b: 1/10 against 5/10
        ({}, _psi([(0.9, 0.5), (0.1, 0.5)])),
        # The reference day's median of 1 and 2 is 1.5: the same shares in the bins
        ({"check_column": "x", "bins": 2}, _psi([(0.9, 0.5), (0.1, 0.5)])),
        ({"check_column": "x", "method": "ks"}, 0.4),
    ],
)
def test_integer_division_doesn_t_change_the_value(accessor: str, check: dict[str, Any], value: float) -> None:
    """Under `SET integer_division = true` (e.g. in database_setup), the shares are still fractions, not 0 or 1.

    https://github.com/ottogroup/koality/issues/675
    """
    rows = f"{_day('2024-01-09', 5, 10)} UNION ALL {_day('2024-01-10', 9, 10)}"
    conn = duckdb.connect()
    conn.execute("SET integer_division = true")
    if accessor:
        conn.execute(f"ATTACH ':memory:' AS {accessor}")
    table = f"{accessor}.events" if accessor else "events"
    conn.execute(f"CREATE TABLE {table} AS SELECT d, 'A' AS shop, cat, x FROM ({rows})")  # noqa: S608
    drift = _drift(reference_days=1, upper_threshold=0.1, **check)

    (result,) = CheckExecutor(_config(accessor, drift), duckdb_client=conn, send_alerts=False).run()

    assert (result["VALUE"], result["RESULT"]) == (pytest.approx(value), "FAIL")
    if not check:
        shares = [(row["value"], row["share"], row["reference_share"]) for row in result["DIAGNOSTICS"]["rows"]]
        assert shares == [("b", 0.1, 0.5), ("a", 0.9, 0.5)]


def _exact_binned_psi(n: int, bins: int, checked: list[float]) -> float:
    """Return the PSI of `checked` against 0 to n - 1, in bins between their exact quantiles."""
    edges = {Fraction((n - 1) * i, bins) for i in range(1, bins)}
    reference = Counter(sum(edge < value for edge in edges) for value in range(n))
    actual = Counter(sum(edge < value for edge in edges) for value in checked)
    return _psi([(actual[b] / len(checked), reference[b] / n) for b in reference.keys() | actual.keys()])


def _binned_psi(conn: duckdb.DuckDBPyConnection, n: int, bins: int, checked: list[float], as_type: str) -> float:
    """Return a DriftCheck's binned PSI of `checked` against 0 to n - 1 the day before, each as `as_type`."""
    conn.execute(
        "CREATE OR REPLACE TABLE events AS "  # noqa: S608
        f"SELECT DATE '2024-01-09' AS d, {as_type.format('x')} AS x FROM range({n}) t(x) "
        f"UNION ALL SELECT DATE '2024-01-10', {as_type.format('x')} FROM unnest({checked}) t(x)",
    )
    day = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
    check = DriftCheck("", None, "events", "x", reference_days=1, method="psi", bins=bins, filters=day)
    return check(conn)["VALUE"]


@pytest.mark.parametrize(
    "as_type",
    [
        "CAST({} AS DOUBLE)",
        "CAST({} AS INTEGER)",
        "CAST({} AS DECIMAL(10, 1))",
        "DATE '2024-01-01' + CAST({} AS INTEGER)",
    ],
)
@pytest.mark.parametrize(("n", "bins", "value"), [(91, 10, 63), (56, 11, 15)])
def test_a_bin_edge_at_a_whole_position_is_the_value_there(as_type: str, n: int, bins: int, value: int) -> None:
    """0.7 of 0 to 90 is 63, not QUANTILE_CONT's 62.99999999999999, so 63 is in the bin up to it, not above.

    https://github.com/ottogroup/koality/issues/703
    """
    psi = _binned_psi(duckdb.connect(), n, bins, [value], as_type)

    assert psi == pytest.approx(_exact_binned_psi(n, bins, [value]))


def test_a_bin_edge_between_two_values_is_interpolated_exactly() -> None:
    """0.7 of 0 to 45 is 31.5, not QUANTILE_CONT's 31.499999999999996: 31.5 is in the bin up to it, not above.

    https://github.com/ottogroup/koality/issues/703
    """
    psi = _binned_psi(duckdb.connect(), 46, 10, [31.5], "CAST({} AS DOUBLE)")

    assert psi == pytest.approx(_exact_binned_psi(46, 10, [31.5]))


def test_a_bin_edge_next_to_an_infinity_is_it() -> None:
    """Not NaN (inf - inf), which no value is above: -inf's bin and the others' stay apart, as with QUANTILE_CONT."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE events AS SELECT DATE '2024-01-09' AS d, x::DOUBLE AS x "
        "FROM (VALUES ('-inf'), ('-inf'), ('-inf'), ('-inf'), ('1'), ('2')) t(x) "
        "UNION ALL SELECT DATE '2024-01-10', x FROM (VALUES (1.0), (2.0)) t(x)",
    )
    day = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
    check = DriftCheck("", None, "events", "x", reference_days=1, method="psi", bins=3, filters=day)

    assert check(conn)["VALUE"] == pytest.approx(_psi([(0, 4 / 6), (1, 2 / 6)]))


def test_bin_edges_brute_force() -> None:
    """For 2 to 99 values in 10 or 11 bins, a value at an edge (one a DOUBLE holds exactly) is in the bin up to it.

    https://github.com/ottogroup/koality/issues/703
    """
    conn = duckdb.connect()
    for bins in (10, 11):
        for n in range(2, 100):
            edges = (Fraction((n - 1) * i, bins) for i in range(1, bins))
            checked = sorted({float(edge) for edge in edges if Fraction(float(edge)) == edge})
            if checked:
                psi = _binned_psi(conn, n, bins, checked, "CAST({} AS DOUBLE)")
                assert psi == pytest.approx(_exact_binned_psi(n, bins, checked)), (bins, n)


#: Reference values whose lowest bin of 10 (and of 2) one value fills: a constant, a frequent minimum, a frequent value
#: above a rare minimum
FILLED = pytest.mark.parametrize(
    "reference",
    [
        [5] * 20,
        [0] * 990 + list(range(1, 11)),
        [0] * 95 + [10] * 5,
        [0] * 5 + [10] * 95,
        [0] * 5 + [10] * 94 + [20],
        # The lowest edge is between the two values
        [0] * 50 + [10] * 50,
    ],
    ids=["constant", "mostly-0", "95-5", "5-95", "5-94-1", "50-50"],
)


def _binned(
    reference: list[float],
    checked: list[float],
    bins: int = 10,
    as_type: str = "DOUBLE",
    setup: str = "",
) -> float:
    days = (("2024-01-09", reference), ("2024-01-10", checked))
    rows = " UNION ALL ".join(
        f"SELECT DATE '{day}' AS d, 'A' AS shop, unnest({values!r}::DOUBLE[]) AS x" for day, values in days
    )
    value = {"DATE": "DATE '2024-06-01' + CAST(x AS INTEGER)"}.get(as_type, f"CAST(x AS {as_type})")
    conn = duckdb.connect()
    conn.execute(f"{setup}CREATE TABLE events AS SELECT d, shop, {value} AS x FROM ({rows})")  # noqa: S608
    config = _config("", _drift(check_column="x", bins=bins))
    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
    return result["VALUE"]


@FILLED
@pytest.mark.parametrize("bins", [2, 10])
@pytest.mark.parametrize("as_type", ["DOUBLE", "DECIMAL(9, 2)", "DATE", "VARIANT"])
def test_values_beyond_the_reference_days_drift_in_both_directions(
    reference: list[float],
    bins: int,
    as_type: str,
) -> None:
    """Values below the smallest one were in its bin: a constant column that dropped had a PSI of 0.

    https://github.com/ottogroup/koality/issues/863
    """
    assert _binned(reference, reference, bins, as_type) == 0
    assert _binned(reference, [-100] * 50, bins, as_type) > 5
    assert _binned(reference, [100] * 50, bins, as_type) > 2


@FILLED
def test_values_within_the_reference_days_range_are_binned_around_the_frequent_value(reference: list[float]) -> None:
    """The bins: below the frequent value, the value itself, and above it.

    https://github.com/ottogroup/koality/issues/872
    """
    checked = [value for value in reference for _ in range(3)] + [max(reference)] * 10
    frequent = max(reference, key=reference.count)

    def shares(values: list[float]) -> tuple[float, float, float]:
        below, above = (sum(compare(value, frequent) for value in values) / len(values) for compare in (lt, gt))
        return below, 1 - below - above, above

    pairs = list(zip(shares(checked), shares(reference), strict=True))

    assert _binned(reference, checked) == pytest.approx(_psi(pairs))


@pytest.mark.parametrize("bins", [2, 10])
def test_a_day_of_only_the_rare_values_beside_a_frequent_one_drifts(bins: int) -> None:
    """Those below it were in its bin, a PSI of 0; those above it have had a bin of their own.

    https://github.com/ottogroup/koality/issues/872
    """
    assert _binned([0] * 5 + [10] * 95, [0] * 100, bins) > 5
    assert _binned([10] * 95 + [20] * 5, [20] * 100, bins) > 5


@pytest.mark.parametrize("bins", [2, 10])
def test_the_lowest_of_balanced_values_that_drops_drifts(bins: int) -> None:
    """It has a bin's share, though the lowest edge is between it and the next."""
    reference = [value for value in range(bins) for _ in range(50)]

    assert _binned(reference, [value or -100 for value in reference], bins) > 0.2


def test_a_frequent_minimum_that_drops_drifts_whatever_the_sessions_order() -> None:
    """The lowest bin is the lowest one also with `default_order` DESC."""
    reference = [*[0] * 50, *range(50, 100)]
    checked = [value or -5 for value in reference]

    assert _binned(reference, checked, setup="SET default_order = 'DESC'; ") == _binned(reference, checked) > 5


def test_a_single_reference_value_that_changes_drifts() -> None:
    """One row is a constant too."""
    assert _binned([5], [1]) > 5


@pytest.mark.parametrize("rows", [100, 101])
@pytest.mark.parametrize("nanoseconds", [123456789, 123456389])
@pytest.mark.parametrize("seconds", [-300, 300])
def test_a_constant_timestamp_ns_that_changes_drifts(rows: int, nanoseconds: int, seconds: int) -> None:
    """QUANTILE_CONT cuts an edge between two of them to the microsecond, beside the value they both have."""
    conn = duckdb.connect()
    day = 1_700_000_000_000_000_000 + nanoseconds
    conn.execute(
        "CREATE TABLE events AS "  # noqa: S608
        f"SELECT DATE '2024-01-09' AS d, 'A' AS shop, make_timestamp_ns({day}) AS x FROM range({rows}) "
        f"UNION ALL SELECT DATE '2024-01-10', 'A', make_timestamp_ns({day + seconds * 10**9}) FROM range(50)",
    )
    config = _config("", _drift(check_column="x", bins=10))

    (result,) = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()

    assert result["VALUE"] > 5


@pytest.mark.parametrize("rows", [5, 10, 100])
def test_a_value_below_a_continuous_columns_smallest_is_in_the_lowest_bin(rows: int) -> None:
    """Where no value fills the lowest bin, a few values below it aren't a drift, e.g. of a price's rare low ones."""
    assert _binned(list(range(rows)), [-5, *range(1, rows)]) == 0
