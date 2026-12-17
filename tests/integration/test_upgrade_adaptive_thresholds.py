# Copyright (c) 2026 koality maintainers
"""Adaptive thresholds on a `result_table` that koality 1.1.0 wrote, whose values it rounded.

https://github.com/ottogroup/koality/issues/862. `koality_1_1_0/dqm_results.csv` is the table after 28 daily runs of
1.1.0, from 2024-01-01: `orders.sql` run in a `warehouse.duckdb`, then for each day `uvx --from koality==1.1.0 koality
run --config_path checks.yaml -o day=<day>`.
"""

import datetime as dt
from pathlib import Path
from typing import NamedTuple

import duckdb
import pytest
import yaml

from koality import adaptive
from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

FILES = Path(__file__).parent / "koality_1_1_0"
FIRST_DAY, UPGRADE, BAD_DAY = dt.date(2024, 1, 1), dt.date(2024, 1, 29), dt.date(2024, 2, 8)
LAST_DAY = dt.date(2024, 2, 29)
# The first day whose window of 28 days has no value of 1.1.0
SETTLED = UPGRADE + dt.timedelta(days=28)


class Result(NamedTuple):
    """A row of `result_table`."""

    value: float
    lower: float
    upper: float
    result: str


def _run(
    tmp_path: Path,
    method: str,
    last_day: dt.date = LAST_DAY,
    *,
    upgraded: bool,
) -> dict[tuple[str, dt.date], Result]:
    """Run this koality daily, from FIRST_DAY or on 1.1.0's table from UPGRADE, and return its results from then on."""
    directory = tmp_path / ("upgraded" if upgraded else "alone")
    directory.mkdir()
    warehouse = directory / "warehouse.duckdb"
    with duckdb.connect(str(warehouse)) as conn:
        conn.execute((FILES / "orders.sql").read_text())
        if upgraded:
            conn.execute(
                "CREATE TABLE dqm_results AS FROM read_csv(?, types = "
                "{LOWER_THRESHOLD: 'DOUBLE', UPPER_THRESHOLD: 'DOUBLE', INSERT_TIMESTAMP: 'TIMESTAMP'})",
                [str(FILES / "dqm_results.csv")],
            )
    config = yaml.safe_load((FILES / "checks.yaml").read_text())
    config["database_setup"] = f"ATTACH '{warehouse.as_posix()}' AS warehouse;"
    config["defaults"]["adaptive_thresholds"]["method"] = method
    start = UPGRADE if upgraded else FIRST_DAY
    with CheckExecutor(Config.model_validate(config), send_alerts=False) as executor:
        executor.run([start + dt.timedelta(days=offset) for offset in range((last_day - start).days + 1)])
        rows = executor.duckdb_client.execute(
            'SELECT METRIC_NAME, "DATE", VALUE, LOWER_THRESHOLD, UPPER_THRESHOLD, RESULT '
            'FROM warehouse.dqm_results WHERE "DATE" >= ?',
            [UPGRADE],
        ).fetchall()
    return {(metric, day): Result(*result) for metric, day, *result in rows}


def _failed(results: dict[tuple[str, dt.date], Result]) -> set[tuple[str, dt.date]]:
    return {key for key, result in results.items() if result.result != "SUCCESS"}


@pytest.mark.parametrize("method", ["iqr", "zscore", "pct_change"])
def test_a_month_after_the_upgrade(tmp_path: Path, method: str) -> None:
    """No check fails because its history is rounded, a bad day does, and then the thresholds are as without 1.1.0."""
    upgraded, alone = _run(tmp_path, method, upgraded=True), _run(tmp_path, method, upgraded=False)

    assert upgraded.keys() == alone.keys()
    # Some pass that fail without 1.1.0's history, as they did with 1.1.0: those up to half a unit outside
    assert _failed(upgraded) <= _failed(alone)
    for key in _failed(alone) - _failed(upgraded):
        result = upgraded[key]
        assert result.lower <= result.value <= result.upper
        assert key[1] < SETTLED
    bad = {metric for metric, day in _failed(upgraded) if day == BAD_DAY}
    assert bad == {metric for metric, day in _failed(alone) if day == BAD_DAY and metric != "email_null_ratio"}
    assert bad >= {"phone_null_ratio", "row_count_change", "updated_at_freshness_hours", "qty_psi", "qty_ks"}
    assert method == "pct_change" or {"customer_id_matchrate", "row_count"} <= bad
    settled = [key for key in alone if key[1] >= SETTLED]
    assert len(settled) == 4 * 8  # days and metrics
    for key in settled:
        # DriftCheck sums floats in any order
        assert upgraded[key][:3] == pytest.approx(alone[key][:3], rel=1e-5)
        assert upgraded[key].result == alone[key].result


@pytest.mark.parametrize("method", ["iqr", "zscore", "pct_change"])
def test_without_the_widening_the_upgrade_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    method: str,
) -> None:
    """The fixture has the problem: on the first day after the upgrade, checks fail that pass with either version."""
    monkeypatch.setattr(adaptive, "_KOALITY_1_DECIMALS", {})

    upgraded = _run(tmp_path, method, UPGRADE, upgraded=True)
    alone = _run(tmp_path, method, UPGRADE, upgraded=False)

    assert ("phone_null_ratio", UPGRADE) in _failed(upgraded) - _failed(alone)


def test_this_koality_writes_whole_milliseconds(tmp_path: Path) -> None:
    """By which the next runs tell its rows from 1.1.0's, which have microseconds."""
    _run(tmp_path, "iqr", UPGRADE, upgraded=True)

    with duckdb.connect(str(tmp_path / "upgraded" / "warehouse.duckdb")) as conn:
        days = conn.execute(
            'SELECT "DATE" < ?, epoch_us(INSERT_TIMESTAMP) % 1000 = 0, COUNT(DISTINCT "DATE") FROM dqm_results '
            "GROUP BY ALL ORDER BY ALL",
            [UPGRADE],
        ).fetchall()
    assert days == [(False, True, 1), (True, False, 28)]
