# Copyright (c) 2026 koality maintainers
"""The date filter's `format` selects the day's rows in every check (https://github.com/ottogroup/koality/issues/686)."""

from typing import Any

import pytest

from koality.executor import CheckExecutor
from koality.models import Config

pytestmark = pytest.mark.integration

# Two rows on 2024-01-05, one on each of the two days before, the day in each shape
ROWS = """
    (20240105, 1704456000, 1704456000000, '05.01.2024', TIMESTAMP '2024-01-05 08:00:00', 1),
    (20240105, 1704456000, 1704456000000, '05.01.2024', TIMESTAMP '2024-01-05 09:00:00', 2),
    (20240104, 1704369600, 1704369600000, '04.01.2024', TIMESTAMP '2024-01-04 09:00:00', 3),
    (20240103, 1704283200, 1704283200000, '03.01.2024', TIMESTAMP '2024-01-03 09:00:00', 4)
"""
COLUMNS = "order_day, created_s, created_ms, de_day, updated_at, amount"


def _results(column: str, date_format: str, accessor: str, defaults: dict[str, Any]) -> dict[str, Any]:
    prefix = f"{accessor}." if accessor else ""
    attach = f"ATTACH ':memory:' AS {accessor};" if accessor else ""
    count = {"check_type": "CountCheck", "check_column": "*"}
    config = Config.model_validate(
        {
            "name": "formats",
            "database_setup": f"{attach}CREATE TABLE {prefix}orders AS SELECT * FROM (VALUES {ROWS}) v({COLUMNS})",  # noqa: S608
            "database_accessor": accessor,
            "defaults": {
                "table": "orders",
                "monitor_only": True,
                "filters": {"day": {"column": column, "value": "2024-01-05", "type": "date", "format": date_format}},
                **defaults,
            },
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        count,
                        {
                            "check_type": "SumCheck",
                            "check_column": "amount",
                            "metric_name": "window_sum",
                            "window_days": 3,
                        },
                        {"check_type": "DateGapCheck", "window_days": 3, "metric_name": "gaps"},
                        {"check_type": "RelCountChangeCheck", "check_column": "*", "rolling_days": 2},
                        {
                            "check_type": "ValueSetCheck",
                            "check_column": "amount",
                            "direction": "values_in_set",
                            "reference_days": 2,
                        },
                        {
                            "check_type": "IqrOutlierCheck",
                            "check_column": "amount",
                            "interval_days": 3,
                            "how": "both",
                            "iqr_factor": 1.5,
                            "min_history": 1,
                        },
                        {"check_type": "FreshnessCheck", "check_column": "updated_at", "unit": "hours"},
                    ],
                },
            ],
        },
    )
    executor = CheckExecutor(config, send_alerts=False)
    try:
        results = executor.run()
    finally:
        executor.duckdb_client.close()
    assert not executor.check_errored, [check.message for check in executor.checks]
    return {result["METRIC_NAME"]: result["VALUE"] for result in results}


@pytest.mark.parametrize("defaults", [{}, {"aggregate_at_source": True}])
@pytest.mark.parametrize("accessor", ["", "src"])
@pytest.mark.parametrize(
    ("column", "date_format"),
    [("order_day", "%Y%m%d"), ("created_s", "epoch_s"), ("created_ms", "epoch_ms"), ("de_day", "%d.%m.%Y")],
)
def test_each_check_reads_the_day_of_the_format(
    column: str,
    date_format: str,
    accessor: str,
    defaults: dict[str, Any],
) -> None:
    """As of a DATE column: also fetched from an attached database, and computed at the source."""
    values = _results(column, date_format, accessor, defaults)
    assert values["row_count"] == 2
    assert values["window_sum"] == 10
    assert values["gaps"] == 0
    assert values["row_count_change"] == 1.0
    assert values["amount_known_values_ratio"] == 0.0
    assert values["amount_outlier_iqr_both_1_5"] == 1.0
    # Its latest value of the day 2024-01-05, to its end
    assert values["updated_at_freshness_hours"] == 15.0
