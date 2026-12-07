# Copyright (c) 2026 koality maintainers
"""Unit tests for `koality.explain`: the resolved filters and thresholds of each check, without a database."""

import pytest

from koality.exceptions import KoalityError
from koality.executor import CheckExecutor
from koality.explain import explain, to_text
from koality.models import Config

pytestmark = pytest.mark.unit

DATE_FILTER = {"partition_date": {"column": "d", "value": "2024-01-10", "type": "date"}}


def _config(*checks: dict) -> Config:
    return Config.model_validate(
        {
            "name": "explain",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": DATE_FILTER},
            "check_bundles": [{"name": "b", "defaults": {"table": "orders"}, "checks": list(checks)}],
        },
    )


def test_rolling_checks_show_their_date_filter() -> None:
    """A rolling check moves its date filter out of `filters`, but the explanation still shows it."""
    explanation = explain(
        _config(
            {"check_type": "RelCountChangeCheck", "check_column": "x", "rolling_days": 3},
            {"check_type": "RollingValuesInSetCheck", "check_column": "x", "value_set": ["a"]},
        ),
    )

    for check in explanation["checks"]:
        # Under its configured name, which -o overwrites use
        assert check["filters"]["partition_date"]["value"] == "2024-01-10"
    assert "partition_date: d = '2024-01-10' (type date)" in to_text(explanation)
    # The checks read a window of days, not only the date filter's day
    assert [check["date_window_days"] for check in explanation["checks"]] == [3, 14]
    assert "Date window: the date filter's day and the 3 days before it" in to_text(explanation)


def test_a_boolean_filter_value_is_shown_as_in_sql() -> None:
    """A boolean filter value is shown TRUE, as the query writes it, not as Python's True."""
    explanation = explain(
        _config(
            {
                "check_type": "CountCheck",
                "check_column": "*",
                "filters": {"active": {"column": "active", "value": True}},
            },
        ),
    )

    assert "active: active = TRUE" in to_text(explanation)


def test_unbounded_thresholds_are_null_and_iqr_thresholds_come_from_the_data() -> None:
    """An infinite threshold is None; an IqrOutlierCheck's thresholds aren't configured but computed."""
    explanation = explain(
        _config(
            {"check_type": "NullRatioCheck", "check_column": "x", "upper_threshold": 0.1},
            {
                "check_type": "IqrOutlierCheck",
                "check_column": "x",
                "interval_days": 7,
                "how": "both",
                "iqr_factor": 1.5,
                "min_history": 1,
            },
        ),
    )

    null_ratio, iqr = explanation["checks"]
    assert (null_ratio["lower_threshold"], null_ratio["upper_threshold"]) == (None, 0.1)
    assert "partition_date" in iqr["filters"]
    assert "date_filter" not in iqr["filters"]
    text = to_text(explanation)
    assert "Passes if the result is <= 0.1" in text
    assert "Thresholds: computed from the data's interquartile range" in text


def test_unknown_check_type_is_an_error() -> None:
    """A check type that doesn't exist is an error, not an empty explanation."""
    with pytest.raises(KoalityError, match="No check type 'NullRatio'"):
        explain(_config({"check_type": "NullRatioCheck", "check_column": "x"}), check_types=["NullRatio"])


def test_an_executor_from_another_config_is_rejected() -> None:
    """explain() writes the SQL with the executor's backend, so the executor must belong to the explained config."""
    config = _config({"check_type": "NullRatioCheck", "check_column": "x"})
    other = config.model_copy()
    executor = CheckExecutor(config=other)
    try:
        with pytest.raises(ValueError, match="executor must be built from config"):
            explain(config, executor)
    finally:
        executor.duckdb_client.close()


def test_adaptive_thresholds_are_explained() -> None:
    """A check with adaptive_thresholds says where its thresholds come from when it runs."""
    config = Config.model_validate(
        {
            "name": "explain",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": DATE_FILTER, "result_table": "dqm_results"},
            "check_bundles": [
                {
                    "name": "b",
                    "defaults": {"table": "orders"},
                    "checks": [
                        {
                            "check_type": "NullRatioCheck",
                            "check_column": "x",
                            "upper_threshold": 0.5,
                            "adaptive_thresholds": {"how": "upper", "method": "zscore", "factor": 2},
                        },
                    ],
                },
            ],
        },
    )

    explanation = explain(config)

    (check,) = explanation["checks"]
    assert check["adaptive_thresholds"]["method"] == "zscore"
    assert (
        "  Passes if the result is <= 0.5\n"
        "  Adaptive: the upper threshold from its results of the 28 days before in result_table (zscore, factor 2.0), "
        "within the above; with fewer than 7 results, the above"
    ) in to_text(explanation)
