# Copyright (c) 2026 koality maintainers
"""A check's `cast` option (https://github.com/ottogroup/koality/issues/455)."""

import datetime as dt
from typing import Any

import duckdb
import pytest
from pydantic import ValidationError

from koality.backends import BigQueryBackend
from koality.checks import (
    ConditionCheck,
    CustomSqlCheck,
    DateGapCheck,
    DriftCheck,
    DuplicateCheck,
    FreshnessCheck,
    IqrOutlierCheck,
    LagCheck,
    MatchRateCheck,
    MaxCheck,
    NullRatioCheck,
    RangeRatioCheck,
    RelChangeCheck,
)
from koality.exceptions import KoalityError
from koality.executor import create_checks
from koality.models import Config
from koality.utils import DUCKDB_DIALECT

pytestmark = pytest.mark.unit


def _config(*checks: dict[str, Any], bundle_defaults: dict | None = None, **defaults: Any) -> Config:  # noqa: ANN401
    return Config.model_validate(
        {
            "name": "cast",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"table": "raw", **defaults},
            "check_bundles": [{"name": "b", "defaults": bundle_defaults or {}, "checks": list(checks)}],
        },
    )


NULLS = {"check_type": "NullRatioCheck", "check_column": "amount", "upper_threshold": 1}


def test_a_type_alone_casts_the_checked_column() -> None:
    """It reads TRY_CAST(column AS type), and its metric name says the type."""
    check = NullRatioCheck("", None, "raw", "amount", cast="DECIMAL(18, 2)", upper_threshold=1)

    assert check.cast == {"amount": "DECIMAL(18, 2)"}
    assert check.name == "amount_as_decimal_18_2_null_ratio"
    assert "COUNTIF(TRY_CAST(amount AS DECIMAL(18, 2)) IS NULL)" in check.query


def test_a_map_casts_only_the_columns_the_check_reads() -> None:
    """Other columns (e.g. from the defaults) are ignored, and names are compared as DuckDB does, ignoring case."""
    check = NullRatioCheck("", None, "raw", "amount", cast={"AMOUNT": "DOUBLE", "ordered_at": "DATE"})

    assert check.cast == {"amount": "DOUBLE"}
    assert NullRatioCheck("", None, "raw", "shop", cast={"amount": "DOUBLE"}).name == "shop_null_ratio"


def test_the_filters_columns_aren_t_cast() -> None:
    """The date filter's column casts itself to a DATE; a TRY_CAST there would keep a source from pruning by it."""
    check = NullRatioCheck(
        "",
        None,
        "raw",
        "d",
        cast={"d": "DATE"},
        filters={"day": {"column": "d", "value": "2024-01-10", "type": "date"}},
    )

    assert "COUNTIF(TRY_CAST(d AS DATE) IS NULL)" in check.query
    assert "CAST(d AS DATE) = DATE '2024-01-10'" in check.query


@pytest.mark.parametrize("type_", ["DATE); DROP TABLE raw; --", "", "DATE) OR (1", "DATE\nx", 7])
def test_a_type_must_be_one(type_: object) -> None:
    """Nothing that would end the SQL it's written in."""
    with pytest.raises(KoalityError, match="cast maps a column to a type"):
        NullRatioCheck("", None, "raw", "amount", cast={"amount": type_})  # ty: ignore[invalid-argument-type]
    with pytest.raises(ValidationError):
        _config({**NULLS, "cast": {"amount": type_}})


def test_custom_sql_casts_its_column_placeholders() -> None:
    """`{column:...}` is read cast; a type alone has no checked column to cast."""
    check = ConditionCheck("", None, "raw", "late", "{column:shipped} > {column: ordered}", cast={"ordered": "DATE"})

    assert "shipped > TRY_CAST(ordered AS DATE)" in check.query
    assert check.name == "late"
    with pytest.raises(KoalityError, match="cast as a type"):
        CustomSqlCheck("", None, "raw", "n", "SELECT COUNT(*) FROM {table}", cast="DATE", check_column="x")


def test_a_composite_key_s_columns_are_cast() -> None:
    """A type alone casts each of them."""
    check = DuplicateCheck("", None, "raw", check_columns=["shop", "day"], cast="DATE")

    assert check.name == "shop_as_date_day_as_date_duplicates"
    assert "COUNT(DISTINCT (TRY_CAST(shop AS DATE), TRY_CAST(day AS DATE)))" in check.query


def test_two_table_and_schema_checks_cast_no_column() -> None:
    """A two-table check rejects it (compare a view that casts), the config takes none for them either."""
    for cast in ({"id": "DATE"}, "DATE"):
        with pytest.raises(KoalityError, match="takes no cast"):
            MatchRateCheck("", None, "a", "b", "id", join_columns=["id"], cast=cast)
    with pytest.raises(ValidationError, match="cast"):
        _config({"check_type": "SchemaCheck", "expected": {"a": "DATE"}, "upper_threshold": 0, "cast": {"a": "DATE"}})


def test_at_the_source_where_it_casts_as_duckdb() -> None:
    """With aggregate_at_source, a cast check is computed at a source DuckDB reads, not in BigQuery.

    BigQuery's SAFE_CAST parses some text otherwise (a DATE of '2024-01-10 08:00' is NULL), so it's computed in DuckDB
    from the rows.
    """
    check = RangeRatioCheck("", None, "raw", "amount", cast="DOUBLE", min_value=0, max_value=1)
    bigquery = BigQueryBackend(duckdb.connect(), "bq", None)

    assert check.source_aggregate(DUCKDB_DIALECT) == (
        "AVG(CASE WHEN TRY_CAST(amount AS DOUBLE) >= 0 AND TRY_CAST(amount AS DOUBLE) <= 1 THEN 1e0 ELSE 0e0 END)"
    )
    assert check.source_aggregate(bigquery) is None
    assert (
        DuplicateCheck("", None, "raw", check_columns=["a", "b"], cast={"b": "DATE"}).source_aggregate(bigquery) is None
    )
    assert RangeRatioCheck("", None, "raw", "amount", max_value=1).source_aggregate(bigquery) is not None


@pytest.mark.parametrize(
    ("type_", "bigquery_type"),
    [
        ("TIMESTAMP", "TIMESTAMP"),
        ("timestamptz", "TIMESTAMP"),
        ("DATE", "DATE"),
        ("DECIMAL(18, 2)", "BIGNUMERIC"),
        ("INT64", "INT64"),
        ("bignumeric(40, 2)", "bignumeric(40, 2)"),
    ],
)
def test_a_freshness_check_casts_at_bigquery_with_safe_cast(type_: str, bigquery_type: str) -> None:
    """Its latest value is always read at the source, as BigQuery names the type; one it lacks stays as written."""
    check = FreshnessCheck("", None, "ds.raw", "ordered_at", unit="hours", cast=type_)
    bigquery = BigQueryBackend(duckdb.connect(), "bq", None)

    assert f"MAX(SAFE_CAST(ordered_at AS {bigquery_type})) AS latest" in check.source_query(bigquery, "`ds.raw`")


def test_the_defaults_merge_key_by_key() -> None:
    """The global, the bundle's and the check's casts, the most specific type of a column winning."""
    config = _config(
        {**NULLS, "cast": "INTEGER"},
        {**NULLS, "check_column": "ordered_at"},
        {**NULLS, "check_column": "shop", "cast": None},
        bundle_defaults={"cast": {"ordered_at": "TIMESTAMP"}},
        cast={"amount": "DOUBLE", "ordered_at": "DATE"},
    )

    assert [check.cast for check in create_checks(config)] == [
        {"amount": "INTEGER"},
        {"ordered_at": "TIMESTAMP"},
        {},
    ]


def test_a_default_type_alone_is_each_check_s_column() -> None:
    """And left out for a check without one, e.g. a CustomSqlCheck, whose own type alone is rejected."""
    custom = {"check_type": "CustomSqlCheck", "name": "n", "sql": "SELECT 1 FROM {table}", "upper_threshold": 1}
    config = _config(NULLS, custom, check_column="amount", cast="DATE")

    assert [check.cast for check in create_checks(config)] == [{"amount": "DATE"}, {}]
    with pytest.raises(ValidationError, match="cast as a type"):
        _config({**custom, "cast": "DATE"})


def test_a_cast_and_an_uncast_check_don_t_share_a_result_key() -> None:
    """Their metric names differ; a cast of a column the check doesn't read doesn't change what it measures."""
    config = _config(NULLS, {**NULLS, "cast": "DOUBLE"}, {**NULLS, "cast": {"other": "DATE"}, "monitor_only": True})

    assert [check.name for check in create_checks(config)] == [
        "amount_null_ratio",
        "amount_as_double_null_ratio",
        "amount_null_ratio",
    ]


def test_two_casts_of_a_custom_sql_check_s_name_are_rejected() -> None:
    """Its name is its metric name, which says no type: they'd share a result key."""
    check = {
        "check_type": "ConditionCheck",
        "name": "late",
        "condition": "{column:ordered_on} > DATE '2024-01-01'",
        "lower_threshold": 0,
    }

    with pytest.raises(KoalityError, match="measures another value"):
        create_checks(_config(check, {**check, "cast": {"ordered_on": "DATE"}}))


def test_a_check_s_own_type_wins_over_the_defaults_in_another_case() -> None:
    """`Amount` and `amount` are one column, as DuckDB names it, so the check's type wins."""
    config = _config(
        {**NULLS, "cast": {"amount": "DECIMAL(18, 2)"}},
        bundle_defaults={"cast": {"Amount": "INTEGER"}},
        cast={"amount": "DOUBLE"},
    )

    assert [check.cast for check in create_checks(config)] == [{"amount": "DECIMAL(18, 2)"}]


def test_a_freshness_check_bounds_the_day_by_its_cast_column() -> None:
    """With the date filter on its cast column, by the cast one only: text that isn't a date fails a CAST to DATE."""
    check = FreshnessCheck(
        "",
        None,
        "raw",
        "ordered_at",
        unit="hours",
        cast="TIMESTAMP",
        filters={"day": {"column": "ordered_at", "value": "2024-01-10", "type": "date"}},
    )
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE raw AS SELECT * FROM (VALUES ('2024-01-10 08:00'), ('n/a'), ('2024-01-11')) v(ordered_at)",
    )

    # The latest value, and the day's values (not 'n/a', which has no day)
    assert conn.sql(check.source_query()).fetchall() == [(dt.datetime(2024, 1, 10, 8, 0), 1)]  # noqa: DTZ001
    query = check.source_query(BigQueryBackend(duckdb.connect(), "bq", None), "`ds.raw`")
    assert "WHERE\n    CAST(SAFE_CAST(ordered_at AS TIMESTAMP) AS DATE) <= DATE '2024-01-10'\n" in query


def test_missing_data_is_of_the_values_as_they_are() -> None:
    """Values that can't be converted are the check's failure, not missing data."""
    filters = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
    iqr = IqrOutlierCheck("", None, "x", "raw", 7, "both", 1.5, min_history=1, cast="DOUBLE", filters=filters)
    drift = DriftCheck("", None, "raw", "x", 7, method="psi", upper_threshold=1, cast="DOUBLE", filters=filters)

    for check in (iqr, drift):
        assert "TRY_CAST" not in check.assemble_data_exists_query()
        assert "TRY_CAST(x AS DOUBLE)" in check.query


@pytest.mark.parametrize(
    ("type_", "name"),
    [("INT", "x_as_integer_max"), ("integer", "x_as_integer_max"), ("VARCHAR[]", "x_as_varchar_list_max")],
)
def test_a_type_s_part_of_the_metric_name_is_duckdb_s_name(type_: str, name: str) -> None:
    """Aliases of a type share it; a list's says so."""
    assert MaxCheck("", None, "raw", "x", cast=type_).name == name


def test_every_spelling_of_a_column_is_cast() -> None:
    """A column read as `{column:Id}` and `{column:id}` is one column, cast in both."""
    sql = "SELECT AVG({column:Id}) + AVG({column:id}) FROM {table}"
    check = CustomSqlCheck("", None, "raw", "n", sql, cast={"ID": "DOUBLE"})

    assert "AVG(TRY_CAST(Id AS DOUBLE)) + AVG(TRY_CAST(id AS DOUBLE))" in check.query


def test_aliases_of_a_type_measure_the_same() -> None:
    """`INT` and `INTEGER` share a metric name, so they may share a result key."""
    config = _config({**NULLS, "cast": "INT"}, {**NULLS, "cast": "INTEGER", "monitor_only": True})

    assert [check.name for check in create_checks(config)] == ["amount_as_integer_null_ratio"] * 2


def test_a_struct_field_and_a_dotted_column_are_two_columns() -> None:
    """`a.b` (a field of `a`) and `"a.b"` (a column of that name) merge as two, as the check reads them."""
    config = _config({**NULLS, "check_column": "a.b", "cast": {'"a.b"': "DOUBLE"}}, cast={"a.b": "INTEGER"})

    assert [check.cast for check in create_checks(config)] == [{"a.b": "INTEGER"}]


def test_a_freshness_check_s_date_filter_on_its_column_in_another_case() -> None:
    """Is the same column, so the day isn't bounded by it as it is either."""
    check = FreshnessCheck(
        "",
        None,
        "raw",
        "updated_at",
        unit="hours",
        cast="TIMESTAMP",
        filters={"day": {"column": "UPDATED_AT", "value": "2024-01-10", "type": "date"}},
    )

    assert "CAST(UPDATED_AT AS DATE)" not in check.source_query()


def test_a_freshness_check_on_its_own_date_column_counts_only_converted_values() -> None:
    """Values that can't be converted have no day, so a day without rows is missing data, whatever other days hold."""
    check = FreshnessCheck(
        "",
        None,
        "raw",
        "ts",
        unit="hours",
        cast="TIMESTAMP",
        filters={"day": {"column": "ts", "value": "2023-06-01", "type": "date"}},
    )
    conn = duckdb.connect()
    conn.execute("CREATE TABLE raw AS SELECT * FROM (VALUES ('2024-01-01 10:00'), ('garbage')) v(ts)")

    assert conn.sql(check.assemble_data_exists_query()).fetchall() == [("raw",)]


def test_a_condition_check_s_columns_in_another_spelling_are_shown_cast() -> None:
    """Its diagnostics' `columns` show a column cast as its condition reads it, whatever their spelling."""
    check = ConditionCheck(
        "",
        None,
        "raw",
        "big",
        "{column:amount} > 20",
        cast={"amount": "DOUBLE"},
        columns=["Amount"],
    )

    assert 'TRY_CAST(Amount AS DOUBLE) AS "Amount"' in str(check.diagnostics_query())


def test_the_other_checks_reading_columns_cast_them() -> None:
    """A LagCheck its start and end columns, a RelChangeCheck its column; a DateGapCheck's is the date filter's."""
    day = {"day": {"column": "d", "value": "2024-01-10", "type": "date"}}
    lag = LagCheck("", None, "raw", "start", "end", quantile=0.5, unit="hours", cast={"end": "TIMESTAMP"})
    change = RelChangeCheck("", None, "raw", "amount", 7, aggregate="sum", cast="DOUBLE", filters=day)
    gaps = DateGapCheck("", None, "raw", 7, cast={"d": "DATE"}, filters=day)

    assert lag.name == "start_end_as_timestamp_lag_quantile_0_5_hours"
    assert 'TRY_CAST("end" AS TIMESTAMP)' in lag.query
    assert change.name == "amount_as_double_sum_rel_change"
    assert "TRY_CAST(amount AS DOUBLE)" in change.query
    assert gaps.cast == {}


def test_snowflake_casts_text() -> None:
    """Its TRY_CAST takes only text, and names a timestamp otherwise."""
    from koality.backends.snowflake import SnowflakeBackend  # noqa: PLC0415

    snowflake = SnowflakeBackend(duckdb.connect(), "sf", None)

    assert snowflake.try_cast("ts", "TIMESTAMP_MS") == "TRY_CAST(TO_VARCHAR(ts) AS TIMESTAMP_NTZ)"
    assert snowflake.try_cast("x", "DECIMAL(18, 2)") == "TRY_CAST(TO_VARCHAR(x) AS DECIMAL(18, 2))"
    assert not snowflake.casts_like_duckdb
    with pytest.raises(KoalityError, match="cast as a type"):
        LagCheck("", None, "raw", "start", "end", quantile=0.5, unit="hours", cast="TIMESTAMP")
