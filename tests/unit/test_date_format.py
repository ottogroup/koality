# Copyright (c) 2026 koality maintainers
"""The date filter's `format`: how its column holds its day (https://github.com/ottogroup/koality/issues/686)."""

import duckdb
import pytest

from koality.backends import BigQueryBackend
from koality.backends.redshift import RedshiftBackend
from koality.backends.snowflake import SnowflakeBackend, datetime_format
from koality.checks import DataQualityCheck
from koality.exceptions import KoalityError
from koality.models import Config
from koality.utils import DUCKDB_DIALECT, date_format_problem

pytestmark = pytest.mark.unit


def _config(day_filter: str, check: str = "{check_type: CountCheck, table: t, check_column: '*'}") -> Config:
    return Config.from_yaml(
        f"""
name: formats
database_setup: ""
database_accessor: ""
defaults:
  lower_threshold: 1
  filters:
    day: {day_filter}
check_bundles:
  - name: b
    checks:
      - {check}
""",
    )


@pytest.mark.parametrize(
    ("date_format", "expected"),
    [
        (None, "CAST(d AS DATE)"),
        ("epoch_s", "CAST(to_timestamp(CAST(d AS DOUBLE)) AS DATE)"),
        ("epoch_ms", "CAST(to_timestamp(CAST(d AS DOUBLE) / 1000) AS DATE)"),
        ("%Y%m%d", "CAST(strptime(CAST(d AS VARCHAR), '%Y%m%d') AS DATE)"),
    ],
)
def test_duckdb_reads_the_day_of_each_format(date_format: str | None, expected: str) -> None:
    """Each the day 2024-01-05, also of an integer."""
    assert DUCKDB_DIALECT.date_column("d", date_format) == expected
    value = {None: "'2024-01-05'", "epoch_s": "1704456000", "epoch_ms": "1704456000000", "%Y%m%d": "20240105"}
    day = duckdb.sql(f"SELECT {expected.replace('(d ', f'({value[date_format]} ')}").fetchall()[0][0]
    assert str(day) == "2024-01-05"


def _backend(backend_type: type) -> object:
    # Only its SQL: no connection
    return backend_type.__new__(backend_type)


@pytest.mark.parametrize(
    ("backend_type", "date_format", "expected"),
    [
        (BigQueryBackend, None, "CAST(d AS DATE)"),
        (BigQueryBackend, "epoch_s", "DATE(TIMESTAMP_SECONDS(CAST(FLOOR(d) AS INT64)))"),
        (BigQueryBackend, "epoch_ms", "DATE(TIMESTAMP_MILLIS(CAST(FLOOR(d) AS INT64)))"),
        (BigQueryBackend, "%Y%m%d", "DATE(PARSE_DATETIME('%Y%m%d', CAST(d AS STRING)))"),
        (SnowflakeBackend, None, "CAST(d AS DATE)"),
        (SnowflakeBackend, "epoch_s", "CAST(TO_TIMESTAMP_NTZ(CAST(FLOOR(d) AS NUMBER(38, 0)), 0) AS DATE)"),
        (SnowflakeBackend, "epoch_ms", "CAST(TO_TIMESTAMP_NTZ(CAST(FLOOR(d) AS NUMBER(38, 0)), 3) AS DATE)"),
        (SnowflakeBackend, "%d.%m.%Y", "CAST(TO_TIMESTAMP_NTZ(TO_VARCHAR(d), 'DD.MM.YYYY') AS DATE)"),
        (RedshiftBackend, None, "CAST(d AS DATE)"),
        (
            RedshiftBackend,
            "epoch_s",
            "CAST(TIMESTAMP 'epoch' + CAST(FLOOR(d) AS BIGINT) * INTERVAL '1 second' AS DATE)",
        ),
        (
            RedshiftBackend,
            "epoch_ms",
            "CAST(TIMESTAMP 'epoch' + CAST(FLOOR(d / 1000.0) AS BIGINT) * INTERVAL '1 second' AS DATE)",
        ),
        (RedshiftBackend, "%Y-%m-%dT%H", """CAST(TO_TIMESTAMP(CAST(d AS VARCHAR), 'YYYY-MM-DD"T"HH24') AS DATE)"""),
    ],
)
def test_a_backend_writes_the_day_of_each_format_in_its_sql(
    backend_type: type,
    date_format: str | None,
    expected: str,
) -> None:
    """BigQuery, Snowflake and Redshift run their own SQL."""
    assert _backend(backend_type).date_column("d", date_format) == expected  # ty: ignore[unresolved-attribute]


def test_a_directive_a_source_reads_otherwise_is_an_error() -> None:
    """Rather than a day read otherwise than in DuckDB: %f in BigQuery, %j or %y (69 as 2069) in Snowflake."""
    with pytest.raises(KoalityError, match="has %f, which BigQuery's PARSE_DATETIME reads otherwise"):
        _backend(BigQueryBackend).date_column("d", "%Y%m%d %H%M%S.%f")  # ty: ignore[unresolved-attribute]
    for directive in ("j", "y"):
        with pytest.raises(KoalityError, match=f"has %{directive}, which koality can't write for Snowflake"):
            datetime_format(f"%{directive}%m%d", "snowflake")
    with pytest.raises(KoalityError, match="has a double quote"):
        datetime_format('%Y"', "redshift")
    assert datetime_format("%Y%%x", "redshift") == 'YYYY%"x"'


@pytest.mark.parametrize(
    ("date_format", "problem"),
    [
        ("epoch_s", None),
        ("%d/%m/%Y %H:%M", None),
        ("YYYYMMDD", "isn't a strptime format"),
        ("%%", "isn't a strptime format"),
        ("%Y%", "isn't a strptime format"),
        ("%Y-%m-%d %z", "has a time zone"),
    ],
)
def test_date_format_problem(date_format: str, problem: str | None) -> None:
    """A format is a strptime format or an epoch's, of a day without a time zone."""
    found = date_format_problem(date_format)
    assert found is None if problem is None else problem in str(found)


def test_the_format_reaches_the_where_statement() -> None:
    """Of the date filter, with its value as a DATE literal."""
    config = _config("{column: order_day, value: '2024-01-05', type: date, format: '%Y%m%d'}")
    filters = DataQualityCheck.get_filters(config.check_bundles[0].checks[0].filters)
    assert DataQualityCheck.assemble_where_statement(filters) == (
        "WHERE\n    CAST(strptime(CAST(order_day AS VARCHAR), '%Y%m%d') AS DATE) = DATE '2024-01-05'"
    )


@pytest.mark.parametrize(
    ("day_filter", "error"),
    [
        ("{column: d, value: x, format: '%Y%m%d'}", "has a format, which only the date filter (type: date) takes"),
        ("{column: d, value: '2024-01-05', type: date, format: yyyymmdd}", "has the format 'yyyymmdd', which isn't"),
        ("{column: d, value: '2024-01-05', type: date, format: '%Y%m%d%z'}", "has a time zone"),
    ],
)
def test_a_format_that_doesnt_work_is_a_configuration_error(day_filter: str, error: str) -> None:
    """Named with its filter, check and bundle."""
    with pytest.raises(ValueError, match="Filter 'day' in check 'CountCheck' \\(bundle 'b'\\)") as raised:
        _config(day_filter)
    assert error in str(raised.value)


def test_a_dialect_without_a_format_still_writes_date_filters() -> None:
    """A third party's `date_column(self, column)`, without a format."""

    class OldDialect(type(DUCKDB_DIALECT)):
        def date_column(self, column: str) -> str:  # ty: ignore[invalid-method-override]
            return f"DATE({column})"

    filters = {"day": {"column": "d", "value": "2024-01-05", "type": "date"}}
    where = DataQualityCheck.assemble_where_statement(filters, dialect=OldDialect())
    assert where == "WHERE\n    DATE(d) = DATE '2024-01-05'"


def test_a_freshness_check_of_the_date_filter_s_own_formatted_column_is_an_error() -> None:
    """Its values aren't timestamps."""
    from koality.checks import FreshnessCheck  # noqa: PLC0415

    with pytest.raises(KoalityError, match="can't check the date filter's own column 'order_day' with a format"):
        FreshnessCheck(
            "",
            None,
            "t",
            "order_day",
            unit="hours",
            filters={"d": {"column": "order_day", "value": "2024-01-05", "type": "date", "format": "%Y%m%d"}},
        )


@pytest.mark.parametrize(
    ("day_filter", "error"),
    [
        ({"column": "d", "value": "x", "format": "%Y%m%d"}, "only the date filter \\(type: date\\) takes"),
        ({"column": "d", "value": "2024-01-05", "type": "date", "format": "%d %z"}, "has a time zone"),
    ],
)
def test_a_format_that_doesnt_work_is_an_error_of_the_python_api(day_filter: dict, error: str) -> None:
    """As of the config model."""
    with pytest.raises(KoalityError, match=f"The filter 'day' has the format .*{error}"):
        DataQualityCheck.get_filters({"day": day_filter})


def test_a_check_s_format_merges_into_the_shared_date_filter() -> None:
    """Key by key, as a filter's other keys."""
    config = _config(
        "{column: d, value: '2024-01-05', type: date}",
        "{check_type: CountCheck, table: t, check_column: '*', filters: {day: {format: epoch_ms}}}",
    )
    assert config.check_bundles[0].checks[0].filters["day"].format == "epoch_ms"
