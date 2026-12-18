# Copyright (c) 2026 koality maintainers
"""Unit tests for filter parsing functionality."""

import datetime as dt
from collections.abc import Callable

import pytest

from koality.checks import DataQualityCheck
from koality.models import Config, FilterConfig, _Defaults
from koality.utils import SqlDialect, parse_date

pytestmark = pytest.mark.unit


def _on_one_day[T](call: Callable[[], T]) -> tuple[T, dt.date]:
    """Return `call()`'s result and the UTC day it ran on, calling it again if midnight passed meanwhile.

    So a relative date (e.g. "yesterday") is compared with the day it was resolved on
    (https://github.com/ottogroup/koality/issues/382).
    """
    while True:
        day = dt.datetime.now(tz=dt.UTC).date()
        result = call()
        if dt.datetime.now(tz=dt.UTC).date() == day:
            return result, day


class TestNewFiltersSyntax:
    """Tests for the new structured filters syntax."""

    def test_simple_filter(self) -> None:
        """Test parsing a simple filter with column and value."""
        kwargs = {
            "filters": {
                "shop_id": {"column": "shop_code", "value": "SHOP001"},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {"shop_id": {"column": "shop_code", "value": "SHOP001", "operator": "=", "type": "other"}}

    def test_multiple_filters(self) -> None:
        """Test parsing multiple filters."""
        kwargs = {
            "filters": {
                "shop_id": {"column": "shop_code", "value": "SHOP001"},
                "region": {"column": "region_code", "value": "EU"},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {
            "shop_id": {"column": "shop_code", "value": "SHOP001", "operator": "=", "type": "other"},
            "region": {"column": "region_code", "value": "EU", "operator": "=", "type": "other"},
        }

    def test_date_type_with_iso_date(self) -> None:
        """Test type='date' with an ISO date string (no parsing needed)."""
        kwargs = {
            "filters": {
                "date": {
                    "column": "DATE",
                    "value": "2023-01-15",
                    "type": "date",
                },
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {"date": {"column": "DATE", "value": "2023-01-15", "operator": "=", "type": "date"}}

    def test_date_type_with_yesterday(self) -> None:
        """Test type='date' auto-parses 'yesterday' relative date."""
        kwargs = {
            "filters": {
                "date": {
                    "column": "DATE",
                    "value": "yesterday",
                    "type": "date",
                },
            },
        }
        result, today = _on_one_day(lambda: DataQualityCheck.get_filters(kwargs.get("filters", {})))

        expected_date = (today - dt.timedelta(days=1)).isoformat()
        assert result == {"date": {"column": "DATE", "value": expected_date, "operator": "=", "type": "date"}}

    def test_date_type_with_today(self) -> None:
        """Test type='date' auto-parses 'today' relative date."""
        kwargs = {
            "filters": {
                "date": {
                    "column": "DATE",
                    "value": "today",
                    "type": "date",
                },
            },
        }
        result, today = _on_one_day(lambda: DataQualityCheck.get_filters(kwargs.get("filters", {})))

        expected_date = today.isoformat()
        assert result == {"date": {"column": "DATE", "value": expected_date, "operator": "=", "type": "date"}}

    def test_date_type_with_inline_offset(self) -> None:
        """Test type='date' with inline offset in value."""
        kwargs = {
            "filters": {
                "date": {
                    "column": "DATE",
                    "value": "today-2",
                    "type": "date",
                },
            },
        }
        result, today = _on_one_day(lambda: DataQualityCheck.get_filters(kwargs.get("filters", {})))

        expected_date = (today - dt.timedelta(days=2)).isoformat()
        assert result == {"date": {"column": "DATE", "value": expected_date, "operator": "=", "type": "date"}}

    def test_date_type_with_yesterday_offset(self) -> None:
        """Test type='date' with yesterday and inline offset."""
        kwargs = {
            "filters": {
                "date": {
                    "column": "DATE",
                    "value": "yesterday-2",
                    "type": "date",
                },
            },
        }
        result, today = _on_one_day(lambda: DataQualityCheck.get_filters(kwargs.get("filters", {})))

        expected_date = (today - dt.timedelta(days=3)).isoformat()
        assert result == {"date": {"column": "DATE", "value": expected_date, "operator": "=", "type": "date"}}

    def test_date_type_auto_parses(self) -> None:
        """Test that type='date' automatically parses relative date values."""
        kwargs = {
            "filters": {
                "date": {
                    "column": "DATE",
                    "value": "yesterday",
                    "type": "date",
                },
            },
        }
        result, today = _on_one_day(lambda: DataQualityCheck.get_filters(kwargs.get("filters", {})))

        expected_date = (today - dt.timedelta(days=1)).isoformat()
        assert result == {"date": {"column": "DATE", "value": expected_date, "operator": "=", "type": "date"}}

    def test_other_type_does_not_parse(self) -> None:
        """Test that type='other' does not parse date-like values."""
        kwargs = {
            "filters": {
                "status": {
                    "column": "STATUS",
                    "value": "yesterday",  # This should NOT be parsed
                    "type": "other",
                },
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        # Value should remain as-is since type is "other"
        assert result == {"status": {"column": "STATUS", "value": "yesterday", "operator": "=", "type": "other"}}

    def test_filter_with_filter_config_object(self) -> None:
        """Test parsing using FilterConfig Pydantic model."""
        kwargs = {
            "filters": {
                "shop_id": FilterConfig(column="shop_code", value="SHOP001"),
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {"shop_id": {"column": "shop_code", "value": "SHOP001", "operator": "=", "type": "other"}}

    def test_filter_with_filter_config_and_date_type(self) -> None:
        """Test FilterConfig with type='date' auto-parses value."""
        kwargs = {
            "filters": {
                "date": FilterConfig(
                    column="DATE",
                    value="yesterday",
                    type="date",
                ),
            },
        }
        result, today = _on_one_day(lambda: DataQualityCheck.get_filters(kwargs.get("filters", {})))

        expected_date = (today - dt.timedelta(days=1)).isoformat()
        assert result == {"date": {"column": "DATE", "value": expected_date, "operator": "=", "type": "date"}}

    def test_filter_with_filter_config_and_inline_offset(self) -> None:
        """Test FilterConfig with inline offset in value."""
        kwargs = {
            "filters": {
                "date": FilterConfig(
                    column="DATE",
                    value="yesterday-1",
                    type="date",
                ),
            },
        }
        result, today = _on_one_day(lambda: DataQualityCheck.get_filters(kwargs.get("filters", {})))

        expected_date = (today - dt.timedelta(days=2)).isoformat()
        assert result == {"date": {"column": "DATE", "value": expected_date, "operator": "=", "type": "date"}}

    def test_filter_without_column_is_skipped(self) -> None:
        """Test that filters without a column are skipped."""
        kwargs = {
            "filters": {
                "shop_id": {"value": "SHOP001"},  # No column
                "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {"date": {"column": "DATE", "value": "2023-01-01", "operator": "=", "type": "date"}}

    def test_empty_filters(self) -> None:
        """Test with empty filters dict."""
        kwargs = {"filters": {}}
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {}

    def test_mixed_date_and_regular_filters(self) -> None:
        """Test combination of date filter with parse_as_date and regular filters."""
        kwargs = {
            "filters": {
                "date": {
                    "column": "DATE",
                    "value": "yesterday",
                    "type": "date",
                },
                "shop_id": {"column": "shop_code", "value": "SHOP001"},
            },
        }
        result, today = _on_one_day(lambda: DataQualityCheck.get_filters(kwargs.get("filters", {})))

        expected_date = (today - dt.timedelta(days=1)).isoformat()
        assert result == {
            "date": {"column": "DATE", "value": expected_date, "operator": "=", "type": "date"},
            "shop_id": {"column": "shop_code", "value": "SHOP001", "operator": "=", "type": "other"},
        }

    def test_identifier_naming_only_filter_parsed(self) -> None:
        """Identifier-type filters without column/value are accepted as naming hints."""
        kwargs = {"filters": {"shop_id": {"type": "identifier"}}}
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))
        assert result == {"shop_id": {"value": None, "operator": "=", "type": "identifier"}}

    def test_assemble_where_skips_naming_only_identifier(self) -> None:
        """assemble_where_statement should ignore naming-only identifier filters when building WHERE."""
        filters = {
            "shop_id": {"type": "identifier", "value": None},
            "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
        }
        where_sql = DataQualityCheck.assemble_where_statement(filters)
        assert "shop_id" not in where_sql
        assert "DATE" in where_sql

    def test_identifier_placeholder_used(self) -> None:
        """When identifier filter has no value, identifier_placeholder is used in check identifier and column naming."""

        class DummyCheck(DataQualityCheck):
            def assemble_query(self) -> str:
                return "SELECT 1"

            def assemble_data_exists_query(self) -> str:
                return "SELECT '' AS empty_table"

            def assemble_name(self) -> str:
                return "dummy"

        chk = DummyCheck(
            database_accessor="",
            database_provider=None,
            table="t",
            filters={"shop_id": {"type": "identifier"}},
            identifier_format="filter_name",
            identifier_placeholder="PLACEHOLDER",
        )
        assert chk.identifier == "PLACEHOLDER"
        assert chk.identifier_column == "SHOP_ID"


class TestOperatorFilters:
    """Tests for filter operator functionality."""

    def test_equality_operator_default(self) -> None:
        """Test that equality operator is used by default."""
        kwargs = {
            "filters": {
                "shop_id": {"column": "shop_code", "value": "SHOP001"},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {"shop_id": {"column": "shop_code", "value": "SHOP001", "operator": "=", "type": "other"}}

    def test_greater_than_operator(self) -> None:
        """Test greater than operator."""
        kwargs = {
            "filters": {
                "revenue": {"column": "total_revenue", "value": 1000, "operator": ">"},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {"revenue": {"column": "total_revenue", "value": 1000, "operator": ">", "type": "other"}}

    def test_greater_than_or_equal_operator(self) -> None:
        """Test greater than or equal operator."""
        kwargs = {
            "filters": {
                "revenue": {"column": "total_revenue", "value": 1000, "operator": ">="},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {"revenue": {"column": "total_revenue", "value": 1000, "operator": ">=", "type": "other"}}

    def test_less_than_operator(self) -> None:
        """Test less than operator."""
        kwargs = {
            "filters": {
                "count": {"column": "item_count", "value": 100, "operator": "<"},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {"count": {"column": "item_count", "value": 100, "operator": "<", "type": "other"}}

    def test_not_equal_operator(self) -> None:
        """Test not equal operator."""
        kwargs = {
            "filters": {
                "status": {"column": "order_status", "value": "cancelled", "operator": "!="},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {"status": {"column": "order_status", "value": "cancelled", "operator": "!=", "type": "other"}}

    def test_in_operator_with_list(self) -> None:
        """Test IN operator with list of values."""
        kwargs = {
            "filters": {
                "category": {"column": "category", "value": ["toys", "electronics"], "operator": "IN"},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {
            "category": {"column": "category", "value": ["toys", "electronics"], "operator": "IN", "type": "other"},
        }

    def test_not_in_operator(self) -> None:
        """Test NOT IN operator."""
        kwargs = {
            "filters": {
                "category": {"column": "category", "value": ["returns", "refunds"], "operator": "NOT IN"},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {
            "category": {"column": "category", "value": ["returns", "refunds"], "operator": "NOT IN", "type": "other"},
        }

    def test_like_operator(self) -> None:
        """Test LIKE operator."""
        kwargs = {
            "filters": {
                "name": {"column": "product_name", "value": "%widget%", "operator": "LIKE"},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {"name": {"column": "product_name", "value": "%widget%", "operator": "LIKE", "type": "other"}}

    def test_mixed_operators(self) -> None:
        """Test multiple filters with different operators."""
        kwargs = {
            "filters": {
                "date": {"column": "DATE", "value": "2023-01-01", "type": "date"},
                "revenue": {"column": "total_revenue", "value": 1000, "operator": ">="},
                "category": {"column": "category", "value": ["toys", "electronics"], "operator": "IN"},
            },
        }
        result = DataQualityCheck.get_filters(kwargs.get("filters", {}))

        assert result == {
            "date": {"column": "DATE", "value": "2023-01-01", "operator": "=", "type": "date"},
            "revenue": {"column": "total_revenue", "value": 1000, "operator": ">=", "type": "other"},
            "category": {"column": "category", "value": ["toys", "electronics"], "operator": "IN", "type": "other"},
        }


class TestAssembleWhereStatement:
    """Tests for the assemble_where_statement method."""

    def test_empty_filters(self) -> None:
        """Test with empty filters."""
        result = DataQualityCheck.assemble_where_statement({})
        assert result == ""

    def test_equality_filter(self) -> None:
        """Test equality filter SQL generation."""
        filters = {"shop_id": {"column": "shop_code", "value": "SHOP001", "operator": "="}}
        result = DataQualityCheck.assemble_where_statement(filters)

        assert result == "WHERE\n    shop_code = 'SHOP001'"

    def test_numeric_filter(self) -> None:
        """Test numeric filter SQL generation."""
        filters = {"revenue": {"column": "total_revenue", "value": 1000, "operator": ">="}}
        result = DataQualityCheck.assemble_where_statement(filters)

        assert result == "WHERE\n    total_revenue >= 1000"

    def test_in_operator_sql(self) -> None:
        """Test IN operator SQL generation."""
        filters = {"category": {"column": "category", "value": ["toys", "electronics"], "operator": "IN"}}
        result = DataQualityCheck.assemble_where_statement(filters)

        assert result == "WHERE\n    category IN ('toys', 'electronics')"

    def test_not_in_operator_sql(self) -> None:
        """Test NOT IN operator SQL generation."""
        filters = {"category": {"column": "category", "value": ["returns"], "operator": "NOT IN"}}
        result = DataQualityCheck.assemble_where_statement(filters)

        assert result == "WHERE\n    category NOT IN ('returns')"

    def test_like_operator_sql(self) -> None:
        """Test LIKE operator SQL generation."""
        filters = {"name": {"column": "product_name", "value": "%widget%", "operator": "LIKE"}}
        result = DataQualityCheck.assemble_where_statement(filters)

        assert result == "WHERE\n    product_name LIKE '%widget%'"

    def test_date_filter_uses_dialect(self) -> None:
        """Date filters cast the column and write the value as the dialect's date column and date literal."""

        class TextDates(SqlDialect):
            def date_column(self, column: str) -> str:
                return f"to_date({column})"

            def date_literal(self, value: object) -> str:
                return f"to_date({self.format_filter_value(value, '=')})"

        filters = {"date": {"column": "d", "value": "2023-01-01", "operator": ">=", "type": "date"}}

        assert DataQualityCheck.assemble_where_statement(filters) == "WHERE\n    CAST(d AS DATE) >= DATE '2023-01-01'"
        assert (
            DataQualityCheck.assemble_where_statement(filters, dialect=TextDates())
            == "WHERE\n    to_date(d) >= to_date('2023-01-01')"
        )

    def test_multiple_filters_sql(self) -> None:
        """Test multiple filters in SQL WHERE clause."""
        filters = {
            "shop_id": {"column": "shop_code", "value": "SHOP001", "operator": "="},
            "revenue": {"column": "total_revenue", "value": 1000, "operator": ">="},
        }
        result = DataQualityCheck.assemble_where_statement(filters)

        assert "WHERE\n" in result
        assert "shop_code = 'SHOP001'" in result
        assert "total_revenue >= 1000" in result
        assert "\nAND\n" in result

    def test_null_value_is_null(self) -> None:
        """Test that None value generates IS NULL."""
        filters = {"deleted": {"column": "deleted_at", "value": None, "operator": "="}}
        result = DataQualityCheck.assemble_where_statement(filters)

        assert result == "WHERE\n    deleted_at IS NULL"

    def test_null_value_is_not_null(self) -> None:
        """Test that None value with != operator generates IS NOT NULL."""
        filters = {"active": {"column": "deleted_at", "value": None, "operator": "!="}}
        result = DataQualityCheck.assemble_where_statement(filters)

        assert result == "WHERE\n    deleted_at IS NOT NULL"

    @pytest.mark.parametrize(("operator", "where"), [("!=", "WHERE\n    shop IS NOT NULL"), ("=", "")])
    def test_an_identifier_filter_without_a_value(self, operator: str, where: str) -> None:
        """With !=, IS NOT NULL, as other filters; with =, it only names the results.

        https://github.com/ottogroup/koality/issues/551
        """
        filters = {"shop": {"column": "shop", "value": None, "operator": operator, "type": "identifier"}}

        assert DataQualityCheck.assemble_where_statement(filters) == where

    @staticmethod
    def _is_not_null_config(shop: dict) -> Config:
        return Config.model_validate(
            {
                "name": "n",
                "database_setup": "",
                "database_accessor": "",
                "defaults": {
                    "identifier_format": "filter_name",
                    "filters": {"shop": {"value": None, "operator": "!=", "type": "identifier", **shop}},
                },
                "check_bundles": [
                    {
                        "name": "b",
                        "checks": [
                            {"check_type": "CountCheck", "table": "t", "check_column": "*", "lower_threshold": 1},
                            # The same metric of every row, named with the placeholder
                            {
                                "check_type": "CountCheck",
                                "table": "t",
                                "check_column": "*",
                                "lower_threshold": 1,
                                "filters": {"shop": {"operator": "="}},
                            },
                        ],
                    },
                ],
            },
        )

    def test_an_is_not_null_identifier_filter_is_told_apart_from_every_row(self) -> None:
        """Its results are named !=NULL, not as the check over every row's (ALL).

        https://github.com/ottogroup/koality/issues/593
        """
        from koality.executor import create_checks  # noqa: PLC0415

        checks = create_checks(self._is_not_null_config({"column": "shop"}))

        assert [check.identifier for check in checks] == ["!=NULL", "ALL"]

    def test_an_is_not_null_identifier_filter_needs_a_column(self) -> None:
        """Without a column, it would be ignored, selecting every row: rejected.

        https://github.com/ottogroup/koality/issues/593
        """
        with pytest.raises(ValueError, match=r"Filter 'shop' in check 'CountCheck' \(bundle 'b'\) is missing a column"):
            self._is_not_null_config({})

    def test_null_with_other_filters(self) -> None:
        """Test NULL filter combined with other filters."""
        filters = {
            "shop_id": {"column": "shop_code", "value": "SHOP001", "operator": "="},
            "active": {"column": "deleted_at", "value": None, "operator": "="},
        }
        result = DataQualityCheck.assemble_where_statement(filters)

        assert "WHERE\n" in result
        assert "shop_code = 'SHOP001'" in result
        assert "deleted_at IS NULL" in result
        assert "\nAND\n" in result


class TestFilterTypeValidation:
    """Tests for filter type validation."""

    def test_single_date_filter_allowed(self) -> None:
        """Test that a single date filter is valid."""
        defaults = _Defaults(
            filters={
                "partition_date": FilterConfig(column="DATE", value="2023-01-01", type="date"),
                "shop_id": FilterConfig(column="shop_code", value="SHOP001"),
            },
        )
        assert len([f for f in defaults.filters.values() if f.type == "date"]) == 1

    def test_multiple_date_filters_rejected(self) -> None:
        """Test that multiple date filters raise an error."""
        with pytest.raises(ValueError, match="Only one filter with type='date' is allowed"):
            _Defaults(
                filters={
                    "date1": FilterConfig(column="DATE", value="2023-01-01", type="date"),
                    "date2": FilterConfig(column="BQ_PARTITIONTIME", value="2023-01-02", type="date"),
                },
            )

    def test_no_date_filter_allowed(self) -> None:
        """Test that having no date filter is valid."""
        defaults = _Defaults(
            filters={
                "shop_id": FilterConfig(column="shop_code", value="SHOP001"),
            },
        )
        assert len([f for f in defaults.filters.values() if f.type == "date"]) == 0

    def test_multiple_date_type_filters_rejected(self) -> None:
        """Test that having two filters with type='date' raises an error."""
        with pytest.raises(ValueError, match="Only one filter with type='date' is allowed"):
            _Defaults(
                filters={
                    "partition_date": FilterConfig(column="BQ_PARTITIONTIME", value="yesterday", type="date"),
                    "order_date": FilterConfig(column="ORDER_DATE", value="today", type="date"),
                    "shop_id": FilterConfig(column="shop_code", value="SHOP001"),
                },
            )

    def test_date_type_and_parse_as_date_allowed(self) -> None:
        """Test that one type='date' filter and another with parse_as_date=True is valid."""
        # This should NOT raise - only type="date" counts toward the limit
        defaults = _Defaults(
            filters={
                "partition_date": FilterConfig(column="BQ_PARTITIONTIME", value="yesterday", type="date"),
                "created_at": FilterConfig(column="created_date", value="today", parse_as_date=True),
                "shop_id": FilterConfig(column="shop_code", value="SHOP001"),
            },
        )

        # Only one filter with type="date"
        assert len([f for f in defaults.filters.values() if f.type == "date"]) == 1
        # But two filters that will have their values parsed as dates
        assert defaults.filters["partition_date"].type == "date"
        assert defaults.filters["created_at"].parse_as_date is True
        assert defaults.filters["created_at"].type == "other"

    def test_single_identifier_filter_allowed(self) -> None:
        """Test that a single identifier filter is valid."""
        defaults = _Defaults(
            filters={
                "shop_id": FilterConfig(column="shop_code", value="SHOP001", type="identifier"),
                "date": FilterConfig(column="DATE", value="2023-01-01", type="date"),
            },
        )
        assert len([f for f in defaults.filters.values() if f.type == "identifier"]) == 1

    def test_multiple_identifier_filters_rejected(self) -> None:
        """Test that multiple identifier filters raise an error."""
        with pytest.raises(ValueError, match="Only one filter with type='identifier' is allowed"):
            _Defaults(
                filters={
                    "shop_id": FilterConfig(column="shop_code", value="SHOP001", type="identifier"),
                    "tenant_id": FilterConfig(column="tenant_code", value="TENANT01", type="identifier"),
                },
            )

    def test_date_and_identifier_filters_allowed(self) -> None:
        """Test that one date and one identifier filter together are valid."""
        defaults = _Defaults(
            filters={
                "partition_date": FilterConfig(column="BQ_PARTITIONTIME", value="yesterday", type="date"),
                "shop_id": FilterConfig(column="shop_code", value="SHOP001", type="identifier"),
                "status": FilterConfig(column="status", value="active"),
            },
        )
        assert len([f for f in defaults.filters.values() if f.type == "date"]) == 1
        assert len([f for f in defaults.filters.values() if f.type == "identifier"]) == 1
        assert len([f for f in defaults.filters.values() if f.type == "other"]) == 1


def _config_with_filters(filters: dict, defaults: dict | None = None) -> Config:
    return Config.model_validate(
        {
            "name": "c",
            "database_setup": "",
            "database_accessor": "",
            "defaults": {"filters": defaults or {}},
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {
                            "check_type": "CountCheck",
                            "table": "t",
                            "check_column": "*",
                            "lower_threshold": 0,
                            "filters": filters,
                        },
                    ],
                },
            ],
        },
    )


class TestOperatorValueValidation:
    """Tests for operator and value type validation."""

    def test_list_value_with_in_operator_valid(self) -> None:
        """Test that list values are valid with IN operator."""
        config = FilterConfig(column="category", value=["a", "b"], operator="IN")
        assert config.value == ["a", "b"]

    def test_list_value_with_not_in_operator_valid(self) -> None:
        """Test that list values are valid with NOT IN operator."""
        config = FilterConfig(column="category", value=["a", "b"], operator="NOT IN")
        assert config.value == ["a", "b"]

    def test_list_value_with_equality_operator_rejected(self) -> None:
        """Test that list values are rejected with = operator."""
        with pytest.raises(ValueError, match="List values can only be used with IN/NOT IN"):
            FilterConfig(column="category", value=["a", "b"], operator="=")

    def test_list_value_with_comparison_operator_rejected(self) -> None:
        """Test that list values are rejected with comparison operators."""
        with pytest.raises(ValueError, match="List values can only be used with IN/NOT IN"):
            FilterConfig(column="amount", value=[1, 2, 3], operator=">=")

    def test_in_operator_with_scalar_value_rejected(self) -> None:
        """Test that IN operator requires a list value."""
        with pytest.raises(ValueError, match="IN/NOT IN operators require a list value"):
            FilterConfig(column="category", value="single", operator="IN")

    def test_not_in_operator_with_scalar_value_rejected(self) -> None:
        """Test that NOT IN operator requires a list value."""
        with pytest.raises(ValueError, match="IN/NOT IN operators require a list value"):
            FilterConfig(column="category", value="single", operator="NOT IN")

    @pytest.mark.parametrize("operator", ["IN", "NOT IN"])
    def test_an_empty_list_is_rejected(self, operator: str) -> None:
        """IN selects no rows, so its check never measures anything (https://github.com/ottogroup/koality/issues/785)."""
        with pytest.raises(ValueError, match=f"Filter 'kind': {operator} needs at least one value, not \\[\\]"):
            _config_with_filters({"kind": {"column": "kind", "value": [], "operator": operator}})

    def test_an_empty_list_of_each_false_is_rejected(self) -> None:
        """A check's `each: false` takes the list as IN's."""
        with pytest.raises(ValueError, match="IN needs at least one value"):
            _config_with_filters({"shop": {"column": "shop", "value": [], "type": "identifier", "each": False}})

    def test_an_empty_list_the_checks_fill_in_is_valid(self) -> None:
        """A placeholder of the defaults, which each check completes."""
        config = _config_with_filters(
            {"kind": {"value": ["A"]}},
            defaults={"kind": {"column": "kind", "value": [], "operator": "IN"}},
        )
        assert config.check_bundles[0].checks[0].filters["kind"].value == ["A"]

    def test_an_empty_list_of_a_schema_check_is_valid(self) -> None:
        """It reads no rows: its filters only name its result."""
        config = Config.model_validate(
            {
                "name": "c",
                "database_setup": "",
                "database_accessor": "",
                "defaults": {"filters": {"shop": {"column": "shop", "operator": "IN", "value": []}}},
                "check_bundles": [
                    {
                        "name": "b",
                        "checks": [
                            {
                                "check_type": "SchemaCheck",
                                "table": "t",
                                "expected": {"a": "INTEGER"},
                                "upper_threshold": 0,
                            },
                        ],
                    },
                ],
            },
        )
        assert config.check_bundles[0].checks[0].filters["shop"].value == []

    def test_an_empty_shared_list_both_tables_fill_in_is_valid(self) -> None:
        """A two-table check's shared placeholder, which its tables' own filters replace."""
        config = Config.model_validate(
            {
                "name": "c",
                "database_setup": "",
                "database_accessor": "",
                "defaults": {"filters": {"kind": {"column": "kind", "operator": "IN", "value": []}}},
                "check_bundles": [
                    {
                        "name": "b",
                        "checks": [
                            {
                                "check_type": "MatchRateCheck",
                                "left_table": "l",
                                "right_table": "r",
                                "join_columns": ["id"],
                                "check_column": "id",
                                "lower_threshold": 0,
                                "filters_left": {"kind": {"value": ["A"]}},
                                "filters_right": {"kind": {"value": ["B"]}},
                            },
                        ],
                    },
                ],
            },
        )
        check = config.check_bundles[0].checks[0]
        assert (check.filters_left["kind"].value, check.filters_right["kind"].value) == (["A"], ["B"])

    def test_null_value_with_equality_operator_valid(self) -> None:
        """Test that null value is valid with = operator."""
        config = FilterConfig(column="deleted_at", value=None, operator="=")
        assert config.value is None

    def test_null_value_with_not_equal_operator_valid(self) -> None:
        """Test that null value is valid with != operator."""
        config = FilterConfig(column="deleted_at", value=None, operator="!=")
        assert config.value is None

    def test_null_value_with_comparison_operator_rejected(self) -> None:
        """Test that null value is rejected with comparison operators."""
        with pytest.raises(ValueError, match="None/null values can only be used with = or !="):
            FilterConfig(column="amount", value=None, operator=">=")

    def test_null_value_with_in_operator_rejected(self) -> None:
        """Test that null value is rejected with IN operator."""
        with pytest.raises(ValueError, match="None/null values can only be used with = or !="):
            FilterConfig(column="category", value=None, operator="IN")


class TestIdentifierFormatValidation:
    """Tests for identifier format consistency validation."""

    def test_identifier_format_identifier_allows_different_filter_names(self) -> None:
        """Test that identifier format allows different filter names."""
        yaml_config = """
name: test
database_setup: ""
database_accessor: ""
defaults:
  lower_threshold: 1
  identifier_format: identifier
check_bundles:
  - name: bundle1
    defaults:
      check_type: CountCheck
      table: t1
      check_column: "*"
    checks:
      - filters:
          shop_id:
            column: shop_code
            value: SHOP1
            type: identifier
  - name: bundle2
    defaults:
      check_type: CountCheck
      table: t2
      check_column: "*"
    checks:
      - filters:
          tenant_id:
            column: tenant_code
            value: TENANT1
            type: identifier
"""
        # Should not raise - identifier format allows different names
        config = Config.from_yaml(yaml_config)
        assert config.defaults.identifier_format == "identifier"

    def test_filter_name_format_rejects_different_filter_names(self) -> None:
        """Test that filter_name format rejects different filter names."""
        yaml_config = """
name: test
database_setup: ""
database_accessor: ""
defaults:
  identifier_format: filter_name
check_bundles:
  - name: bundle1
    defaults:
      check_type: CountCheck
      table: t1
      check_column: "*"
    checks:
      - filters:
          shop_id:
            column: shop_code
            value: SHOP1
            type: identifier
  - name: bundle2
    defaults:
      check_type: CountCheck
      table: t2
      check_column: "*"
    checks:
      - filters:
          tenant_id:
            column: tenant_code
            value: TENANT1
            type: identifier
"""
        with pytest.raises(ValueError, match="all identifier filters must have the same filter name"):
            Config.from_yaml(yaml_config)

    @pytest.mark.parametrize(
        ("identifier_format", "filter_name", "column"),
        [("filter_name", "date", "shop_code"), ("column_name", "shop_id", "value")],
    )
    def test_identifier_must_not_be_named_like_a_result_field(
        self,
        identifier_format: str,
        filter_name: str,
        column: str,
    ) -> None:
        """Test that the identifier result field cannot overwrite a fixed result field such as DATE or VALUE."""
        yaml_config = f"""
name: test
database_setup: ""
database_accessor: ""
defaults:
  identifier_format: {identifier_format}
check_bundles:
  - name: bundle1
    defaults:
      check_type: CountCheck
      table: t1
      check_column: "*"
    checks:
      - filters:
          {filter_name}:
            column: {column}
            value: SHOP1
            type: identifier
"""
        with pytest.raises(ValueError, match="must not be named like one of"):
            Config.from_yaml(yaml_config)

    def test_filter_name_format_allows_same_filter_names(self) -> None:
        """Test that filter_name format allows same filter names."""
        yaml_config = """
name: test
database_setup: ""
database_accessor: ""
defaults:
  lower_threshold: 1
  identifier_format: filter_name
check_bundles:
  - name: bundle1
    defaults:
      check_type: CountCheck
      table: t1
      check_column: "*"
    checks:
      - filters:
          shop_id:
            column: shop_code
            value: SHOP1
            type: identifier
  - name: bundle2
    defaults:
      check_type: CountCheck
      table: t2
      check_column: "*"
    checks:
      - filters:
          shop_id:
            column: different_column
            value: SHOP2
            type: identifier
"""
        # Should not raise - same filter name
        config = Config.from_yaml(yaml_config)
        assert config.defaults.identifier_format == "filter_name"

    def test_column_name_format_rejects_different_column_names(self) -> None:
        """Test that column_name format rejects different column names."""
        yaml_config = """
name: test
database_setup: ""
database_accessor: ""
defaults:
  identifier_format: column_name
check_bundles:
  - name: bundle1
    defaults:
      check_type: CountCheck
      table: t1
      check_column: "*"
    checks:
      - filters:
          shop_id:
            column: shop_code
            value: SHOP1
            type: identifier
  - name: bundle2
    defaults:
      check_type: CountCheck
      table: t2
      check_column: "*"
    checks:
      - filters:
          shop_id:
            column: tenant_code
            value: TENANT1
            type: identifier
"""
        with pytest.raises(ValueError, match="all identifier filters must have the same column name"):
            Config.from_yaml(yaml_config)

    def test_column_name_format_allows_same_column_names(self) -> None:
        """Test that column_name format allows same column names."""
        yaml_config = """
name: test
database_setup: ""
database_accessor: ""
defaults:
  lower_threshold: 1
  identifier_format: column_name
check_bundles:
  - name: bundle1
    defaults:
      check_type: CountCheck
      table: t1
      check_column: "*"
    checks:
      - filters:
          shop_id:
            column: shop_code
            value: SHOP1
            type: identifier
  - name: bundle2
    defaults:
      check_type: CountCheck
      table: t2
      check_column: "*"
    checks:
      - filters:
          different_name:
            column: shop_code
            value: SHOP2
            type: identifier
"""
        # Should not raise - same column name
        config = Config.from_yaml(yaml_config)
        assert config.defaults.identifier_format == "column_name"

    @pytest.mark.parametrize("side", ["filters_left", "filters_right"])
    def test_column_name_format_takes_a_match_rate_checks_table_filters(self, side: str) -> None:
        """A MatchRateCheck's identifier filter in filters_left or filters_right counts, like it does for its result.

        https://github.com/ottogroup/koality/issues/347
        """
        yaml_config = f"""
name: test
database_setup: ""
database_accessor: ""
defaults:
  lower_threshold: 1
  identifier_format: column_name
check_bundles:
  - name: bundle1
    checks:
      - check_type: MatchRateCheck
        left_table: t1
        right_table: t2
        join_columns: [id]
        check_column: id
        {side}:
          shop_id:
            column: shop_code
            value: SHOP1
            type: identifier
"""
        assert Config.from_yaml(yaml_config).defaults.identifier_format == "column_name"

        mismatched = (
            yaml_config.replace("column: shop_code", "column: tenant_code")
            + """
  - name: bundle2
    checks:
      - check_type: CountCheck
        table: t3
        check_column: "*"
        filters:
          shop_id:
            column: shop_code
            value: SHOP1
            type: identifier
"""
        )
        with pytest.raises(ValueError, match="all identifier filters must have the same column name"):
            Config.from_yaml(mismatched)


class TestFilterValueValidation:
    """Tests for filter value completeness validation."""

    def test_filter_missing_value_in_check_rejected(self) -> None:
        """Test that filters without values in checks are rejected."""
        yaml_config = """
name: test
database_setup: ""
database_accessor: ""
defaults:
  filters:
    shop_id:
      column: shop_code
      type: identifier
check_bundles:
  - name: bundle1
    defaults:
      check_type: CountCheck
      table: t1
      check_column: "*"
    checks:
      - {}
"""
        with pytest.raises(ValueError, match="is missing a value"):
            Config.from_yaml(yaml_config)

    def test_filter_value_in_bundle_defaults_accepted(self) -> None:
        """Test that filter value set in bundle defaults is accepted."""
        yaml_config = """
name: test
database_setup: ""
database_accessor: ""
defaults:
  lower_threshold: 1
  filters:
    shop_id:
      column: shop_code
      type: identifier
check_bundles:
  - name: bundle1
    defaults:
      check_type: CountCheck
      table: t1
      check_column: "*"
      filters:
        shop_id:
          value: SHOP001
    checks:
      - {}
"""
        config = Config.from_yaml(yaml_config)
        assert config.check_bundles[0].checks[0].filters["shop_id"].value == "SHOP001"

    def test_filter_value_in_check_accepted(self) -> None:
        """Test that filter value set in check is accepted."""
        yaml_config = """
name: test
database_setup: ""
database_accessor: ""
defaults:
  lower_threshold: 1
  filters:
    shop_id:
      column: shop_code
      type: identifier
check_bundles:
  - name: bundle1
    defaults:
      check_type: CountCheck
      table: t1
      check_column: "*"
    checks:
      - filters:
          shop_id:
            value: SHOP001
"""
        config = Config.from_yaml(yaml_config)
        assert config.check_bundles[0].checks[0].filters["shop_id"].value == "SHOP001"


def test_a_quoted_identifier_column_names_the_result_column_unquoted() -> None:
    """identifier_format column_name: "shop id" names SHOP_ID, not "SHOP ID" (https://github.com/ottogroup/koality/issues/420)."""
    from koality.checks import CountCheck  # noqa: PLC0415

    check = CountCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        check_column="*",
        lower_threshold=1,
        identifier_format="column_name",
        filters={"shop": {"column": '"shop id"', "value": "S1", "type": "identifier"}},
    )
    assert check.identifier_column == "SHOP_ID"


def test_a_dotted_identifier_column_keeps_its_qualifier() -> None:
    """meta.shop names META.SHOP, as before; only quoted parts are unquoted."""
    from koality.utils import identifier_column_name  # noqa: PLC0415

    assert identifier_column_name("meta.shop") == "META.SHOP"
    assert identifier_column_name('meta."shop id"') == "META.SHOP_ID"


def test_a_quoted_identifier_column_named_like_a_result_field_is_rejected() -> None:
    """'"Value"' names VALUE, which it would overwrite."""
    filters = "{v: {column: '\"Value\"', value: x, type: identifier}}"
    with pytest.raises(ValueError, match="must not be named like one of"):
        Config.from_yaml(
            f"""
name: test
database_setup: ""
database_accessor: ""
defaults: {{lower_threshold: 1, identifier_format: column_name, filters: {filters}}}
check_bundles: [{{name: b, checks: [{{check_type: CountCheck, table: t, check_column: '*'}}]}}]
""",
        )


def _filter_config(filters: str, check: str = "{check_type: CountCheck, table: t1, check_column: '*'}") -> Config:
    return Config.from_yaml(
        f"""
name: test
database_setup: ""
database_accessor: ""
defaults:
  lower_threshold: 1
  filters: {filters}
check_bundles:
  - name: b
    checks:
      - {check}
""",
    )


class TestFilterValues:
    """Filter values as YAML writes them and the SQL they give."""

    @staticmethod
    def _where(config: Config) -> str:
        filters = config.check_bundles[0].checks[0].filters
        return DataQualityCheck.assemble_where_statement(DataQualityCheck.get_filters(filters))

    def test_an_explicit_null_value_is_is_null(self) -> None:
        """The documented IS NULL filter is accepted (https://github.com/ottogroup/koality/issues/430)."""
        config = _filter_config(
            "{deleted: {column: deleted_at}}",
            "{check_type: CountCheck, table: t1, check_column: '*', filters: {deleted: {value: null}}}",
        )
        assert self._where(config) == "WHERE\n    deleted_at IS NULL"

    def test_an_unquoted_yaml_date_stays_a_date(self) -> None:
        """Not a midnight timestamp, which matches nothing on text (https://github.com/ottogroup/koality/issues/432)."""
        config = _filter_config(
            "{day: {column: ds, value: 2024-01-10}, days: {column: ds, value: [2024-01-10], operator: IN}}",
        )
        assert self._where(config) == "WHERE\n    ds = '2024-01-10'\nAND\n    ds IN ('2024-01-10')"

    def test_an_unquoted_yaml_timestamp_stays_as_written(self) -> None:
        """Not Python's text of a datetime (https://github.com/ottogroup/koality/issues/682)."""
        config = _filter_config(
            "{at: {column: ts, value: 2024-03-20T12:00:00Z}, "
            "until: {column: ts, value: 2024-03-20 12:00:00.5+01:00, operator: '<='}, "
            "times: {column: ts, value: [2024-03-20T08:00:00+05:30], operator: IN}}",
        )
        assert self._where(config) == (
            "WHERE\n    ts = '2024-03-20T12:00:00Z'\nAND\n    ts <= '2024-03-20 12:00:00.5+01:00'"
            "\nAND\n    ts IN ('2024-03-20T08:00:00+05:30')"
        )

    def test_a_yaml_timestamp_iso_doesnt_write_is_pythons_text(self) -> None:
        """Which DuckDB reads, unlike e.g. a space before the zone or a lower-case t, as before.

        https://github.com/ottogroup/koality/issues/682
        """
        config = _filter_config(
            "{a: {column: ts, value: 2024-03-20 12:00:00 +01:00}, b: {column: ts, value: 2024-3-5 1:00:00}, "
            "c: {column: ts, value: 2024-03-20t12:00:00Z}}",
        )
        assert self._where(config) == (
            "WHERE\n    ts = '2024-03-20 12:00:00+01:00'\nAND\n    ts = '2024-03-05 01:00:00'"
            "\nAND\n    ts = '2024-03-20 12:00:00+00:00'"
        )

    @pytest.mark.parametrize(
        ("bounds", "inverted"),
        [
            ("{min_value: 2024-03-21 00:00:00, max_value: 2024-03-20 00:00:00}", True),
            ("{min_value: 2024-03-20T12:00:00Z, max_value: 2024-03-20T08:00:00Z}", True),
            ("{min_value: 2024-03-20T08:00:00Z, max_value: 2024-03-20T12:00:00Z}", False),
            # An earlier instant, but later text: not inverted on a text column
            ("{min_value: 2024-03-20T23:00:00-05:00, max_value: 2024-03-21T00:00:00Z}", False),
            ("{min_value: b, max_value: a}", False),
            # Instants of different offsets (https://github.com/ottogroup/koality/issues/889)
            ("{min_value: 2024-03-20T12:00:00+01:00, max_value: 2024-03-20T09:00:00Z}", True),
            # Instants a conversion to UTC would take beyond the year 9999 or before the year 1
            ("{min_value: 9999-12-31T23:00:00-05:00, max_value: 2024-01-01T00:00:00Z}", True),
            ("{min_value: 2024-01-01T00:00:00Z, max_value: 0001-01-01T01:00:00+05:00}", True),
            # One with a time zone and one without, which aren't compared
            ("{min_value: 2024-03-20T12:00:00Z, max_value: 2024-03-20 08:00:00}", False),
        ],
    )
    def test_a_range_of_yaml_timestamps_the_wrong_way_round_is_a_configuration_error(
        self,
        bounds: str,
        inverted: bool,  # noqa: FBT001
    ) -> None:
        """As of datetimes before (https://github.com/ottogroup/koality/issues/682)."""
        check = "{check_type: RangeRatioCheck, table: t1, check_column: ts, " + bounds[1:]
        if inverted:
            with pytest.raises(ValueError, match="is above its max_value"):
                _filter_config("{}", check)
        else:
            _filter_config("{}", check)

    def test_a_list_of_dates_is_parsed_with_parse_as_date(self) -> None:
        """Each date of an IN list (https://github.com/ottogroup/koality/issues/424)."""
        config = _filter_config(
            "{days: {column: d, value: [2024-01-01, '2024-01-02T00:00:00Z'], operator: IN, parse_as_date: true}}",
        )
        assert self._where(config) == "WHERE\n    d IN ('2024-01-01', '2024-01-02')"

    def test_the_date_filter_rejects_a_list(self) -> None:
        """The date filter's value is its results' DATE (https://github.com/ottogroup/koality/issues/424)."""
        with pytest.raises(ValueError, match="Filter 'day' in check 'CountCheck' \\(bundle 'b'\\) is the date filter"):
            _filter_config("{day: {column: d, value: ['2024-01-01', '2024-01-02'], operator: IN, type: date}}")

    @pytest.mark.parametrize(
        ("value", "parse_as_date"),
        [("today-20240105", False), ("[yesterday, Tomorrow+99999999]", True)],
    )
    def test_a_relative_date_out_of_the_range_of_dates_is_a_configuration_error(
        self,
        value: str,
        parse_as_date: bool,  # noqa: FBT001
    ) -> None:
        """Not an OverflowError (https://github.com/ottogroup/koality/issues/685)."""
        how = "parse_as_date: true, operator: IN" if parse_as_date else "type: date"
        with pytest.raises(ValueError, match="whose offset takes it out of the range of dates"):
            _filter_config(f"{{d: {{column: d, value: {value}, {how}}}}}")

    @pytest.mark.parametrize("value", ["notadate", "[2024-01-01, notadate]"])
    def test_a_value_parsed_as_a_date_that_isnt_one_is_a_configuration_error(self, value: str) -> None:
        """Not a ValueError when the check is created (https://github.com/ottogroup/koality/issues/424)."""
        with pytest.raises(ValueError, match="has the value 'notadate', which isn't a date"):
            _filter_config(
                f"{{d: {{column: d, value: {value}, operator: IN, parse_as_date: true}}}}"
                if value.startswith("[")
                else f"{{d: {{column: d, value: {value}, type: date}}}}",
            )

    def test_a_date_filter_without_a_value_gives_todays_date(self) -> None:
        """As adaptive thresholds' check_date, not None (https://github.com/ottogroup/koality/issues/429)."""
        from koality.adaptive import check_date  # noqa: PLC0415
        from koality.checks import CountCheck  # noqa: PLC0415

        def dates() -> tuple[str, dt.date]:
            check = CountCheck(
                database_accessor="",
                database_provider=None,
                table="t",
                check_column="*",
                lower_threshold=1,
                filters={"d": {"column": "d", "type": "date", "operator": "!=", "value": None}},
            )
            return check.result_date, check_date(check)

        (result_date, adaptive_date), today = _on_one_day(dates)
        assert result_date == today.isoformat()
        assert adaptive_date == today

    def test_value_set_keeps_numbers(self) -> None:
        """0.0 and 1.0 aren't booleans, 0.5 is accepted (https://github.com/ottogroup/koality/issues/445)."""
        config = _filter_config(
            "{}",
            "{check_type: ValueSetCheck, direction: values_in_set, table: t1, check_column: rate, "
            "value_set: [0.0, 1.0, 0.5, 2]}",
        )
        value_set = config.check_bundles[0].checks[0].value_set
        assert sorted(value_set) == [0.0, 0.5, 1.0, 2]
        assert not any(isinstance(value, bool) for value in value_set)


@pytest.mark.parametrize("value_set", ["[true, 1.0]", "[0, false]"])
def test_value_set_rejects_booleans_with_numbers(value_set: str) -> None:
    """A set can't tell true from 1: it kept whichever came first."""
    with pytest.raises(ValueError, match="value_set has a boolean and the number it equals"):
        _filter_config(
            "{}",
            "{check_type: ValueSetCheck, direction: values_in_set, table: t1, check_column: c, "
            f"value_set: {value_set}}}",
        )


def test_the_date_filter_rejects_an_explicit_null_with_equals() -> None:
    """Its value is the results' DATE: IS NULL would label the rows without a date with today's."""
    with pytest.raises(ValueError, match=r"Filter 'day' .* is the date filter, .* not null"):
        _filter_config(
            "{day: {column: d, type: date}}",
            "{check_type: CountCheck, table: t1, check_column: '*', filters: {day: {value: null}}}",
        )


def test_a_checks_date_filter_rejects_a_list() -> None:
    """Also when the check is created in Python, without the config model."""
    from koality.checks import CountCheck  # noqa: PLC0415
    from koality.exceptions import KoalityError  # noqa: PLC0415

    with pytest.raises(KoalityError, match="The date filter 'd' takes one date"):
        CountCheck(
            database_accessor="",
            database_provider=None,
            table="t",
            check_column="*",
            lower_threshold=1,
            filters={"d": {"column": "d", "type": "date", "operator": "IN", "value": ["2024-01-01"]}},
        )


@pytest.mark.parametrize("operator", ["LIKE", "NOT LIKE"])
def test_the_date_filter_rejects_like(operator: str) -> None:
    """It compares the column cast to DATE, which LIKE can't (https://github.com/ottogroup/koality/issues/547)."""
    with pytest.raises(ValueError, match=f"Filter 'day' .* is the date filter, .* can't take the operator {operator}"):
        _filter_config(f"{{day: {{column: d, value: '2024-01-10', type: date, operator: {operator}}}}}")


@pytest.mark.parametrize("operator", ["LIKE", "like"])
def test_a_checks_date_filter_rejects_like(operator: str) -> None:
    """Also when the check is created in Python, without the config model, in any case."""
    from koality.checks import CountCheck  # noqa: PLC0415
    from koality.exceptions import KoalityError  # noqa: PLC0415

    with pytest.raises(KoalityError, match=f"The date filter 'd' .* can't take the operator {operator}"):
        CountCheck(
            database_accessor="",
            database_provider=None,
            table="t",
            check_column="*",
            lower_threshold=1,
            filters={"d": {"column": "d", "type": "date", "operator": operator, "value": "2024-01-10"}},
        )


@pytest.mark.parametrize("value", ["value: null", "value:"])
def test_a_null_in_the_defaults_is_a_value_left_to_set(value: str) -> None:
    """Not IS NULL for every check that doesn't set it; only a check's own null is."""
    with pytest.raises(ValueError, match=r"Filter 'shop' .*is missing a value"):
        _filter_config(f"{{shop: {{column: shop_code, {value}}}}}")

    config = _filter_config(
        f"{{shop: {{column: shop_code, {value}}}}}",
        "{check_type: CountCheck, table: t1, check_column: '*', filters: {shop: {value: null}}}",
    )
    assert TestFilterValues._where(config) == "WHERE\n    shop_code IS NULL"  # noqa: SLF001


@pytest.mark.parametrize("value", ["value: null, ", ""])
@pytest.mark.parametrize("format_", ["identifier", "filter_name"])
def test_an_identifier_filter_with_not_equal_needs_a_column(value: str, format_: str) -> None:
    """Without one it selects nothing, so its check would read the rows `!=` drops (https://github.com/ottogroup/koality/issues/586)."""
    with pytest.raises(ValueError, match=r"Filter 'shop' in check 'CountCheck' \(bundle 'b'\) is missing a column"):
        Config.from_yaml(
            f"""
name: test
database_setup: ""
database_accessor: ""
defaults:
  identifier_format: {format_}
  filters: {{shop: {{{value}operator: "!=", type: identifier}}}}
check_bundles:
  - name: b
    checks: [{{check_type: CountCheck, table: t1, check_column: '*', upper_threshold: 1}}]
""",
        )


def test_a_tuple_of_dates_is_parsed_as_a_list() -> None:
    """As format_filter_value takes it, e.g. from Python."""
    filters = DataQualityCheck.get_filters(
        {
            "d": {
                "column": "d",
                "operator": "IN",
                "parse_as_date": True,
                "value": ("2024-01-02", "2024-01-01T00:00:00Z"),
            },
        },
    )
    assert filters["d"]["value"] == ["2024-01-02", "2024-01-01"]


def test_an_invalid_date_is_reported_as_written() -> None:
    """Not upper-cased, so that it can be found in the config."""
    with pytest.raises(ValueError, match="'yesterdy'"):
        parse_date("yesterdy")


def test_a_date_filter_without_a_value_is_keyed_by_the_run_day() -> None:
    """As no date filter: both write the run's day as DATE.

    So two such checks measuring other values couldn't be told apart (https://github.com/ottogroup/koality/issues/463).
    """
    from koality.exceptions import KoalityError  # noqa: PLC0415
    from koality.executor import create_checks  # noqa: PLC0415

    config = Config.from_yaml(
        """
name: test
database_setup: ""
database_accessor: ""
defaults: {lower_threshold: 1}
check_bundles:
  - name: b
    checks:
      - {check_type: CountCheck, table: t, check_column: x}
      - check_type: CountCheck
        table: t
        check_column: x
        filters: {day: {column: d, type: date, operator: "!=", value: null}}
""",
    )
    with pytest.raises(KoalityError, match="couldn't be told apart"):
        create_checks(config)


def test_a_quoted_and_an_unquoted_yaml_date_measure_the_same() -> None:
    """The same identifier filter's value, as a date and as text, isn't another value measured."""
    from koality.executor import create_checks  # noqa: PLC0415

    config = Config.from_yaml(
        """
name: test
database_setup: ""
database_accessor: ""
defaults: {lower_threshold: 1}
check_bundles:
  - name: a
    defaults: {filters: {s: {column: s, type: identifier, value: 2024-01-10}}}
    checks: [{check_type: CountCheck, table: t, check_column: x}]
  - name: b
    defaults: {filters: {s: {column: s, type: identifier, value: '2024-01-10'}}}
    checks: [{check_type: CountCheck, table: t, check_column: x, monitor_only: true}]
""",
    )
    assert len(create_checks(config)) == 2


def _without_and_with_a_date_filter(value: str) -> Config:
    return Config.from_yaml(
        f"""
name: test
database_setup: ""
database_accessor: ""
defaults: {{lower_threshold: 1}}
check_bundles:
  - name: a
    checks: [{{check_type: CountCheck, table: t, check_column: x}}]
  - name: b
    checks:
      - check_type: CountCheck
        table: t
        check_column: x
        filters: {{day: {{column: d, type: date, value: {value}}}}}
""",
    )


def test_a_check_without_a_date_filter_is_keyed_by_the_run_day() -> None:
    """Its results' DATE is the run's day, as a date filter's of today, so they couldn't be told apart.

    The error names both checks and suggests a metric_name (https://github.com/ottogroup/koality/issues/463).
    """
    from koality.exceptions import KoalityError  # noqa: PLC0415
    from koality.executor import create_checks  # noqa: PLC0415

    with pytest.raises(
        KoalityError,
        match=r"Bundle 'b', check 0 \(CountCheck\) measures another value than bundle 'a', check 0 .* on 2024-01-10: "
        r".*give one a metric_name",
    ):
        create_checks(_without_and_with_a_date_filter("today"), day=dt.date(2024, 1, 10))


@pytest.mark.parametrize(("day", "rejected"), [(dt.date(2024, 1, 10), True), (dt.date(2024, 1, 11), False)])
def test_a_fixed_date_collides_with_no_date_filter_on_its_day(day: dt.date, rejected: bool) -> None:  # noqa: FBT001
    """Only then do both write the same DATE (https://github.com/ottogroup/koality/issues/463)."""
    from koality.exceptions import KoalityError  # noqa: PLC0415
    from koality.executor import create_checks  # noqa: PLC0415

    config = _without_and_with_a_date_filter("2024-01-10")
    if rejected:
        with pytest.raises(KoalityError, match=r"on 2024-01-10: .*couldn't be told apart"):
            create_checks(config, day=day)
    else:
        assert len(create_checks(config, day=day)) == 2


def test_a_runs_checks_have_one_day() -> None:
    """Relative date filters, results' DATE and adaptive thresholds' history are of the run's day.

    Not of the moment each is asked for, also a MatchRateCheck's per table filters
    (https://github.com/ottogroup/koality/issues/464).
    """
    from koality.adaptive import check_date  # noqa: PLC0415
    from koality.executor import create_checks  # noqa: PLC0415

    config = Config.from_yaml(
        """
name: test
database_setup: ""
database_accessor: ""
defaults: {lower_threshold: 1}
check_bundles:
  - name: b
    checks:
      - {check_type: CountCheck, table: t, check_column: x}
      - {check_type: CountCheck, table: t, check_column: y, filters: {day: {column: d, type: date, value: yesterday}}}
      - {check_type: CountCheck, table: t, check_column: z, filters: {day: {column: d, type: date, operator: "!="}}}
      - check_type: MatchRateCheck
        left_table: l
        right_table: r
        check_column: id
        join_columns: [id]
        filters_left: {day: {column: d, type: date, value: today-2}}
""",
    )
    day = dt.date(2024, 1, 10)
    checks = create_checks(config, day=day)

    assert [check.result_date for check in checks] == ["2024-01-10", "2024-01-09", "2024-01-10", "2024-01-08"]
    assert [check_date(check) for check in checks] == [day, dt.date(2024, 1, 9), day, dt.date(2024, 1, 8)]
    assert checks[3].filters_left["day"]["value"] == "2024-01-08"


def test_value_set_keeps_an_unquoted_yaml_date() -> None:
    """As a filter's value does, instead of rejecting it."""
    config = _filter_config(
        "{}",
        "{check_type: ValueSetCheck, direction: values_in_set, table: t1, check_column: d, value_set: [2024-01-10]}",
    )
    assert config.check_bundles[0].checks[0].value_set == {dt.date(2024, 1, 10)}


def test_value_set_keeps_an_unquoted_yaml_timestamp_as_written() -> None:
    """As a filter's value does, not as Python's text of a datetime (https://github.com/ottogroup/koality/issues/682)."""
    config = _filter_config(
        "{}",
        "{check_type: ValueSetCheck, direction: values_in_set, table: t1, check_column: d, "
        "value_set: [2024-01-10 08:00:00, 2024-03-20T08:00:00Z]}",
    )
    assert config.check_bundles[0].checks[0].value_set == {"2024-01-10 08:00:00", "2024-03-20T08:00:00Z"}


def test_a_timestamp_and_its_iso_text_measure_other_values() -> None:
    """Their SQL differs ('2024-01-10 08:00:00' and '2024-01-10T08:00:00'), so do the rows of a text column."""
    from koality.exceptions import KoalityError  # noqa: PLC0415
    from koality.executor import create_checks  # noqa: PLC0415

    config = Config.from_yaml(
        """
name: test
database_setup: ""
database_accessor: ""
defaults: {lower_threshold: 1}
check_bundles:
  - name: a
    defaults: {filters: {s: {column: s, value: 2024-01-10 08:00:00}}}
    checks: [{check_type: CountCheck, table: t, check_column: x}]
  - name: b
    defaults: {filters: {s: {column: s, value: '2024-01-10T08:00:00'}}}
    checks: [{check_type: CountCheck, table: t, check_column: x}]
""",
    )
    with pytest.raises(KoalityError, match="measures another value"):
        create_checks(config)


def test_a_null_in_the_defaults_table_filters_is_a_value_left_to_set() -> None:
    """As in the shared filters: a MatchRateCheck that doesn't set it is missing a value, not IS NULL."""
    with pytest.raises(ValueError, match=r"Filter 'gone' of filters_left .*is missing a value"):
        Config.from_yaml(
            """
name: test
database_setup: ""
database_accessor: ""
defaults: {lower_threshold: 1, filters_left: {gone: {column: deleted_at, value: null}}}
check_bundles:
  - name: b
    checks:
      - {check_type: MatchRateCheck, left_table: l, right_table: r, check_column: id, join_columns: [id]}
""",
        )


def test_a_date_filters_timestamp_and_text_of_one_day_measure_the_same() -> None:
    """Both are parsed to the date, so their SQL is the same."""
    from koality.executor import create_checks  # noqa: PLC0415

    config = Config.from_yaml(
        """
name: test
database_setup: ""
database_accessor: ""
defaults: {lower_threshold: 1}
check_bundles:
  - name: a
    defaults: {filters: {d: {column: d, type: date, value: 2024-01-10 00:00:00}}}
    checks: [{check_type: CountCheck, table: t, check_column: x}]
  - name: b
    defaults: {filters: {d: {column: d, type: date, value: '2024-01-10'}}}
    checks: [{check_type: CountCheck, table: t, check_column: x, monitor_only: true}]
""",
    )
    assert len(create_checks(config)) == 2


def test_a_shared_identifier_filter_with_not_equal_takes_its_column_from_both_tables() -> None:
    """A two-table check's table filters give it one each (https://github.com/ottogroup/koality/issues/586)."""
    sides = "filters_left: {shop: {column: s1}}, filters_right: {shop: {column: s2}}"
    check = (
        f"{{check_type: MatchRateCheck, left_table: l, right_table: r, check_column: id, join_columns: [id], {sides}}}"
    )
    config = _filter_config("{shop: {value: null, operator: '!=', type: identifier}}", check)
    assert config.check_bundles[0].checks[0].filters_left["shop"].column == "s1"
    with pytest.raises(ValueError, match=r"Filter 'shop' in check 'MatchRateCheck' \(bundle 'b'\) is missing a column"):
        _filter_config(
            "{shop: {value: null, operator: '!=', type: identifier}}",
            check.replace(", filters_right: {shop: {column: s2}}", ""),
        )


def _semicolon_config(check: dict) -> dict:
    """Return a configuration of `check` (a CountCheck of orders, patched; None drops a key), with a threshold."""
    patched = {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1} | check
    checks = [{key: value for key, value in patched.items() if value is not None}]
    return {"name": "t", "check_bundles": [{"name": "b", "checks": checks}]}


@pytest.mark.parametrize(
    ("check", "field"),
    [
        pytest.param({"filters": {"f": {"column": "amount; SELECT 1", "value": True}}}, "filter 'f'", id="filter"),
        pytest.param(
            {"check_type": "NullRatioCheck", "check_column": "amount;", "lower_threshold": 0},
            "check_column",
            id="column",
        ),
        pytest.param(
            {"check_type": "DuplicateCheck", "check_column": None, "check_columns": ["a", "b; SELECT 1"]},
            "check_columns",
            id="columns",
        ),
        pytest.param(
            {"check_type": "ConditionCheck", "check_column": None, "name": "c", "condition": "a > 0; SELECT 1"},
            "condition",
            id="condition",
        ),
        pytest.param(
            {
                "check_type": "CustomSqlCheck",
                "check_column": None,
                "name": "c",
                "sql": "SELECT 1 FROM {table}; SELECT 0",
            },
            "sql",
            id="sql",
        ),
        pytest.param({"diagnostics": {"key_columns": ["id; SELECT 1"]}}, "diagnostics.key_columns", id="key columns"),
        pytest.param(
            {"filters": {"f": {"column": "x = 'a\\'; SELECT 1 --'", "value": True}}},
            "filter 'f'",
            id="a backslash escape DuckDB doesn't read",
        ),
        pytest.param(
            {"filters": {"f": {"column": "amount -- x\r; SELECT 1", "value": True}}},
            "filter 'f'",
            id="after a line comment DuckDB ends at a carriage return",
        ),
        pytest.param(
            {"filters": {"f": {"column": "amount /* /* */ ; SELECT 1 -- */", "value": True}}},
            "filter 'f'",
            id="a comment only DuckDB nests",
        ),
        pytest.param(
            {"check_type": "CustomSqlCheck", "name": "c", "sql": "SELECT COUNT(*) FROM {table}; # note"},
            "sql",
            id="a semicolon only BigQuery reads as trailing, in sql, which only DuckDB reads",
        ),
        pytest.param(
            {"check_type": "ConditionCheck", "name": "c", "condition": "{column:x}$$; SELECT 1 AS y$$"},
            "condition",
            id="after a placeholder's column as the check writes it",
        ),
        pytest.param(
            {
                "check_type": "ReconciliationCheck",
                "check_column": None,
                "table": None,
                "name": "r",
                "left_table": "a",
                "right_table": "b",
                "aggregate": "SUM(x)) AS v FROM t; /* /* */ SELECT (1 /* */",
            },
            "aggregate",
            id="trailing only as DuckDB reads it, not as BigQuery does",
        ),
        pytest.param(
            {"check_type": "ConditionCheck", "check_column": None, "name": "c", "condition": "{column:a; SELECT 1}"},
            "condition",
            id="unquoted in a placeholder",
        ),
    ],
)
def test_a_semicolon_ending_a_checks_query_is_rejected(check: dict, field: str) -> None:
    """The check would read the next statement's result instead (https://github.com/ottogroup/koality/issues/760)."""
    with pytest.raises(ValueError, match=f"{field}.*has a semicolon, which would end the check's query"):
        Config.model_validate(_semicolon_config(check))


@pytest.mark.parametrize(
    ("check", "field"),
    [
        pytest.param({"filters": {"f": {"column": "amount -- note", "value": 0}}}, "filter 'f'", id="filter"),
        pytest.param(
            {
                "check_type": "OccurrenceCheck",
                "check_column": "a -- most frequent",
                "max_or_min": "max",
                "lower_threshold": None,
                "upper_threshold": 5,
            },
            "check_column",
            id="check column",
        ),
    ],
)
def test_a_line_comment_in_a_column_is_rejected(check: dict, field: str) -> None:
    """It would hide the SQL the check writes after the column (https://github.com/ottogroup/koality/issues/916)."""
    with pytest.raises(ValueError, match=f"{field}.*has a line comment, hiding the rest of the check's query"):
        Config.model_validate(_semicolon_config(check))


@pytest.mark.parametrize(
    "column",
    [
        "amount /* note */",
        "'--' || shop",
        '"a--b"',
        "amount - -1",
        "amount -- the amount\n",
        "a -- x\r\n + 1",
        # BigQuery's literal, with an escaped quote
        "REGEXP_REPLACE(shop, 'it\\'s -- x', '')",
    ],
)
def test_a_column_without_a_line_comment_is_accepted(column: str) -> None:
    """Not a block comment, `--` in a literal (BigQuery's too) or a name, two minus signs, a comment a line ends."""
    Config.model_validate(_semicolon_config({"filters": {"f": {"column": column, "value": 0}}}))


@pytest.mark.parametrize(
    "check",
    [
        pytest.param({"filters": {"f": {"column": '"a;b"', "value": True}}}, id="quoted name"),
        pytest.param(
            {"filters": {"f": {"column": "replace(s, ';', '') /* ; */", "value": "x"}}},
            id="literal, comment",
        ),
        pytest.param(
            {"check_type": "ConditionCheck", "check_column": None, "name": "c", "condition": "a > 0; -- end"},
            id="trailing in a condition",
        ),
        pytest.param(
            {"check_type": "CustomSqlCheck", "check_column": None, "name": "c", "sql": "SELECT 1 FROM {table};"},
            id="trailing in sql",
        ),
        pytest.param(
            {
                "check_type": "ConditionCheck",
                "name": "c",
                "condition": "s <> $$a;b$$ OR s <> $é$a;b$é$ OR p <> 'C:\\' OR s = ';'",
            },
            id="DuckDB's literals in a condition, which only DuckDB reads",
        ),
        pytest.param(
            {
                "check_type": "ReconciliationCheck",
                "check_column": None,
                "table": None,
                "name": "r",
                "left_table": "a",
                "right_table": "b",
                "aggregate": "SUM({column:amount}); # total",
                "aggregate_right": "SUM(`a;b`)",
            },
            id="as BigQuery reads it, a name in backticks (also DuckDB's)",
        ),
        pytest.param(
            {
                "check_type": "CustomSqlCheck",
                "check_column": "net; gross",
                "name": "c",
                "sql": 'SELECT SUM({column:"a;b"}) FROM {table}',
            },
            id="quoted in a placeholder, a check_column the check doesn't read",
        ),
    ],
)
def test_a_semicolon_that_doesnt_end_a_checks_query_is_kept(check: dict) -> None:
    """In a quote or a comment, or trailing where the check drops it (https://github.com/ottogroup/koality/issues/760)."""
    Config.model_validate(_semicolon_config(check))
