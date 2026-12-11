# Copyright (c) 2026 koality maintainers
"""CustomSqlCheck's validation and SQL assembly, without running a query."""

from typing import Any

import duckdb
import pytest
from pydantic import ValidationError

from koality.backends.bigquery import BigQueryBackend
from koality.checks import CustomSqlCheck
from koality.cli import _apply_overwrites_to_dict
from koality.exceptions import KoalityError
from koality.executor import fetch_query
from koality.models import Config

pytestmark = pytest.mark.unit


def _config(check: dict[str, Any], defaults: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "name": "custom",
        "database_setup": "",
        "database_accessor": "",
        "defaults": {"table": "orders", "lower_threshold": 0, **(defaults or {})},
        "check_bundles": [{"name": "b", "checks": [check]}],
    }


def _custom(**options: Any) -> dict[str, Any]:  # noqa: ANN401
    return {"check_type": "CustomSqlCheck", "name": "negative_share", "sql": "SELECT 1 FROM {table}", **options}


@pytest.mark.parametrize(
    ("check", "defaults", "message"),
    [
        (_custom(name="negative share"), None, "name"),
        (_custom(name="data_exists"), None, "missing data"),
        (_custom(sql="SELECT 1"), None, "sql"),
        (_custom(sql="SELECT MAX({column: }) FROM {table}"), None, "blank column"),
        (_custom(columns=[]), None, "columns"),
        (_custom(), {"name": "everywhere"}, "name"),
        (_custom(), {"sql": "SELECT 1 FROM {table}"}, "sql"),
    ],
)
def test_invalid_configuration(check: dict[str, Any], defaults: dict[str, Any] | None, message: str) -> None:
    """A bad name (an invalid or missing-data one), sql without `{table}` or with `{column:}`, a default name or sql."""
    with pytest.raises(ValidationError, match=message):
        Config.model_validate(_config(check, defaults))


@pytest.mark.parametrize(
    ("name", "sql", "message"),
    [
        ("1st", "SELECT 1 FROM {table}", "SQL identifier"),
        ("table_exists", "SELECT 1 FROM {table}", "missing data"),
        ("ok", "SELECT 1", "{table}"),
        ("ok", "SELECT MAX({column: }) FROM {table}", "blank column"),
    ],
)
def test_the_check_class_validates_too(name: str, sql: str, message: str) -> None:
    """Created in code, the check rejects the same name and query."""
    with pytest.raises(KoalityError, match=message):
        CustomSqlCheck("", None, "orders", name, sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(*) FROM {table} {where};",
        "SELECT COUNT(*) FROM {table} {where} ;; ",
        "SELECT COUNT(*) FROM {table} {where}; -- the day's orders",
        "SELECT COUNT(*) FROM {table} {where}; /* the day's orders */",
    ],
)
def test_a_trailing_semicolon_is_removed(sql: str) -> None:
    """A semicolon at the end, also before a comment, would end the query the SQL is embedded in."""
    check = CustomSqlCheck("", None, "orders", "n", sql)

    assert ";" not in check.query
    assert 'SELECT COUNT(*) FROM "orders"' in check.query


def test_overwriting_the_sql_of_a_check() -> None:
    """`--overwrites` sets a check's `sql`, which defaults don't set, rather than a filter named `sql`."""
    config = _config(_custom())

    _apply_overwrites_to_dict(config, [("check_bundles.b.0.sql", "SELECT 2 FROM {table}")])

    assert Config.model_validate(config).check_bundles[0].checks[0].sql == "SELECT 2 FROM {table}"


def test_overwriting_the_sql_of_a_check_whose_check_type_is_a_default() -> None:
    """With the check_type in the bundle's defaults, the check's own `sql` is still set, not a filter."""
    config = _config({key: value for key, value in _custom().items() if key != "check_type"})
    config["check_bundles"][0]["defaults"] = {"check_type": "CustomSqlCheck"}

    _apply_overwrites_to_dict(config, [("check_bundles.b.0.sql", "SELECT 2 FROM {table}")])

    assert Config.model_validate(config).check_bundles[0].checks[0].sql == "SELECT 2 FROM {table}"


def test_all_columns_keep_bigquerys_pseudo_columns() -> None:
    """`*` leaves out BigQuery's _PARTITIONTIME, so a filter on it still fetches it by name."""
    backend = BigQueryBackend(duckdb.connect(), "bq", None)
    requirements = {"columns": {"*", "revenue", "_PARTITIONTIME"}, "filters": set()}

    assert "SELECT *, _PARTITIONTIME\n" in fetch_query("dataset.orders", requirements, backend)


@pytest.mark.parametrize(
    ("columns", "select"),
    [
        # Quoted as in DuckDB, in backticks for BigQuery (https://github.com/ottogroup/koality/issues/313)
        ({'info."shop"', '"group"'}, "SELECT `group`, `info`.`shop` AS `info_shop`\n"),
        # The same column, quoted and not, is fetched once
        ({"x.y", '"x".y'}, "SELECT `x`.`y` AS `x_y`\n"),
        ({"group", '"group"'}, "SELECT `group`\n"),
        # A real column keeps its name; the struct field that would take it is renamed, inside the quotes
        # (https://github.com/ottogroup/koality/issues/225)
        ({'"info".shop', '"info_shop"'}, "SELECT `info`.`shop` AS `info_shop_1`, `info_shop`\n"),
    ],
)
def test_bigquery_fetch_query_quotes_aliases(columns: set[str], select: str) -> None:
    """The fetch query's aliases are quoted as BigQuery quotes names, and a column is fetched under one name."""
    backend = BigQueryBackend(duckdb.connect(), "bq", None)

    assert select in fetch_query("dataset.orders", {"columns": columns, "filters": set()}, backend)


def test_column_placeholders_name_the_columns_as_the_data_does() -> None:
    """Without a database_accessor, a column as DuckDB reads it: a struct field dotted, a keyword quoted."""
    check = CustomSqlCheck(
        "",
        None,
        "orders",
        "n",
        "SELECT MAX({column:info.shop}) + MAX({column: order }) FROM {table}",
    )

    assert check.sql_columns == ["info.shop", "order"]
    assert 'SELECT MAX(info.shop) + MAX("order") FROM "orders"' in check.query


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT 1 FROM {table};", "SELECT 1 FROM {table}"),
        ("SELECT 1 FROM {table}; -- done\n;", "SELECT 1 FROM {table}"),
        ("SELECT COUNT(*) FROM {table} WHERE note = 'a; -- b'", "SELECT COUNT(*) FROM {table} WHERE note = 'a; -- b'"),
        ("SELECT COUNT(*) FROM {table} /* ; */", "SELECT COUNT(*) FROM {table} /* ; */"),
    ],
)
def test_only_trailing_semicolons_outside_literals_and_comments_are_stripped(sql: str, expected: str) -> None:
    """A semicolon in a string literal or a comment isn't the SQL's end (https://github.com/ottogroup/koality/issues/426)."""
    check = CustomSqlCheck(database_accessor="", database_provider=None, table="t", name="n", sql=sql)
    assert check.sql == expected


def test_placeholders_in_literals_and_comments_are_left_as_they_are() -> None:
    """`{table}` in a literal and `{where}` in a line comment stay (https://github.com/ottogroup/koality/issues/426)."""
    check = CustomSqlCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        name="n",
        sql="SELECT COUNT(*) -- rows of {table} for ({where})\nFROM {table} {where} AND note = '{table}'",
        filters={"s": {"column": "s", "value": "A"}},
    )
    sql = check.with_placeholders(check.sql)
    assert "-- rows of {table} for ({where})\n" in sql
    assert "note = '{table}'" in sql
    assert 'FROM "t"' in sql


def test_table_must_be_read_in_the_sqls_code() -> None:
    """Not only named in a comment, where it isn't replaced."""
    with pytest.raises(KoalityError, match="sql must read the table as"):
        CustomSqlCheck(
            database_accessor="",
            database_provider=None,
            table="t",
            name="n",
            sql="SELECT 1 FROM orders -- {table}",
        )


def test_a_quoted_identifier_with_an_apostrophe_isnt_a_literal() -> None:
    """`"customer's id"`, also in a placeholder, doesn't start a string literal."""
    check = CustomSqlCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        name="n",
        sql='SELECT COUNT("customer\'s id") + COUNT({column:"o\'brien"}) FROM {table} {where}',
    )
    sql = check.with_placeholders(check.sql)
    assert 'FROM "t"' in sql
    assert "{column:" not in sql
    assert check.sql_columns == ['"o\'brien"']


def test_a_backslash_escaped_quote_is_read_as_bigquery_writes_it() -> None:
    """A BigQuery aggregate's escaped quote ends where BigQuery's literal does."""
    from koality.checks import in_sql_code  # noqa: PLC0415

    sql = "COUNTIF({column:note} != 'it\\'s') + SUM({column:amount})"
    replaced = in_sql_code(sql, lambda code: code.replace("{column:amount}", "amount"), backslash_escapes=True)
    assert replaced.endswith("SUM(amount)")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(*) FILTER (WHERE note = $$it's$$) FROM {table} {where}",
        "SELECT COUNT(*) FILTER (WHERE note <> E'it\\'s') FROM {table} {where}",
    ],
)
def test_duckdbs_dollar_and_escape_strings_are_literals(sql: str) -> None:
    """An apostrophe in them doesn't open a literal that swallows the placeholders after it."""
    check = CustomSqlCheck(database_accessor="", database_provider=None, table="t", name="n", sql=sql)
    assert 'FROM "t"' in check.with_placeholders(check.sql)


@pytest.mark.parametrize(
    ("aggregate", "expected"),
    [
        ("SUM({column:amount}) + COUNTIF(n = 'it\\'s');", "SUM({column:amount}) + COUNTIF(n = 'it\\'s')"),
        ("COUNTIF(n = '''it's''') + SUM({column:a})", "COUNTIF(n = '''it's''') + SUM({column:a})"),
    ],
)
def test_a_bigquery_aggregate_is_read_with_its_escapes(aggregate: str, expected: str) -> None:
    """Read before its backend is known: DuckDB's reading leaves a literal open, so BigQuery's escapes apply."""
    from koality.checks import sql_code, strip_trailing_semicolons  # noqa: PLC0415

    assert strip_trailing_semicolons(aggregate) == expected
    assert "{column:" in sql_code(aggregate)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(*) FROM {table} WHERE p LIKE'%\\' AND q = 'x' {where}",
        "SELECT COUNT(*) FROM {table} WHERE x = $tag1$it's$tag1$ {where}",
    ],
)
def test_a_word_ending_in_e_and_a_dollar_tag_with_digits_dont_hide_placeholders(sql: str) -> None:
    """LIKE'...' isn't an E-string, $tag1$ is a dollar quote."""
    check = CustomSqlCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        name="n",
        sql=sql,
        filters={"s": {"column": "s", "value": "A"}},
    )
    assert "{where}" not in check.with_placeholders(check.sql)


def test_a_bigquery_aggregate_with_two_escaped_quotes_shows_its_placeholder() -> None:
    """DuckDB's reading pairs the quotes, hiding the placeholder between them; BigQuery's finds it."""
    from koality.checks import sql_code  # noqa: PLC0415

    assert "{column:a}" in sql_code("COUNTIF(n = 'it\\'s') + SUM({column:a}) + COUNTIF(m = 'don\\'t')")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(*) FROM {table} /* outer /* inner */ it's */ {where}",
        "SELECT SUM(net$eur$) FROM {table} WHERE p LIKE 'x\\' {where}",
    ],
)
def test_nested_comments_and_dollars_in_names_dont_hide_placeholders(sql: str) -> None:
    """DuckDB nests block comments, and allows $ in a name, which doesn't start a dollar quote."""
    check = CustomSqlCheck(
        database_accessor="",
        database_provider=None,
        table="t",
        name="n",
        sql=sql,
        filters={"s": {"column": "s", "value": "A"}},
    )
    assert "{where}" not in check.with_placeholders(check.sql)
