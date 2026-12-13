# Copyright (c) 2026 koality maintainers
"""A check drops filters of the defaults with `drop_filters` (https://github.com/ottogroup/koality/issues/549)."""

import datetime as dt
from pathlib import Path

import duckdb
import pytest
from click.testing import CliRunner

from koality.cli import cli
from koality.executor import CheckExecutor
from koality.models import Config, load_yaml

pytestmark = pytest.mark.integration

DEFAULTS = """
defaults:
  lower_threshold: 1
  filters:
    day: {column: order_date, value: "2024-01-10", type: date}
    shop: {column: shop, value: DE, type: identifier}
"""


def _config(bundle_defaults: str, *checks: str) -> Config:
    listed = "".join(f"\n      - {check}" for check in checks)
    return Config.from_yaml(
        f"""
name: dim
{DEFAULTS}
check_bundles:
  - name: b
    defaults: {bundle_defaults}
    checks:{listed}
""",
    )


def _results(config: Config) -> list[tuple[str, str, float, str]]:
    conn = duckdb.connect()
    conn.execute(
        """
        CREATE TABLE orders AS SELECT * FROM (VALUES (DATE '2024-01-10', 'DE'), (DATE '2024-01-11', 'DE'),
            (DATE '2024-01-10', 'AT')) AS t(order_date, shop);
        CREATE TABLE products AS SELECT * FROM (VALUES (1, 'DE'), (2, 'AT')) AS t(product_id, shop);
        """,
    )
    results = CheckExecutor(config, duckdb_client=conn, send_alerts=False).run()
    return [(r["TABLE"], r["IDENTIFIER"], r["VALUE"], str(r["DATE"])) for r in results]


def test_a_check_drops_the_defaults_filters_it_names() -> None:
    """A table without the date column; its results' DATE is the run's day."""
    config = _config(
        "{}",
        "{check_type: CountCheck, table: products, check_column: '*', drop_filters: [day]}",
        "{check_type: CountCheck, table: products, check_column: '*', drop_filters: [day, shop], metric_name: rows}",
        "{check_type: CountCheck, table: orders, check_column: '*'}",
    )
    today = str(dt.datetime.now(tz=dt.UTC).date())
    assert [sorted(check.filters) for check in config.check_bundles[0].checks] == [["shop"], [], ["day", "shop"]]
    assert _results(config) == [
        ("products", "shop=DE", 1, today),
        ("products", "ALL", 2, today),
        ("orders", "shop=DE", 1, "2024-01-10"),
    ]


def test_a_bundle_drops_them_for_its_checks_and_a_check_takes_them_again() -> None:
    """As other check options, the nearest drop_filters applies: a check's [] or null takes the filters again."""
    config = _config(
        "{table: products, drop_filters: [day, shop]}",
        "{check_type: CountCheck, check_column: '*'}",
        "{check_type: CountCheck, check_column: '*', table: orders, drop_filters: []}",
        "{check_type: CountCheck, check_column: '*', table: orders, drop_filters: null, metric_name: rows}",
        "{check_type: CountCheck, check_column: '*', drop_filters: day, metric_name: de_rows}",
    )
    assert [sorted(check.filters) for check in config.check_bundles[0].checks] == [
        [],
        ["day", "shop"],
        ["day", "shop"],
        ["shop"],
    ]
    assert [value for _, _, value, _ in _results(config)] == [2, 1, 1, 1]


def test_a_checks_own_filter_of_a_dropped_name_is_its_alone() -> None:
    """It isn't merged into the dropped one: e.g. another table's date column under the same filter name."""
    with pytest.raises(ValueError, match=r"Filter 'day' has value '2024-01-11' but no column"):
        _config(
            "{}",
            "{check_type: CountCheck, table: orders, check_column: '*', drop_filters: [day], "
            "filters: {day: {type: date, value: '2024-01-11'}}}",
        )
    config = _config(
        "{}",
        "{check_type: CountCheck, table: orders, check_column: '*', drop_filters: [day], "
        "filters: {day: {column: order_date, type: date, value: '2024-01-11'}}}",
    )
    assert config.check_bundles[0].checks[0].filters["day"].value == "2024-01-11"
    assert _results(config) == [("orders", "shop=DE", 1, "2024-01-11")]


@pytest.mark.parametrize(
    ("bundle_defaults", "check", "error"),
    [
        pytest.param(
            "{}",
            "drop_filters: [dya]",
            r"drop_filters of check 0 of bundle 'b' names \['dya'\], but the defaults have no filter of that name; "
            r"theirs are \['day', 'shop'\]",
            id="a typo",
        ),
        pytest.param(
            "{drop_filters: [day], filters: {day: {column: d, value: '2024-01-01', type: date}}}",
            "",
            r"The defaults of bundle 'b' both set and drop the filters \['day'\]",
            id="the bundle's own",
        ),
        pytest.param("{}", "drop_filters: [1]", r"drop_filters\.0\n\s+Input should be a valid string", id="no name"),
        pytest.param(
            "{drop_filters: [nope]}",
            "drop_filters: [day]",
            r"drop_filters of the defaults of bundle 'b' names \['nope'\]",
            id="the bundle's, with a check of its own",
        ),
    ],
)
def test_a_name_that_is_no_filter_of_the_defaults_is_an_error(bundle_defaults: str, check: str, error: str) -> None:
    """Rather than a typo going unnoticed, or a filter dropped by the defaults that set it."""
    with pytest.raises(ValueError, match=error):
        _config(bundle_defaults, f"{{check_type: CountCheck, table: products, check_column: '*', {check}}}")


def test_the_global_defaults_cant_drop_filters() -> None:
    """They'd better leave them out."""
    with pytest.raises(ValueError, match=r"drop_filters is for a bundle's defaults or a check: leave a filter out"):
        Config.from_yaml(
            f"""
name: dim
{DEFAULTS}  drop_filters: [shop]
check_bundles:
  - {{name: b, checks: [{{check_type: CountCheck, table: products, check_column: '*'}}]}}
""",
        )


def test_print_shows_the_dropped_filters_and_reads_back_alike(tmp_path: Path) -> None:
    """The printed configuration validates to the same checks; `-o` takes the names as text separated by commas."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text(
        f"""
name: dim
{DEFAULTS}
check_bundles:
  - name: products
    defaults: {{table: products, drop_filters: [day]}}
    checks:
      - {{check_type: CountCheck, check_column: "*"}}
      - {{check_type: CountCheck, check_column: "*", table: orders, drop_filters: [], metric_name: rows}}
""",
    )
    printed = CliRunner().invoke(cli, ["print", "--config_path", str(config_path)])
    assert printed.exit_code == 0, printed.output
    config = Config.model_validate(load_yaml(printed.output))
    assert [sorted(check.filters) for check in config.check_bundles[0].checks] == [["shop"], ["day", "shop"]]
    assert config.check_bundles[0].checks[0].drop_filters == ["day"]

    overwritten = CliRunner().invoke(
        cli,
        ["print", "--config_path", str(config_path), "-o", "check_bundles.products.0.drop_filters=day, shop"],
    )
    assert overwritten.exit_code == 0, overwritten.output
    check = Config.model_validate(load_yaml(overwritten.output)).check_bundles[0].checks[0]
    assert (check.drop_filters, check.filters) == (["day", "shop"], {})

    # A name like a number stays text
    config_path.write_text(config_path.read_text().replace("day:", "'2024':").replace("[day]", "['2024']"))
    overwritten = CliRunner().invoke(
        cli,
        ["print", "--config_path", str(config_path), "-o", "check_bundles.products.1.drop_filters=2024"],
    )
    assert overwritten.exit_code == 0, overwritten.output
    check = Config.model_validate(load_yaml(overwritten.output)).check_bundles[0].checks[1]
    assert (check.drop_filters, sorted(check.filters)) == (["2024"], ["shop"])


def test_checks_dropping_filters_alike_measure_the_same() -> None:
    """Their drop_filters aren't what they measure, their filters are: one monitor_only, the other failing the run."""
    config = _config(
        "{}",
        "{check_type: CountCheck, table: products, check_column: '*', drop_filters: [day, shop]}",
        "{check_type: CountCheck, table: products, check_column: '*', drop_filters: [shop, day], monitor_only: true}",
    )
    assert [value for _, _, value, _ in _results(config)] == [2, 2]


def test_a_bundles_drop_filters_is_checked_without_checks() -> None:
    """Once per bundle, naming its defaults."""
    with pytest.raises(ValueError, match=r"drop_filters of the defaults of bundle 'b' names \['nope'\]"):
        Config.from_yaml(
            f"name: dim\n{DEFAULTS}\ncheck_bundles:\n  - {{name: b, defaults: {{drop_filters: [nope]}}, checks: []}}",
        )


def test_a_dropped_filter_of_an_unknown_key_is_reported_as_such() -> None:
    """The defaults' error, not drop_filters' naming no filter of the defaults."""
    with pytest.raises(ValueError, match=r"defaults\.filters\.day\.typo\n\s+Extra inputs are not permitted"):
        Config.from_yaml(
            """
name: dim
defaults: {lower_threshold: 1, filters: {day: {column: d, value: '2024-01-01', typo: 1}}}
check_bundles:
  - {name: b, checks: [{check_type: CountCheck, table: t, check_column: '*', drop_filters: [day]}]}
""",
        )
