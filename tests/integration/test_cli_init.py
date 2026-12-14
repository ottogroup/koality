# Copyright (c) 2026 koality maintainers
"""Integration tests for `koality init`: a generated configuration validates and passes on its data."""

import math
import os
import subprocess
import sys
from pathlib import Path
from typing import ClassVar

import duckdb
import pytest
from click.testing import CliRunner

from koality import init
from koality.backends import DuckDBBackend
from koality.cli import EXIT_ERROR, EXIT_OK, cli
from koality.exceptions import DatabaseError, KoalityError
from koality.models import Config

pytestmark = pytest.mark.integration


@pytest.fixture
def shop(tmp_path: Path) -> Path:
    """Return a DuckDB file with `orders` (10 days of 20 rows) and `events` (no date column)."""
    path = tmp_path / "shop.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute(
        """
        CREATE TABLE orders AS SELECT
            DATE '2024-01-01' + CAST(i % 10 AS INTEGER) AS order_date,
            i AS order_id,
            CASE i % 3 WHEN 0 THEN 'open' WHEN 1 THEN 'shipped' ELSE 'cancelled' END AS status,
            NULLIF(i % 7, 0) AS customer_id,
            'NO' AS country,
            i * 1.5 AS amount
        FROM range(200) t(i)
        """,
    )
    conn.execute("CREATE TABLE events AS SELECT i AS event_id, 'click' AS kind FROM range(5) t(i)")
    conn.close()
    return path


def _invoke(*args: str) -> tuple[int, str]:
    result = CliRunner().invoke(cli, list(args))
    return result.exit_code, result.output


def _init(shop: Path, output: Path, table: str) -> str:
    exit_code, out = _invoke(
        "init",
        "--table",
        table,
        "--database_setup",
        f"ATTACH '{shop}' AS shop (READ_ONLY)",
        "--database_accessor",
        "shop",
        "--output",
        str(output),
    )
    assert exit_code == EXIT_OK, out
    return output.read_text()


def test_a_generated_config_validates_and_passes_on_its_data(tmp_path: Path, shop: Path) -> None:
    """The acceptance criterion: `koality validate --connect` accepts it, and `koality run` passes (exit 0)."""
    config_path = tmp_path / "checks.yaml"
    text = _init(shop, config_path, "orders")

    validate_code, validate_out = _invoke("validate", "--config_path", str(config_path), "--connect")
    run_code, run_out = _invoke("run", "--config_path", str(config_path))

    assert validate_code == EXIT_OK, validate_out
    assert run_code == EXIT_OK, run_out
    assert "the rows of 2024-01-10" in text
    checks = Config.from_yaml(text).check_bundles[0].checks
    proposed = {(check.check_type, check.check_column) for check in checks}
    assert {
        ("CountCheck", "*"),
        ("RelCountChangeCheck", "*"),
        ("NullRatioCheck", "customer_id"),
        ("DuplicateCheck", "order_id"),
        ("ValueSetCheck", "status"),
        ("ValueSetCheck", "country"),
    } <= proposed
    # The date column is the filter, not a checked column; "NO" stays text in the value set
    assert ("NullRatioCheck", "order_date") not in proposed
    assert "- 'NO'" in text


def test_a_table_without_a_date_column_is_profiled_whole(tmp_path: Path, shop: Path) -> None:
    """Without a date column there's no date filter and no RelCountChangeCheck, and the config still passes."""
    config_path = tmp_path / "checks.yaml"
    text = _init(shop, config_path, "events")

    run_code, run_out = _invoke("run", "--config_path", str(config_path))

    assert run_code == EXIT_OK, run_out
    assert "from all rows" in text
    config = Config.from_yaml(text)
    assert not config.defaults.filters
    assert "RelCountChangeCheck" not in {check.check_type for check in config.check_bundles[0].checks}


def test_columns_named_like_keywords_are_checked_and_nothing_is_written(tmp_path: Path) -> None:
    """Keyword-named date, key and text columns get checks, and the config passes on its data.

    They were left out (https://github.com/ottogroup/koality/issues/306). Profiling writes nothing into the database
    used with USE.
    """
    path = tmp_path / "shop.duckdb"
    with duckdb.connect(str(path)) as conn:
        conn.execute(
            """
            CREATE TABLE t AS SELECT DATE '2024-01-01' + CAST(i % 2 AS INTEGER) AS "select", i AS "order",
                IF(i % 2 = 0, 'a', 'b') AS "group"
            FROM range(10) t(i)
            """,
        )
    config_path = tmp_path / "checks.yaml"
    exit_code, out = _invoke(
        "init",
        "--table",
        "t",
        "--database_setup",
        f"ATTACH '{path}' AS shop; USE shop",
        "--database_accessor",
        "shop",
        "--output",
        str(config_path),
    )

    assert exit_code == EXIT_OK, out
    with duckdb.connect(str(path)) as conn:
        assert conn.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall() == []
    config = Config.from_yaml(config_path.read_text())
    assert config.defaults.filters["partition_date"].column == "select"
    proposed = {(check.check_type, check.check_column) for check in config.check_bundles[0].checks}
    assert {
        ("NullRatioCheck", "order"),
        ("DuplicateCheck", "order"),
        ("NullRatioCheck", "group"),
        ("ValueSetCheck", "group"),
    } <= proposed
    validate_code, validate_out = _invoke("validate", "--config_path", str(config_path), "--connect")
    run_code, run_out = _invoke("run", "--config_path", str(config_path))
    assert validate_code == EXIT_OK, validate_out
    assert run_code == EXIT_OK, run_out


def test_non_ascii_names_and_values_are_written_as_they_are(tmp_path: Path) -> None:
    r"""Not as YAML escapes such as `\xF6`, to a file or to the output (https://github.com/ottogroup/koality/issues/577)."""
    setup = "CREATE TABLE t AS SELECT i AS \"größe\", IF(i % 2 = 0, 'Größe', 'Maß') AS kind FROM range(50) t(i)"
    config_path = tmp_path / "checks.yaml"

    exit_code, out = _invoke("init", "--table", "t", "--database_setup", setup, "--output", str(config_path))
    printed = CliRunner().invoke(cli, ["init", "--table", "t", "--database_setup", setup])

    assert exit_code == EXIT_OK, out
    written = config_path.read_text(encoding="utf-8")
    assert printed.stdout == written
    assert "- Größe\n" in written
    assert "check_column: '\"größe\"'\n" in written
    assert "\\x" not in written


@pytest.mark.parametrize("output", [None, "日本.yaml"])
def test_a_table_name_a_standard_output_of_another_encoding_lacks_is_escaped(
    tmp_path: Path,
    output: str | None,
) -> None:
    """In the header (with the YAML's escapes) or `Wrote` line, e.g. 日本 in cp1252, not a UnicodeEncodeError.

    https://github.com/ottogroup/koality/issues/598
    """
    setup = 'CREATE TABLE "日本" AS SELECT range AS i FROM range(5)'
    args = ["init", "--table", '"日本"', "--database_setup", setup]
    if output:
        args += ["--output", str(tmp_path / output)]

    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", "from koality.cli import cli; cli()", *args],
        capture_output=True,
        check=False,
        env={**os.environ, "PYTHONIOENCODING": "cp1252", "PYTHONUTF8": "0"},
    )

    assert result.returncode == EXIT_OK, result.stderr.decode(errors="replace")
    printed = result.stdout.decode("ascii")
    # Quoted for a shell, as the header's command is (https://github.com/ottogroup/koality/issues/632)
    assert ("Wrote" if output else "--table '\"\\u65e5\\u672c\"'") in printed
    if output:
        assert "\\u65e5\\u672c.yaml" in printed
    else:
        assert Config.from_yaml(printed).check_bundles[0].defaults.table == '"日本"'


def test_the_template_is_a_valid_configuration(tmp_path: Path) -> None:
    """`koality init --template` writes a commented configuration that `koality validate` accepts."""
    config_path = tmp_path / "checks.yaml"

    exit_code, out = _invoke("init", "--template", "--output", str(config_path))
    validate_code, validate_out = _invoke("validate", "--config_path", str(config_path))

    assert exit_code == EXIT_OK, out
    assert validate_code == EXIT_OK, validate_out
    assert config_path.read_text().startswith(
        "# yaml-language-server: $schema=https://ottogroup.github.io/koality/schema.json",
    )


@pytest.mark.parametrize("args", [[], ["--template", "--table", "orders"]])
def test_template_or_table_is_required(args: list[str]) -> None:
    """Exactly one of --template and --table is needed."""
    exit_code, out = _invoke("init", *args)

    assert exit_code == EXIT_ERROR
    assert "either --template or --table" in out


def test_an_existing_output_isnt_overwritten(tmp_path: Path) -> None:
    """--output refuses an existing file."""
    config_path = tmp_path / "checks.yaml"
    config_path.write_text("keep me")

    exit_code, out = _invoke("init", "--template", "--output", str(config_path))

    assert exit_code == EXIT_ERROR
    assert "doesn't overwrite" in out
    assert config_path.read_text() == "keep me"


def test_a_missing_table_is_an_error(shop: Path) -> None:
    """A table that can't be read is reported with exit code 2."""
    exit_code, out = _invoke(
        "init",
        "--table",
        "missing",
        "--database_setup",
        f"ATTACH '{shop}' AS shop (READ_ONLY)",
        "--database_accessor",
        "shop",
    )

    assert exit_code == EXIT_ERROR
    assert "Could not generate a configuration from 'missing'" in out


def test_extensions_are_loaded_and_written_into_the_config(tmp_path: Path, shop: Path) -> None:
    """--extension installs and loads the extension first, and the generated config declares it."""
    config_path = tmp_path / "checks.yaml"
    exit_code, out = _invoke(
        "init",
        "--table",
        "events",
        "--extension",
        "json",
        "--database_setup",
        f"ATTACH '{shop}' AS shop (READ_ONLY)",
        "--database_accessor",
        "shop",
        "--output",
        str(config_path),
    )

    assert exit_code == EXIT_OK, out
    assert [extension.name for extension in Config.from_yaml(config_path.read_text()).extensions] == ["json"]


class _MetadataBackend(DuckDBBackend):
    """A backend whose column types come from metadata, as BigQuery's (with its type names and pseudo-columns)."""

    pseudo_columns: ClassVar[frozenset[str]] = frozenset({"_PARTITIONTIME", "_PARTITIONDATE"})
    queries: ClassVar[list[str]] = []

    def column_types(self, table: str) -> dict[str, str]:  # noqa: ARG002
        """Return BigQuery's names of the types, with the pseudo-columns SELECT * doesn't return."""
        return {"_PARTITIONTIME": "TIMESTAMP", "id": "INT64", "created": "DATETIME", "_PARTITIONDATE": "DATE"}

    def query(self, sql: str) -> duckdb.DuckDBPyRelation:
        """Record the query, and run it in DuckDB."""
        self.queries.append(sql)
        return super().query(sql)


def test_column_types_come_from_the_sources_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    """Not from a SELECT * ... LIMIT 0, which BigQuery bills as a scan of the whole table.

    A DATETIME (BigQuery's) is a date column, a pseudo-column isn't (https://github.com/ottogroup/koality/issues/191).
    """
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT i AS id, TIMESTAMP '2024-01-01' + INTERVAL (i % 2) DAY AS created FROM range(4) r(i)",
    )
    _MetadataBackend.queries.clear()
    monkeypatch.setattr(
        init,
        "backend_for",
        lambda client, accessor, _provider: _MetadataBackend(client, accessor, None),
    )

    config, day = init.propose_config(conn, table="t")

    assert not any("LIMIT 0" in query for query in _MetadataBackend.queries)
    assert config["defaults"]["filters"]["partition_date"]["column"] == "created"
    assert day == "2024-01-02"


class _NoMetadataBackend(_MetadataBackend):
    """A backend whose metadata can't be read, e.g. without access to BigQuery's INFORMATION_SCHEMA."""

    def column_types(self, table: str) -> dict[str, str]:
        """Fail as BigQuery's INFORMATION_SCHEMA lookup does without access to it."""
        msg = f"Table {table!r} not found in BigQuery"
        raise DatabaseError(msg)


def test_column_types_come_from_a_query_if_the_metadata_cant_be_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without the metadata, the types come from a SELECT * ... LIMIT 0, as before, so init still works."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE t AS SELECT i AS id, DATE '2024-01-01' + i::INT AS d FROM range(4) r(i)")
    _MetadataBackend.queries.clear()
    monkeypatch.setattr(
        init,
        "backend_for",
        lambda client, accessor, _provider: _NoMetadataBackend(client, accessor, None),
    )

    config, day = init.propose_config(conn, table="t")

    assert any("LIMIT 0" in query for query in _MetadataBackend.queries)
    assert (config["defaults"]["filters"]["partition_date"]["column"], day) == ("d", "2024-01-04")


def test_a_far_date_a_list_and_a_null_date_column_dont_stop_init(tmp_path: Path) -> None:
    """A far DATE, a list of timestamps and an all-NULL date column ahead of the real one aren't its date column.

    valid_to = 9999-12-31 made SUMMARIZE raise (https://github.com/ottogroup/koality/issues/433); the others were
    taken for the date column (https://github.com/ottogroup/koality/issues/440).
    """
    path = tmp_path / "crm.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute(
        """
        CREATE TABLE customers AS SELECT
            DATE '9999-12-31' AS valid_to,
            [TIMESTAMP '2024-01-01'] AS stamps,
            CAST(NULL AS TIMESTAMP) AS deleted_at,
            DATE '2024-01-01' + CAST(i % 2 AS INTEGER) AS signup_date,
            i AS customer_id,
            DATE '300000-01-01' AS beyond_timestamps
        FROM range(10) t(i)
        """,
    )
    conn.close()

    config = _init(path, tmp_path / "checks.yaml", "customers")

    assert "column: signup_date" in config
    assert "value: '2024-01-02'" in config


def test_a_sole_date_columns_far_date_isnt_profiled(caplog: pytest.LogCaptureFixture) -> None:
    """Its latest date that isn't far ahead is, with a warning (https://github.com/ottogroup/koality/issues/658)."""
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT DATE '2024-03-01' + CAST(i % 5 AS INTEGER) AS d FROM range(10) r(i) "
        "UNION ALL SELECT DATE '9999-12-31'",
    )

    choice = init._choose_date(DuckDBBackend(conn, "", None), "t", ["d"])  # noqa: SLF001

    assert choice == ("d", "2024-03-05", "WHERE CAST(d AS DATE) = DATE '2024-03-05'")
    assert (
        "The latest date in 'd' is 9999-12-31, far ahead: profiling the rows of 2024-03-05 instead (or name the date "
        "column with --date_column, or profile all rows with --no_date_column)"
    ) in caplog.text
    caplog.clear()
    # Not advising the option given
    assert init._choose_date(DuckDBBackend(conn, "", None), "t", ["d"], given=True) == choice  # noqa: SLF001
    assert "2024-03-05 instead (or profile all rows with --no_date_column)" in caplog.text


def test_infinite_dates_arent_the_latest_date(caplog: pytest.LogCaptureFixture) -> None:
    """DuckDB's infinite dates, read as 9999-12-31 and 0001-01-01, are no date (https://github.com/ottogroup/koality/issues/717)."""
    conn = duckdb.connect()
    conn.execute("CREATE TABLE only_infinite AS SELECT * FROM (VALUES ('infinity'::DATE), ('-infinity'::DATE)) t(d)")
    conn.execute(
        "CREATE TABLE mixed AS SELECT * FROM (VALUES ('infinity'::TIMESTAMP), (TIMESTAMP '2024-03-05 10:00')) t(d)",
    )
    backend = DuckDBBackend(conn, "", None)

    assert init._choose_date(backend, "only_infinite", ["d"]) == (None, None, "")  # noqa: SLF001
    assert init._choose_date(backend, "mixed", ["d"]) == (  # noqa: SLF001
        "d",
        "2024-03-05",
        "WHERE CAST(d AS DATE) = DATE '2024-03-05'",
    )
    assert "9999-12-31" not in caplog.text


def test_a_database_setup_ending_in_a_select(tmp_path: Path) -> None:
    """Runs to its end, and leaves no unfinished result on the connection (https://github.com/ottogroup/koality/issues/728)."""
    setup = "CREATE TABLE t AS SELECT i AS x FROM range(5) r(i); SELECT * FROM t"
    exit_code, out = _invoke("init", "--table", "t", "--database_setup", setup, "--output", str(tmp_path / "c.yaml"))
    assert exit_code == EXIT_OK, out

    exit_code, out = _invoke(
        "init",
        "--table",
        "t",
        "--database_setup",
        "CREATE TABLE t AS SELECT 1 AS x; SELECT error('boom')",
    )
    assert exit_code != EXIT_OK
    assert "boom" in out


def test_checks_whose_thresholds_couldnt_fail_arent_proposed(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """But named in the header, and an incomplete day is warned of (https://github.com/ottogroup/koality/issues/657).

    A column that's always NULL, and a latest day with far fewer rows than the days before
    (https://github.com/ottogroup/koality/issues/658).
    """
    path = tmp_path / "shop.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute(
        "CREATE TABLE sparse AS SELECT DATE '2024-03-01' + CAST(i % 5 AS INTEGER) AS d, i AS id, "
        'NULL::VARCHAR AS never, NULL::VARCHAR AS "a\x07b" '
        "FROM range(1000) t(i) UNION ALL SELECT DATE '2024-03-09', 9999, NULL, NULL",
    )
    conn.close()
    config_path = tmp_path / "checks.yaml"

    text = _init(path, config_path, "sparse")

    assert (
        "# 2024-03-09 has nearly 100% fewer rows than the average of the 7 days before, the RelCountChangeCheck has "
        "no lower_threshold\n"
        "# never: NULL in 100% of the profiled rows, no NullRatioCheck proposed\n"
        '# "a\\x07b": NULL in 100% of the profiled rows, no NullRatioCheck proposed\n'
        "name: sparse-checks\n"
    ) in text
    checks = Config.from_yaml(text).check_bundles[0].checks
    proposed = {(check.check_type, check.check_column) for check in checks}
    assert ("NullRatioCheck", "never") not in proposed
    assert ("NullRatioCheck", "id") in proposed
    rel_count_change = next(check for check in checks if check.check_type == "RelCountChangeCheck")
    assert (rel_count_change.lower_threshold, rel_count_change.upper_threshold) == (-math.inf, 0.5)
    assert (
        "2024-03-09 has nearly 100% fewer rows than the average of the 7 days before (it may be incomplete): the "
        "checks' "
        "thresholds are set from it."
    ) in caplog.text
    assert _invoke("run", "--config_path", str(config_path))[0] == EXIT_OK


def test_a_column_nearly_always_null_keeps_a_null_ratio_that_can_fail(tmp_path: Path) -> None:
    """Below 100%; its ValueSetCheck, whose share couldn't be below 0%, isn't proposed.

    https://github.com/ottogroup/koality/issues/657.
    """
    path = tmp_path / "shop.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE t AS SELECT DATE '2024-03-01' AS d, IF(i = 0, 'a', NULL) AS rare FROM range(100) r(i)")
    conn.close()

    text = _init(path, tmp_path / "checks.yaml", "t")

    assert "# rare: its value in 1% of the profiled rows (the others are NULL), no ValueSetCheck proposed\n" in text
    checks = Config.from_yaml(text).check_bundles[0].checks
    assert [(check.check_type, check.upper_threshold) for check in checks if check.check_column == "rare"] == [
        ("NullRatioCheck", 0.99),
    ]


def _dates_table() -> DuckDBBackend:
    conn = duckdb.connect()
    conn.execute(
        "CREATE TABLE t AS SELECT 'not a date' AS bad, CAST(NULL AS DATE) AS gone, CAST(NULL AS DATE) AS never, "
        "DATE '9999-12-31' AS valid_to, DATE '2024-01-01' + i::INT AS d FROM range(2) r(i)",
    )
    return DuckDBBackend(conn, "", None)


def test_a_date_column_whose_dates_cant_be_read_is_passed_over(caplog: pytest.LogCaptureFixture) -> None:
    """Unless it's the only one, whose error is raised (https://github.com/ottogroup/koality/issues/440)."""
    backend = _dates_table()

    date, day, where = init._choose_date(backend, "t", ["bad", "d"])  # noqa: SLF001

    assert (date, day, where) == ("d", "2024-01-02", "WHERE CAST(d AS DATE) = DATE '2024-01-02'")
    assert "Could not read the dates of t.bad, passing it over" in caplog.text
    with pytest.raises(duckdb.Error):
        init._choose_date(backend, "t", ["bad"])  # noqa: SLF001


def test_date_columns_without_a_date_mean_the_whole_table(caplog: pytest.LogCaptureFixture) -> None:
    """Each is named; a far date is taken if there's no other; a given date column without a date is an error.

    Date columns without a date stopped init (https://github.com/ottogroup/koality/issues/560).
    """
    backend = _dates_table()

    assert init._choose_date(backend, "t", ["gone", "never"]) == (None, None, "")  # noqa: SLF001
    assert "has no rows with a date in 'gone', 'never', so no date column: profiling all rows" in caplog.text
    with pytest.raises(KoalityError, match="has no rows with a date in 'gone'"):
        init._choose_date(backend, "t", ["gone"], given=True)  # noqa: SLF001
    assert init._choose_date(backend, "t", ["gone", "valid_to"])[:2] == ("valid_to", "9999-12-31")  # noqa: SLF001
    assert "The latest date in 'valid_to' is 9999-12-31, far ahead, and it has no other date" in caplog.text
    assert init._choose_date(backend, "t", []) == (None, None, "")  # noqa: SLF001


def test_date_columns_whose_dates_cant_be_read_arent_taken_for_none() -> None:
    """A column whose dates couldn't be read may have had some: no fallback to the whole table, which may be large."""
    backend = _dates_table()

    with pytest.raises(KoalityError, match="has no rows with a date in 'bad', 'gone' whose dates could be read"):
        init._choose_date(backend, "t", ["bad", "gone"])  # noqa: SLF001


def _users(tmp_path: Path) -> Path:
    """Return a DuckDB file with `users`, whose only date column, `deleted_at`, is always NULL."""
    path = tmp_path / "users.duckdb"
    with duckdb.connect(str(path)) as conn:
        conn.execute(
            "CREATE TABLE users AS SELECT i AS id, 'u' || i AS name, NULL::TIMESTAMP AS deleted_at, "
            "DATE '2024-01-01' + CAST(i % 2 AS INTEGER) AS created_at FROM range(6) t(i)",
        )
    return path


def _init_users(path: Path, *args: str) -> tuple[int, str]:
    setup = f"ATTACH '{path}' AS shop (READ_ONLY)"
    return _invoke("init", "--table", "users", "--database_setup", setup, "--database_accessor", "shop", *args)


def test_a_table_whose_date_columns_have_no_date_is_profiled_whole(tmp_path: Path) -> None:
    """As a table without a date column, rather than an error (https://github.com/ottogroup/koality/issues/560)."""
    path = _users(tmp_path)
    with duckdb.connect(str(path)) as conn:
        conn.execute("ALTER TABLE users DROP COLUMN created_at")
    config_path = tmp_path / "checks.yaml"

    exit_code, out = _init_users(path, "--output", str(config_path))
    given_code, given_out = _init_users(path, "--date_column", "deleted_at")

    assert exit_code == EXIT_OK, out
    text = config_path.read_text()
    assert "from all rows" in text
    config = Config.from_yaml(text)
    assert not config.defaults.filters
    assert ("CountCheck", "*") in {(check.check_type, check.check_column) for check in config.check_bundles[0].checks}
    run_code, run_out = _invoke("run", "--config_path", str(config_path))
    assert run_code == EXIT_OK, run_out
    assert given_code == EXIT_ERROR
    assert "has no rows with a date in 'deleted_at'" in given_out


def test_no_date_column_profiles_all_rows(tmp_path: Path) -> None:
    """--no_date_column: all rows, though the table has a date column (https://github.com/ottogroup/koality/issues/560).

    Not together with --date_column or --template.
    """
    path = _users(tmp_path)
    config_path = tmp_path / "checks.yaml"

    exit_code, out = _init_users(path, "--no_date_column", "--output", str(config_path))
    both_code, both_out = _init_users(path, "--no_date_column", "--date_column", "created_at")
    template_code, template_out = _invoke("init", "--template", "--no_date_column")

    assert exit_code == EXIT_OK, out
    text = config_path.read_text()
    assert "# Generated by `koality init --table users --no_date_column` from all rows" in text
    config = Config.from_yaml(text)
    assert not config.defaults.filters
    count = next(check for check in config.check_bundles[0].checks if check.check_type == "CountCheck")
    assert count.lower_threshold == 3  # half of all 6 rows, not of a day's 3
    assert (both_code, template_code) == (EXIT_ERROR, EXIT_ERROR)
    assert "either --date_column or --no_date_column" in both_out
    assert "the other options need --table" in template_out


def test_columns_whose_names_need_quoting_are_checked(tmp_path: Path) -> None:
    """They're named quoted, also the date column, and the config passes on its data.

    They were left out without a word (https://github.com/ottogroup/koality/issues/565).
    """
    path = tmp_path / "shop.duckdb"
    with duckdb.connect(str(path)) as conn:
        conn.execute(
            """
            CREATE TABLE t AS SELECT DATE '2024-01-01' + CAST(i % 2 AS INTEGER) AS "order date", i AS "my col",
                i AS "order-id", IF(i % 2 = 0, 'a', 'b') AS "Kind.Code", i AS ok
            FROM range(50) t(i)
            """,
        )
    config_path = tmp_path / "checks.yaml"

    config = Config.from_yaml(_init(path, config_path, "t"))

    assert config.defaults.filters["partition_date"].column == '"order date"'
    proposed = {(check.check_type, check.check_column) for check in config.check_bundles[0].checks}
    assert {
        ("NullRatioCheck", '"my col"'),
        ("DuplicateCheck", '"my col"'),
        ("NullRatioCheck", '"order-id"'),
        ("DuplicateCheck", '"order-id"'),
        ("NullRatioCheck", '"Kind.Code"'),
        ("ValueSetCheck", '"Kind.Code"'),
        ("NullRatioCheck", "ok"),
    } <= proposed
    validate_code, validate_out = _invoke("validate", "--config_path", str(config_path), "--connect")
    run_code, run_out = _invoke("run", "--config_path", str(config_path))
    assert validate_code == EXIT_OK, validate_out
    assert run_code == EXIT_OK, run_out


def _init_tables(shop: Path, *args: str) -> tuple[int, str]:
    return _invoke(
        "init",
        *args,
        "--database_setup",
        f"ATTACH '{shop}' AS shop (READ_ONLY)",
        "--database_accessor",
        "shop",
    )


def test_several_tables_get_a_bundle_each_and_pass(tmp_path: Path, shop: Path) -> None:
    """Repeated --table: one configuration, each bundle with its own date filter or none.

    A second --table was dropped (https://github.com/ottogroup/koality/issues/632).
    """
    config_path = tmp_path / "checks.yaml"
    exit_code, out = _init_tables(shop, "--table", "orders", "--table", "events", "--output", str(config_path))
    text = config_path.read_text()

    validate_code, validate_out = _invoke("validate", "--config_path", str(config_path), "--connect")
    run_code, run_out = _invoke("run", "--config_path", str(config_path))

    assert exit_code == EXIT_OK, out
    assert validate_code == EXIT_OK, validate_out
    assert run_code == EXIT_OK, run_out
    assert "# Generated by `koality init --table orders --table events`," in text
    assert "# - orders: the rows of 2024-01-10\n# - events: all rows\n" in text
    config = Config.from_yaml(text)
    assert config.name == "shop-checks"
    assert not config.defaults.filters
    orders, events = config.check_bundles
    assert (orders.name, events.name) == ("orders", "events")
    assert orders.checks[0].table == "orders"
    assert orders.checks[0].filters["partition_date"].value == "2024-01-10"
    assert events.checks[0].table == "events"
    assert not events.checks[0].filters
    assert "RelCountChangeCheck" in {check.check_type for check in orders.checks}


def test_tables_of_a_pattern_without_the_excluded_ones(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """--tables takes the database's tables matching it, --exclude leaves some out; a table without rows is noted."""
    path = tmp_path / "shop.duckdb"
    with duckdb.connect(str(path)) as conn:
        conn.execute(
            "CREATE SCHEMA sales; CREATE SCHEMA archive; "
            "CREATE TABLE sales.orders AS SELECT i AS order_id FROM range(5) t(i); "
            "CREATE TABLE archive.orders AS SELECT i AS order_id FROM range(3) t(i); "
            'CREATE TABLE sales."my customers" AS SELECT i AS customer_id FROM range(4) t(i); '
            "CREATE TABLE sales.tmp_load AS SELECT 1 AS x; "
            "CREATE TABLE sales.empty AS SELECT 1 AS x WHERE false",
        )
    config_path = tmp_path / "checks.yaml"

    exit_code, out = _init_tables(
        path,
        "--tables",
        "sales.*",
        "--tables",
        "archive.orders",
        "--exclude",
        "sales.tmp_*",
        "--output",
        str(config_path),
    )
    text = config_path.read_text()
    run_code, run_out = _invoke("run", "--config_path", str(config_path))

    assert exit_code == EXIT_OK, out
    assert run_code == EXIT_OK, run_out
    assert "Table 'sales.empty' was left out, it couldn't be profiled: Table 'sales.empty' has no rows" in caplog.text
    assert "# Not profiled: sales.empty: Table 'sales.empty' has no rows to profile\n" in text
    bundles = {bundle.name: bundle.checks[0].table for bundle in Config.from_yaml(text).check_bundles}
    assert bundles == {
        "archive_orders": "archive.orders",
        "my_customers": 'sales."my customers"',
        "sales_orders": "sales.orders",
    }


def test_a_pattern_without_tables_is_an_error(shop: Path) -> None:
    """Exit code 2, naming the patterns."""
    exit_code, out = _init_tables(shop, "--tables", "sales.*", "--exclude", "x")

    assert exit_code == EXIT_ERROR
    assert "No table of database 'shop' matches --tables sales.* without --exclude x" in out


def test_several_tables_none_of_which_can_be_profiled_is_an_error(shop: Path) -> None:
    """Exit code 2; one of them can't stop the others, but without any there's no configuration."""
    exit_code, out = _init_tables(shop, "--table", "missing", "--table", "other")

    assert exit_code == EXIT_ERROR
    assert (
        "Could not generate a configuration from the tables: none of the tables could be profiled, e.g. 'missing'"
        in (out)
    )


def test_exclude_needs_tables() -> None:
    """--exclude leaves out tables of --tables."""
    exit_code, out = _invoke("init", "--table", "orders", "--exclude", "x")

    assert exit_code == 2
    assert "--exclude leaves out tables of --tables" in out


@pytest.mark.parametrize(
    "again",
    [["--table", "orders"], ["--table", "MAIN.orders"], ["--table", "shop.orders"], ["--tables", "main.ord*"]],
)
def test_a_repeated_table_is_profiled_once(tmp_path: Path, shop: Path, again: list[str]) -> None:
    """As written once, also written otherwise or when a pattern matches it again."""
    config_path = tmp_path / "checks.yaml"
    exit_code, out = _init_tables(shop, "--table", "orders", *again, "--output", str(config_path))

    assert exit_code == EXIT_OK, out
    assert [bundle.name for bundle in Config.from_yaml(config_path.read_text()).check_bundles] == ["orders"]


def test_a_table_name_with_a_line_break_stays_in_the_headers_comment(tmp_path: Path) -> None:
    """Escaped as the notes are, so that the configuration is still YAML."""
    path = tmp_path / "shop.duckdb"
    with duckdb.connect(str(path)) as conn:
        conn.execute('CREATE TABLE "a\nb: 1" AS SELECT 1 AS x; CREATE TABLE c AS SELECT 2 AS y')
    config_path = tmp_path / "checks.yaml"

    exit_code, out = _init_tables(path, "--tables", "*", "--output", str(config_path))

    assert exit_code == EXIT_OK, out
    assert '# - main."a\\nb: 1": all rows\n' in config_path.read_text()
    assert len(Config.from_yaml(config_path.read_text()).check_bundles) == 2


def test_a_quoted_tables_bundle_is_named_as_the_table(tmp_path: Path) -> None:
    """Also of one table: its own name, plain (https://github.com/ottogroup/koality/issues/768)."""
    setup = 'CREATE SCHEMA sales; CREATE TABLE sales."my.orders" AS SELECT range AS i FROM range(5)'
    config_path = tmp_path / "checks.yaml"

    exit_code, out = _invoke("init", "--tables", "sales.*", "--database_setup", setup, "--output", str(config_path))

    assert exit_code == EXIT_OK, out
    config = Config.from_yaml(config_path.read_text())
    assert (config.name, config.check_bundles[0].name) == ("my_orders-checks", "my_orders")
    assert config.check_bundles[0].checks[0].table == 'sales."my.orders"'


def test_a_table_named_twice_that_cant_be_read_is_named_in_the_error(shop: Path) -> None:
    """As one table's."""
    exit_code, out = _init_tables(shop, "--table", "nope", "--table", "main.nope")

    assert exit_code == EXIT_ERROR
    assert "Could not generate a configuration from 'nope'" in out


def test_a_table_without_a_schema_is_in_the_current_one(tmp_path: Path) -> None:
    """After database_setup's USE, `orders` isn't `main.orders` (https://github.com/ottogroup/koality/issues/632)."""
    path = tmp_path / "shop.duckdb"
    with duckdb.connect(str(path)) as conn:
        conn.execute(
            "CREATE SCHEMA sales; CREATE TABLE sales.orders AS SELECT 1 AS a; "
            "CREATE TABLE main.orders AS SELECT 2 AS b",
        )
    config_path = tmp_path / "checks.yaml"
    setup = f"ATTACH '{path}' AS shop (READ_ONLY); USE shop.sales"

    exit_code, out = _invoke(
        "init",
        "--table",
        "orders",
        "--table",
        "main.orders",
        "--database_setup",
        setup,
        "--output",
        str(config_path),
    )

    assert exit_code == EXIT_OK, out
    assert [bundle.name for bundle in Config.from_yaml(config_path.read_text()).check_bundles] == [
        "orders",
        "main_orders",
    ]
