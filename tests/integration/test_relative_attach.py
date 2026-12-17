# Copyright (c) 2026 koality maintainers
"""Integration tests for the warning of a database an ATTACH of database_setup created at a relative path."""

from pathlib import Path

import duckdb
import pytest

from koality.executor import CheckExecutor
from koality.models import Config
from koality.utils import warning_of_created_databases

pytestmark = pytest.mark.integration

WARNING = "database_setup's ATTACH created the new database file"


@pytest.fixture(autouse=True)
def cwd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Run in an empty directory, as koality run from another one than the configuration's."""
    monkeypatch.chdir(tmp_path)
    return tmp_path


def _attach(setup: str, masked_values: tuple[str, ...] = ()) -> None:
    conn = duckdb.connect()
    try:
        with warning_of_created_databases(setup, masked_values):
            conn.execute(setup)
    finally:
        conn.close()


def test_a_database_created_at_a_relative_path_is_warned_of(caplog: pytest.LogCaptureFixture) -> None:
    """Naming the file and the directory it's relative to (https://github.com/ottogroup/koality/issues/656)."""
    _attach(
        "ATTACH 'shop.duckdb' AS shop; attach if not exists 'it''s.duckdb' AS other; DETACH other; "
        "ATTACH OR REPLACE DATABASE 'third.duckdb' AS third; ATTACH 'it''s.duckdb' AS again",
    )

    # Once each
    assert [record.levelname for record in caplog.records] == ["WARNING"] * 3
    assert (
        f"{WARNING} 'shop.duckdb' in {Path.cwd()}: a relative path is relative to the directory koality" in caplog.text
    )
    assert f"{WARNING} 'it's.duckdb' in {Path.cwd()}" in caplog.text
    assert f"{WARNING} 'third.duckdb' in {Path.cwd()}" in caplog.text


@pytest.mark.parametrize(
    "setup",
    [
        "ATTACH ':memory:' AS shop",
        "ATTACH '' AS shop",
        "ATTACH '{absolute}' AS shop",
        "ATTACH 'existing.duckdb' AS shop",
        "CREATE TABLE t AS SELECT 'ATTACH ''x.duckdb''' AS sql",
    ],
    ids=["memory", "empty", "absolute", "existing", "not an ATTACH"],
)
def test_other_databases_arent_warned_of(cwd: Path, caplog: pytest.LogCaptureFixture, setup: str) -> None:
    """Only a file at a relative path that didn't exist before."""
    duckdb.connect(str(cwd / "existing.duckdb")).close()

    _attach(setup.format(absolute=cwd / "absolute.duckdb"))

    assert WARNING not in caplog.text


def test_another_sources_attach_isnt_a_file(caplog: pytest.LogCaptureFixture) -> None:
    """E.g. MotherDuck's, a URL, or a connection string too long for a file's name, which raised OSError."""
    setup = (
        "ATTACH 'md:shop' AS md; ATTACH 's3://bucket/shop.duckdb' AS s3; "
        f"ATTACH 'host=db password={'x' * 400}' AS pg (TYPE postgres)"
    )

    with warning_of_created_databases(setup):
        pass

    assert WARNING not in caplog.text


def test_a_database_created_before_database_setup_failed_is_warned_of(caplog: pytest.LogCaptureFixture) -> None:
    """E.g. reading a table the new database doesn't have."""
    with pytest.raises(duckdb.CatalogException):
        _attach("ATTACH 'shop.duckdb' AS shop; CREATE VIEW v AS SELECT * FROM shop.orders")

    assert f"{WARNING} 'shop.duckdb' in {Path.cwd()}" in caplog.text


def test_a_local_files_prefix_is_left_out(caplog: pytest.LogCaptureFixture) -> None:
    """E.g. sqlite:, whose extension creates the file as DuckDB does (not loaded here, which may need a download).

    In any case, and several, also of a path in double quotes.
    """
    with warning_of_created_databases(
        "ATTACH 'sqlite:shop.db' AS shop (TYPE sqlite); ATTACH 'ducklake:SQLITE:meta.db' AS lake; "
        'ATTACH DATABASE "DUCKDB:quoted.duckdb" AS quoted',
    ):
        for name in ("shop.db", "meta.db", "quoted.duckdb"):
            Path(name).touch()

    assert f"{WARNING} 'shop.db' in {Path.cwd()}" in caplog.text
    assert f"{WARNING} 'meta.db' in {Path.cwd()}" in caplog.text
    assert f"{WARNING} 'quoted.duckdb' in {Path.cwd()}" in caplog.text


def test_a_read_only_attach_of_a_missing_file_is_an_error(cwd: Path, caplog: pytest.LogCaptureFixture) -> None:
    """As the docs advise for a database only read: DuckDB names the path, and creates no file."""
    with pytest.raises(duckdb.IOException, match=r"shop\.duckdb"):
        _attach("ATTACH 'shop.duckdb' AS shop (READ_ONLY)")

    assert not (cwd / "shop.duckdb").exists()
    assert WARNING not in caplog.text


def test_a_masked_value_isnt_repeated(caplog: pytest.LogCaptureFixture) -> None:
    """A database_setup variable's value, e.g. from -dsv, is masked as elsewhere."""
    _attach("ATTACH 'secret-shop.duckdb' AS shop", ("secret",))

    assert f"{WARNING} '***-shop.duckdb'" in caplog.text


@pytest.mark.parametrize("value", ["sqlite:tenant-4711.db", "./tenant-4711.db"])
def test_a_masked_path_is_masked_as_it_is_shown(value: str, caplog: pytest.LogCaptureFixture) -> None:
    """Without its prefix and normalized (https://github.com/ottogroup/koality/issues/810)."""
    with warning_of_created_databases(f"ATTACH '{value}' AS shop", (value,)):
        Path(value.removeprefix("sqlite:")).touch()

    assert WARNING in caplog.text
    assert "tenant-4711" not in caplog.text


def test_the_executor_warns_of_a_database_its_setup_created(caplog: pytest.LogCaptureFixture) -> None:
    """Also for `koality validate --connect` and `explain --connect`, which create an executor."""
    config = Config.model_validate(
        {
            "name": "c",
            "database_setup": "ATTACH 'shop.duckdb' AS shop; CREATE TABLE shop.orders AS SELECT 1 AS id",
            "database_accessor": "shop",
            "check_bundles": [
                {
                    "name": "b",
                    "checks": [
                        {"check_type": "CountCheck", "table": "orders", "check_column": "*", "lower_threshold": 1},
                    ],
                },
            ],
        },
    )

    CheckExecutor(config).duckdb_client.close()

    assert f"{WARNING} 'shop.duckdb' in {Path.cwd()}" in caplog.text
