# Copyright (c) 2026 koality maintainers
"""Amazon Athena, attached through AWS's DuckDB `athena` extension (https://github.com/ottogroup/koality/issues/189).

Not tested against a real Athena workgroup yet: there's no Athena emulator, and the opt-in live tests
(`tests/live_athena/test_athena_live.py`) need an AWS account.
"""

from typing import ClassVar

from koality.backends.duckdb_catalog import DuckDBBackend
from koality.exceptions import DatabaseError
from koality.utils import split_catalog


class AthenaBackend(DuckDBBackend):
    """Reads Athena's catalog as the default backend does: Athena runs the extension's queries on its DuckDB engine.

    Athena is read-only, so a `result_table` or `keys_table` in its catalog is refused with a message that says so,
    before the extension's own error; one in another attached database (e.g. `results.main.dqm_results`) is written
    there as usual.
    """

    type: ClassVar[str] = "athena"

    def is_text(self, column: str) -> str | None:  # noqa: ARG002
        """Return None: a set with numbers is computed on fetched rows.

        Whether the extension evaluates DuckDB's `typeof` on its rows is untested
        (https://github.com/ottogroup/koality/issues/585).
        """
        return None

    def magnitude(self, value: str) -> str | None:  # noqa: ARG002
        """Return None, as `is_text`: whether the extension evaluates DuckDB's `typeof` is untested."""
        return None

    def write_problem(self, table: str) -> str | None:
        """Return that a table in Athena's catalog can't be written, as Athena is read-only; another's as DuckDB's."""
        catalog, _ = split_catalog(self.database_accessor, table)
        if catalog is None or catalog.lower() == self.database_accessor.lower():
            return (
                "Athena is read-only; point the table at another database attached in database_setup, as "
                "catalog.schema.table (e.g. results.main.dqm_results)"
            )
        return super().write_problem(table)

    def _target(self, table: str, what: str) -> str:
        """Return where `table` is written, unless it's in Athena's catalog, which is read-only."""
        if problem := self.write_problem(table):
            msg = f"Could not persist {what} to {table}: {problem}"
            raise DatabaseError(msg)
        return super()._target(table, what)
