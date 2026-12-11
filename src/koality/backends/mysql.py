# Copyright (c) 2026 koality maintainers
"""MySQL and MariaDB, attached through DuckDB's `mysql` extension (https://github.com/ottogroup/koality/issues/447)."""

import math
from typing import ClassVar

from koality.backends.duckdb_catalog import DuckDBBackend
from koality.utils import split_catalog


class MySQLBackend(DuckDBBackend):
    """Reads and writes MySQL's catalog as the default backend does, but for the infinity MySQL can't store.

    An open threshold (-inf or inf) of a result written to a table in MySQL's catalog is stored as NULL, as MySQL's
    DOUBLE has no infinity (the extension writes it as `inf`, which MySQL rejects).
    """

    type: ClassVar[str] = "mysql"

    def write_value(self, table: str, value: object) -> object:
        """Return `value` as written to `table`: an infinite or NaN number as NULL in MySQL's catalog."""
        catalog, _ = split_catalog(self.database_accessor, table)
        in_mysql = catalog is None or catalog.lower() == self.database_accessor.lower()
        if in_mysql and isinstance(value, float) and not math.isfinite(value):
            return None
        return value
