# Copyright (c) 2026 koality maintainers
"""Module containing the actual check execution logic."""

import copy
import datetime as dt
import logging
import uuid
from collections import defaultdict
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import duckdb
from tqdm import tqdm

from koality import checks
from koality.adaptive import apply_adaptive_thresholds
from koality.backends import Backend, backend_for
from koality.checks import (
    CustomSqlCheck,
    DataQualityCheck,
    DriftCheck,
    DuplicateCheck,
    FreshnessCheck,
    IqrOutlierCheck,
    MatchRateCheck,
    RelCountChangeCheck,
    RollingValuesInSetCheck,
    SchemaCheck,
    staged_table_ref,
    validate_table_name,
)
from koality.exceptions import DatabaseError
from koality.extensions import connect, load_extensions
from koality.models import _CHECK_FIELDS_BY_TYPE, Config, DatabaseProvider
from koality.utils import (
    format_sql,
    identify_database_provider,
    split_table_name,
)

# Internal constants
_DATE_RANGE_TUPLE_SIZE = 2

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

# Check classes by check_type: every config model in `models.CHECK` names a class in `koality.checks`
CHECK_MAP: dict[str, type[DataQualityCheck]] = {name: getattr(checks, name) for name in _CHECK_FIELDS_BY_TYPE}


def _filter_key(filters: dict[str, dict[str, Any]]) -> frozenset:
    """Return `filters` as a hashable key; list values (IN / NOT IN) become tuples."""
    return frozenset(
        (name, frozenset((key, tuple(value) if isinstance(value, list) else value) for key, value in config.items()))
        for name, config in filters.items()
    )


def create_checks(config: Config, database_provider: DatabaseProvider | None = None) -> list[DataQualityCheck]:
    """Create the checks of all bundles of `config`, with their merged defaults; no database is needed.

    Raises:
        KoalityError: If a check's settings don't work together (e.g. a distinct count of `*`).

    """
    checks = []
    for check_bundle in config.check_bundles:
        for check_config in check_bundle.checks:
            check_factory = CHECK_MAP[check_config.check_type]
            check_kwargs = check_config.model_dump(exclude={"check_type"}, exclude_none=True)

            if check_config.check_type == "IqrOutlierCheck":
                check_kwargs.pop("lower_threshold", None)
                check_kwargs.pop("upper_threshold", None)

            check_kwargs["database_accessor"] = config.database_accessor
            check_kwargs["database_provider"] = database_provider
            check_kwargs["identifier_format"] = config.defaults.identifier_format
            check_kwargs["identifier_placeholder"] = config.defaults.identifier_placeholder
            checks.append(check_factory(**check_kwargs))
    return checks


def _filter_columns(filters: dict[str, dict[str, Any]], *, fetched: bool) -> set[str]:
    """Return the columns of `filters`; unless the data is fetched, a naming-only identifier filter isn't read."""
    return {
        _filter["column"]
        for _filter in filters.values()
        if "column" in _filter
        and (fetched or _filter.get("type") != "identifier" or _filter.get("value") not in (None, "*"))
    }


def _required_columns(check: DataQualityCheck, *, fetched: bool = True) -> dict[str, set[str]]:
    """Return the columns `check` reads from each of its source tables (check, filter, join and date columns).

    With `fetched`, the columns the executor fetches into memory (with a database_accessor); otherwise the
    columns the check's own query reads, which skips identifier filters without a concrete value. Fetched, `*`
    stands for all columns (a CustomSqlCheck without `columns`).
    """
    if isinstance(check, MatchRateCheck):
        left: set[str] = set(check.join_columns_left)
        # check_column is only read from the left table
        if check.check_column and check.check_column != "*":
            left.add(check.check_column)
        left.update(_filter_columns(check.filters_left, fetched=fetched))
        right: set[str] = set(check.join_columns_right)
        right.update(_filter_columns(check.filters_right, fetched=fetched))
        if check.left_table == check.right_table:
            return {check.left_table: left | right}
        return {check.left_table: left, check.right_table: right}

    if isinstance(check, (FreshnessCheck, SchemaCheck)):
        return {check.table: _staged_check_columns(check)}

    columns: set[str] = set()
    if isinstance(check, CustomSqlCheck):
        # Its check_column is only shown in the results; without `columns`, its SQL may read any column
        columns.update(check.columns or (["*"] if fetched else []))
    elif isinstance(check, DuplicateCheck) and check.check_columns:
        # Its check_column names the key's columns for the results
        columns.update(check.check_columns)
    elif check.check_column and check.check_column != "*":
        columns.add(check.check_column)
    columns.update(_filter_columns(check.filters, fetched=fetched))
    date_filter: dict[str, Any] | None = getattr(check, "date_filter", None)
    if date_filter and date_filter.get("column"):
        columns.add(date_filter["column"])
    return {check.table: columns}


def _staged_check_columns(check: FreshnessCheck | SchemaCheck) -> set[str]:
    """Return the columns a check whose source query is staged on its own reads (see `freshness_staging`)."""
    if isinstance(check, SchemaCheck):
        # Reads the table's column types (see `schema_staging`), no column; its filters only name the result
        return set()
    # Its own query (`source_query`) reads no naming-only identifier filters, and the date filter's column only
    # to bound the rows to its day
    filters = {name: spec for name, spec in check.filters.items() if spec.get("type") != "date"}
    columns = {check.check_column, *_filter_columns(filters, fetched=False)}
    if check.date_column:
        columns.add(check.date_column)
    return columns


def _top_level_column(column: str) -> str:
    """Return the lower-cased column that `column` names, e.g. `info` for the struct field `info.shop`."""
    try:
        return split_table_name(column)[0].lower()
    except ValueError:
        return column.split(".", maxsplit=1)[0].strip('"').lower()


def _date_window_days(check: DataQualityCheck) -> int:
    """Return how many days before its date a check also reads (its rolling window), 0 for a single day."""
    if isinstance(check, RelCountChangeCheck):
        return int(check.rolling_days)
    if isinstance(check, IqrOutlierCheck):
        return int(check.interval_days)
    if isinstance(check, DriftCheck):
        return check.reference_days
    if isinstance(check, RollingValuesInSetCheck):
        # RollingValuesInSetCheck currently uses a 14-day window
        return 14
    return 0


def data_requirements(checks: Iterable[DataQualityCheck]) -> defaultdict[str, defaultdict[str, set]]:
    """Aggregate the tables, columns and filter groups that `checks` read, which a run fetches into memory.

    Returns:
        A mapping of each table to its required "columns" and its unique "filters" groups (see `fetch_query`).

    """
    data_requirements = defaultdict(lambda: defaultdict(set))
    for check in checks:
        if isinstance(check, (FreshnessCheck, SchemaCheck)):
            # Fetches only its latest value (see `freshness_staging`) or its column types (`schema_staging`), not the
            # rows of its table
            continue
        for table, columns in _required_columns(check).items():
            data_requirements[table]["columns"].update(columns)
        # Skip synthetic JOIN table entries created for MatchRateCheck; handle left/right tables explicitly
        if isinstance(check, MatchRateCheck):
            # Store unique filter configurations for both tables
            filter_key_left = _filter_key(check.filters_left)
            filter_key_right = _filter_key(check.filters_right)
            data_requirements[check.left_table]["filters"].add(filter_key_left)
            data_requirements[check.right_table]["filters"].add(filter_key_right)
            continue

        table_name = check.table
        check_filters = check.filters
        date_filter: dict[str, Any] | None = getattr(check, "date_filter", None)

        if isinstance(check, IqrOutlierCheck):
            check_filters = {k: v for k, v in check.filters.items() if v.get("type") != "date"}

        # Store unique filter configurations for each table
        filter_key = _filter_key(check_filters)
        data_requirements[table_name]["filters"].add(filter_key)

        # For rolling-style checks we also need to ensure historic date ranges are fetched.
        # Add an explicit BETWEEN-style filter group so fetch_data_into_memory can restrict rows.
        if date_filter:
            date_col = date_filter.get("column")
            date_val = date_filter.get("value")
            if date_col and date_val is not None:
                window_days = _date_window_days(check)

                if window_days > 0:
                    # For hashability store the concrete date strings as tuple (start_iso, end_iso)
                    # compute actual ISO dates by naive arithmetic here (date_val is already ISO string)
                    try:
                        end_iso = str(date_val)
                        start_iso = (
                            (dt.datetime.fromisoformat(str(date_val)) - dt.timedelta(days=window_days))
                            .date()
                            .isoformat()
                        )
                    except (ValueError, TypeError):
                        start_iso = None
                        end_iso = str(date_val)

                    between_config = {
                        "column": date_col,
                        "operator": "BETWEEN",
                        "value": (start_iso, end_iso),
                        "type": "date",
                    }
                    data_requirements[table_name]["filters"].add(_filter_key({"__date_range__": between_config}))
    return data_requirements


def freshness_staging(checks: Iterable[DataQualityCheck]) -> dict[str, FreshnessCheck]:
    """Return a staged table name per distinct latest value the FreshnessChecks read, with a check that reads it.

    Each check's `staged_table` is set to its name; checks with the same query (table, column, filters and day) share
    one. The executor stages `check.source_query` of each, in the backend's SQL.
    """
    staging: dict[str, FreshnessCheck] = {}
    names: dict[str, str] = {}
    for check in checks:
        if isinstance(check, FreshnessCheck):
            name = names.setdefault(check.source_query(), f"koality_freshness_{len(names)}")
            staging.setdefault(name, check)
            check.staged_table = name
    return staging


def schema_staging(checks: Iterable[DataQualityCheck]) -> dict[str, SchemaCheck]:
    """Return a staged table name per table whose column types the SchemaChecks read, with a check that reads it.

    Each check's `staged_table` is set to its name; checks of the same table share one. The executor stages the
    table's `Backend.column_types` as rows of (column_name, column_type).
    """
    staging: dict[str, SchemaCheck] = {}
    names: dict[str, str] = {}
    for check in checks:
        if isinstance(check, SchemaCheck):
            name = names.setdefault(check.table, f"koality_schema_{len(names)}")
            staging.setdefault(name, check)
            check.staged_table = name
    return staging


def fetch_query(table: str, requirements: Mapping[str, set], backend: Backend) -> str:  # noqa: C901, PLR0912, PLR0915
    """Return the SELECT that fetches `table`'s required columns and rows from the source, in `backend`'s SQL.

    `requirements` is the table's entry of `data_requirements`: its filter groups are combined into one WHERE
    clause, which ORs the date conditions and ANDs them with the other filters.
    """
    # Use configured column names when building the SELECT list. For columns that
    # reference nested fields (e.g., "value.shopId") keep the configured expression
    # in the SELECT but alias it to the flattened in-memory column name ("shopId").
    # This preserves the configured prefix in the SELECT while ensuring checks can
    # reference the flattened column name when querying the in-memory table.
    raw_cols = sorted(set(requirements["columns"]))
    # All columns (e.g. for a CustomSqlCheck): a column named as well would be fetched twice, except a struct
    # field (fetched flattened) and a pseudo-column, which `*` leaves out (e.g. BigQuery's _PARTITIONTIME)
    if "*" in raw_cols:
        raw_cols = [
            "*",
            *(
                col
                for col in raw_cols
                if isinstance(col, str) and ("." in col or col.upper() in backend.pseudo_columns)
            ),
        ]
    if not raw_cols:
        columns = "*"
    else:
        seen_flats: dict[str, str] = {}
        select_parts: list[str] = []
        for col in raw_cols:
            if col == "*":
                select_parts.append("*")
                continue
            if isinstance(col, str) and "." in col:
                # Replace dots with underscores for deterministic aliasing
                # e.g., "value.shopId" becomes "value_shopId"
                flat = col.replace(".", "_")
                # Make flattened name unique if duplicate arises
                base = flat
                idx = 1
                while flat in seen_flats:
                    flat = f"{base}_{idx}"
                    idx += 1
                seen_flats[flat] = col
                select_parts.append(f"{col} AS {flat}")
            # Non-nested column, ensure uniqueness
            elif col in seen_flats:
                base = col
                idx = 1
                new_col = col
                while new_col in seen_flats:
                    new_col = f"{base}_{idx}"
                    idx += 1
                seen_flats[new_col] = col
                select_parts.append(f"{col} AS {new_col}")
            else:
                seen_flats[col] = col
                select_parts.append(col)
        columns = ", ".join(select_parts)

    # Combine all unique filter groups. Separate date filters from other filters.
    # All date-related conditions (BETWEEN ranges and date equality) should be ORed.
    # Non-date filters should be ANDed with the date conditions.
    date_filters_sql = set()
    other_filters_sql = set()

    for filter_group in requirements["filters"]:
        filter_dict = {}
        date_filter_dict = {}
        for item in filter_group:
            # Expect each item to be a (name, frozenset(cfg_items)) tuple
            if not (isinstance(item, tuple) and len(item) == _DATE_RANGE_TUPLE_SIZE):
                # Skip unexpected shapes
                continue
            name, cfg_items = item
            # Back to lists, the type filter values have everywhere else (e.g. in a backend's literals)
            cfg = {key: list(value) if isinstance(value, tuple) else value for key, value in cfg_items}
            if name == "__date_range__":
                col = str(cfg.get("column") or "")
                val = cfg.get("value")
                is_range = bool(col) and isinstance(val, list) and len(val) == _DATE_RANGE_TUPLE_SIZE
                if is_range and val[0]:
                    start_iso, end_iso = val
                    start, end = backend.date_literal(start_iso), backend.date_literal(end_iso)
                    cond = f"{backend.date_column(col)} BETWEEN {start} AND {end}"
                    date_filters_sql.add(f"({cond})")
                elif is_range:
                    cond = f"{backend.date_column(col)} <= {backend.date_literal(val[1])}"
                    date_filters_sql.add(f"({cond})")
                # date_range handled; continue to next group
                continue
            # Separate date-type filters from other filters
            if cfg.get("type") == "date":
                date_filter_dict[name] = dict(cfg)
            else:
                filter_dict[name] = dict(cfg)

        # Process date filters separately and add to date_filters_sql
        if date_filter_dict:
            where_clause = DataQualityCheck.assemble_where_statement(
                date_filter_dict,
                strip_dotted_columns=False,
                dialect=backend,
            )
            if where_clause.strip().startswith("WHERE"):
                conditions = where_clause.strip()[len("WHERE") :].strip()
                if conditions:
                    date_filters_sql.add(f"({conditions})")

        # Process non-date filters
        if filter_dict:
            # When fetching from the source DB, preserve dotted column expressions
            # (e.g., "value.shopId") in the WHERE so the source provider sees the
            # original column reference. The assemble_where_statement default strips
            # dotted prefixes; pass strip_dotted_columns=False here to keep them.
            where_clause = DataQualityCheck.assemble_where_statement(
                filter_dict,
                strip_dotted_columns=False,
                dialect=backend,
            )
            if where_clause.strip().startswith("WHERE"):
                conditions = where_clause.strip()[len("WHERE") :].strip()
                if conditions:
                    other_filters_sql.add(f"({conditions})")

    # Build final WHERE clause: OR all date filters together, AND with other filters.
    final_where_clause = ""
    if date_filters_sql and other_filters_sql:
        date_part = " OR ".join(sorted(date_filters_sql))
        other_part = " OR ".join(sorted(other_filters_sql))
        final_where_clause = f"WHERE ({date_part}) AND ({other_part})"
    elif date_filters_sql:
        final_where_clause = "WHERE " + " OR ".join(sorted(date_filters_sql))
    elif other_filters_sql:
        final_where_clause = "WHERE " + " OR ".join(sorted(other_filters_sql))
    return f"""
            SELECT {columns}
            FROM {backend.table_ref(table)}
            {final_where_clause}
            """  # noqa: S608


class CheckExecutor:
    """Provide all the logic to actually run checks.

    Contains methods to execute checks, to create the failed checks log,
    and to export DQM results to a database table.

    Args:
        config: Koality configuration object
        duckdb_client: DuckDB client for interacting with DuckDB (optional).
            If not provided, an in-memory connection will be created, with the config's `extensions` loaded
            and its `database_setup` run; a provided client is used as it is.
        verbose: Whether to log each check's query (default: the config's `defaults.verbose`).
        send_alerts: Whether a run sends the config's `alerts` (see `koality.alerts`), e.g. False for a trial run.

    """

    def __init__(
        self,
        config: Config,
        duckdb_client: duckdb.DuckDBPyConnection | None = None,
        verbose: bool | None = None,  # noqa: FBT001
        *,
        send_alerts: bool = True,
        **kwargs: object,
    ) -> None:
        """Initialize the check executor with configuration and optional DuckDB client."""
        self.send_alerts = send_alerts
        self.verbose = config.defaults.verbose if verbose is None else verbose
        if self.verbose:
            log.setLevel(logging.DEBUG)
        self.config = config
        # Checked before connecting, since it needs no database
        self.result_table = self.config.defaults.result_table
        if self.result_table is not None:
            validate_table_name(self.result_table, "result_table")
        # A connection created here only lives as long as the executor, so in-memory results would be lost
        self._owns_connection = duckdb_client is None
        self.duckdb_client = duckdb_client if duckdb_client is not None else connect(self.config.extension_directory)
        self.database_provider = None
        try:
            if self._owns_connection:
                load_extensions(self.duckdb_client, self.config.extensions)
                self.duckdb_client.query(self.config.database_setup)
            if self.config.database_accessor:
                self.database_provider = identify_database_provider(self.duckdb_client, self.config.database_accessor)
        except BaseException:
            # Nobody gets the executor, so its own connection would stay open
            if self._owns_connection:
                self.duckdb_client.close()
            raise
        self._backend: Backend | None = None
        self._backend_key: tuple = ()
        self._backend_assigned = False

        self.kwargs = kwargs

        self.checks: list[DataQualityCheck] = []
        self.check_failed = False
        self.check_errored = False

        self.jobs_: list = []

        self.result_dicts: list[dict] = []
        self.persist_results = self.config.defaults.persist_results
        self.log_path = self.config.defaults.log_path

        self._data_existence_cache: dict[tuple, dict] = {}
        # Unique per executor, so it never collides with user catalogs or concurrent executors
        self.staging_catalog = f"koality_stage_{uuid.uuid4().hex}"

    @property
    def backend(self) -> Backend:
        """The backend that reads source tables and writes results for the attached database.

        It follows `duckdb_client`, `database_provider` and `config.database_accessor`, so it is rebuilt if any
        of them changes, unless a backend was assigned explicitly.
        """
        backend = self._backend
        if backend is not None and self._backend_assigned:
            return backend
        # Compared with what the backend was built from, not its attributes, which a backend may normalize;
        # the provider is copied, so changing it in place (e.g. its type) also rebuilds the backend
        provider = self.database_provider
        key = (self.duckdb_client, self.config.database_accessor, copy.copy(provider))
        if backend is None or self._backend_key != key:
            backend = backend_for(
                self.duckdb_client,
                self.config.database_accessor,
                provider,
                owns_connection=self._owns_connection,
            )
            self._backend = backend
            self._backend_key = key
        return backend

    @backend.setter
    def backend(self, backend: Backend) -> None:
        self._backend = backend
        self._backend_assigned = True

    @staticmethod
    def aggregate_values(value_list: list[str]) -> str:
        """Join a list of values into a comma-separated, sorted, deduplicated string."""
        return ", ".join(sorted(set(value_list)))

    @staticmethod
    def _get_dataset_cache_key(check_instance: DataQualityCheck) -> tuple:
        """Generate a unique cache key for data existence checks.

        The cache key is based on attributes that uniquely identify a dataset:
        - table name
        - database_accessor
        - date from date_filter (if present)
        - filters that affect data existence

        Args:
            check_instance: The check instance to generate a cache key for

        Returns:
            A hashable tuple representing the unique dataset identifier

        """
        # Get the table name
        table = check_instance.table

        # Get database accessor
        database_accessor = check_instance.database_accessor or ""

        # Get date from date_filter
        date_value = None
        if check_instance.date_filter:
            date_value = check_instance.date_filter.get("value")

        # Convert filters dict to a frozenset for hashability
        # We only need filters that affect data existence (all of them)
        filters_items = []
        if check_instance.filters:
            for filter_name, filter_config in sorted(check_instance.filters.items()):
                # Create a hashable representation of each filter
                filter_tuple = (
                    filter_name,
                    filter_config.get("column"),
                    str(filter_config.get("value")),
                    filter_config.get("operator"),
                    filter_config.get("type"),
                )
                filters_items.append(filter_tuple)

        # Special handling for MatchRateCheck which has table-specific filters
        # These are used in the data existence query and must be part of the cache key
        if isinstance(check_instance, MatchRateCheck):
            # Add left table filters
            for filter_name, filter_config in sorted(check_instance.filters_left.items()):
                filter_tuple = (
                    f"left_{filter_name}",
                    filter_config.get("column"),
                    str(filter_config.get("value")),
                    filter_config.get("operator"),
                    filter_config.get("type"),
                )
                filters_items.append(filter_tuple)

            # Add right table filters
            for filter_name, filter_config in sorted(check_instance.filters_right.items()):
                filter_tuple = (
                    f"right_{filter_name}",
                    filter_config.get("column"),
                    str(filter_config.get("value")),
                    filter_config.get("operator"),
                    filter_config.get("type"),
                )
                filters_items.append(filter_tuple)

        filters_key = frozenset(filters_items)

        # Checks such as IqrOutlierCheck run their own data-exists query, so it must be part of the key
        return table, database_accessor, date_value, filters_key, check_instance.assemble_data_exists_query()

    def get_data_requirements(self) -> defaultdict[str, defaultdict[str, set]]:
        """Aggregate the data requirements of all checks (see `data_requirements`)."""
        return data_requirements(self.checks)

    def fetch_data_into_memory(self, data_requirements: defaultdict[str, defaultdict[str, set]]) -> None:
        """Fetch all required data into DuckDB memory before executing checks.

        This method aggregates all data requirements (tables, columns, filters) from the checks,
        constructs efficient bulk-SELECT queries, and executes them to populate in-memory DuckDB tables.
        This avoids executing a separate query for each check.

        Data is written to this executor's own in-memory staging catalog, never to
        the session's default catalog, so source tables are not modified.
        """
        try:
            # READ_WRITE allows staging even when the session itself is read-only
            self.duckdb_client.sql(f"ATTACH IF NOT EXISTS ':memory:' AS \"{self.staging_catalog}\" (READ_WRITE)")
        except duckdb.Error as e:
            msg = f"Could not attach staging catalog {self.staging_catalog}"
            raise DatabaseError(msg) from e
        backend = self.backend
        for table, requirements in data_requirements.items():
            try:
                select_query = fetch_query(table, requirements, backend)
                if self.verbose:
                    log.debug("Fetching data for table %s\nQuery:\n%s", table, format_sql(select_query))
                # Execute the query to get the data as a DuckDB relation
                relation = backend.query(select_query)
                # Create a table in the staging catalog from the relation
                staged_table = staged_table_ref(self.staging_catalog, table)
                self.duckdb_client.sql(f"CREATE OR REPLACE TABLE {staged_table} AS SELECT * FROM relation")  # noqa: S608
                msg = f"Successfully loaded data for table {table} into memory."
                log.info(msg)
            except duckdb.Error as e:
                msg = f"Failed to load data for table {table}"
                log.exception(msg)
                # Decide if we should raise the error or continue
                raise DatabaseError(msg) from e

        for staged, check in freshness_staging(self.checks).items():
            try:
                select_query = check.source_query(backend, backend.table_ref(check.table))
                if self.verbose:
                    log.debug("Fetching the latest value for %s\nQuery:\n%s", staged, format_sql(select_query))
                relation = backend.query(select_query)  # noqa: F841
                staged_table = staged_table_ref(self.staging_catalog, staged)
                self.duckdb_client.sql(f"CREATE OR REPLACE TABLE {staged_table} AS SELECT * FROM relation")  # noqa: S608
            except duckdb.Error as e:
                msg = f"Failed to load the latest value for {staged}"
                log.exception(msg)
                raise DatabaseError(msg) from e

        self._stage_column_types(backend)

        for check in self.checks:
            check.staging_catalog = self.staging_catalog

    def _stage_column_types(self, backend: Backend) -> None:
        """Stage the column types of each table the SchemaChecks read (see `schema_staging`)."""
        for staged, check in schema_staging(self.checks).items():
            staged_table = staged_table_ref(self.staging_catalog, staged)
            try:
                types = backend.column_types(check.table)
                self.duckdb_client.execute(
                    f"CREATE OR REPLACE TABLE {staged_table} (column_name VARCHAR, column_type VARCHAR)",
                )
                # executemany rejects an empty list, e.g. a backend's column_types of a table without columns
                if types:
                    self.duckdb_client.executemany(f"INSERT INTO {staged_table} VALUES (?, ?)", list(types.items()))  # noqa: S608
            except (duckdb.Error, DatabaseError) as e:
                msg = f"Failed to load the column types of {check.table}"
                log.exception(msg)
                raise DatabaseError(msg) from e

    def _detach_staging_catalog(self) -> None:
        """Free staged data once checks have run."""
        for check in self.checks:
            check.staging_catalog = None
        try:
            self.duckdb_client.sql(f'DETACH DATABASE IF EXISTS "{self.staging_catalog}"')
        except duckdb.Error:
            # Must not mask an error raised while fetching or running checks
            log.warning("Could not detach staging catalog %s", self.staging_catalog, exc_info=True)

    def _instantiate_checks(self) -> list[DataQualityCheck]:
        """Create the checks of all bundles, with their merged defaults and the executor's settings."""
        return create_checks(self.config, self.database_provider)

    def find_missing_columns(self) -> list[str]:
        """Return a problem for each source table or column the checks read that the database doesn't have.

        Every check's check, filter, join and date columns are looked up in its tables through the backend
        (`Backend.columns`), and each problem names the bundle, the check (its index in the bundle) and the
        table or column, so all of them can be reported at once. Names are compared case-insensitively; for a
        struct field such as `info.shop`, only the column (`info`) is looked up.
        """
        labels = [
            f"bundle '{bundle.name}', check {index} ({check.check_type})"
            for bundle in self.config.check_bundles
            for index, check in enumerate(bundle.checks)
        ]
        tables: dict[str, set[str] | str] = {}
        problems = []
        fetched = bool(self.config.database_accessor)
        for label, check in zip(labels, self._instantiate_checks(), strict=True):
            for table, columns in _required_columns(check, fetched=fetched).items():
                if table not in tables:
                    try:
                        tables[table] = {column.lower() for column in self.backend.columns(table)}
                    except (duckdb.Error, DatabaseError) as e:
                        cause = f": {e.__cause__}" if isinstance(e, DatabaseError) and e.__cause__ else ""
                        tables[table] = (f"{e}{cause}".splitlines() or [type(e).__name__])[0]
                available = tables[table]
                if isinstance(available, str):
                    problems.append(f"{label}: table '{table}' can't be read: {available}")
                    continue
                problems.extend(
                    f"{label}: column '{column}' not found in table '{table}'"
                    for column in sorted(columns)
                    if column != "*" and _top_level_column(column) not in available
                )
        return problems

    def execute_checks(self) -> None:
        """Instantiate and execute all checks.

        When walking through the different checks, parameters are updated using global
        defaults, check defaults of bundles, and a check's parameters. Check results
        are stored in a results dict for further processing.
        """
        self.checks.extend(self._instantiate_checks())
        if self.result_table is not None:
            apply_adaptive_thresholds(self.checks, self.backend, self.result_table)

        # Now, fetch all data into memory if using a database accessor
        # this is required so that we can run all checks against the in-memory data and rely solely on
        # DuckDB functionality like regexp_matches and others
        try:
            if self.config.database_accessor:
                data_requirements = self.get_data_requirements()
                self.fetch_data_into_memory(data_requirements)

            # Then, execute the checks against the in-memory data
            results = self._run_checks()
        finally:
            self._detach_staging_catalog()

        self.check_errored = any(check.status == "ERROR" for check in self.checks)
        self.check_failed = self.check_errored or any(check.status == "FAIL" for check in self.checks)

        self.result_dicts = results

    def _run_checks(self) -> list[dict]:
        """Run all instantiated checks against the in-memory data and return their results."""
        results = []
        for check_instance in tqdm(self.checks, desc="Executing checks", unit="check"):
            # From now on, we query the in-memory DB, so we don't need the accessor
            cache_key = self._get_dataset_cache_key(check_instance)
            if cache_key not in self._data_existence_cache:
                data_check_result = check_instance.data_check(self.duckdb_client)
                self._data_existence_cache[cache_key] = data_check_result
            else:
                data_check_result = self._data_existence_cache[cache_key]
                if data_check_result:
                    # Same missing data as the check that filled the cache
                    check_instance.status = "FAIL"

            if data_check_result:
                results.append(data_check_result)
            else:
                if self.verbose:
                    log.debug("Check: %s\nQuery:\n%s", check_instance, format_sql(check_instance.query))
                results.append(check_instance.check(self.duckdb_client))
        return results

    def _aggregate_checks_msgs(self, msg_list: list[str]) -> list[str]:
        """Aggregate a list of (failure) check messages.

        If data tables to be checked do not contain any data, a specific failure
        will be created. As a larger number of such failures can be created (for
        different checks or for different shop IDs), we aggregate missing data
        failures, grouping them by table and date and joining all distinct shop
        IDs to a comma-separated list.

        Args:
            msg_list: A list of failure messages.

        Returns:
            A list of failure messages with aggregated missing data messages.

        """
        # Other messages to be left untouched
        msgs_other = [msg for msg in msg_list if not msg.startswith("No data")]

        # Missing data messages to be aggregated
        msgs_no_data = [msg for msg in msg_list if msg.startswith("No data")]

        # Group and aggregate messages
        grouped_data = {}
        expected_parts_count = 2
        for msg in msgs_no_data:
            parts = msg.split(":", 1)
            if len(parts) == expected_parts_count:
                table_part = parts[0]
                identifier = parts[1].strip()
                if table_part not in grouped_data:
                    grouped_data[table_part] = []
                grouped_data[table_part].append(identifier)

        msgs_no_data = [
            f"{table_part}: {self.aggregate_values(identifiers)}" for table_part, identifiers in grouped_data.items()
        ]

        return msgs_no_data + msgs_other

    def _aggregate_result_dicts(self, result_dicts: list[dict]) -> list[dict]:
        """Aggregate a list of check result dicts.

        If data tables to be checked do not contain any data, a specific failure
        will be created. As a larger number of such failures can be created (for
        different checks or for different identifiers), we aggregate missing data
        failures, grouping them by table and date and joining all distinct identifiers
        to a comma-separated list.

        Args:
            result_dicts: A list of check result dicts.

        Returns:
            A list of check result dicts with aggregated missing data results.

        """
        # Other results to be left untouched
        result_other = [
            result for result in result_dicts if result["METRIC_NAME"] not in ("data_exists", "table_exists")
        ]

        # Missing data results to be aggregated (includes table_exists)
        result_no_data = [result for result in result_dicts if result["METRIC_NAME"] in ("data_exists", "table_exists")]

        # Group and aggregate messages
        if not result_no_data:
            return result_other

        # Get identifier column name from the first result
        identifier_column = self.checks[0].identifier_column if self.checks else "IDENTIFIER"

        grouped_data = {}
        for result in result_no_data:
            key = (result["DATE"], result["METRIC_NAME"], result["TABLE"])
            if key not in grouped_data:
                grouped_data[key] = {
                    "DATE": result["DATE"],
                    "METRIC_NAME": result["METRIC_NAME"],
                    "TABLE": result["TABLE"],
                    "_identifier_values": [],
                }
            grouped_data[key]["_identifier_values"].append(result[identifier_column])

        result_no_data = [
            {
                "DATE": value["DATE"],
                "METRIC_NAME": value["METRIC_NAME"],
                "TABLE": value["TABLE"],
                identifier_column: self.aggregate_values(value["_identifier_values"]),
                "COLUMN": None,
                "VALUE": None,
                "LOWER_THRESHOLD": None,
                "UPPER_THRESHOLD": None,
                "RESULT": "FAIL",
            }
            for value in grouped_data.values()
        ]

        return result_no_data + result_other

    def get_failed_checks_msg(self) -> str:
        """Get an aggregated message for all failed checks.

        Uses the message attribute of all checks and aggregates it.

        Returns:
            Aggregated, sorted, newline separated messages of failed checks.

        """
        failed_checks_msgs = [check.message for check in self.checks if check.message]
        failed_checks_msgs = self._aggregate_checks_msgs(failed_checks_msgs)
        failed_checks_msgs.sort()

        return "\n".join(failed_checks_msgs)

    def load_to_database(self) -> None:
        """Append koality's DQM results to `result_table`.

        The backend of the attached database writes them (see `koality.backends`): for DuckDB-attached
        databases, `result_table` is created if needed and resolved like a check's `table`; for BigQuery,
        it is written through BigQuery itself.
        """
        result_table = self.result_table
        if result_table is None:
            log.info("result_table is None. Results were not persisted.")
            return

        if len(self.result_dicts) == 0:
            log.info("No entries in results from checks, so no results were persisted.")
            return

        # Get the identifier column name from the first check (all checks have the same column name)
        identifier_column = self.checks[0].identifier_column if self.checks else "IDENTIFIER"
        rows = self._aggregate_result_dicts(self.result_dicts)
        now = dt.datetime.now(tz=dt.UTC)

        target = self.backend.write_results(result_table, rows, identifier_column, now)
        log.info("%d entries were persisted to %s", len(rows), target)

    def __call__(self) -> list[dict]:
        """Run the checks: the same as `run()`, which reads better; kept so that existing code keeps working."""
        return self.run()

    def run(self) -> list[dict]:
        """Execute all checks, send the config's alerts, persist the results and write the log; return the results.

        Examples:
            >>> results = CheckExecutor(config).run()  # doctest: +SKIP

        """
        # Imported here: koality.alerts uses koality.report, which imports this module
        from koality.alerts import send_alerts, send_run_error_alerts  # noqa: PLC0415

        try:
            self.execute_checks()
        except Exception as e:
            # DuckDB's interruption (Ctrl+C, or connection.interrupt(), which loading data wraps) isn't an error to
            # alert about
            interrupted = (isinstance(e, RuntimeError) and str(e) == "Query interrupted") or any(
                isinstance(error, duckdb.InterruptException) for error in (e, e.__cause__)
            )
            if self.send_alerts and not interrupted:
                try:
                    send_run_error_alerts(self.config, e)
                except Exception:
                    log.exception("Could not send the alerts")
            raise
        log.info("Ran %d checks", len(self.checks))
        # Before persisting the results, so that an alert goes out even if that fails
        if self.send_alerts:
            try:
                send_alerts(self)
            except Exception:
                # An alert never changes the run's result
                log.exception("Could not send the alerts")

        if self.check_failed:
            log.info(self.get_failed_checks_msg())

        if self.persist_results:
            self.load_to_database()

        if self.log_path:
            failed_checks_msg = self.get_failed_checks_msg()
            if not failed_checks_msg:
                log.info("No failed checks, so no log file was written.")
            else:
                with Path(self.log_path).open("w", encoding="utf-8") as file:
                    file.write(failed_checks_msg)
                log.info("DQM outputs were written to %s", self.log_path)

        return self.result_dicts
