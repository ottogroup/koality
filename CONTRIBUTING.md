# Contributing to Koality

Thank you for your interest in contributing to Koality! We welcome contributions from the community.

## Code of Conduct

This project adheres to the [Contributor Covenant Code of Conduct](CODE_OF_CONDUCT.md). By participating, you are expected to uphold this code. Please report unacceptable behavior to pit@ottogroup.com.

## How to Contribute

### Reporting Bugs

If you find a bug, please [open an issue](https://github.com/ottogroup/koality/issues) with:

- A clear, descriptive title
- Steps to reproduce the issue
- Expected vs. actual behavior
- Your environment (Python version, OS, koality version)

### Suggesting Features

Feature suggestions are welcome! Please [open an issue](https://github.com/ottogroup/koality/issues) describing:

- The problem you're trying to solve
- Your proposed solution
- Any alternatives you've considered

### Submitting Pull Requests

1. **Fork the repository** and create your branch from `main`
2. **Set up your development environment** (see below)
3. **Make your changes** and ensure tests pass
4. **Submit a pull request** with a clear description of your changes

## Development Setup

### Prerequisites

- Python 3.12 or higher
- [uv](https://docs.astral.sh/uv/) (recommended) or pip

### Installation

```bash
# Clone your fork
git clone https://github.com/YOUR_USERNAME/koality.git
cd koality

# Create a virtual environment and install dependencies
uv sync --group dev

# Also install the docs tools (Zensical needs a regular, not free-threaded, CPython such as 3.13)
uv sync --group dev --group docs

# Or with pip
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -e . --group dev --group docs  # pip >= 25.1
```

### Running Tests

`poe test`, `poe test_unit` and `poe test_integration` run on a worker per CPU
([pytest-xdist](https://pytest-xdist.readthedocs.io/)'s `-n auto`); add `-n 0` to run
them serially, e.g. to debug a test (`poe test -n 0 --pdb`).

```bash
# Run all tests
poe test

# Run unit tests only
poe test_unit

# Run integration tests only
poe test_integration

# Run all tests with line and branch coverage (fails below the 85% set in pyproject.toml;
# CI additionally runs the live BigQuery tests, so its coverage is a little higher)
pytest -n auto --cov=koality --cov-report=term-missing tests/
```

Codecov checks pull requests against an 85% project target and an 80% target for
the changed lines.

#### Contract Suite Against Emulated Services (opt-in)

`tests/integration/test_backend_contract.py` runs every check type on every
backend. Besides the local backends, it covers backends that need a service,
emulated in Docker containers that [testcontainers](https://testcontainers.com/)
starts and removes for the test session:

| Backend | Emulation |
|---|---|
| Postgres | `postgres` image, attached with DuckDB's `postgres` extension; results are also written to it |
| MySQL, MariaDB | `mysql` and `mariadb` images, attached with DuckDB's `mysql` extension; results are also written to them |
| SQL Server | `mssql/server` image (`azure-sql-edge` on arm64, where SQL Server's amd64-only image doesn't run), attached with the community `mssql` extension; results and failing keys are also written to it |
| ClickHouse | `clickhouse/clickhouse-server` image, attached with the community `clickhouse_scanner` extension; results and failing keys are also written to it |
| Oracle | `gvenzl/oracle-free` image, attached with the community `oracle_scanner` extension and, if `OCI_LIB_DIR` is the directory of [Oracle Instant Client](https://www.oracle.com/database/technologies/instant-client/), with the community `oracle` extension; results and failing keys are also written to it. Skipped where Docker has less than 3 GB of memory, as Colima by default (`colima start --memory 4`) |
| Parquet and CSV files on S3 | [moto](https://docs.getmoto.org/) server, read with `httpfs` |
| Parquet files on Azure Blob Storage | Azurite, Azure's storage emulator, read with the `azure` extension |
| Parquet files on Google Cloud Storage | [`fsouza/fake-gcs-server`](https://github.com/fsouza/fake-gcs-server), read with `httpfs` (as its HTTP proxy, since it serves only `storage.googleapis.com`'s requests) |
| Iceberg | `apache/iceberg-rest-fixture` with its warehouse on moto, attached with the `iceberg` extension; results are also written to it |
| BigQuery | [`goccy/bigquery-emulator`](https://github.com/goccy/bigquery-emulator), attached with the `bigquery` extension |
| Unity Catalog | `unitycatalog/unitycatalog` (OSS) with its managed storage in a local directory, attached with the `unity_catalog` extension; results are also written to it |

These tests are marked `services` and excluded from `poe test`. They need Docker
and the `services` dependency group:

```bash
uv sync --group services
poe test_services  # sets KOALITY_SERVICES=1, without which the tests are skipped
```

With [Colima](https://github.com/abiosoft/colima) instead of Docker Desktop, point
testcontainers at Colima's socket first:

```bash
export DOCKER_HOST="unix://$HOME/.colima/default/docker.sock"
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
```

These are emulators, not the real services: they check the SQL koality writes and
the DuckDB extensions it goes through, not every behaviour of the service. Only
Postgres, MySQL, MariaDB, SQL Server, ClickHouse and Oracle are real databases (Azure SQL Edge, a discontinued edition of SQL
Server, stands in for SQL Server on arm64); moto is a community S3 mock, the Iceberg image is
the Iceberg project's REST catalog test fixture, and the BigQuery emulator is a
community project (Google has none). For BigQuery, the live tests below remain the
authoritative check. The images are pinned in the test module. The BigQuery emulator serves the Storage
Read API without TLS, which the `bigquery` extension does not support, so these
tests read results through the REST API (`BigQueryBackend.query_options`). CI runs
the suite in the `Tests` workflow's "Contract suite against emulated services" job.

#### Live BigQuery Tests (opt-in)

`tests/live/` contains tests that run against a real BigQuery project instead
of DuckDB's in-memory engine. They are excluded from `poe test` and skipped
automatically unless explicitly enabled, since they require real GCP
credentials, a fixture table, and may incur BigQuery costs.

To run them locally, authenticate with [Application Default
Credentials](https://cloud.google.com/docs/authentication/application-default-credentials)
(e.g. `gcloud auth application-default login`, or a Workload Identity
Federation-derived credential), then:

```bash
export KOALITY_BIGQUERY_LIVE=1
export KOALITY_BIGQUERY_PROJECT=my-gcp-project
export KOALITY_BIGQUERY_DATASET=my_dataset
export KOALITY_BIGQUERY_TABLE=my_table
export KOALITY_BIGQUERY_COLUMN=my_column

poe test_bigquery_live
```

In CI, this suite runs as part of the `Tests` workflow (single `ubuntu-latest`
+ Python 3.15 leg only, to avoid running it 5x per push across the full OS/
Python matrix) and the `Coverage` workflow, authenticating through Workload
Identity Federation rather than a static service account key. Pull requests from
forks, and Dependabot's, get no repository secrets, so both workflows skip the
live tests there (with a notice in the log); the rest of the suite still runs, and
its coverage alone stays above the threshold. Codecov's patch check can then count
lines only the live tests reach (e.g. in the BigQuery backend) as uncovered. The merge
queue always runs the live tests, and so does a manual run, so a missing secret fails
it. Its push to `main` skips them: they passed on the same commit in the queue.

#### Live Amazon Athena tests

`tests/live_athena/` checks koality against a real Athena workgroup through AWS's DuckDB `athena` extension: that it
installs and attaches, that the checks' values are the same with `aggregate_at_source`, that results go to another
database (Athena is read-only), and `explain`/`validate --connect`. **They have never been run**: there's no Athena
emulator, and the project has no AWS account, so CI doesn't run them. With access to a workgroup, run them with
credentials from the AWS credential chain (e.g. after `aws sso login`) and report the result in
[#189](https://github.com/ottogroup/koality/issues/189):

```bash
KOALITY_ATHENA_LIVE=1 KOALITY_ATHENA_REGION=eu-central-1 KOALITY_ATHENA_WORKGROUP=primary \
KOALITY_ATHENA_DATABASE=my_db KOALITY_ATHENA_TABLE=orders KOALITY_ATHENA_COLUMN=amount \
KOALITY_ATHENA_DATE_COLUMN=order_date KOALITY_ATHENA_DATE=2024-01-31 poe test_athena_live
```

#### Live Snowflake tests

`tests/live_snowflake/` checks koality against a real Snowflake account through the community `snowflake` extension:
that it installs and attaches with a secret, that the checks' values are the same with `aggregate_at_source`, that
results are written to Snowflake and read back, and that `validate --connect` finds the columns in
`INFORMATION_SCHEMA`. **They have never been run**: there's no Snowflake emulator, and the project has no Snowflake
account, so CI doesn't run them. With an account, install the ADBC Snowflake driver (see
[Snowflake](docs/databases/snowflake.md#setup)), run them with a password (`KOALITY_SNOWFLAKE_PASSWORD`) or a key pair
as below, and report the result in [#448](https://github.com/ottogroup/koality/issues/448):

```bash
KOALITY_SNOWFLAKE_LIVE=1 KOALITY_SNOWFLAKE_ACCOUNT=myorg-myaccount KOALITY_SNOWFLAKE_USER=KOALITY \
KOALITY_SNOWFLAKE_PRIVATE_KEY_FILE=~/.ssh/snowflake_key.p8 KOALITY_SNOWFLAKE_WAREHOUSE=COMPUTE_WH \
KOALITY_SNOWFLAKE_DATABASE=ANALYTICS KOALITY_SNOWFLAKE_TABLE=SALES.ORDERS KOALITY_SNOWFLAKE_COLUMN=AMOUNT \
KOALITY_SNOWFLAKE_DATE_COLUMN=ORDER_DATE KOALITY_SNOWFLAKE_DATE=2024-01-31 \
KOALITY_SNOWFLAKE_RESULTS_SCHEMA=DQ poe test_snowflake_live
```

With `KOALITY_SNOWFLAKE_RESULTS_SCHEMA`, they also check which day a `TIMESTAMP_LTZ` or `TIMESTAMP_TZ` value belongs to
(expected to fail, see [#574](https://github.com/ottogroup/koality/issues/574)): please report whether it fails.

#### Live Amazon Redshift tests

`tests/live_redshift/` checks koality against a real Redshift Serverless workgroup or provisioned cluster through AWS's
DuckDB `redshift` extension: that it installs and attaches, that the backend's Redshift SQL runs there (the fetch
query's literals, a `FreshnessCheck`'s source query), that results are written to Redshift and read back, and that
`validate --connect` finds the columns in `SVV_ALL_COLUMNS`. **They have never been run**: there's no Redshift emulator,
and the project has no AWS account, so CI doesn't run them. With a workgroup (or `KOALITY_REDSHIFT_CLUSTER` for a
cluster), run them with credentials from the AWS credential chain and report the result in
[#567](https://github.com/ottogroup/koality/issues/567):

```bash
KOALITY_REDSHIFT_LIVE=1 KOALITY_REDSHIFT_REGION=eu-central-1 KOALITY_REDSHIFT_WORKGROUP=analytics \
KOALITY_REDSHIFT_ACCOUNT_ID=123456789012 KOALITY_REDSHIFT_DATABASE=dev KOALITY_REDSHIFT_TABLE=sales.orders \
KOALITY_REDSHIFT_COLUMN=amount KOALITY_REDSHIFT_DATE_COLUMN=order_date KOALITY_REDSHIFT_DATE=2024-01-31 \
KOALITY_REDSHIFT_RESULTS_SCHEMA=dq poe test_redshift_live
```

#### Live Databricks tests

`tests/live_databricks/` checks koality against a real Databricks SQL warehouse through the community `databricks`
extension: that it installs and attaches a catalog, that the default backend reads it with the fetch query's date
filter sent to the warehouse, that the checks' values are the same with `aggregate_at_source`, that results are
written to the catalog and read back, and that `validate --connect` finds the columns. **They have never been run**:
there's no Databricks emulator, and the project has no workspace, so CI doesn't run them. With a SQL warehouse, run
them with a personal access token (or `KOALITY_DATABRICKS_CLIENT_ID` and `KOALITY_DATABRICKS_CLIENT_SECRET`) and report
the result in [#572](https://github.com/ottogroup/koality/issues/572):

```bash
KOALITY_DATABRICKS_LIVE=1 KOALITY_DATABRICKS_HOST=my-workspace.cloud.databricks.com \
KOALITY_DATABRICKS_WAREHOUSE_ID=abc123def456 KOALITY_DATABRICKS_TOKEN=dapi... KOALITY_DATABRICKS_CATALOG=main \
KOALITY_DATABRICKS_TABLE=sales.orders KOALITY_DATABRICKS_COLUMN=amount KOALITY_DATABRICKS_DATE_COLUMN=order_date \
KOALITY_DATABRICKS_DATE=2024-01-31 KOALITY_DATABRICKS_RESULTS_SCHEMA=dq poe test_databricks_live
```

### Code Quality

We use [Ruff](https://docs.astral.sh/ruff/) for linting and formatting. It also formats the Python examples in
docstrings (`>>>` doctests and ```` ```python ```` blocks), but doesn't lint them. `poe test` and `poe test_unit` run
the doctests in `src/`, and `tests/unit/test_docstring_examples.py` runs every ```` ```python ```` (or unlabeled)
example on its own and checks it with ruff and ty, so an example imports what it uses.
Ruff's formatter drops the blank line after a non-Python code block (e.g. ```` ```yaml ````) that ends a
docstring, which the linter requires (D413), so put such an example before the docstring's last section.

```bash
# Format code
poe format

# Check linting
poe lint
```

### Security Checks

```bash
# Check for vulnerable dependencies
poe check_vulnerable_dependencies

# Check for unused dependencies
poe check_unused_dependencies

# Check GitHub Actions security
poe check_githubactions
```

### Documentation

The docs are built with [Zensical](https://zensical.org/), configured in `zensical.toml`; the API reference is
rendered by mkdocstrings from the source in `src/`. Custom icons (e.g. the footer's one.O marks) live in
`overrides/.icons/koality/`; `overrides/404.html` redirects links to the former versioned docs. Zensical needs a
regular (not free-threaded) CPython build.

```bash
# Serve docs locally with live reload
poe docs_serve

# Build the docs into site/, failing on Zensical warnings such as broken links (griffe docstring warnings do not fail it)
poe docs_build
```

The docs publish the configuration's JSON Schema from `docs/schema.json`, and that of an included file of bundles
from `docs/bundle-schema.json`. After changing a config model, regenerate them with
`uv run koality schema > docs/schema.json` and `uv run koality schema --included > docs/bundle-schema.json`;
`tests/unit/test_schema.py` fails while they are out of date.

CI runs the same strict build on every pull request that changes the docs or the docstrings they show (the `Lint`
workflow's `docs` job).

The docs are not versioned: once the `Release` workflow (`.github/workflows/release.yml`) has published a release (not
a pre-release) to PyPI, its `docs` job builds the docs and deploys them to GitHub Pages (it calls the `Docs` workflow,
`.github/workflows/docs.yml`), so https://ottogroup.github.io/koality/ shows the newest release, however late the
`pypi` environment's deployment was approved. A pre-release promoted to a release gets its docs deployed then (the
`Docs` workflow runs on `released`), or after its Release run publishes it if that run still awaits approval. A
release older than the newest one (e.g. a backport) doesn't replace the docs; tags are compared as PEP 440 versions
(with `packaging`, from the `release` dependency group), so `v1.2.0` is newer than `v1.2.0rc1`. The `Docs` workflow
builds the site in its `build` job, which can't get an OIDC token, and deploys it from its `deploy` job, in the
`github-pages` environment, which runs none of the docs toolchain. A release's docs show its version in the
header; docs built from another ref (e.g. a manual run from `main`) show a banner saying they describe the development
version, and local builds (`poe docs_serve`) one saying they're a local build (`overrides/main.html`). This needs the
repository's Pages source set to "GitHub Actions" (Settings → Pages) and the `github-pages` environment's deployment
rules to allow release tags (`v*`), since a release's docs deploy from its tag, and `main`; both are set. To redeploy
the docs, run the `Docs` workflow manually: from `main` (`gh workflow run docs.yml --ref main`) for the development
version's docs, which replace the release's until the next release, or with a release's tag
(`--ref main -f tag=<tag>`) for its docs.

GitHub Pages keeps the first deployment of a commit: a later deployment of the same commit reports success but changes
nothing. So don't deploy the docs from `main` while its newest commit is the one you're about to release (e.g. right
after merging the release's pull request), or the release's own deployment won't replace them; if it happened, deploy
the release's docs with `-f tag=<tag>` once `main` has a newer commit (each run deploys as the commit it runs on). A
manual run of `Release` publishes to PyPI only when its `publish` input is checked and it runs from a release tag, and
deploys no docs; to retry a failed publish, re-run the release's failed `Release` jobs instead (not all jobs: a rebuild
may not match the files already on PyPI), which also deploys the docs, or deploy them after a manual run with the
`Docs` workflow (`--ref main -f tag=<tag>`).

`Release` builds the wheel and sdist in its `build` job, which can't get an OIDC token, so the build backend and its
dependencies can't publish or attest anything; the `publish` job, in the `pypi` environment, downloads them, signs
them, attests them and publishes them, running none of their build code (PyPA's recommended layout). The attestations
are PEP 740 attestations (`pypi-attestations sign`, from the `release` dependency group), which `uv publish` uploads
with them to PyPI, and a build-provenance attestation stored in the repository (`actions/attest`), made after signing,
so that a signing step that fails leaves none. Both are signed with the `publish` job's GitHub OIDC identity; the
docs' "Verifying a release" (`docs/getting-started.md`) shows how users check them. The signing step runs
`uv run --locked`, so `uv.lock` must match `pyproject.toml`: after changing `pyproject.toml` (its version or
dependencies), run `uv lock`. The `Checks` workflow (`uv sync --locked`) fails a pull request that leaves the lock
stale, and the `build` job (`uv lock --check`) a release, before the `pypi` environment's approval. Before that,
`build` fails a release whose tag isn't `v` and `pyproject.toml`'s version (e.g. `v2.0.0` for `version = "2.0.0"`), so
bump the version in the release's pull request, before tagging
([#879](https://github.com/ottogroup/koality/issues/879)).

Every workflow's `astral-sh/setup-uv` installs the uv pinned in the checked-out `pyproject.toml`'s `ci` dependency
group (`uv==…`), so `build` and `publish`, which may run days apart, use the same uv (the docs of a tag from before the
pin build with the newest uv). Dependabot's weekly `uv` group bumps it; to bump it by hand, change the pin and run
`uv lock`. Keep it an exact `==` pin (`tests/unit/test_uv_pin.py` checks it): from a range, setup-uv installs the
newest uv it allows. A `uv.lock` written by a uv with a newer lock schema (its `version`, not its `revision`) than
the pinned uv's fails in CI: bump the pin with it. `uv sync --all-groups` installs that uv into `.venv`, where it
shadows your own uv in an activated environment and in `uv run`.

## Pull Request Guidelines

- Follow the existing code style
- Write clear commit messages
- Add tests for new functionality
- Update documentation as needed
- Keep pull requests focused on a single change
- Ensure all CI checks pass

A pull request runs only the CI jobs its changes concern: each workflow's `changes` job matches the changed files
against `.github/filters.yml` ([dorny/paths-filter](https://github.com/dorny/paths-filter)), and a job none of them
concerns is skipped, which counts as passed (e.g. a change to only the README runs no tests). A push to `main` and a
manual run always run every job, and so do a change to `.github/filters.yml` and a pull request whose `changes` job
failed. When a job starts reading other files, add them to its filter there.

### Merging

Pull requests into `main` go through GitHub's [merge queue](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue).
A maintainer clicks *Merge when ready* (or runs `gh pr merge <number>`), and GitHub tests the pull request on top of
`main` and of those queued before it, then squash-merges it. You don't need to update your branch yourself unless it
conflicts with `main`.

The queue requires `Tests passed`, `lint`, `docs`, `type` and the three `checks` jobs, on the pull request and again in
the queue, which runs all of them but macOS. `Tests passed` also passes, with a warning, if the macOS job got no runner.
A workflow with a required check therefore needs the `merge_group` trigger, and renaming such a job needs the same
change in the repository's `main` ruleset. A failed check removes the pull request from the queue; queue it again once
it's fixed.

## Project Structure

```
koality/
├── src/koality/     # Main source code
├── tests/           # Test files
├── docs/            # Documentation
└── pyproject.toml   # Project configuration
```

## Questions?

Feel free to [open an issue](https://github.com/ottogroup/koality/issues) or reach out to the maintainers.

Thank you for contributing!