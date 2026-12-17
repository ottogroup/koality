# Security model

A koality configuration is code. `koality run` does what it says with the permissions and credentials of the process
that runs it, as a script would. This page says what koality trusts, what it doesn't, and what that means for running
configurations written by others. To report a vulnerability, see the repository's
[security policy](https://github.com/ottogroup/koality/blob/main/SECURITY.md).

## What koality trusts

| Who controls it | Trusted? | What it can do, what koality does about it |
|---|---|---|
| The configuration, the files it [`include`](configuration.md#bundles-in-files-of-their-own)s, `-o` overwrites | **Yes, as code** | `database_setup` runs any SQL: it can read and write files, read environment variables (`getenv`) and reach the network through extensions. `extensions` installs and loads native code. Filters, a `CustomSqlCheck`'s `sql` and a `ConditionCheck`'s `condition` are SQL. `log_path`, `keys_table`, `result_table` and `--output` write where they say. YAML is read with a safe loader (no Python objects). |
| The environment: [`-dsv` and `DATABASE_SETUP_VARIABLES`](configuration.md#database-setup-variables), the variables an alert's `url` names, proxy variables | **Yes** | `-dsv` values are put into `database_setup` as SQL text, unescaped. An alert's `url: https://example.com/${VAR}` sends any environment variable `VAR` to that host. The variables' values are masked in koality's error messages, also an errored check's (its message and diagnostics, so in reports and alerts), not in a failed check's message, values or diagnostics: a value of the data equal to one is shown ([details](configuration.md#database-setup-variables)). |
| The alerts' URLs | **Yes** | koality sends the alert's message (and to a `webhook`, the JSON report) to them, with the check's diagnostics, error text and identifier, so values of the data, unless the alert has [`include_values: false`](results.md#alerts-without-values) (measured values are still sent). |
| The checked data, the source's schema (table and column names, types) | **No** | Values of the data never go into SQL text unescaped (bound parameters, or the backend's literal, e.g. for `keys_table` in BigQuery, Snowflake or Redshift); they're escaped in reports and alerts (Slack's and Teams' markup); `koality init` writes them as YAML that reads back as the same text. |
| A webhook's endpoint and its answers | **No** | http(s) only, no redirects followed, its answer read only in part and for a bounded time, masked in the log. |

So anyone who can change a configuration (or an included file, or the environment of a run) can do whatever the
credentials of the run allow, and read what they can read: treat changes to them as you treat changes to code, with
review.

## Configurations from others

Only plain `koality validate --config_path <file>` (without `--connect`) may be run on a configuration you don't trust:
it reads and validates it without running any of it. It does read the files the configuration
[`include`](configuration.md#bundles-in-files-of-their-own)s, but only in the configuration's directory or below
(symlinks resolved; an absolute path, `..` or a symlink out of it is an error or left out), unless `--include-outside`
is given, which is only for configurations you trust; a glob follows a symlink in the tree only within it, and to each
directory once ([#795](https://github.com/ottogroup/koality/issues/795)). Neither the error of an included file that
isn't YAML nor that of one that isn't recognizably a bundle (e.g. JSON credentials) quotes its text
([#777](https://github.com/ottogroup/koality/issues/777), [#794](https://github.com/ottogroup/koality/issues/794)); a
file with a bundle's keys alone and a check of a known `check_type` (or none, with only known options) has its names and
values quoted, as the configuration's own are. The files in that tree are still read, so run it where no secrets can be
read, e.g. in a job without secrets on a fresh checkout.

Give that job a time limit, too (e.g. `timeout-minutes: 5`): a configuration of a few kilobytes can repeat checks and
long lists through YAML aliases until validating it takes many minutes and tens of gigabytes of memory. koality sets no
limit of its own, as one low enough to help could refuse a large configuration that is meant
([#824](https://github.com/ottogroup/koality/issues/824)).

The commands that connect run its SQL and extensions (`koality run`, `validate --connect`, `explain --connect`), and
`koality setup` installs and loads the extensions it names, from the repositories it names. In particular, a CI job that
checks the configurations of pull requests from forks must not run those, nor run anything with the warehouse's
credentials, on the pull request's files; run plain `koality validate` there, and the checks themselves only on reviewed
configurations of the default branch (e.g. on a schedule, as the [GitHub Actions recipe](recipes/github-actions.md)
does).

## What leaves the database

koality reads your data where it is, but a failed check's message lists some of its values (the
[diagnostics](results.md#diagnostics)), which go to the log, `log_path`, the reports and the alerts, and
`keys_table` keeps the failing rows' keys. An alert with `include_values: false` has no diagnostics, error texts or
identifiers, but still the checks' names, tables, dates, measured values and thresholds
([what exactly](results.md#alerts-without-values)). For personal data, see [Personal data](results.md#personal-data).

## Secrets

Credentials belong in DuckDB [secrets](configuration.md#secrets) or `-dsv` variables, not in the configuration;
an alert's URL in a `${VAR}`. koality masks the variables' values, never logs an alert's URL, and `koality print`
shows them only with `--show-secrets`. An error's text can repeat them, so a run's error goes to the alerts as its
type only.
