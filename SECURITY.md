# Security policy

## Reporting a vulnerability

Please don't describe a vulnerability in a public issue, pull request or discussion. Report it privately to the
maintainers:

- Use GitHub's private vulnerability reporting: the **Report a vulnerability** button on the repository's
  **Security** tab, or directly <https://github.com/ottogroup/koality/security/advisories/new>.
- If you can't use it, open an issue that says only that you'd like to report a vulnerability privately, without any
  details; a maintainer will get in touch to agree on a private channel.

Please include the koality and DuckDB versions (`koality --version`), what an attacker controls (see the trust model
below) and a reproduction. We'll confirm the report, agree on a fix and a date to disclose it, and credit you in the
advisory and the changelog unless you'd rather not be named.

## Supported versions

koality follows [Semantic Versioning](https://semver.org/). Security fixes go into the latest release of the current
major version (2.x), published to PyPI; earlier releases get no backports, so upgrade to the latest 2.x release. 1.x
gets no more releases, security fixes included, since 2.0.0:
[Upgrading from 1.x](https://ottogroup.github.io/koality/upgrading/) lists what to change.

## Trust model

A koality configuration is code: `koality run` executes it with the permissions and credentials of the process that
runs it. In short:

- **Trusted, as code:** the configuration, the files it `include`s, `-o` overwrites, the environment (`-dsv`,
  `DATABASE_SETUP_VARIABLES`, the variables an alert's `url` names) and the alerts' URLs. `database_setup` runs any
  SQL (it can read and write files and reach the network through extensions), `extensions` installs and loads native
  code, filters, `sql` and `condition` are SQL, an alert's `url` with `${VAR}` sends that variable to its host, and
  `log_path` and `--output` write files.
- **Not trusted:** the checked data, the source's schema (table and column names, types) and the answers of a
  webhook. koality doesn't put values of the data into SQL unescaped, escapes them in reports and alerts, sends alerts
  over http(s) only without following redirects, and bounds a webhook's answer and time.
- **On an untrusted configuration:** only plain `koality validate` (without `--connect`), which reads and validates
  it without running any of it, without `--include-outside`, and only where no secrets can be read: its `include`
  reads only files in its own directory tree ([#777](https://github.com/ottogroup/koality/issues/777)), and the error
  of a file there that isn't a bundle doesn't quote it ([#794](https://github.com/ottogroup/koality/issues/794)), but
  the files are still read.
  `koality run`, `validate --connect` and `explain --connect` run its SQL and extensions, and `setup` installs and
  loads the extensions it names; never run them, or any other command, on a configuration from someone else (e.g. a
  pull request from a fork) where credentials are available.

A report of a way around one of these (e.g. a value of the data that changes a query, or a webhook's answer that
reaches the log unmasked) is a vulnerability; that a configuration can run SQL or read the environment isn't.

The full model is in the documentation: [Security model](https://ottogroup.github.io/koality/security/). What a run
sends out of the database (diagnostics' values, failing rows' keys) is described under
[Personal data](https://ottogroup.github.io/koality/results/#personal-data).
