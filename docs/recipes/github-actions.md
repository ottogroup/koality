# GitHub Actions

Run the checks on a schedule, e.g. every morning after the nightly load. A failing check fails the job
([exit code](../results.md#exit-codes) 1), so GitHub notifies you as for any failed workflow.

```yaml
# .github/workflows/data-quality.yml
name: Data quality

on:
  schedule:
    - cron: "0 6 * * *"   # daily at 06:00 UTC
  workflow_dispatch:
    inputs:
      date:
        description: "The day to check (YYYY-MM-DD); yesterday by default"
        required: false

permissions:
  contents: read

jobs:
  checks:
    runs-on: ubuntu-latest
    env:
      KOALITY: koality   # pin a version for reproducible runs, e.g. koality@1.2.3
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        with:
          persist-credentials: false

      - uses: astral-sh/setup-uv@68559e99cc807c1eb7e9238fd43a15bba460eec2 # v10.3.3
        with:
          enable-cache: false   # see "No caches" below

      - name: Install the configuration's extensions
        run: uvx "$KOALITY" setup --config_path checks.yaml

      - name: Run the checks
        env:
          DATABASE_SETUP_VARIABLES: PG_PASSWORD=${{ secrets.PG_PASSWORD }}
          SLACK_WEBHOOK_URL: ${{ secrets.SLACK_WEBHOOK_URL }}   # for alerts' url: ${SLACK_WEBHOOK_URL}
          DATE: ${{ inputs.date }}
        run: |
          # partition_date: the name of the configuration's date filter
          uvx "$KOALITY" run --config_path checks.yaml \
            -o defaults.filters.partition_date="${DATE:-yesterday}" \
            -o defaults.log_path=failed_checks.log \
            --format markdown --output "$GITHUB_STEP_SUMMARY"

      - name: Keep the failure messages
        if: failure()
        uses: actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9 # v7.0.2
        with:
          name: failed-checks
          path: failed_checks.log
          if-no-files-found: ignore
```

## Notes

- **Pull requests:** a configuration is code ([Security model](../security.md)): this workflow runs only the
  default branch's. To check the configurations of pull requests (also from forks), run plain `koality validate`
  there, without `--connect`, `setup`, `run` or `--include-outside`, and in a job without secrets (an `include` reads
  only the checkout's files, but a validation error may name what an included file holds). It needs no
  `DATABASE_SETUP_VARIABLES`: a variable of `database_setup` without its value is a warning there, as `database_setup`
  doesn't run ([#884](https://github.com/ottogroup/koality/issues/884)). Give that job a time limit:
  a small file can list millions of checks through YAML aliases
  ([#824](https://github.com/ottogroup/koality/issues/824)).

    ```yaml
    on:
      pull_request:

    permissions:
      contents: read

    jobs:
      validate:
        runs-on: ubuntu-latest
        timeout-minutes: 5
        steps:
          - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
            with:
              persist-credentials: false
          - uses: astral-sh/setup-uv@68559e99cc807c1eb7e9238fd43a15bba460eec2 # v10.3.3
          - run: uvx koality validate --config_path checks.yaml
    ```

- **Secrets:** pass passwords and tokens as [variables](../configuration.md#database-setup-variables) through
  `DATABASE_SETUP_VARIABLES`, from the repository's secrets, which GitHub masks in the logs. The variables are
  separated by commas, so a value can't contain one. For BigQuery, prefer
  [workload identity federation](https://github.com/google-github-actions/auth) (`google-github-actions/auth`) over a
  key; for AWS, `aws-actions/configure-aws-credentials` with a role, read by a `credential_chain` secret. Both need
  `id-token: write` in the workflow's `permissions`.
- **Pinned actions:** the actions are pinned by commit SHA, not by tag, because the job holds your warehouse's
  credentials and a tag can be moved to other code (as in the 2025 compromise of `tj-actions/changed-files`), a
  commit can't. [Dependabot](https://docs.github.com/en/code-security/dependabot/working-with-dependabot/keeping-your-actions-up-to-date-with-dependabot)
  (`package-ecosystem: github-actions`) updates the SHAs and their version comments.
- **Alerts:** with [`alerts`](../results.md#alerts) in the configuration, a failing run also posts to Slack or
  Teams, e.g. `url: ${SLACK_WEBHOOK_URL}`, set from the repository's secrets as above.
- **Job summary:** the [Markdown report](../results.md#reports) becomes the job's summary page: a table of every check's
  result and the failures with their [diagnostics](../results.md#diagnostics). Diagnostics are values of your data, and
  in a public repository anyone can read the summary and download the uploaded log: turn them off for personal columns,
  or set the artifact's `retention-days` ([Personal data](../results.md#personal-data)). For a CI system that shows
  tests, write `--format junit --output koality.xml` instead.
- **Inputs:** the date goes through an environment variable rather than `${{ inputs.date }}` in the script, so an
  input can't inject shell code.
- **No caches:** the job holds your warehouse's credentials, so it restores no cache, which another workflow's run on
  the default branch (e.g. one with a compromised test dependency) could have poisoned: `setup-uv`'s cache of what
  `uvx` downloads would run that code with the credentials in its environment. Without a cache, each run downloads
  koality and the extensions again.
- **Extensions:** `koality setup` installs the configuration's [extensions](../configuration.md#duckdb-extensions)
  in a step of their own. Without it, `koality run` installs them itself.
- **Reporting only:** to record the results without failing the job, set `monitor_only: true` on the checks, or run
  with `--exit-zero`, which still fails the job on configuration and connection errors.
- **Results over time:** set `defaults.result_table` to append every run's results to a table
  ([Results](../results.md#the-result-table)).
