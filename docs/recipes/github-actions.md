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
      - uses: actions/checkout@v7
        with:
          persist-credentials: false

      - uses: astral-sh/setup-uv@v10.3.3

      - name: Cache DuckDB extensions
        uses: actions/cache@v6
        with:
          path: ~/.duckdb/extensions
          key: duckdb-extensions-${{ env.KOALITY }}-${{ hashFiles('checks.yaml') }}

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
        uses: actions/upload-artifact@v7
        with:
          name: failed-checks
          path: failed_checks.log
          if-no-files-found: ignore
```

## Notes

- **Secrets:** pass passwords and tokens as [variables](../configuration.md#database-setup-variables) through
  `DATABASE_SETUP_VARIABLES`, from the repository's secrets, which GitHub masks in the logs. The variables are
  separated by commas, so a value can't contain one. For BigQuery, prefer
  [workload identity federation](https://github.com/google-github-actions/auth) (`google-github-actions/auth`) over a
  key; for AWS, `aws-actions/configure-aws-credentials` with a role, read by a `credential_chain` secret. Both need
  `id-token: write` in the workflow's `permissions`.
- **Alerts:** with [`alerts`](../results.md#alerts) in the configuration, a failing run also posts to Slack or
  Teams, e.g. `url: ${SLACK_WEBHOOK_URL}`, set from the repository's secrets as above.
- **Job summary:** the [Markdown report](../results.md#reports) becomes the job's summary page: a table of every
  check's result and the failures with their [diagnostics](../results.md#diagnostics). For a CI system that shows
  tests, write `--format junit --output koality.xml` instead.
- **Inputs:** the date goes through an environment variable rather than `${{ inputs.date }}` in the script, so an
  input can't inject shell code.
- **Extensions:** `koality setup` installs the configuration's [extensions](../configuration.md#duckdb-extensions),
  which the cache keeps between runs. Without it, `koality run` installs them itself.
- **Reporting only:** to record the results without failing the job, set `monitor_only: true` on the checks, or run
  with `--exit-zero`, which still fails the job on configuration and connection errors.
- **Results over time:** set `defaults.result_table` to append every run's results to a table
  ([Results](../results.md#the-result-table)).
