# Airflow

Run the checks as a task after the one that loads the data. A `BashOperator` runs `koality run`, and its
[exit code](../results.md#exit-codes) sets the task's state: a failing check (1) or an error (2) fails the task, and
the tasks downstream of it don't run.

```python
from airflow.providers.standard.operators.bash import BashOperator  # Airflow 2: airflow.operators.bash

check_orders = BashOperator(
    task_id="check_orders",
    bash_command=(
        "uvx koality run --config_path /opt/airflow/dags/checks/orders.yaml"
        " -o defaults.filters.partition_date={{ ds }}"
    ),
    env={"DATABASE_SETUP_VARIABLES": "PG_PASSWORD={{ conn.shop_db.password }}"},
    append_env=True,
)

load_orders >> check_orders >> publish_orders
```

## Notes

- **The day:** with a data interval timetable (Airflow 2's default for a cron `schedule`), `{{ ds }}` is the start of
  the run's data interval, for a daily DAG the day whose data the run processes. Airflow 3's default
  (`CronTriggerTimetable`) sets it to the day the run starts, whose data isn't complete yet: there, check the day
  before with `{{ macros.ds_add(ds, -1) }}`. Set as the date filter's value, a rerun of an old run checks that old
  day, not "yesterday".
- **Installing koality:** `uvx` runs koality in its own environment, so its dependencies (e.g. DuckDB's version)
  don't conflict with Airflow's. To install it into the workers' environment instead, run `koality` directly. Pin a
  version (`uvx koality@1.2.3`) for reproducible runs.
- **Credentials:** take passwords from an Airflow connection or variable through
  [`DATABASE_SETUP_VARIABLES`](../configuration.md#database-setup-variables), so they're neither in the configuration
  nor in the command line. Airflow masks connection passwords in its logs and rendered templates. The variables are
  separated by commas, so a value can't contain one.
- **Failures without failing the task:** `BashOperator(..., skip_on_exit_code=1)` marks the task skipped when checks
  fail, while errors (2) still fail it. Set `trigger_rule` downstream accordingly.
- **Retries:** a check that fails because the data is late may pass on a retry; one that fails because the data is
  wrong won't. Set the task's `retries` with that in mind.
- **Results:** set `defaults.result_table` to keep every run's results, and `defaults.log_path` to write the failure
  messages to a file ([Results](../results.md)).
