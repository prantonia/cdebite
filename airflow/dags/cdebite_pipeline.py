"""CDEBite daily pipeline: sources -> GCS lake -> BigQuery raw -> dbt (staging -> marts).

* Each source has a cheap "check" that compares the source with ops.ingestion_watermarks / ops.lake_files.
  It returns what changed plus anything extracted earlier but never loaded (so a failed load is
  retried on the next run, not orphaned). The extract/load tasks fan out over that list with
  dynamic task mapping: one task per table, S3 entity-day or sheet. An empty list skips the mapped tasks.
* Source freshness runs on every run, before the build, so a freshness error stops the marts
  being rebuilt from stale sources.
* S3 also uses a branch, so a missing or unchanged partition shows up as the `s3_no_new_data` path.
* `anything_loaded` stops the run before dbt if nothing new reached the warehouse.
* XComs carry only small summaries (names, statuses, row counts). The data itself goes through GCS.

Scheduling
----------
Daily, catching up from 2 October 2026. Each run processes the S3 partition of the previous day
(so the run on 2 Oct loads 1 Oct). max_active_runs=1 keeps the October backfill one day at a time.
"""

import json
import logging
import os
import urllib.request
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import TriggerRule, dag, task

log = logging.getLogger(__name__)

S3_LOOKBACK_DAYS = int(os.getenv("S3_LOOKBACK_DAYS", "2"))
DBT = "cd $DBT_PROJECT_DIR && $DBT_VENV/bin/dbt"
DBT_PATHS = "--target $DBT_TARGET --target-path /tmp/dbt-target --log-path /tmp/dbt-logs"


# alerts
def notify_failure(context):
    """Post a short message to a Slack/Discord-style webhook (secret `alert-webhook-url`), or just log it."""
    ti = context["ti"]
    text = (
        f":red_circle: CDEBite pipeline task failed\n"
        f"DAG: {ti.dag_id} | task: {ti.task_id} | run: {context.get('run_id')} | try: {ti.try_number}\n"
        f"Error: {str(context.get('exception'))[:300]}"
    )
    log.error(text)
    try:
        from extract_supabase import get_secret

        url = get_secret("alert-webhook-url")
        body = json.dumps({"text": text, "content": text}).encode()
        request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(request, timeout=10)
    except Exception as exc:  # an alert must never fail the pipeline itself
        log.warning("Could not send failure alert: %s", exc)


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),  # a hung connection fails the task instead of blocking the backfill
    "on_failure_callback": notify_failure,
}


def run_day(context):
    """The S3 day a run processes: the day before the run's logical date (today-1 for manual runs)."""
    logical = context.get("logical_date") or pendulum.now("UTC")
    return (logical - timedelta(days=1)).date()


@dag(
    dag_id="cdebite_pipeline",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 10, 2, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args=default_args,
    tags=["cdebite", "capstone"],
    doc_md=__doc__,
)
def cdebite_pipeline():
    # Supabase
    @task
    def supabase_check(run_id=None):
        import extract_supabase

        return extract_supabase.check_for_changes(run_id)  # -> ["orders", "payments", ...]

    @task
    def supabase_extract(table, run_id=None):
        import extract_supabase

        return extract_supabase.extract_table(table, run_id)

    @task
    def supabase_load(table, run_id=None):
        import extract_supabase

        return extract_supabase.load_table(table, run_id)

    changed_tables = supabase_check()
    supabase_extracted = supabase_extract.expand(table=changed_tables)
    supabase_loaded = supabase_load.expand(table=changed_tables)
    supabase_extracted >> supabase_loaded

    # S3
    @task
    def s3_check(run_id=None, **context):
        import extract_s3

        day = run_day(context)
        work = extract_s3.check_for_changes(day, run_id, lookback=S3_LOOKBACK_DAYS)
        return [{"entity": entity, "day": d} for entity, d in work]  # -> [{"entity": ..., "day": ...}]

    @task.branch
    def s3_branch(work):
        return "s3_extract" if work else "s3_no_new_data"

    @task
    def s3_extract(entity, day, run_id=None):
        import extract_s3

        return extract_s3.extract_day(entity, day, run_id)

    @task
    def s3_load(entity, day, run_id=None):
        import extract_s3

        return extract_s3.load_day(entity, day, run_id)

    s3_work = s3_check()
    s3_no_new_data = EmptyOperator(task_id="s3_no_new_data")
    s3_extracted = s3_extract.expand_kwargs(s3_work)
    s3_loaded = s3_load.expand_kwargs(s3_work)
    s3_branch(s3_work) >> [s3_extracted, s3_no_new_data]
    s3_extracted >> s3_loaded

    # Google Sheets
    @task
    def sheets_check(run_id=None):
        import extract_sheets

        return extract_sheets.check_for_changes(run_id)  # -> ["promos", ...]

    @task
    def sheets_extract(name, run_id=None):
        import extract_sheets

        return extract_sheets.extract_sheet(name, run_id)

    @task
    def sheets_load(name, run_id=None):
        import extract_sheets

        return extract_sheets.load_sheet(name, run_id)

    changed_sheets = sheets_check()
    sheets_extracted = sheets_extract.expand(name=changed_sheets)
    sheets_loaded = sheets_load.expand(name=changed_sheets)
    sheets_extracted >> sheets_loaded

    # fan-in, then dbt
    @task.short_circuit(trigger_rule=TriggerRule.NONE_FAILED)
    def anything_loaded(**context):
        """Continue to dbt only if at least one load task put new rows in the warehouse."""
        ti = context["ti"]
        summaries = []
        for task_id in ("supabase_load", "s3_load", "sheets_load"):
            pulled = ti.xcom_pull(task_ids=task_id, default=None)
            if pulled is None:  # task skipped: nothing changed for that source
                continue
            # a mapped task returns one summary per map index; accept any sequence of them
            summaries += [pulled] if isinstance(pulled, dict) else list(pulled)
        loaded = [s for s in summaries if s and s.get("status") == "success"]
        log.info("Loads this run: %s", [(s["entity"], s.get("rows_loaded")) for s in loaded])
        return bool(loaded)

    # Freshness is a guard, so it runs before the build: after the loads (it measures what is in raw
    # now) and on every run, even when nothing new arrived. If it errors, the gate gets
    # upstream_failed and the marts are not rebuilt from stale sources. The two dbt tasks never
    # run at the same time, so they never share the dbt folder.
    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"{DBT} deps --quiet && {DBT} source freshness {DBT_PATHS}",
        trigger_rule=TriggerRule.NONE_FAILED,
        retries=1,
    )
    [supabase_loaded, s3_loaded, s3_no_new_data, sheets_loaded] >> dbt_source_freshness

    gate = anything_loaded()
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT} deps --quiet && {DBT} build {DBT_PATHS}",
        retries=1,
    )
    dbt_source_freshness >> gate >> dbt_build


cdebite_pipeline()
