"""
Daily e-commerce pipeline.

    release_next_day  ->  ingest (Olist CSV sources + FX API in parallel)  ->  dbt (staging -> marts -> observability)
                      ->  health check

`release_next_day` stands in for the upstream systems: it writes the next day of the Olist
snapshot to the landing volume. In a real deployment the ingest tasks pick up whatever landed.
"""

import logging
import os
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task, task_group
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PROJECT = Path(os.getenv("PROJECT_DIR", "/opt/project"))
OLIST = Path(os.getenv("OLIST_DIR", "/opt/olist"))
LANDING = Path(os.getenv("LANDING_DIR", "/opt/landing"))
# cautious: a test only runs in a step when every model it reads was built in that step
DBT_FLAGS = f"--indirect-selection cautious --project-dir {PROJECT}/dbt --profiles-dir {PROJECT}/dbt"
CSV_SOURCES = ["orders", "order_items", "payments", "reviews", "customers", "products", "sellers", "categories"]

log = logging.getLogger(__name__)


def notify_failure(context):
    # hook for Slack/Teams/email; kept as a log line so the project runs without credentials
    ti = context["task_instance"]
    log.error("pipeline failure: dag=%s task=%s run=%s", ti.dag_id, ti.task_id, context["run_id"])


default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=int(os.getenv("RETRY_DELAY_MINUTES", "2"))),
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="ecommerce_daily",
    description="Release, ingest and model one day of marketplace orders",
    schedule="0 6 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ecommerce", "customers"],
)
def ecommerce_daily():

    @task
    def release_next_day() -> str:
        from pipeline import release as rel

        current = rel.released_through(LANDING)
        if current is None:
            raise AirflowFailException("landing is empty, trigger ecommerce_bootstrap first")
        day = current + timedelta(days=1)
        if day > rel.last_date(OLIST):
            raise AirflowSkipException(f"no source data after {current}")
        rel.release(OLIST, LANDING, day, day)
        return day.isoformat()

    @task_group
    def ingest(business_date: str):

        @task(task_id="load_files", map_index_template="{{ task.op_kwargs['source'] }}")
        def load_source(source: str, **context):
            from ingestion.load_files import load_all

            totals, failures = load_all(LANDING, context["run_id"], sources=[source])
            log.info("%s: %s", source, totals.get(source))
            if failures:
                raise RuntimeError(f"{failures} {source} file(s) failed")

        @task
        def load_fx(day: str, **context):
            from ingestion import fx_frankfurter
            from ingestion.load_files import load_all
            from pipeline import release as rel

            log.info("fx download: %s", fx_frankfurter.download(LANDING, rel.first_date(OLIST), date.fromisoformat(day)))
            totals, failures = load_all(LANDING, context["run_id"], sources=["fx"])
            log.info("fx: %s", totals.get("fx"))
            if failures:
                raise RuntimeError(f"{failures} fx file(s) failed")

        load_source.expand(source=CSV_SOURCES)
        load_fx(business_date)

    env = {"PIPELINE_RUN_ID": "{{ run_id }}", **{k: v for k, v in os.environ.items()
                                                  if k.startswith(("WAREHOUSE_", "DBT_"))}}

    # staging is tested on its own first so bad source data stops the run before the heavy models
    dbt_staging = BashOperator(
        task_id="dbt_build_staging",
        bash_command=f"dbt build --select path:models/staging {DBT_FLAGS}",
        env=env, append_env=True,
    )
    dbt_marts = BashOperator(
        task_id="dbt_build_marts",
        bash_command=f"dbt build --select path:models/intermediate path:models/marts path:tests {DBT_FLAGS}",
        env=env, append_env=True,
    )
    dbt_observability = BashOperator(
        task_id="dbt_build_observability",
        bash_command=f"dbt build --select path:models/observability {DBT_FLAGS}",
        env=env, append_env=True,
        trigger_rule="all_done",
    )

    @task(trigger_rule="all_done")
    def health_check():
        from ingestion.common import warehouse_connection

        conn = warehouse_connection()
        with conn.cursor() as cur:
            cur.execute("select check_name, status, detail from observability.obs_pipeline_health order by 1")
            checks = cur.fetchall()
        conn.close()
        for name, status, detail in checks:
            log.info("%-35s %-5s %s", name, status, detail)
        errors = [c for c in checks if c[1] == "error"]
        if errors:
            raise AirflowFailException(f"{len(errors)} health check(s) in error: {[c[0] for c in errors]}")

    day = release_next_day()
    ingest(day) >> dbt_staging >> dbt_marts >> dbt_observability >> health_check()


@dag(
    dag_id="ecommerce_bootstrap",
    description="Release the Olist history up to a date, load it and build everything (run once)",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"owner": "data-platform"},
    params={"through": Param("2018-08-25", type="string", description="last purchase date to release")},
    tags=["ecommerce", "setup"],
)
def ecommerce_bootstrap():
    BashOperator(
        task_id="bootstrap_through_date",
        bash_command=f"cd {PROJECT} && python -m pipeline bootstrap --through {{{{ params.through }}}}",
        env={"RUN_ID": "{{ run_id }}"}, append_env=True,
    )


ecommerce_daily()
ecommerce_bootstrap()
