"""
Entry point for the whole pipeline, used locally and by the Airflow DAGs.

    python -m pipeline bootstrap --through 2018-08-25
    python -m pipeline daily
    python -m pipeline reset
"""

import argparse
import os
import shutil
import subprocess
from datetime import date, datetime, timedelta
from pathlib import Path

from ingestion import fx_frankfurter
from ingestion.common import warehouse_connection
from ingestion.load_files import load_all
from pipeline import release as rel

ROOT = Path(__file__).resolve().parents[1]
OLIST = Path(os.getenv("OLIST_DIR", ROOT / "data" / "olist"))
LANDING = Path(os.getenv("LANDING_DIR", ROOT / "data" / "landing"))
DBT_DIR = ROOT / "dbt"


def run_id(prefix):
    return os.getenv("RUN_ID", f"{prefix}__{datetime.now():%Y%m%dT%H%M%S}")


def dbt(*args, rid):
    env = {**os.environ, "PIPELINE_RUN_ID": rid}
    cmd = ["dbt", *args, "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)]
    print("$", " ".join(cmd), flush=True)
    if subprocess.run(cmd, env=env).returncode != 0:
        raise SystemExit(1)


def ingest(rid, through):
    first = rel.first_date(OLIST)
    print("fx:", fx_frankfurter.download(LANDING, first, through))
    totals, failures = load_all(LANDING, rid)
    for source, t in totals.items():
        print(f"  {source}: {t}")
    if failures:
        raise SystemExit(f"{failures} file(s) failed to load")


def release_next_day() -> date | None:
    current = rel.released_through(LANDING)
    if current is None:
        raise SystemExit("landing is empty, run the bootstrap first")
    day = current + timedelta(days=1)
    if day > rel.last_date(OLIST):
        print(f"no source data after {current}; nothing to do")
        return None
    rel.release(OLIST, LANDING, day, day)
    return day


def bootstrap(args):
    rid = run_id("bootstrap")
    first = rel.first_date(OLIST)
    print(f"releasing {first} .. {args.through}: {rel.release(OLIST, LANDING, first, args.through)} days")
    ingest(rid, args.through)
    if not args.skip_dbt:
        dbt("seed", rid=rid)
        dbt("build", "--full-refresh", "--exclude", "resource_type:seed", rid=rid)


def daily(args):
    rid = run_id("daily")
    day = release_next_day()
    if day is None:
        return
    print(f"released {day}")
    ingest(rid, day)
    if not args.skip_dbt:
        dbt("build", "--exclude", "resource_type:seed", rid=rid)


def reset(args):
    if LANDING.exists():
        for child in LANDING.iterdir():
            shutil.rmtree(child) if child.is_dir() else child.unlink()
    conn = warehouse_connection()
    conn.autocommit = True
    with conn.cursor() as cur:
        # the warehouse user can own the system schemas too when it is the database superuser
        cur.execute(
            "select schema_name from information_schema.schemata where schema_owner = current_user "
            "and left(schema_name, 3) <> 'pg_' and schema_name not in ('public', 'information_schema')"
        )
        for (schema,) in cur.fetchall():
            if schema != "public":
                cur.execute(f'drop schema "{schema}" cascade')
    conn.close()
    print("landing files and warehouse schemas removed")


def main():
    parser = argparse.ArgumentParser(prog="python -m pipeline")
    sub = parser.add_subparsers(dest="command", required=True)

    b = sub.add_parser("bootstrap", help="release history up to a date, load it and build everything")
    b.add_argument("--through", type=date.fromisoformat, required=True)
    b.add_argument("--skip-dbt", action="store_true")
    b.set_defaults(func=bootstrap)

    d = sub.add_parser("daily", help="release the next day, load it and run dbt")
    d.add_argument("--skip-dbt", action="store_true")
    d.set_defaults(func=daily)

    r = sub.add_parser("reset", help="drop everything the pipeline created")
    r.set_defaults(func=reset)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
