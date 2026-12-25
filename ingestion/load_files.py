"""
Loads landing files (Olist CSV extracts, FX JSON responses) into the raw schema.

- CSV columns land as text; typing happens in dbt staging
- a JSON response lands whole in a jsonb column and is flattened in dbt
- a file is loaded once; if its checksum changes it is reloaded (delete + copy in one transaction)
- new columns / JSON keys are recorded in raw.schema_registry instead of failing the load
- every attempt is written to raw.ingestion_log
"""

import argparse
import csv
import hashlib
import io
import json
import os
import re
import sys
from datetime import date
from pathlib import Path

from psycopg2 import sql

from ingestion.common import (
    LoadLog,
    copy_rows,
    default_run_id,
    ensure_metadata_tables,
    ensure_text_table,
    last_success_checksum,
    register_fields,
    warehouse_connection,
)

SOURCES = {
    # folder: (raw table, file prefix, format)
    "orders": ("olist_orders", "orders", "csv"),
    "order_items": ("olist_order_items", "order_items", "csv"),
    "payments": ("olist_order_payments", "payments", "csv"),
    "reviews": ("olist_order_reviews", "reviews", "csv"),
    "customers": ("olist_customers", "customers", "csv"),
    "products": ("olist_products", "products", "csv"),
    "sellers": ("olist_sellers", "sellers", "csv"),
    "categories": ("olist_category_translation", "categories", "csv"),
    "fx": ("fx_rates", "fx_rates", "json"),
}
FILE_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})\.\w+$")
# FX responses key rates by date; register the shape, not every date
DATE_KEY = re.compile(r"\d{4}-\d{2}-\d{2}")


def checksum(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def key_paths(doc, prefix=""):
    for k, v in doc.items():
        path = f"{prefix}{DATE_KEY.sub('*', k)}"
        if isinstance(v, dict):
            yield from key_paths(v, path + ".")
        else:
            yield path


def read_csv(path):
    # utf-8-sig: the category translation file ships with a BOM
    with path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        header = next(reader)
        return header, list(reader)


def load_file(conn, path: Path, source: str, run_id: str, force=False):
    table, _, fmt = SOURCES[source]
    m = FILE_DATE.search(path.name)
    file_date = date.fromisoformat(m.group(1)) if m else None
    digest = checksum(path)
    log = LoadLog(run_id, source, fmt, f"raw.{table}", path.name, file_date, digest)

    with conn.cursor() as cur:
        ensure_metadata_tables(cur)
        conn.commit()
        if not force and last_success_checksum(cur, path.name) == digest:
            return "skipped", 0

    meta = [path.name, file_date.isoformat() if file_date else "", log.started_at.isoformat(), log.load_id]
    buffer = io.StringIO()
    writer = csv.writer(buffer)

    try:
        with conn.cursor() as cur:
            if fmt == "json":
                doc = json.loads(path.read_text(encoding="utf-8"))
                fields = set(key_paths(doc))
                columns = ["payload"]
                cur.execute(
                    sql.SQL("create table if not exists raw.{} (payload jsonb, "
                            "_source_file text, _file_date text, _loaded_at text, _load_id text)")
                    .format(sql.Identifier(table))
                )
                writer.writerow([json.dumps(doc)] + meta)
                rows = len(doc.get("rates", {}))
            else:
                columns, records = read_csv(path)
                fields = columns
                ensure_text_table(cur, table, columns)
                for record in records:
                    writer.writerow(record + meta)
                rows = len(records)

            added = register_fields(cur, source, fields, path.name)
            cur.execute(sql.SQL("delete from raw.{} where _source_file = %s").format(sql.Identifier(table)), (path.name,))
            buffer.seek(0)
            copy_rows(cur, conn, table, columns, buffer)
            log.write(cur, "success", rows=rows, columns_added=added)
        conn.commit()
        return "loaded", rows
    except Exception as exc:
        conn.rollback()
        with conn.cursor() as cur:
            log.write(cur, "failed", error=str(exc))
        conn.commit()
        raise


def load_all(landing: Path, run_id: str, sources=None, until=None, force=False):
    conn = warehouse_connection()
    totals, failures = {}, 0
    for source in sources or SOURCES:
        _, prefix, fmt = SOURCES[source]
        for path in sorted((landing / source).glob(f"{prefix}_*.{fmt}")):
            d = date.fromisoformat(FILE_DATE.search(path.name).group(1))
            if until and d > until:
                continue
            try:
                status, rows = load_file(conn, path, source, run_id, force)
            except Exception as exc:
                print(f"FAILED {path.name}: {exc}", file=sys.stderr)
                failures += 1
                continue
            t = totals.setdefault(source, {"loaded": 0, "skipped": 0, "rows": 0})
            t[status] += 1
            t["rows"] += rows
    conn.close()
    return totals, failures


def main():
    parser = argparse.ArgumentParser(description="Load landing files into the raw schema")
    parser.add_argument("--landing", type=Path, default=Path(os.getenv("LANDING_DIR", "data/landing")))
    parser.add_argument("--source", choices=list(SOURCES), action="append")
    parser.add_argument("--until", type=date.fromisoformat)
    parser.add_argument("--run-id", default=default_run_id())
    parser.add_argument("--force", action="store_true", help="reload files even if unchanged")
    args = parser.parse_args()

    totals, failures = load_all(args.landing, args.run_id, args.source, args.until, args.force)
    for source, t in totals.items():
        print(source, t)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
