"""
Replays the Olist snapshot as daily source extracts in the landing folder.

The Kaggle dataset is a single end-state snapshot. To exercise incremental loads, freshness and
volume checks, each day's extract holds the orders purchased that day (with their customers,
items and payments) and the reviews created that day. The product, seller and category
catalogs are released once, as of the first day.

Orders arrive with their final status: the snapshot has no history of status changes.
"""

import csv
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "categories": "product_category_name_translation.csv",
}
CATALOGS = ("products", "sellers", "categories")


def _read(olist: Path, source: str):
    with (olist / FILES[source]).open(newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        return next(reader), list(reader)


def _write(path: Path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    tmp.replace(path)


def first_date(olist: Path) -> date:
    header, rows = _read(olist, "orders")
    i = header.index("order_purchase_timestamp")
    return min(date.fromisoformat(r[i][:10]) for r in rows)


def last_date(olist: Path) -> date:
    header, rows = _read(olist, "orders")
    i = header.index("order_purchase_timestamp")
    return max(date.fromisoformat(r[i][:10]) for r in rows)


def released_through(landing: Path):
    dates = [date.fromisoformat(p.stem[-10:]) for p in (landing / "orders").glob("orders_*.csv")]
    return max(dates) if dates else None


def release(olist: Path, landing: Path, start: date, end: date) -> int:
    """Writes the daily extracts for start..end that are not in the landing folder yet."""
    days = {start + timedelta(n) for n in range((end - start).days + 1)}
    wanted = {d for d in days if not (landing / "orders" / f"orders_{d}.csv").exists()}
    if not wanted:
        return 0

    o_head, orders = _read(olist, "orders")
    i_purchase, i_order, i_cust = (o_head.index(c) for c in ("order_purchase_timestamp", "order_id", "customer_id"))
    order_day, by_day = {}, defaultdict(list)
    for r in orders:
        d = date.fromisoformat(r[i_purchase][:10])
        order_day[r[i_order]] = d
        if d in wanted:
            by_day[d].append(r)

    customer_day = {r[i_cust]: order_day[r[i_order]] for r in orders}
    children = {}
    for source, key, day_of in (
        ("order_items", "order_id", order_day.get),
        ("payments", "order_id", order_day.get),
        ("customers", "customer_id", customer_day.get),
    ):
        header, rows = _read(olist, source)
        k = header.index(key)
        grouped = defaultdict(list)
        for r in rows:
            d = day_of(r[k])
            if d in wanted:
                grouped[d].append(r)
        children[source] = (header, grouped)

    r_head, reviews = _read(olist, "reviews")
    i_created, i_r_order = r_head.index("review_creation_date"), r_head.index("order_id")
    review_days = defaultdict(list)
    for r in reviews:
        # 64 reviews are dated before their (canceled) order was placed; they cannot arrive before it
        d = max(date.fromisoformat(r[i_created][:10]), order_day[r[i_r_order]])
        if d in wanted:
            review_days[d].append(r)

    for d in sorted(wanted):
        for source, (header, grouped) in children.items():
            _write(landing / source / f"{source}_{d}.csv", header, grouped.get(d, []))
        _write(landing / "reviews" / f"reviews_{d}.csv", r_head, review_days.get(d, []))
        # orders last: its presence marks the day as released
        _write(landing / "orders" / f"orders_{d}.csv", o_head, by_day.get(d, []))

    first = first_date(olist)
    for source in CATALOGS:
        path = landing / source / f"{source}_{first}.csv"
        if not path.exists():
            _write(path, *_read(olist, source))
    return len(wanted)
