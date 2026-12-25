"""
Daily BRL -> USD reference rates (ECB) from the Frankfurter API, one JSON file per calendar month.

- a month that is fully in the past is fetched once and served from the landing cache afterwards
- the month that contains today is re-fetched; a changed response reloads through its checksum
- transient HTTP errors are retried with exponential backoff
"""

import json
import os
import time
import urllib.error
import urllib.request
from datetime import date, timedelta
from pathlib import Path

API = os.getenv("FX_API_URL", "https://api.frankfurter.app")
RETRIES = 4


def month_starts(first: date, last: date):
    d = first.replace(day=1)
    while d <= last:
        yield d
        d = (d.replace(day=28) + timedelta(days=4)).replace(day=1)


def month_end(d: date) -> date:
    return (d.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)


def fetch(url: str) -> dict:
    for attempt in range(RETRIES):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "ecommerce-customer-analytics"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.load(resp)
        except (urllib.error.URLError, TimeoutError) as exc:
            # 4xx other than throttling will not get better on retry
            if isinstance(exc, urllib.error.HTTPError) and exc.code < 500 and exc.code != 429:
                raise
            if attempt == RETRIES - 1:
                raise
            time.sleep(2 ** attempt)


def download(landing: Path, first: date, last: date, today: date | None = None) -> dict:
    today = today or date.today()
    out = landing / "fx"
    out.mkdir(parents=True, exist_ok=True)
    stats = {"fetched": 0, "cached": 0}
    for start in month_starts(first, last):
        end = month_end(start)
        path = out / f"fx_rates_{start.isoformat()}.json"
        if path.exists() and end < today:
            stats["cached"] += 1
            continue
        doc = fetch(f"{API}/{start.isoformat()}..{min(end, today).isoformat()}?from=BRL&to=USD")
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(doc, indent=1, sort_keys=True), encoding="utf-8")
        tmp.replace(path)
        stats["fetched"] += 1
    return stats
