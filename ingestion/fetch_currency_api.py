"""Fetch FX rates (1 BRL -> USD, EUR, INR) from the free Frankfurter API into Bronze.

Fetches the full history (2016-09-01 to the run date) in one call: small (~11k rows)
and idempotent - re-running a day simply rewrites the same file.
Uses only the Python standard library for HTTP (no extra packages).

Run: python ingestion/fetch_currency_api.py --ingest-date 2026-11-30
"""
import argparse
import io
import json
import urllib.parse
import urllib.request
from datetime import date

from minio_client import get_client

API = "https://api.frankfurter.dev/v2/rates"
BASE = "brl"
QUOTES = ["usd", "eur", "inr"]
HISTORY_START = "2016-09-01"


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--ingest-date", default=date.today().isoformat())
    run_date = p.parse_args().ingest_date

    params = {"base": BASE, "quotes": ",".join(QUOTES), "from": HISTORY_START, "to": run_date}
    url = f"{API}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url, headers={"User-Agent": "retail-lakehouse/1.0"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        records = json.loads(resp.read().decode("utf-8"))

    # Validate before landing: fail loudly so Airflow retries
    if not isinstance(records, list) or not records:
        raise SystemExit(f"Unexpected API response: {str(records)[:300]}")
    got = {r["quote"].lower() for r in records}
    missing = set(QUOTES) - got
    if missing:
        raise SystemExit(f"API response is missing currencies: {missing}")

    body = json.dumps(records).encode("utf-8")
    key = f"fx_rates/ingest_date={run_date}/rates.json"
    get_client().put_object("bronze", key, io.BytesIO(body), len(body),
                            content_type="application/json")
    dates = sorted(r["date"] for r in records)
    print(f"Landed {len(records):,} rates ({dates[0]} to {dates[-1]}) -> bronze/{key}")


if __name__ == "__main__":
    main()
