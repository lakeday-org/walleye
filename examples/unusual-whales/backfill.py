# /// script
# requires-python = ">=3.11"
# dependencies = ["lancedb>=0.25", "pyarrow>=18"]
# ///
"""Backfill Unusual Whales history into Walleye tables.

    export UNUSUAL_WHALES_API_KEY=... WALLEYE_TOKEN=... [WALLEYE_URL=http://127.0.0.1:8080]
    uv run examples/unusual-whales/backfill.py flow_alerts market_tide
    uv run examples/unusual-whales/backfill.py flow_alerts --start 2024-01-04 --end 2024-02-01

Each dataset is fetched one day at a time, several days in parallel, and
written through tools/walleye_load.py. Every table is keyed on the provider's
own identity, so a day that is fetched twice is stored once, and a run that
stops can simply be started again. Days already finished are remembered in a
small state file so a rerun does not ask the provider for them again.

The earliest day is whatever the API key's plan allows; the provider says so
in its refusal, and that is the default --start.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
from walleye_load import TableSink  # noqa: E402

API = "https://api.unusualwhales.com"
EARLIEST = date(2024, 1, 4)
PAGE = 200
STATE_DIR = Path(os.environ.get("UW_BACKFILL_STATE", Path.home() / "data" / "walleye-backfill"))


class Refused(RuntimeError):
    def __init__(self, status: int, body: str):
        super().__init__(f"HTTP {status}: {body[:300]}")
        self.status, self.body = status, body


def get(path: str, params: dict[str, Any] | None = None) -> Any:
    url = API + path + ("?" + urllib.parse.urlencode(params) if params else "")
    headers = {"Authorization": f"Bearer {os.environ['UNUSUAL_WHALES_API_KEY']}", "Accept": "application/json"}
    for attempt in range(1, 9):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=90) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")
            if e.code == 429 or e.code >= 500:
                wait = float(e.headers.get("Retry-After") or min(2**attempt, 120))
                time.sleep(wait)
                continue
            raise Refused(e.code, body) from e
        except (urllib.error.URLError, TimeoutError):
            time.sleep(min(2**attempt, 120))
    raise RuntimeError(f"gave up on {path} {params}")


def rows_of(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, dict):
        payload = payload.get("data", [])
    return [r for r in payload if isinstance(r, dict)] if isinstance(payload, list) else []


def iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


# ---- datasets ---------------------------------------------------------------

UTC_US = pa.timestamp("us", tz="UTC")
UTC_MS = pa.timestamp("ms", tz="UTC")
F, I, S, B, D = pa.float64(), pa.int64(), pa.string(), pa.bool_(), pa.date32()

FLOW_ALERTS = pa.schema([
    ("id", S), ("created_at", UTC_US), ("ticker", S), ("type", S), ("option_chain", S),
    ("strike", F), ("expiry", D), ("alert_rule", S), ("rule_id", S), ("issue_type", S), ("sector", S),
    ("price", F), ("underlying_price", F), ("bid", F), ("ask", F),
    ("total_premium", F), ("total_ask_side_prem", F), ("total_bid_side_prem", F),
    ("total_size", I), ("trade_count", I), ("volume", I), ("open_interest", I), ("volume_oi_ratio", F),
    ("expiry_count", I), ("has_sweep", B), ("has_floor", B), ("has_multileg", B), ("has_singleleg", B),
    ("all_opening_trades", B), ("iv", F), ("iv_start", F), ("iv_end", F),
    ("delta", F), ("gamma", F), ("theta", F), ("vega", F), ("rho", F), ("theo", F),
    ("marketcap", F), ("next_earnings_date", D), ("er_time", S),
    ("start_time", UTC_MS), ("end_time", UTC_MS),
    ("raw", S),  # the record exactly as it arrived, for fields added later
])

MARKET_TIDE = pa.schema([
    ("id", S),  # the timestamp as UTC text: Lance cannot key on a timestamp
    ("timestamp", UTC_US), ("date", D), ("net_call_premium", F), ("net_put_premium", F), ("net_volume", I),
    ("spy_open", F), ("spy_high", F), ("spy_low", F), ("spy_close", F),
    ("qqq_open", F), ("qqq_high", F), ("qqq_low", F), ("qqq_close", F),
])


def flow_alerts_day(day: date) -> list[dict[str, Any]]:
    """Every flow alert created on `day` (UTC), newest page first."""
    start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    cursor, seen, out = iso(end), set(), []
    while True:
        page = rows_of(get("/api/option-trades/flow-alerts",
                           {"limit": PAGE, "newer_than": iso(start), "older_than": cursor}))
        oldest = None
        for r in page:
            if r.get("id") in seen:
                continue
            seen.add(r.get("id"))
            r["raw"] = json.dumps(r, separators=(",", ":"))
            out.append(r)
            if r.get("created_at") and (oldest is None or r["created_at"] < oldest):
                oldest = r["created_at"]
        if len(page) < PAGE or oldest is None or oldest == cursor:
            return out
        cursor = oldest


def market_tide_day(day: date) -> list[dict[str, Any]]:
    try:
        rows = rows_of(get("/api/market/market-tide", {"date": day.isoformat()}))
    except Refused as e:
        if e.status in (400, 404):  # a weekend, a holiday, or a day not yet closed
            return []
        raise
    for r in rows:
        r["id"] = iso(datetime.fromisoformat(r["timestamp"]))
    return rows


@dataclass
class Dataset:
    table: str
    schema: pa.Schema
    key: str
    fetch_day: Callable[[date], list[dict[str, Any]]]
    weekdays_only: bool


DATASETS = {
    "flow_alerts": Dataset("uw_flow_alerts", FLOW_ALERTS, "id", flow_alerts_day, weekdays_only=False),
    "market_tide": Dataset("uw_market_tide", MARKET_TIDE, "id", market_tide_day, weekdays_only=True),
}


# ---- driver -----------------------------------------------------------------

def run(name: str, start: date, end: date, workers: int) -> None:
    ds = DATASETS[name]
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    state = STATE_DIR / f"{name}.done"
    done = set(state.read_text().split()) if state.exists() else set()
    today = datetime.now(timezone.utc).date()
    days = [start + timedelta(n) for n in range((end - start).days)]
    days = [d for d in days if d.isoformat() not in done and not (ds.weekdays_only and d.weekday() >= 5)]
    sink = TableSink.connect(ds.table, ds.schema, key=ds.key)
    print(f"{name}: {len(days)} days to fetch into {ds.table} ({len(done)} already done)", flush=True)
    lock, t0, finished, fetched = threading.Lock(), time.time(), 0, 0

    def one(day: date) -> tuple[date, int]:
        rows = ds.fetch_day(day)
        sink.write(rows)
        return day, len(rows)

    with ThreadPoolExecutor(workers) as pool:
        futures = [pool.submit(one, d) for d in days]
        for f in as_completed(futures):
            day, n = f.result()
            with lock:
                finished += 1
                fetched += n
                if day < today:  # today is still being written upstream
                    with state.open("a") as s:
                        s.write(day.isoformat() + "\n")
            if finished % 10 == 0 or finished == len(days):
                rate = fetched / max(time.time() - t0, 1e-9)
                print(f"{name}: {finished}/{len(days)} days, {fetched:,} rows ({rate:,.0f}/s), last {day} = {n:,}", flush=True)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("datasets", nargs="+", choices=sorted(DATASETS))
    p.add_argument("--start", type=date.fromisoformat, default=EARLIEST)
    p.add_argument("--end", type=date.fromisoformat, default=datetime.now(timezone.utc).date() + timedelta(1),
                   help="exclusive; default is through today")
    p.add_argument("--workers", type=int, default=8)
    a = p.parse_args()
    for name in a.datasets:
        run(name, a.start, a.end, a.workers)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
