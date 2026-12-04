# /// script
# requires-python = ">=3.11"
# dependencies = ["lancedb>=0.25", "pyarrow>=18"]
# ///
"""Backfill the Unusual Whales full option tape into Walleye, keeping the raw files.

    source ~/.config/walleye/env.sh        # AWS_* for the archive bucket, WALLEYE_TOKEN, UW key
    uv run examples/unusual-whales/full_tape.py [--start 2024-01-04] [--end YYYY-MM-DD] [--archive s3://uw-raw/full-tape]

One market day at a time, oldest first:

  1. the day's ZIP is downloaded from the provider (one CSV of every option
     trade, 0.6 to 2 GB compressed);
  2. it is copied unchanged to the archive bucket, so the history never again
     depends on one store or on the provider still offering it;
  3. the CSV is streamed through Arrow and written to `uw_option_trades`,
     keyed on the trade's id, with several inserts in flight at once and
     several days loading side by side;
  4. the local file is deleted and the day is recorded as finished.

A day already in the archive is read from there instead of the provider; a
stored copy that fails its CRC is downloaded again and replaces the archived
one. A day whose inserts fail, as they do while the node restarts, is loaded again a
minute later, up to five times. Days that still fail are listed at the end,
and the run exits non-zero. A rerun skips finished days, and a day that is
loaded twice is stored once.
"""

from __future__ import annotations

import argparse
import io
import os
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import zipfile
import zlib
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as csv

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
from walleye_load import TableSink  # noqa: E402

API = "https://api.unusualwhales.com/api/option-trades/full-tape/"
EARLIEST = date(2024, 1, 4)
# Tries per day, and the wait between them: long enough for a node to restart
# and take its tables back.
DAY_ATTEMPTS = 5
RETRY_WAIT = 60
TABLE = "uw_option_trades"
WORK = Path(os.environ.get("UW_BACKFILL_STATE", Path.home() / "data" / "walleye-backfill"))

UTC = pa.timestamp("us", tz="UTC")
F, I, S, B, D = pa.float64(), pa.int64(), pa.string(), pa.bool_(), pa.date32()
SCHEMA = pa.schema([
    ("id", S), ("underlying_symbol", S), ("executed_at", UTC), ("created_at", UTC),
    ("option_chain_id", S), ("option_type", S), ("expiry", D), ("strike", F),
    ("price", F), ("size", I), ("premium", F), ("nbbo_bid", F), ("nbbo_ask", F),
    ("ewma_nbbo_bid", F), ("ewma_nbbo_ask", F), ("underlying_price", F),
    ("volume", I), ("open_interest", I), ("implied_volatility", F),
    ("delta", F), ("gamma", F), ("theta", F), ("vega", F), ("rho", F), ("theo", F),
    ("report_flags", S), ("tags", S), ("aggregated_trade_id", S), ("upstream_condition_detail", S),
    ("market_center_locate", S), ("canceled", B), ("trade_id", S), ("exchange", S),
    ("ask_vol", I), ("bid_vol", I), ("no_side_vol", I), ("mid_vol", I), ("multi_vol", I), ("stock_multi_vol", I),
])
# Timestamps arrive as "2024-01-04 21:59:51.048851+00", which Arrow casts once
# the offset is written out in full, so they are read as text first.
CSV_TYPES = {f.name: (S if f.type == UTC else f.type) for f in SCHEMA}


def log(msg: str) -> None:
    print(f"{datetime.now():%H:%M:%S} {msg}", flush=True)


def provider_url(day: date) -> str | None:
    """The signed download for `day`, or None when the provider has no tape for it."""
    key = os.environ["UNUSUAL_WHALES_API_KEY"]

    class Hold(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a, **k):
            return None

    request = urllib.request.Request(API + day.isoformat(), headers={"Authorization": f"Bearer {key}"})
    for attempt in range(1, 9):
        try:
            urllib.request.build_opener(Hold).open(request, timeout=60)
        except urllib.error.HTTPError as e:
            if e.code in (301, 302, 303, 307):
                return e.headers["Location"]
            # A market holiday answers 422 "Market was not open"; a day with
            # nothing published answers 404.
            if e.code in (400, 404, 422):
                return None
            if e.code == 429 or e.code >= 500:
                time.sleep(min(2**attempt, 120))
                continue
            raise RuntimeError(f"{day}: HTTP {e.code} {e.read()[:300]!r}") from e
        except (urllib.error.URLError, TimeoutError):
            time.sleep(min(2**attempt, 120))
    raise RuntimeError(f"{day}: provider did not answer")


def archived(archive: str, day: date) -> bool:
    return subprocess.run(["aws", "s3", "ls", f"{archive}/{day}.zip", "--endpoint-url", os.environ["AWS_ENDPOINT"]],
                          capture_output=True).returncode == 0


def fetch(day: date, archive: str, fresh: bool = False) -> Path | None:
    """The day's ZIP on local disk, from the archive if it is there, else the provider.

    `fresh` skips both stored copies and downloads the day again, replacing the
    archived one."""
    path = WORK / "tape" / f"{day}.zip"
    path.parent.mkdir(parents=True, exist_ok=True)
    if fresh:
        path.unlink(missing_ok=True)
    elif path.exists():
        if not archived(archive, day):
            subprocess.run(["aws", "s3", "cp", str(path), f"{archive}/{day}.zip", "--only-show-errors",
                            "--endpoint-url", os.environ["AWS_ENDPOINT"]], check=True)
        return path
    part = path.with_suffix(".part")
    if not fresh and archived(archive, day):
        subprocess.run(["aws", "s3", "cp", f"{archive}/{day}.zip", str(part), "--only-show-errors",
                        "--endpoint-url", os.environ["AWS_ENDPOINT"]], check=True)
    else:
        url = provider_url(day)
        if url is None:
            return None
        with urllib.request.urlopen(url, timeout=900) as r, part.open("wb") as f:
            shutil.copyfileobj(r, f, 16 << 20)
        zipfile.ZipFile(part).close()  # a truncated download has no central directory and fails here
        subprocess.run(["aws", "s3", "cp", str(part), f"{archive}/{day}.zip", "--only-show-errors",
                        "--endpoint-url", os.environ["AWS_ENDPOINT"]], check=True)
    part.rename(path)
    return path


def archive_only(days: list[date], archive: str, parallel: int) -> None:
    """Copy each day's ZIP from the provider to the archive, loading nothing."""
    state = WORK / "full_tape.archived"
    done = set(state.read_text().split()) if state.exists() else set()
    days = [d for d in days if d.isoformat() not in done]
    log(f"archive: {len(days)} days to copy to {archive}")

    def one(day: date) -> tuple[date, str]:
        if archived(archive, day):
            return day, "already archived"
        path = fetch(day, archive)
        if path is None:
            return day, "no tape (holiday)"
        size = path.stat().st_size
        path.unlink()
        return day, f"{size / 1e6:,.0f} MB"

    failed = []
    with ThreadPoolExecutor(parallel) as pool:
        futures = {pool.submit(one, d): d for d in days}
        for n, f in enumerate(as_completed(futures), 1):
            try:
                day, what = f.result()
            except Exception as error:  # one bad day must not stop the rest
                failed.append(futures[f])
                log(f"archive {n}/{len(days)}: {futures[f]} failed: {error}")
                continue
            with state.open("a") as s:
                s.write(day.isoformat() + "\n")
            log(f"archive {n}/{len(days)}: {day} {what}")
    if failed:
        raise SystemExit(f"{len(failed)} days failed; rerun to retry them: {', '.join(map(str, failed))}")


class Crc32(io.RawIOBase):
    """A readable stream that keeps the CRC-32 of what has been read from it."""

    def __init__(self, raw):
        self.raw, self.crc = raw, 0

    def readable(self) -> bool:
        return True

    def readinto(self, buffer) -> int:
        n = self.raw.readinto(buffer)
        if n:
            self.crc = zlib.crc32(memoryview(buffer)[:n], self.crc)
        return n


def batches(path: Path):
    # Info-ZIP decompresses, not zipfile. Some of the provider's ZIPs are
    # malformed: 2025-04-04 records a 4.65 GB CSV's size wrapped at 4 GiB
    # with no zip64 field, so zipfile stops at 357 MB, and 2025-09-29 has
    # 120 bytes before its first header, which zipfile refuses. unzip reads
    # both whole. The CRC is checked here, against the central directory.
    with zipfile.ZipFile(path) as z:
        member = next(i for i in z.infolist() if i.filename.endswith(".csv"))
    unzip = subprocess.Popen(["unzip", "-p", str(path), member.filename],
                             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    stream = Crc32(unzip.stdout)
    try:
        reader = csv.open_csv(
            stream,
            read_options=csv.ReadOptions(block_size=32 << 20),
            convert_options=csv.ConvertOptions(
                column_types=CSV_TYPES, include_columns=SCHEMA.names, null_values=[""],
                strings_can_be_null=True, true_values=["t", "true"], false_values=["f", "false"],
            ),
        )
        for batch in reader:
            cols = {}
            for f in SCHEMA:
                col = batch.column(f.name)
                if f.type == UTC:
                    col = pc.cast(pc.replace_substring_regex(col, r"([+-]\d\d)$", r"\1:00"), UTC)
                cols[f.name] = col
            yield pa.RecordBatch.from_pydict(cols, schema=SCHEMA)
    finally:
        unzip.kill()
        unzip.wait()
        unzip.stdout.close()
    if stream.crc != member.CRC:
        raise zipfile.BadZipFile(f"CRC-32 {stream.crc:08x} of {member.filename} is not {member.CRC:08x}")


def load(day: date, path: Path, sink: TableSink, inflight: int) -> int:
    rows, t0 = 0, time.time()
    with ThreadPoolExecutor(inflight) as pool:
        pending = set()
        for batch in batches(path):
            pending.add(pool.submit(sink.write_batch, batch))
            if len(pending) >= inflight * 2:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                before = rows
                rows += sum(f.result() for f in done)
                if rows // 1_000_000 > before // 1_000_000:
                    log(f"{day}: {rows:,} rows so far ({rows / (time.time() - t0):,.0f}/s)")
        rows += sum(f.result() for f in pending)
    log(f"{day}: {rows:,} rows in {time.time() - t0:,.0f}s ({rows / max(time.time() - t0, 1e-9):,.0f}/s)")
    return rows


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--start", type=date.fromisoformat, default=EARLIEST)
    p.add_argument("--end", type=date.fromisoformat, default=datetime.now(timezone.utc).date(),
                   help="exclusive; the default leaves out today, whose tape is published after the close")
    p.add_argument("--archive", default="s3://uw-raw/full-tape")
    p.add_argument("--inflight", type=int, default=8, help="inserts in flight per day")
    p.add_argument("--days", type=int, default=4, help="days loaded at once")
    p.add_argument("--keep-local", action="store_true")
    p.add_argument("--archive-only", action="store_true", help="copy the raw files to the archive and load nothing")
    p.add_argument("--parallel", type=int, default=4, help="days copied at once with --archive-only")
    a = p.parse_args()

    if a.archive_only:
        days = [a.start + timedelta(n) for n in range((a.end - a.start).days)]
        archive_only([d for d in days if d.weekday() < 5], a.archive, a.parallel)
        return 0

    state = WORK / "full_tape.done"
    done = set(state.read_text().split()) if state.exists() else set()
    days = [a.start + timedelta(n) for n in range((a.end - a.start).days)]
    days = [d for d in days if d.weekday() < 5 and d.isoformat() not in done]
    sink = TableSink.connect(TABLE, SCHEMA, key="id")
    log(f"full tape: {len(days)} days to load into {TABLE} ({len(done)} already done)")

    # Several days at once: one day's parse runs on a single core, and the
    # node takes far more than one core's worth. Each worker downloads its own
    # day, so downloads overlap loads without a separate prefetch.
    lock = threading.Lock()

    def one(day: date) -> None:
        path = fetch(day, a.archive)
        if path is None:
            log(f"{day}: no tape (holiday)")
        else:
            # A node restart fails the inserts in flight. Loading the day
            # again is safe, since rows are keyed and stored once, so retry
            # it rather than leave it half loaded.
            for attempt in range(1, DAY_ATTEMPTS + 1):
                try:
                    load(day, path, sink, a.inflight)
                    break
                except zipfile.BadZipFile as error:
                    # A stored copy that fails its CRC fails the same way on
                    # every retry, so the day is downloaded again.
                    if attempt == DAY_ATTEMPTS:
                        raise
                    log(f"{day}: attempt {attempt} read a corrupt file ({error}); downloading it again")
                    path = fetch(day, a.archive, fresh=True)
                    if path is None:
                        raise RuntimeError(f"{day}: provider no longer offers this day") from error
                except Exception as error:
                    if attempt == DAY_ATTEMPTS:
                        raise
                    log(f"{day}: attempt {attempt} failed ({error!r}); retrying in {RETRY_WAIT}s")
                    time.sleep(RETRY_WAIT)
            if not a.keep_local:
                path.unlink()
        with lock, state.open("a") as s:
            s.write(day.isoformat() + "\n")

    # Report every day that failed, as it fails. Raising from the first one
    # would wait for every remaining day and then name only that one.
    failed = []
    with ThreadPoolExecutor(a.days) as pool:
        futures = {pool.submit(one, d): d for d in days}
        for f in as_completed(futures):
            if f.exception() is not None:
                failed.append(futures[f])
                log(f"{futures[f]}: failed after {DAY_ATTEMPTS} attempts: {f.exception()!r}")
    if failed:
        log(f"{len(failed)} days failed; rerun to load them: {', '.join(map(str, sorted(failed)))}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
