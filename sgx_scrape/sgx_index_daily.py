"""SGX index daily levels → index_daily_data (IDX counterpart parity).

`sectors_indices_company_list/index_daily_data_scraper.py` writes the IDX side of
`index_daily_data` (IHSG, LQ45, …) plus STI/KLSE from yfinance. SGX publishes the
same daily close for its own indices through a public JSON endpoint, so STI and the
FTSE ST family stop depending on yfinance and the SGX-only indices become available
in `get_indices_price_changes()` with no schema change: the table's grain is
`(date, index_code)` and the function is generic over `index_code`.

Endpoint shape (verified 2026-11-30):
  GET /indices/v1.0                                  -> catalogue + today's snapshot
  GET /indices/v1.0/charts/historic/code/{pid}/{p}   -> daily rows, p in 1m/3m/6m/1y/2y/5y/10y
      row: {op, lp, h, l, vl, nd, pid, n, ig, trading_time:"YYYYMMDD_HHMMSS"}
      `lp` is the close; `trading_time` is 09:20 on trading days. `10y` starts 2016-12-01;
      `all`/`max` return nothing.

Timestamps are UTC, so the date is taken in Singapore time: STI prints 09:20 UTC (17:20 SGT,
same day), while the iEdge Next 50 series prints 16:00 UTC — 00:00 SGT the next day. Those
two also run on the SGX derivatives calendar, so they carry a flat previous close on days the
cash market is shut (e.g. 2024-12-25); those rows are published values and are kept.

Two things the API does not give us, and why the code looks like this:
  * A dead series answers HTTP 200 with an empty list instead of 404, so "no rows"
    and "delisted" look identical. Staleness is therefore decided on the last
    trading_time, not on the response.
  * Licensed vendor indices (iEdge, MSCI, CSI, crypto) are in the same catalogue as
    SGX's own. Only the SGX-owned/FTSE ST set is ingested — the same "managed codes"
    scoping the IDX pipeline applies to its 14 announcement codes.

Usage:
    python sgx_scrape/sgx_index_daily.py                     # dry run, 10y backfill
    python sgx_scrape/sgx_index_daily.py --incremental       # dry run, 1 month
    python sgx_scrape/sgx_index_daily.py --write --yes       # the daily cron
    python sgx_scrape/sgx_index_daily.py --csv out.csv       # dump instead of upsert
"""

import argparse
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone

import requests
from dotenv import load_dotenv
from supabase import Client, create_client

load_dotenv()

logger = logging.getLogger("sgx_index_daily")

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")

TABLE = "index_daily_data"
CATALOGUE_URL = "https://api.sgx.com/indices/v1.0?params=pid,n"
HISTORIC_URL = "https://api.sgx.com/indices/v1.0/charts/historic/code/{pid}/{period}"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    "Accept": "application/json, text/plain, */*",
    "Origin": "https://www.sgx.com",
    "Referer": "https://www.sgx.com/",
}
PERIOD_BACKFILL = "10y"
PERIOD_INCREMENTAL = "1m"
BATCH_SIZE = 500
STALE_DAYS = 30
TIMEOUT = 30
ATTEMPTS = 3

# PURE-SGX indices: every constituent is SGX-listed (verified against the published
# constituent tables — see the index_market_mix classification). These are the only
# indices whose membership and level series both exist.
PURE_SGX = [
    ".STI",      # Straits Times Index (30 constituents, all SGX)
    "SGN50N",    # iEdge Singapore Next 50 (NTR) (50, all SGX)
    "SGN50LN",   # iEdge Singapore Next 50 Liquidity Weighted (NTR) (50, all SGX)
]

# FTSE ST family + regional FTSE indices. SGX publishes no constituents for any of
# them (0 lists on the site, 0 in the 851 bulletins, 0 methodology PDFs), so they are
# NOT tracked by default: an index with levels but no membership is half a record.
# `--include-ftse` adds them for a levels-only load.
FTSE_ST = [
    ".FTFSTAS",    # FTSE ST All-share
    ".FTFSTICA",   # FTSE ST Catalist
    ".FTFSTLM",    # FTSE ST Large Mid Cap
    ".FTFSTM",     # FTSE ST Mid Cap
    ".FTFSTS",     # FTSE ST Small Cap
    ".FTFSTC",     # FTSE ST China
    ".FTFSTF",     # FTSE ST Fledgling
    ".FTASEAN40",  # FTSE / ASEAN 40 (upstream gap 2024-04-04..2024-05-16)
    ".FTSGS100",   # FTSE SGX Asia Shariah 100
    "FSTACC",      # FTSE ST Consumer Goods & Services (illiquid: last print lags)
]

CODES = list(PURE_SGX)

# The iEdge Next 50 closes for session D are published on the next afternoon (SGX
# indices API: 12-03 was absent at 07:12 UTC on 12-04 and present at 19:19 UTC), so
# they trail .STI by one session. Any more than that is a missed publication.
REFERENCE = ".STI"
ALLOWED_LAG = {"SGN50N": 1, "SGN50LN": 1}

# Retired series: the API still lists them and answers 200, so ingesting them would
# write a permanent gap. Kept here to document the exclusion, and so reviving one is
# a single-line move into CODES.
RETIRED = {
    ".FTFSTAM": "no series",
    ".FTFSTAS0001": "series ends 2021-03-19",
    ".FTFSTAS1000": "series ends 2021-03-19",
    ".FTFSTAS2000": "series ends 2021-03-19",
    ".FTFSTAS3000": "series ends 2021-03-19",
    ".FTFSTAS4000": "series ends 2021-03-19",
    ".FTFSTAS5000": "series ends 2021-03-19",
    ".FTFSTAS6000": "series ends 2021-03-19",
    ".FTFSTAS7000": "series ends 2021-03-19",
    ".FTFSTAS8000": "series ends 2021-03-19",
    ".FTFSTAS8600": "series ends 2021-03-19",
    ".FTFSTAS8630": "series ends 2021-03-19",
    ".FTFSTAS8670": "series ends 2021-03-19",
    ".FTFSTAS9000": "series ends 2021-03-19",
    "FSTACT": "no series",
}

# ponytail: only the two indices SGX guarantees the whole history for get a hard
# floor. Anything broader needs a published per-index history start the API lacks.
HARD_MIN_ROWS = {".STI": 2500, ".FTFSTAS": 2500}
SOFT_MIN_ROWS = 2000


def create_supabase() -> Client:
    if not SUPABASE_URL or not SUPABASE_KEY:
        logger.error("SUPABASE_URL and SUPABASE_KEY must be set in .env")
        sys.exit(1)
    return create_client(SUPABASE_URL, SUPABASE_KEY)


def _get(url: str, params: dict | None = None) -> dict:
    """GET with the same transient-only retry policy as the corporate-actions scraper:
    5xx/408/429 are retried, a 4xx never succeeds on a second try."""
    last = None
    for attempt in range(ATTEMPTS):
        try:
            resp = requests.get(url, params=params, headers=HEADERS, timeout=TIMEOUT)
            if resp.status_code >= 500 or resp.status_code in (408, 429):
                last = f"HTTP {resp.status_code}"
            elif resp.status_code >= 400:
                resp.raise_for_status()
            else:
                return resp.json()
        except Exception as exc:
            last = f"{type(exc).__name__}: {str(exc)[:80]}"
        if attempt + 1 < ATTEMPTS:
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"{url} failed after {ATTEMPTS} attempts: {last}")


def fetch_catalogue() -> dict:
    """{pid: index name} for every index SGX lists. Used for the stored index_name."""
    payload = _get(CATALOGUE_URL)
    rows = payload.get("data") or []
    logger.info(f"Catalogue: {len(rows)} indices listed.")
    return {r["pid"]: (r.get("n") or r["pid"]) for r in rows if r.get("pid")}


def index_code(pid: str) -> str:
    """Stored code: no leading dot, upper case ("STI", "FTFSTAS").

    Matches idx_announcement.normalise() on the IDX side, which is what makes the
    codes comparable across markets, and keeps the existing STI rows addressable.
    """
    return str(pid).lstrip(".").upper()


def sg_date(stamp: str) -> str:
    """YYYYMMDD of the Singapore trading day for a `trading_time` stamp.

    The API stamps are UTC: STI closes at 09:20 UTC (17:20 SGT, same day), but the iEdge
    Next 50 series prints at 16:00 UTC, which is 00:00 SGT *the next day*. Taking the raw
    date put every second series one day early — 409 of its 2,053 rows landed on a Sunday
    and none of its dates matched an STI trading day. Converting to SGT fixes both series
    without special-casing either.
    """
    stamp = str(stamp)
    # Date-only payloads carry no time, so there is no timezone to apply.
    if len(stamp) < 15:
        return f"{stamp[0:4]}-{stamp[4:6]}-{stamp[6:8]}"
    moment = datetime.strptime(stamp[:15], "%Y%m%d_%H%M%S") + timedelta(hours=8)
    return moment.strftime("%Y-%m-%d")


def to_records(pid: str, name: str, rows: list[dict], since: str | None = None) -> list[dict]:
    """Historic API rows -> index_daily_data rows. `lp` is the close (2dp, like IDX).

    `since` (YYYY-MM-DD) trims the front: the IDX rows all start 2019-01-02 because that
    is where its sources begin, and matching that keeps the two markets comparable in the
    same table instead of making SGX the only 10-year series.
    """
    code = index_code(pid)
    records = []
    for row in rows:
        stamp = str(row.get("trading_time") or "")
        close = row.get("lp")
        # FSTACC prints 0.0 on 14 non-trading days in 2019-2021; a zero level is
        # missing data, not a close, and writing it would put a 100% crash in the series.
        if len(stamp) < 8 or close is None or float(close) <= 0:
            continue
        day = sg_date(stamp)
        if since and day < since:
            continue
        records.append({
            "date": day,
            "index_code": code,
            "price": round(float(close), 2),
            "market": "sgx",
            # The row's own name drifts (leading/trailing spaces, renames between
            # downloads); the catalogue name is the canonical one, same as the IDX side
            # taking index_name from index_name.csv.
            "index_name": (name or str(row.get("n") or "")).strip(),
        })
    # ON CONFLICT cannot touch a row twice, so one statement per (code, date) pair.
    deduped = {r["date"]: r for r in records}
    return [deduped[d] for d in sorted(deduped)]


def last_date(rows: list[dict]) -> date | None:
    stamps = sorted(str(r.get("trading_time") or "") for r in rows if r.get("trading_time"))
    if not stamps or len(stamps[-1]) < 8:
        return None
    return datetime.strptime(stamps[-1][:8], "%Y%m%d").date()


def is_stale(rows: list[dict], today: date | None = None) -> bool:
    """An empty list is not evidence of retirement by itself, but a series whose last
    print is older than STALE_DAYS is: SGX answers 200 with an empty body either way."""
    today = today or datetime.now(timezone.utc).date()
    last = last_date(rows)
    return last is not None and (today - last) > timedelta(days=STALE_DAYS)


def check_rows(pid: str, count: int, period: str) -> str | None:
    """Complaint about the row count, or None when the series looks sane."""
    if count == 0:
        return "no rows returned"
    floor = HARD_MIN_ROWS.get(pid) if period == PERIOD_BACKFILL else None
    if floor is not None and count < floor:
        raise SystemExit(
            f"{pid}: {count} rows for {period} is below the {floor}-row floor — "
            "the series or the response shape changed, refusing to write"
        )
    if period == PERIOD_BACKFILL and count < SOFT_MIN_ROWS:
        return f"only {count} rows for {period}"
    return None


def collect(period: str, codes: list[str], since: str | None = None) -> tuple[list[dict], dict]:
    """{pid: rows} -> (records to write, skipped report)."""
    catalogue = fetch_catalogue()
    records, skipped = [], {}
    for pid in codes:
        if pid in RETIRED:
            skipped[pid] = f"retired ({RETIRED[pid]})"
            continue
        try:
            payload = _get(HISTORIC_URL.format(pid=pid, period=period))
        except Exception as exc:
            skipped[pid] = f"fetch failed: {exc}"
            logger.warning(f"[{pid}] fetch failed: {exc}")
            continue
        rows = payload.get("data") or []
        complaint = check_rows(pid, len(rows), period)
        if complaint:
            skipped[pid] = complaint
            logger.warning(f"[{pid}] skipped: {complaint}")
            continue
        if is_stale(rows):
            skipped[pid] = f"stale (last print {last_date(rows)})"
            logger.warning(f"[{pid}] skipped: last print {last_date(rows)}")
            continue
        name = catalogue.get(pid, pid)
        mapped = to_records(pid, name, rows, since)
        if not mapped:
            reason = f"nothing on/after {since}" if since else "no usable rows"
            skipped[pid] = reason
            logger.warning(f"[{pid}] skipped: {reason}")
            continue
        logger.info(f"[{pid}] {len(mapped)} rows {mapped[0]['date']} .. {mapped[-1]['date']}")
        records.extend(mapped)
    return records, skipped


def sessions_behind(records: list[dict], codes: list[str]) -> dict[str, int]:
    """{index_code: reference sessions after its last row} for every tracked code past
    its allowed lag; a code with no rows at all is a full window behind. Empty when
    the reference itself was not collected."""
    reference = index_code(REFERENCE)
    sessions = sorted({r["date"] for r in records if r["index_code"] == reference})
    last = {}
    for r in records:
        last[r["index_code"]] = max(last.get(r["index_code"], ""), r["date"])
    behind = {code: sum(s > last.get(code, "") for s in sessions)
              for code in map(index_code, codes) if code != reference}
    return {code: n for code, n in behind.items() if n > ALLOWED_LAG.get(code, 0)}


def upsert_records(records: list[dict], client: Client) -> int:
    total = len(records)
    for i in range(0, total, BATCH_SIZE):
        batch = records[i:i + BATCH_SIZE]
        client.table(TABLE).upsert(batch, on_conflict="date,index_code").execute()
        logger.info(f"  Upserted: {min(i + BATCH_SIZE, total)}/{total}")
    return total


def main() -> int:
    parser = argparse.ArgumentParser(description="SGX index daily levels -> index_daily_data")
    parser.add_argument("--incremental", action="store_true",
                        help=f"refetch the last month ('{PERIOD_INCREMENTAL}') instead of the "
                             f"full '{PERIOD_BACKFILL}' backfill; writes are idempotent")
    parser.add_argument("--since", metavar="YYYY-MM-DD",
                        help="drop rows before this date (use 2019-01-02 to match the IDX series)")
    parser.add_argument("--codes", nargs="+", help="override the tracked pids (e.g. .STI)")
    parser.add_argument("--include-ftse", action="store_true",
                        help="also track the FTSE ST family + regional FTSE indices (levels only, no membership)")
    parser.add_argument("--csv", help="write the rows to this CSV instead of the DB")
    parser.add_argument("--write", action="store_true", help="upsert to the DB")
    parser.add_argument("--yes", action="store_true", help="confirm the write without a prompt")
    parser.add_argument("--fail-on-lag", action="store_true",
                        help="exit 1 when a code trails the reference beyond its allowed lag "
                             "(otherwise only warn: an early pass can precede the Next 50 close)")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    period = PERIOD_INCREMENTAL if args.incremental else PERIOD_BACKFILL
    codes = args.codes or (CODES + FTSE_ST if args.include_ftse else CODES)
    logger.info(f"=== SGX index levels started (period: {period}, {len(codes)} code(s)) ===")

    records, skipped = collect(period, codes, args.since)
    logger.info(f"Collected {len(records)} row(s); {len(skipped)} code(s) skipped.")
    for pid, reason in skipped.items():
        logger.info(f"  skipped {pid}: {reason}")

    if not records:
        logger.error("Nothing collected — refusing to finish successfully.")
        return 1

    behind = sessions_behind(records, codes)
    for code, n in behind.items():
        logger.log(logging.ERROR if args.fail_on_lag else logging.WARNING,
                   f"{code} is {n} {REFERENCE} session(s) behind (allowed {ALLOWED_LAG.get(code, 0)})")

    if args.csv:
        import csv
        with open(args.csv, "w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=["date", "index_code", "price", "index_name", "market"])
            writer.writeheader()
            writer.writerows(records)
        logger.info(f"Wrote {len(records)} rows to {args.csv}")
        return 0

    if not args.write:
        by_code = {}
        for r in records:
            by_code.setdefault(r["index_code"], []).append(r)
        for code, rows in sorted(by_code.items()):
            logger.info(f"  {code:<12} {len(rows):>5} rows  {rows[0]['date']} .. {rows[-1]['date']}"
                        f"  last price {rows[-1]['price']}  {rows[-1]['index_name']}")
        logger.info("Dry run: nothing written. Re-run with --write --yes.")
        return 0

    if not args.yes:
        logger.error("--write needs --yes (this upserts into index_daily_data).")
        return 2

    written = upsert_records(records, create_supabase())
    logger.info(f"=== Done. {written} rows upserted into '{TABLE}' ===")
    # After the write, so what did arrive is kept; the exit code is what alerts.
    return 1 if behind and args.fail_on_lag else 0


if __name__ == "__main__":
    sys.exit(main())
