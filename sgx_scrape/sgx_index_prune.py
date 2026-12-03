"""Prune unusable SGX index rows from index_daily_data.

Why this exists: `index_daily_data` predates the SGX levels pipeline. STI history was
written by the IDX scraper through yfinance, which emitted a row for 2019-12-25 — a SGX
market holiday — with `price = NULL` and the old name "Straits Time Index". SGX's own API
never returns that date, so the row can never be refreshed and every price aggregate sees
a hole.

Scope is deliberately narrow: only rows with `market='sgx'` whose price is NULL or <= 0.
A missing close is not a close, and a zero level is a 100% crash in any series reader.
Nothing else is touched, so the IDX and KLSE rows are out of reach.

Usage:
    python sgx_scrape/sgx_index_prune.py              # dry run: lists what would go
    python sgx_scrape/sgx_index_prune.py --write --yes
"""

import argparse
import logging
import os
import sys

from dotenv import load_dotenv
from supabase import Client, create_client

load_dotenv()

logger = logging.getLogger("sgx_index_prune")

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")

TABLE = "index_daily_data"
MARKET = "sgx"
PAGE = 1000


def create_supabase() -> Client:
    if not SUPABASE_URL or not SUPABASE_KEY:
        logger.error("SUPABASE_URL and SUPABASE_KEY must be set in .env")
        sys.exit(1)
    return create_client(SUPABASE_URL, SUPABASE_KEY)


def is_bad(row: dict) -> bool:
    """A close is unusable when it is missing or non-positive."""
    price = row.get("price")
    return price is None or float(price) <= 0


def find_bad(client: Client) -> list[dict]:
    """Rows in the SGX market slice with no usable price."""
    rows, offset = [], 0
    while True:
        # Filter server-side: the whole SGX slice is only ~6k rows today, but this runs
        # weekly forever, so the query must not grow with the table.
        batch = (client.table(TABLE)
                 .select("index_code,date,price,index_name")
                 .eq("market", MARKET)
                 .or_("price.is.null,price.lte.0")
                 .order("index_code").order("date")
                 .range(offset, offset + PAGE - 1)
                 .execute().data or [])
        rows += [r for r in batch if is_bad(r)]
        if len(batch) < PAGE:
            break
        offset += PAGE
    return rows


def prune(rows: list[dict], client: Client) -> int:
    for row in rows:
        (client.table(TABLE).delete()
         .eq("market", MARKET)
         .eq("index_code", row["index_code"])
         .eq("date", row["date"]).execute())
        logger.info(f"  deleted {row['index_code']} {row['date']} (price={row.get('price')})")
    return len(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description="Prune null/zero-price SGX index rows")
    parser.add_argument("--write", action="store_true", help="apply the deletions")
    parser.add_argument("--yes", action="store_true", help="confirm the write")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] - %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S")

    rows = find_bad(create_supabase())
    logger.info(f"{len(rows)} row(s) with a NULL or non-positive price.")
    for row in rows:
        logger.info(f"  {row['index_code']:<10} {row['date']} price={row.get('price')} "
                    f"name={row.get('index_name')}")

    if not rows:
        return 0
    if not args.write:
        logger.info("Dry run: nothing deleted. Re-run with --write --yes.")
        return 0
    if not args.yes:
        logger.error("--write needs --yes.")
        return 2

    deleted = prune(rows, create_supabase())
    logger.info(f"=== Done. {deleted} row(s) deleted ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
