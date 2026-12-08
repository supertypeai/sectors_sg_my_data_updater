"""One-off backfill of sgx_daily_data rows the daily scraper never wrote for one
counter (C70 sat under an unread SGX security type until `retailpreferenceshares`
was added). Only dates the table has no row for are written, so stored rows (and
their market_cap) are never touched. Not `--mode full`, which rewrites 1y for
every symbol.

    python backfill_missing_prices.py                    # check: compare, write nothing
    python backfill_missing_prices.py --apply            # upsert the missing rows
    python backfill_missing_prices.py --symbol C70.SI --period 1y
"""

import argparse

import pandas as pd

import sgx_screener_scraper_daily as daily

SYMBOL = "C70.SI"
CALENDAR_SYMBOL = "D05.SI"
COLUMNS = ["symbol", "date", "open", "high", "low", "close", "volume"]


def stored_rows(client, symbol, first_date):
    rows, start = [], 0
    while True:
        page = (client.table(daily.DAILY_TABLE).select(",".join(COLUMNS))
                .eq("symbol", symbol).gte("date", first_date).order("date")
                .range(start, start + daily.PAGE_SIZE - 1).execute().data)
        rows += page
        if len(page) < daily.PAGE_SIZE:
            return pd.DataFrame(rows, columns=COLUMNS)
        start += daily.PAGE_SIZE


def missing_rows(feed, stored):
    return feed[~feed["date"].isin(set(stored["date"]))].sort_values("date")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--symbol", default=SYMBOL, help="stored symbol (default %(default)s)")
    ap.add_argument("--period", default="1y", help="SGX historic period (default %(default)s)")
    ap.add_argument("--apply", action="store_true", help="write the missing rows (default: check only)")
    args = ap.parse_args()

    client = daily.create_supabase()
    company = (client.table("sgx_companies").select("symbol,currency,sector")
               .eq("symbol", args.symbol).execute().data)
    if not company:
        raise SystemExit(f"{args.symbol} is not in sgx_companies")
    code = args.symbol.removesuffix(".SI")
    base = pd.DataFrame([{**company[0], "api_symbol": code}])
    base["is_reit"] = base["sector"].str.upper() == "REIT"
    fx = daily._fx_by_symbol(base)[args.symbol]

    feed = daily._fetch_historic_single(code, args.period, bool(base["is_reit"][0]), fx)
    if feed.empty:
        raise SystemExit(f"SGX returned no {args.period} history for {code}")
    feed["symbol"] = args.symbol
    feed = feed.dropna(subset=["close"])

    stored = stored_rows(client, args.symbol, feed["date"].min())
    # The feed also carries exchange holidays (2026-01-01); only sessions the
    # table holds for a liquid counter count.
    sessions = set(stored_rows(client, CALENDAR_SYMBOL, feed["date"].min())["date"])
    missing = missing_rows(feed[feed["date"].isin(sessions)], stored)
    overlap = feed.merge(stored, on=["symbol", "date"], suffixes=("", "_db"))
    changed = overlap[(overlap["close"] - overlap["close_db"]).abs() > 1e-6]
    print(f"{args.symbol}: feed {len(feed)} rows {feed['date'].min()}..{feed['date'].max()}, "
          f"stored {len(stored)}, missing {len(missing)}, stored rows differing from feed {len(changed)} (left alone)")
    if len(changed):
        print(changed[["date", "close", "close_db", "volume", "volume_db"]].head(5).to_string(index=False))
    if len(missing):
        print(f"missing {missing['date'].min()}..{missing['date'].max()}, "
              f"{int((missing['volume'] > 0).sum())} with volume > 0")
        print(missing.head(5).to_string(index=False))
        print("...")
        print(missing.tail(5).to_string(index=False))

    if not args.apply:
        print("check only: nothing written (pass --apply to upsert the missing rows)")
        return
    records = missing[COLUMNS].to_dict(orient="records")
    for i in range(0, len(records), daily.BATCH_SIZE):
        client.table(daily.DAILY_TABLE).upsert(records[i:i + daily.BATCH_SIZE]).execute()
    print(f"upserted {len(records)} rows into {daily.DAILY_TABLE}")


if __name__ == "__main__":
    main()
