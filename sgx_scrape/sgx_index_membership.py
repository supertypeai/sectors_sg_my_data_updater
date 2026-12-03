"""SGX index membership → sgx_companies.indices (IDX counterpart parity).

The IDX side fills `idx_company_profile.indices` from official announcement zips
(`data_automation.py`). SGX publishes no announcement feed for index reviews, so the
only public source is the CMS page model behind each index product page:

    GET https://www.sgx.com/config/appconfig.json          -> CMS_VERSION, CMS_API_URL
    GET {CMS_API_URL}?queryId={CMS_VERSION}:page
        &variables={"path":"/indices/products/<slug>","lang":"EN"}
        -> data.route.data.data.constituents[].data.constituent.data.identifier

Only three indices have that list (verified: 879 catalogue slugs, 7 publish any
constituents, of which these three are the SGX-only ones). Everything else — the whole
FTSE ST family included — publishes nothing, so nothing is written for it.

Reconcile, not add: a symbol that leaves a managed index loses the code, and codes
outside MANAGED are never touched. Same semantics as push_to_supabase() on IDX.

Usage:
    python sgx_scrape/sgx_index_membership.py              # dry run: prints the diff
    python sgx_scrape/sgx_index_membership.py --write --yes
"""

import argparse
import logging
import os
import sys
import time

import requests
from dotenv import load_dotenv
from supabase import Client, create_client

load_dotenv()

logger = logging.getLogger("sgx_index_membership")

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")

TABLE = "sgx_companies"
APP_CONFIG_URL = "https://www.sgx.com/config/appconfig.json"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    "Accept": "application/json, text/plain, */*",
    "Origin": "https://www.sgx.com",
    "Referer": "https://www.sgx.com/",
}
TIMEOUT = 60
ATTEMPTS = 3

# slug -> (stored index code, exact constituent count SGX publishes)
MANAGED = {
    "sti": ("STI", 30),
    "sgn50n": ("SGN50N", 50),
    "sgn50ln": ("SGN50LN", 50),
}


def create_supabase() -> Client:
    if not SUPABASE_URL or not SUPABASE_KEY:
        logger.error("SUPABASE_URL and SUPABASE_KEY must be set in .env")
        sys.exit(1)
    return create_client(SUPABASE_URL, SUPABASE_KEY)


def _get(url: str, params: dict | None = None) -> dict:
    """Transient-only retry, same policy as the other SGX scrapers."""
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


def cms_config() -> tuple[str, str]:
    cfg = _get(APP_CONFIG_URL)
    return cfg["CMS_VERSION"], cfg["endpoints"]["CMS_API_URL"]


def constituents(version: str, api: str, slug: str) -> list[str]:
    """Exchange codes of one index, e.g. ['A17U', 'C38U', ...]."""
    payload = _get(api, {
        "queryId": f"{version}:page",
        "variables": f'{{"path":"/indices/products/{slug}","lang":"EN"}}',
    })
    data = (((payload.get("data") or {}).get("route") or {}).get("data") or {}).get("data") or {}
    codes = []
    for item in data.get("constituents") or []:
        try:
            code = str(item["data"]["constituent"]["data"]["identifier"]).strip()
        except (KeyError, TypeError):
            continue
        if code:
            codes.append(code)
    return codes


def collect() -> dict:
    """{index code: {'SI' symbols}} for every managed index, guarded on the count."""
    version, api = cms_config()
    out = {}
    for slug, (code, expected) in MANAGED.items():
        codes = constituents(version, api, slug)
        if len(codes) != expected:
            raise SystemExit(
                f"{slug}: {len(codes)} constituents, expected {expected} — the page format "
                "or the index composition changed, refusing to write"
            )
        out[code] = {c + ".SI" for c in codes}
        logger.info(f"[{slug}] {len(codes)} constituents -> index code {code}")
    return out


def fetch_held(client: Client) -> dict:
    """{symbol: [index codes]} for every company row."""
    rows, offset = [], 0
    while True:
        batch = (client.table(TABLE).select("symbol,indices").order("symbol")
                 .range(offset, offset + 999).execute().data or [])
        rows += batch
        if len(batch) < 1000:
            break
        offset += 1000
    return {(r["symbol"]): list(r.get("indices") or []) for r in rows}, {r["symbol"] for r in rows}


def plan(desired: dict, held: dict, known: set) -> list[dict]:
    """Rows whose membership changes, with the exact before/after."""
    managed = set(desired)
    updates, unknown = [], set()
    for code, symbols in desired.items():
        for symbol in symbols:
            if symbol not in known:
                unknown.add(symbol)
    for symbol in sorted(known):
        current = set(held.get(symbol, []))
        target = (current - managed) | {code for code, syms in desired.items() if symbol in syms}
        if target != current:
            updates.append({"symbol": symbol,
                            "added": sorted(target - current),
                            "removed": sorted(current - target),
                            "indices": sorted(target)})
    if unknown:
        logger.warning(f"{len(unknown)} constituent(s) missing from {TABLE}: {sorted(unknown)[:10]}")
    return updates


def apply(updates: list[dict], client: Client) -> int:
    """One PATCH per distinct resulting array, not one per symbol.

    Today that is two calls ({STI} and {SGN50N,SGN50LN}) instead of eighty, and the
    number of round-trips stays flat as the tagged universe grows.
    sgx_companies has no updated_on column (idx_company_profile does), so only the
    membership array is written.
    """
    groups: dict[tuple, list[str]] = {}
    for row in updates:
        groups.setdefault(tuple(row["indices"]), []).append(row["symbol"])
    for indices, symbols in groups.items():
        (client.table(TABLE)
         .update({"indices": list(indices)})
         .in_("symbol", symbols).execute())
        logger.info(f"  {len(symbols):>3} symbol(s) <- {list(indices)}")
    return len(updates)


def main() -> int:
    parser = argparse.ArgumentParser(description="SGX index membership -> sgx_companies.indices")
    parser.add_argument("--write", action="store_true", help="apply the diff")
    parser.add_argument("--yes", action="store_true", help="confirm the write")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s [%(levelname)s] - %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S")

    desired = collect()
    client = create_supabase()
    held, known = fetch_held(client)
    updates = plan(desired, held, known)

    logger.info(f"{len(updates)} row(s) to change out of {len(known)} companies.")
    by_added = {}
    for row in updates:
        by_added.setdefault(",".join(row["added"]), 0)
        by_added[",".join(row["added"])] += 1
    for added, count in sorted(by_added.items()):
        logger.info(f"  +[{added}] -> {count} company(ies)")

    if not updates:
        logger.info("Nothing to do.")
        return 0
    if not args.write:
        logger.info("Dry run: nothing written. Re-run with --write --yes.")
        return 0
    if not args.yes:
        logger.error("--write needs --yes (this updates sgx_companies.indices).")
        return 2

    changed = apply(updates, client)
    logger.info(f"=== Done. {changed} row(s) updated ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
