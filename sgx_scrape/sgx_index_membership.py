"""SGX index membership → sgx_companies.indices (IDX counterpart parity).

Two source types:

1. CMS page model for the three indices SGX publishes full member lists for:
   GET https://www.sgx.com/config/appconfig.json          -> CMS_VERSION, CMS_API_URL
   GET {CMS_API_URL}?queryId={CMS_VERSION}:page
       &variables={"path":"/indices/products/<slug>","lang":"EN"}
       -> data.route.data.data.constituents[].data.constituent.data.identifier

   STI (30), SGN50N (50), SGN50LN (50). Everything else on the SGX site publishes
   no full list (the whole FTSE ST family included).

2. ETF holdings / PCV for three more SGX indices whose factsheets publish only
   Top 10:
   - SREITLSP (iEdge S-REIT Leaders, 24): CSOP iEdge S-REIT Leaders Index ETF
     holdings API. Direct replication; all 24 are SGX-listed.
   - SGLC40CN (iEdge-OCBC Singapore Low Carbon Select 40 Capped, 40): Lion-OSPL
     Low Carbon ETF Portfolio Composition File (PDF). Direct replication; 32
     SGX-listed, 8 foreign-listed (no sgx_companies row, skipped).
   - SIMSCI (MSCI Singapore, 14): iShares MSCI Singapore ETF (EWS) holdings CSV.
     Index-tracking; 12 SGX-listed, Sea/Grab are foreign-listed (skipped).

   Source rows map to SGX codes through the explicit tables below. An unmapped
   key aborts the run: an index review must be checked against the mapping
   before anything is written, same fail-closed rule as the count guard.

Reconcile, not add: a symbol that leaves a managed index loses the code, and codes
outside MANAGED are never touched. Same semantics as push_to_supabase() on IDX.

Usage:
    python sgx_scrape/sgx_index_membership.py              # dry run: prints the diff
    python sgx_scrape/sgx_index_membership.py --write --yes
"""

import argparse
import csv
import io
import logging
import os
import re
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

# --- Non-CMS sources --------------------------------------------------------
# CSOP iEdge S-REIT Leaders Index ETF → SREITLSP (S-REIT Leaders, 24)
CSOP_URL = "https://website-api.csopasset.com/cmsApi/Holdings/product/list?limit=100&offset=0"
CSOP_PRODUCT = "CSOP iEdge S-REIT Leaders Index ETF"
CSOP_COUNT = 24
CSOP_MAP = {
    "CICT": "C38U", "KDCREIT": "AJBU", "CLAR": "A17U", "MPACT": "N2IU",
    "MLT": "M44U", "KREIT": "K71U", "SUN": "T82U", "FLT": "BUOU",
    "MINT": "ME8U", "FCT": "J69U", "LREIT": "JYEU", "CLAS": "HMN",
    "CAREIT": "8C8U", "PREIT": "C2PU", "CLINT": "CY6U", "UIBREIT": "UIBU",
    "NTTDCR": "NTDU", "AAREIT": "O5RU", "EREIT": "9A4U", "DCREIT": "DCRU",
    "SGREIT": "P40U", "CLCT": "AU8U", "CDREIT": "J85", "FEHT": "Q5T",
}

# Lion-OSPL Low Carbon ETF PCV → SGLC40CN (OCBC Singapore Low Carbon Select 40
# Capped, 40 rows, 32 SGX-listed). Keyed by ISIN; None = listed elsewhere only.
LION_URL = "https://lgi.dzhintl.com/doc/uploads/documents/index.php?type=IH&fid=SSLLCF&lang=EN"
LION_COUNT = 40
LION_SGX_COUNT = 32
LION_MAP = {
    "KYG9066F1019": None,   # Trip.com Group (HK)
    "SG1T75931496": "Z74",  # SingTel
    "SG1M31001969": "U11",  # UOB
    "SG1L01001701": "D05",  # DBS
    "SG1S04926220": "O39",  # OCBC
    "US81141R1005": None,   # Sea (NYSE)
    "SG1J26887955": "S68",  # SGX
    "SG1F60858221": "S63",  # ST Engineering
    "SG1M51904654": "C38U", # CICT
    "SG1U76934819": "BS6",  # Yangzijiang Shipbuilding
    "SG1U68934629": "BN4",  # Keppel
    "SG1M77906915": "A17U", # CapitaLand Ascendas REIT
    "US46591M1099": None,   # JOYY (Nasdaq)
    "KYG4124C1096": None,   # Grab (Nasdaq)
    "SG9999000020": None,   # Flex (Nasdaq)
    "SG1S83002349": "U14",  # UOL
    "SG0531000230": "V03",  # Venture
    "SG1I52882764": "S58",  # SATS
    "SG1S03926213": "M44U", # Mapletree Logistics Trust
    "SG9999015267": None,   # BOC Aviation (HK)
    "SG1T22929874": "K71U", # Keppel REIT
    "SG1R89002252": "C09",  # City Developments
    "SG1T60930966": "J69U", # Frasers Centrepoint Trust
    "SG1DH9000006": "CJLU", # NetLink NBN Trust
    "SG2C32962814": "ME8U", # Mapletree Industrial Trust
    "SG1Q52922370": "T82U", # Suntec REIT
    "SG2D18969584": "N2IU", # Mapletree Pan Asia Commercial Trust
    "SGXC16332337": "HMN",  # CapitaLand Ascott Trust
    "SG1CI9000006": "BUOU", # Frasers Logistics & Commercial Trust
    "SG1V52937132": "C2PU", # Parkway Life REIT
    "SG1D25001158": "H02",  # Haw Par
    "SGXC61949712": "JYEU", # Lendlease Global Commercial REIT
    "SG2D54973185": "OV8",  # Sheng Siong
    "SG1BA1000003": "AWX",  # AEM Holdings
    "SG1AF5000000": "AIY",  # iFAST
    "SGXC55341835": "9A4U", # ESR-REIT
    "SG1J94892465": "558",  # UMS Integration
    "KYG622681008": None,   # Mobvista (HK)
    "SGXE65760014": "VC2",  # Olam Group
    "SG1V07936171": None,   # China XLX Fertiliser (HK)
}
LION_ROW = re.compile(
    r"^(.*?)\s+([\d.]+)\s+([A-Z]{3})\s+([\d,]+)\s+([A-Z0-9]{12})\s+"
    r"([A-Z0-9]+)\s+([A-Z0-9.]+)\s+([\d.]+)\s+([\d.]+)$"
)

# iShares MSCI Singapore ETF (EWS) latest-holdings.csv → SIMSCI (MSCI Singapore,
# 14 equity holdings, 12 SGX-listed; Sea and Grab are foreign-listed).
EWS_URL = "https://www.ishares.com/us/products/239678/ishares-msci-singapore-etf/latest-holdings.csv"
EWS_COUNT = 14
EWS_SGX_COUNT = 12
EWS_MAP = {
    "D05": "D05", "O39": "O39", "SE": None, "S63": "S63", "BS6": "BS6",
    "Z74": "Z74", "C6L": "C6L", "GRAB": None, "S68": "S68", "U11": "U11",
    "BN4": "BN4", "F34": "F34", "CICT": "C38U", "9CI": "9CI",
}

def create_supabase() -> Client:
    if not SUPABASE_URL or not SUPABASE_KEY:
        logger.error("SUPABASE_URL and SUPABASE_KEY must be set in .env")
        sys.exit(1)
    return create_client(SUPABASE_URL, SUPABASE_KEY)


def _request(url: str, params: dict | None = None, json_body: dict | None = None,
             kind: str = "json", headers: dict | None = None):
    """Transient-only retry, same policy as the other SGX scrapers."""
    last = None
    for attempt in range(ATTEMPTS):
        try:
            resp = requests.request(
                "POST" if json_body is not None else "GET",
                url, params=params, json=json_body,
                headers=headers or HEADERS, timeout=TIMEOUT,
            )
            if resp.status_code >= 500 or resp.status_code in (408, 429):
                last = f"HTTP {resp.status_code}"
            elif resp.status_code >= 400:
                resp.raise_for_status()
            else:
                if kind == "json":
                    return resp.json()
                if kind == "text":
                    return resp.text
                return resp.content
        except Exception as exc:
            last = f"{type(exc).__name__}: {str(exc)[:80]}"
        if attempt + 1 < ATTEMPTS:
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"{url} failed after {ATTEMPTS} attempts: {last}")


def _get(url: str, params: dict | None = None) -> dict:
    return _request(url, params=params)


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


def _symbols_from_mapping(keys: list[str], mapping: dict, *, label: str,
                          expected_total: int, expected_sgx: int) -> set[str]:
    """Validate row count + mapping coverage; return {SGX code.SI}."""
    if len(keys) != expected_total:
        raise SystemExit(
            f"{label}: {len(keys)} rows, expected {expected_total} — source layout "
            "or composition changed, refusing to write"
        )
    unknown = sorted({k for k in keys if k not in mapping})
    if unknown:
        raise SystemExit(
            f"{label}: unmapped {unknown[:5]} — review the mapping before writing"
        )
    symbols = {mapping[k] for k in keys if mapping[k]}
    if len(symbols) != expected_sgx:
        raise SystemExit(
            f"{label}: {len(symbols)} SGX symbols, expected {expected_sgx} — check "
            "mapping or composition"
        )
    return {f"{code}.SI" for code in symbols}


def parse_csop(payload: dict) -> set[str]:
    data = payload.get("data") or {}
    rows = data.get("rows") or []
    if str(data.get("total")) != str(CSOP_COUNT):
        raise SystemExit(
            f"csop: total {data.get('total')} != {CSOP_COUNT} — refusing to write"
        )
    tickers = []
    for row in rows:
        raw = str(row.get("ExchgTicker") or "").strip()
        tickers.append(raw.split()[0] if raw else "")
    return _symbols_from_mapping(
        tickers, CSOP_MAP, label="csop", expected_total=CSOP_COUNT,
        expected_sgx=CSOP_COUNT,
    )


def fetch_csop() -> set[str]:
    payload = _request(CSOP_URL, json_body={
        "productName": CSOP_PRODUCT, "sord": "desc", "sort": "Weighting",
    })
    symbols = parse_csop(payload)
    logger.info(f"[SREITLSP] {len(symbols)} constituents from CSOP ETF")
    return symbols


def parse_lcv(text: str) -> set[str]:
    isins = [m.group(5) for line in text.splitlines()
             if (m := LION_ROW.match(line.strip()))]
    return _symbols_from_mapping(
        isins, LION_MAP, label="low-carbon-40", expected_total=LION_COUNT,
        expected_sgx=LION_SGX_COUNT,
    )


def fetch_lcv() -> set[str]:
    from pypdf import PdfReader

    blob = _request(LION_URL, kind="bytes")
    reader = PdfReader(io.BytesIO(blob))
    text = "\n".join(page.extract_text() or "" for page in reader.pages)
    symbols = parse_lcv(text)
    logger.info(f"[SGLC40CN] {len(symbols)} SGX constituents from Lion-OSPL PCV")
    return symbols


def parse_ews(text: str) -> set[str]:
    lines = text.splitlines()
    header = next((i for i, line in enumerate(lines) if line.startswith("Ticker,Name,")), None)
    if header is None:
        raise SystemExit("ews: header row not found — layout changed, refusing to write")
    tickers = []
    for row in csv.DictReader(lines[header:]):
        if (row.get("Type") or "").strip().upper() != "EQUITY":
            continue
        if (row.get("Asset Class") or "").strip().lower() != "equity":
            continue
        ticker = (row.get("Ticker") or "").strip()
        if ticker:
            tickers.append(ticker)
    return _symbols_from_mapping(
        tickers, EWS_MAP, label="ews", expected_total=EWS_COUNT,
        expected_sgx=EWS_SGX_COUNT,
    )


EWS_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36",
    "Accept": "text/csv,application/csv,*/*",
    "Referer": "https://www.ishares.com/us/products/239678/ishares-msci-singapore-etf",
}

def fetch_ews() -> set[str]:
    text = _request(EWS_URL, kind="text", headers=EWS_HEADERS)
    symbols = parse_ews(text)
    logger.info(f"[SIMSCI] {len(symbols)} SGX constituents from iShares EWS")
    return symbols


def collect() -> dict:
    """{index code: {'SI' symbols}} for every managed index, guarded on counts."""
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
    out["SREITLSP"] = fetch_csop()
    out["SGLC40CN"] = fetch_lcv()
    out["SIMSCI"] = fetch_ews()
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
    return {r["symbol"]: r.get("indices") for r in rows}, {r["symbol"] for r in rows}


def plan(desired: dict, held: dict, known: set) -> list[dict]:
    """Rows whose membership changes, with the exact before/after."""
    managed = set(desired)
    updates, unknown = [], set()
    for code, symbols in desired.items():
        for symbol in symbols:
            if symbol not in known:
                unknown.add(symbol)
    for symbol in sorted(known):
        current = set(held.get(symbol) or [])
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

    Keeps the number of round-trips flat as the tagged universe grows.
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
