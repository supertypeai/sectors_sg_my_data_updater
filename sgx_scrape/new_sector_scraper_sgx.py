from dotenv import load_dotenv
from supabase import create_client, Client

from .utils.constant import *
from .symbol_utils import bare_symbol, with_suffix, stored_symbols
from . import sector_web_fallback

# sgx_companies stores symbols with the exchange suffix ("D05.SI") while the SGX
# APIs return the bare code. All the diffing below is done in bare space, so DB
# symbols are stripped on read and re-suffixed at the write boundary — otherwise
# every SGX symbol looks new and every DB symbol looks delisted.


import os
import re
import sys
import json
import requests
import concurrent.futures
import traceback


# ==========================================
# CONFIGURATION
# ==========================================
EXEMPT_SYMBOLS = {'TCPD', 'C70', 'TPED', 'TATD', 'CWCU', 'PJX'}

# SGX APIs
STOCKS_API_URL = "https://api.sgx.com/securities/v1.1"
SCREENER_API_URL = "https://api.sgx.com/stockscreener/v2.0/all?params=companyName,stockCode,sector,priceCurrCode"
SNAPSHOT_API_URL = "https://api.sgx.com/snapshotreports/v2.0/countryCode/SGP/stockCode/{code}?params=companyName,sectorName,industryName,reportingCurrency,tradedCurrency"

MAX_WORKERS = 10

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    "Accept": "application/json, text/plain, */*",
    "Origin": "https://www.sgx.com",
    "Referer": "https://www.sgx.com/"
}

SECTOR_MAPPING = {
    "Industrial & Commercial Services": "Industrials",
    "Industrial Goods": "Industrials",
    "Industrial Services": "Industrials",
    "Transportation": "Industrials",
    "Retailers": "Consumer Cyclicals",
    "Cyclical Consumer Services": "Consumer Cyclicals",
    "Retail Trade": "Consumer Cyclicals",
    "Personal & Household Products & Services": "Consumer Non-Cyclicals",
    "Holding Companies": "Financial Services",
    "Energy Minerals": "Energy",
    "Real Estate": "Properties & Real Estate"
}

# Statistics & Error Collection
stats = {
    'db_total_records': 0,
    'db_active_records': 0,
    'sgx_active_records': 0,
    'to_insert': 0,
    'to_deactivate': 0,
    'to_reactivate': 0,
    'inserted': 0,
    'deactivated': 0,
    'reactivated': 0,
    'skipped_exempt_deactivate': 0,
    'skipped_exempt_inactive': 0,
    'flagged_unresolved': 0,
    'to_re_enrich': 0,
    're_enriched': 0,
    'resolved_by_tavily': 0,
    'still_unknown': 0,
    'suspended': 0,
    'unsuspended': 0
}

global_errors =[]

# Active DB rows with a real sector, keyed by normalised company name. Filled by
# fetch_db_state; lets the web fallback reuse an existing classification when the
# company it finds is already listed under another counter (e.g. IYM "LHT 1" is
# a second counter of LHT Holdings, BEI).
known_by_name = {}

# ==========================================
# HELPER FUNCTIONS
# ==========================================
def reclassify_to_enum(symbol: str, sector: str, sub_sector: str) -> tuple[str, str]:
    # Curated S-REIT classification (REITAS) so this uniform with sgx_reit_profile table => https://www.reitas.sg/singapore-reits/s-reit-sectors/
    if symbol in SG_REIT_OVERRIDES:
        return "REIT", SG_REIT_OVERRIDES[symbol]

    normalised_sector = SECTOR_REMAP.get(sector, sector)

    # A known sector with an Unknown sub-sector still gets the sector rename
    if sub_sector == "Unknown" or sector == "Unknown":
        return normalised_sector, sub_sector

    composite_key = (normalised_sector, sub_sector)

    if composite_key in VALID_PAIRS:
        return normalised_sector, sub_sector

    # Raw sector first: some keys depend on SGX's own sector name, which
    # SECTOR_REMAP would otherwise fold away (Consumer Defensive food subs)
    for key in ((sector, sub_sector), composite_key):
        if key in SECONDARY_PAIR_MAP:
            return SECONDARY_PAIR_MAP[key]
    
    if sub_sector in DIRECT_SUBSECTOR_MAP:
        return DIRECT_SUBSECTOR_MAP[sub_sector]

    # Unresolved and not Unknown: leave as-is, flag it
    stats['flagged_unresolved'] = stats.get('flagged_unresolved', 0) + 1
    print(f"  [FLAG] unresolved classification: symbol:{symbol} sector:{sector} sub_sector:{sub_sector}")
    
    return normalised_sector, sub_sector

def apply_enum_classification(payloads: list) -> list:
    for payload in payloads:
        target_sector, target_sub_sector = reclassify_to_enum(
            payload['symbol'], payload['sector'], payload['sub_sector']
        )

        payload['sector'] = target_sector
        payload['sub_sector'] = target_sub_sector

    return payloads

def normalize_sub_sector(sub: str) -> str:
    if not sub:
        return "Unknown"
    
    if sub.endswith(' - Regional'):
        return sub.replace(' - Regional', '')
    
    sub_map = {
        'Consumer Cyclicals': 'Consumer Cyclicals', 
        'Construction & Engineering': 'Engineering & Construction',
        'Software & IT Services': 'Software - Application'
    }
    
    if sub in sub_map:
        return sub_map[sub]

    return sub

def chunked_list(lst, n):
    """Yield successive n-sized chunks from lst to prevent API request too large."""
    for i in range(0, len(lst), n):
        yield lst[i:i + n]

def load_env_vars():
    load_dotenv()
    url = os.getenv("SUPABASE_URL")
    key = os.getenv("SUPABASE_KEY")
    if not url or not key:
        print("ERROR: SUPABASE_URL and SUPABASE_KEY must be set in .env file.")
        sys.exit(1)
    return url, key

def init_supabase():
    url, key = load_env_vars()
    return create_client(url, key)

# ==========================================
# CORE LOGIC
# ==========================================
def fetch_db_state(supabase: Client) -> tuple:
    print("[STEP] Fetch DB State: Grab all symbols and their is_active status from Supabase.")
    all_symbols = set()
    active_symbols = set()
    suspended_db_symbols = set()
    # Active rows still missing a sector or sub-sector, keyed by bare symbol.
    # They are re-fetched every run until SGX (or the web fallback) has an answer.
    unknown_active = {}
    known_by_name.clear()
    page_size = 1000
    offset = 0

    try:
        while True:
            response = supabase.table("sgx_companies").select("symbol, name, sector, sub_sector, is_active, is_suspended").range(offset, offset + page_size - 1).execute()
            data = response.data
            if not data:
                break

            for row in data:
                symbol = bare_symbol(row['symbol'])
                all_symbols.add(symbol)
                if row['is_active']:
                    active_symbols.add(symbol)
                    if is_unknown(row.get('sector')) or is_unknown(row.get('sub_sector')):
                        unknown_active[symbol] = row
                    elif row.get('name'):
                        known_by_name.setdefault(normalize_company_name(row['name']), row)

                if row.get('is_suspended'):
                    suspended_db_symbols.add(symbol)

            if len(data) < page_size:
                break
            offset += page_size

        stats['db_total_records'] = len(all_symbols)
        stats['db_active_records'] = len(active_symbols)
        print(f"       -> Retrieved {stats['db_total_records']} total DB symbols ({stats['db_active_records']} active, {len(unknown_active)} active with Unknown sector).")
    except Exception as e:
        global_errors.append(f"DB Fetch Error: {str(e)}\n{traceback.format_exc()}")

    return all_symbols, active_symbols, suspended_db_symbols, unknown_active

def is_unknown(value) -> bool:
    return not value or value == "Unknown"

def normalize_company_name(name: str) -> str:
    """'LHT Holdings Limited' and 'LHT Holdings Ltd.' compare equal."""
    words = re.sub(r"[^a-z0-9 ]", " ", name.lower()).split()
    return " ".join("ltd" if word == "limited" else word for word in words)

def fetch_sgx_state() -> tuple[set, set, dict]:
    print("[STEP] Fetch SGX State (API 1): Grab all currently active/suspended stock codes from SGX.")
    active_sgx_symbols = set()
    suspended_symbols = set()
    short_names = {}  # SGX's short name per code, only used as a search hint for the web fallback

    try:
        resp = requests.get(STOCKS_API_URL, headers=HEADERS, timeout=15)
        resp.raise_for_status()
        data = resp.json().get('data', {}).get('prices',[])
        
        valid_types = {"stocks", "reits", "businesstrusts"}
        
        for item in data:
            symbol = item.get('nc')
            sec_type = item.get('type', 'unknown')
            
            # Filter logic: We accept all statuses (including 'SUSP'), but strict on sec_type
            if sec_type in valid_types:
                if symbol:
                    active_sgx_symbols.add(symbol)
                    if item.get('n'):
                        short_names[symbol] = item['n'].strip()

                    if item.get('i', '').strip().upper() == 'SUSP':
                        suspended_symbols.add(symbol)

        stats['sgx_active_records'] = len(active_sgx_symbols)
        print(f"       -> SGX API reports {stats['sgx_active_records']} targeted symbols (including SUSP).")
    
    except Exception as e:
        global_errors.append(f"SGX API 1 Error: {str(e)}\n{traceback.format_exc()}")

    return active_sgx_symbols, suspended_symbols, short_names

def fetch_enrichment_data(symbols_to_insert: set, short_names: dict | None = None) -> list:
    if not symbols_to_insert:
        return []

    print(f"[STEP] Fetch Details (API 2 & 3): Fetching Screener and Snapshot data for {len(symbols_to_insert)} companies with coalesce logic.")
    insert_payloads = {}
    
    # 1. Fetch from API 2 (Screener)
    try:
        resp = requests.get(SCREENER_API_URL, headers=HEADERS, timeout=15)
        resp.raise_for_status()
        screener_data = resp.json().get('data',[])
        
        for item in screener_data:
            raw_code = item.get('stockCode', '')
            base_code = raw_code.split('.')[0] if raw_code else ""
            
            if base_code in symbols_to_insert:
                insert_payloads[base_code] = {
                    "symbol": with_suffix(base_code),
                    "name": item.get('companyName'),
                    "sector": item.get('sector'),
                    "currency": item.get('priceCurrCode'),
                    "is_active": True,
                }
    except Exception as e:
        global_errors.append(f"API 2 (Screener) Error: {str(e)}")

    # Ensure all symbols are in the payload dict in case API 2 completely missed them
    for sym in symbols_to_insert:
        if sym not in insert_payloads:
            insert_payloads[sym] = {
                "symbol": with_suffix(sym), "name": None, "sector": None,
                "currency": None, "is_active": True,
            }

    # 2. Fetch from API 3 (Snapshot) concurrently
    def fetch_snapshot(base_code):
        url = SNAPSHOT_API_URL.format(code=base_code)
        try:
            r = requests.get(url, headers=HEADERS, timeout=10)
            r.raise_for_status()
            records = r.json().get('data',[])
            if records:
                return base_code, records[0]
        except Exception:
            pass # Fail silently per item, coalesce logic handles fallbacks
        return base_code, {}

    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_code = {executor.submit(fetch_snapshot, code): code for code in symbols_to_insert}
        for future in concurrent.futures.as_completed(future_to_code):
            base_code, snap_data = future.result()
            payload = insert_payloads[base_code]
            
            # --- COALESCE LOGIC ---
            # Priority: API 2 -> API 3 -> Default Fallback
            
            # Name
            final_name = payload.get('name') or snap_data.get('companyName') or base_code
            
            # Sector
            raw_sector = payload.get('sector') or snap_data.get('sectorName')
            final_sector = SECTOR_MAPPING.get(raw_sector, raw_sector) if raw_sector else "Unknown"
            
            # Sub-Sector (Only available in API 3)
            raw_sub = snap_data.get('industryName')
            final_sub_sector = normalize_sub_sector(raw_sub) if raw_sub else "Unknown"
            
            # Currency
            final_currency = payload.get('currency') or snap_data.get('tradedCurrency') or snap_data.get('reportingCurrency') or "SGD"
            
            # Assign coalesced values back
            payload['name'] = final_name
            payload['sector'] = final_sector
            payload['sub_sector'] = final_sub_sector
            payload['currency'] = final_currency

    apply_web_fallback(insert_payloads, short_names or {})

    return list(insert_payloads.values())

def apply_web_fallback(payloads: dict, short_names: dict) -> None:
    """Fill sector/sub-sector from Tavily + LLM for symbols SGX left Unknown."""
    missing = [
        code for code, payload in payloads.items()
        if is_unknown(payload['sector']) or is_unknown(payload['sub_sector'])
    ]
    
    if not missing:
        return

    if not sector_web_fallback.is_configured():
        print(f"  [WARN] TAVILY_API_KEY / OPENROUTER_API_KEY not set, skipping web fallback for {len(missing)} symbols.")
        return

    print(f"[STEP] Web fallback (Tavily + LLM) for {len(missing)} symbols SGX left Unknown: {sorted(missing)}")
    for code in sorted(missing):
        payload = payloads[code]
        # Prefer the full name SGX gave us; otherwise the securities-list short name
        hint = payload['name'] if payload['name'] and payload['name'] != code else short_names.get(code)
        try:
            found, note, matched = sector_web_fallback.classify(code, hint)
        except Exception as error:
            print(f"  [WARN] web fallback failed for {code}: {error}")
            continue

        # Same company already in the table under another symbol: reuse its
        # classification, whatever pair the LLM picked (or failed to pick)
        sibling = known_by_name.get(normalize_company_name(matched or ''))
        if sibling and bare_symbol(sibling['symbol']) != code:
            print(f"  {code}: same company as {sibling['symbol']} ({sibling['name']}), using its {sibling['sector']} / {sibling['sub_sector']}")
            payload['sector'] = sibling['sector']
            payload['sub_sector'] = sibling['sub_sector']
        elif found:
            print(f"  {code}: {found['sector']} / {found['sub_sector']} from {found['source_url']} ({note})")
            payload['sector'] = found['sector']
            payload['sub_sector'] = found['sub_sector']
        else:
            print(f"  {code}: not resolved ({note})")
            continue

        if payload['name'] == code and matched:
            payload['name'] = matched
        stats['resolved_by_tavily'] += 1

def main():
    dry_run = "--dryrun" in sys.argv
    if dry_run:
        print("\n" + "="*50)
        print("!! RUNNING IN DRY-RUN MODE !!")
        print("No changes will be executed on the DB.")
        print("="*50 + "\n")

    try:
        supabase = init_supabase()
        
        # 1 & 2. Get State
        db_all, db_active, suspended_db_symbols, db_unknown = fetch_db_state(supabase)
        sgx_active, suspended_symbols, short_names = fetch_sgx_state()
        
        # Stop immediately if critical API errors happen to prevent wiping DB
        if global_errors:
            raise Exception("Critical errors occurred while fetching base states. Execution halted.")

        # 3. The Diff Logic
        raw_to_insert = sgx_active - db_all
        raw_to_deactivate = db_active - sgx_active
        raw_to_reactivate = sgx_active.intersection(db_all - db_active)

        # 4. Suspended symbols — only symbols where is_suspended actually flips
        to_suspend = (db_active & suspended_symbols) - suspended_db_symbols
        to_unsuspend = suspended_db_symbols - suspended_symbols

        to_insert = raw_to_insert
        to_deactivate = set()
        to_reactivate = set()

        # Apply Exception rules
        for sym in raw_to_deactivate:
            if sym in EXEMPT_SYMBOLS:
                stats['skipped_exempt_deactivate'] += 1
            else:
                to_deactivate.add(sym)

        for sym in raw_to_reactivate:
            if sym in EXEMPT_SYMBOLS:
                stats['skipped_exempt_inactive'] += 1
            else:
                to_reactivate.add(sym)

        stats['to_insert'] = len(to_insert)
        stats['to_deactivate'] = len(to_deactivate)
        stats['to_reactivate'] = len(to_reactivate)

        # Rows saved as "Unknown" are retried every run (they would otherwise never
        # be fetched again, since only symbols missing from the DB are enriched).
        to_retry = (set(db_unknown) & sgx_active) - to_insert

        print("\n[STEP] Compare (The Diff):")
        print(f"  To Insert (IPO): {len(to_insert)} symbols in SGX, but NOT in DB.")
        print(f"  To Deactivate (Delisted): {len(to_deactivate)} symbols active in DB, but NOT in SGX.")
        print(f"  To Reactivate: {len(to_reactivate)} symbols marked inactive in DB, but showing as active in SGX.")
        print(f"  To Retry (Unknown): {len(to_retry)} active symbols still Unknown in DB: {sorted(to_retry)}\n")

        # 4. Fetch details for new companies and for rows still Unknown
        new_payloads =[]
        re_enrich = []  # (stored symbol, update dict)
        if to_insert or to_retry:
            enriched = fetch_enrichment_data(to_insert | to_retry, short_names)
            enriched = apply_enum_classification(enriched)

            for payload in enriched:
                code = bare_symbol(payload['symbol'])
                if code in to_insert:
                    # suspended_symbols are bare codes from the SGX API; payload symbol is suffixed
                    payload['is_suspended'] = code in suspended_symbols
                    new_payloads.append(payload)
                    if is_unknown(payload['sector']) or is_unknown(payload['sub_sector']):
                        stats['still_unknown'] += 1
                        print(f"  [FLAG] still Unknown after SGX + Tavily (new): {payload['symbol']}")
                    continue

                # Retry: write only values that actually came back, never the defaults
                row = db_unknown[code]
                update = {}
                if not is_unknown(payload['sector']) and not is_unknown(payload['sub_sector']):
                    update['sector'] = payload['sector']
                    update['sub_sector'] = payload['sub_sector']
                if payload['name'] and payload['name'] != code and row.get('name') in (None, '', code):
                    update['name'] = payload['name']

                if update:
                    # row['symbol'] is exactly as stored, so the update matches it
                    re_enrich.append((row['symbol'], update))
                if 'sector' not in update:
                    stats['still_unknown'] += 1
                    print(f"  [FLAG] still Unknown after SGX + Tavily (retry): {payload['symbol']}")

        stats['to_re_enrich'] = len(re_enrich)

        # =========================================================================
        # PREVIEW / SNIPPET OF UPCOMING CHANGES
        # =========================================================================
        print("\n" + "="*50)
        print("[PREVIEW] SNIPPET OF DATA TO BE INSERTED OR UPDATED:")
        print("="*50)
        
        if new_payloads:
            print(f"\n---> TO INSERT ({len(new_payloads)} payloads):")
            print(json.dumps(new_payloads, indent=2))
        else:
            print("\n---> TO INSERT: None")

        if re_enrich:
            print(f"\n---> TO RE-ENRICH ({len(re_enrich)} previously Unknown rows):")
            for symbol, update in re_enrich:
                row = db_unknown[bare_symbol(symbol)]
                before = {field: row.get(field) for field in update}
                print(f"     {symbol}: {before} -> {update}")
        else:
            print("\n---> TO RE-ENRICH: None")

        if to_deactivate:
            print(f"\n---> TO DEACTIVATE ({len(to_deactivate)} symbols):")
            print(f"     {list(to_deactivate)}")
        else:
            print("\n---> TO DEACTIVATE: None")
            
        if to_reactivate:
            print(f"\n---> TO REACTIVATE ({len(to_reactivate)} symbols):")
            print(f"     {list(to_reactivate)}")
        else:
            print("\n---> TO REACTIVATE: None")

        if to_suspend:
            print(f"\n---> TO SUSPEND ({len(to_suspend)} symbols):")
            print(f"     {list(to_suspend)}")
        else:
            print("\n---> TO SUSPEND: None")

        if to_unsuspend:
            print(f"\n---> TO UNSUSPEND ({len(to_unsuspend)} symbols):")
            print(f"     {list(to_unsuspend)}")
        else:
            print("\n---> TO UNSUSPEND: None")

        print("="*50 + "\n")

        # 5. Execute
        print("[STEP] Batch Execution: Push batched updates and inserts to Supabase.")

        if dry_run:
            print("  [DRY RUN] Execution skipped.")
            stats['deactivated'] = len(to_deactivate)
            stats['reactivated'] = len(to_reactivate)
            stats['inserted'] = len(new_payloads)
            stats['re_enriched'] = len(re_enrich)
            stats['suspended'] = len(to_suspend)
            stats['unsuspended'] = len(to_unsuspend)

        else:
            # Deactivate
            if to_deactivate:
                for chunk in chunked_list(list(to_deactivate), 100):
                    try:
                        supabase.table("sgx_companies").update({"is_active": False}).in_("symbol", stored_symbols(chunk)).execute()
                        stats['deactivated'] += len(chunk)
                    except Exception as e:
                        global_errors.append(f"Deactivation DB Error: {str(e)}")

            # Reactivate
            if to_reactivate:
                for chunk in chunked_list(list(to_reactivate), 100):
                    try:
                        supabase.table("sgx_companies").update({"is_active": True}).in_("symbol", stored_symbols(chunk)).execute()
                        stats['reactivated'] += len(chunk)
                    except Exception as e:
                        global_errors.append(f"Reactivation DB Error: {str(e)}")

            # Insert
            if new_payloads:
                for chunk in chunked_list(new_payloads, 100):
                    try:
                        supabase.table("sgx_companies").insert(chunk).execute()
                        stats['inserted'] += len(chunk)
                    except Exception as e:
                        global_errors.append(f"Insert DB Error: {str(e)}")

            # Re-enrich rows that were Unknown (one row each, values differ per symbol)
            for symbol, update in re_enrich:
                try:
                    supabase.table("sgx_companies").update(update).eq("symbol", symbol).execute()
                    stats['re_enriched'] += 1
                except Exception as error:
                    global_errors.append(f"Re-enrich DB Error ({symbol}): {str(error)}")

            # Update is_suspended that flipped
            if to_suspend:
                for chunk in chunked_list(list(to_suspend), 100):
                    try:
                        supabase.table("sgx_companies").update({"is_suspended": True}).in_("symbol", stored_symbols(chunk)).execute()
                        stats['suspended'] += len(chunk)
                    except Exception as e:
                        global_errors.append(f"Suspend DB Error: {str(e)}")

            if to_unsuspend:
                for chunk in chunked_list(list(to_unsuspend), 100):
                    try:
                        supabase.table("sgx_companies").update({"is_suspended": False}).in_("symbol", stored_symbols(chunk)).execute()
                        stats['unsuspended'] += len(chunk)
                    except Exception as e:
                        global_errors.append(f"Unsuspend DB Error: {str(e)}")

    except Exception as e:
        global_errors.append(f"Main Process Crash: {str(e)}\n{traceback.format_exc()}")

    # Finally - Output Summary & Handle Errors
    print("\n-- Upsert Summary --")
    for key, value in stats.items():
        print(f"{key.replace('_', ' ').title()}: {value}")

    if global_errors:
        print("\n" + "!" * 50)
        print("THE FOLLOWING ERRORS OCCURRED DURING EXECUTION:")
        print("!" * 50)
        for err in global_errors:
            print(f"- {err}\n")
        sys.exit("Script completed, but with errors (see above).")

if __name__ == "__main__":
    main()