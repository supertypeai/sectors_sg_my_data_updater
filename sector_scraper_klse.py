import os
import time

import pandas as pd
from curl_cffi import requests as cffi_requests
from dotenv import load_dotenv
from supabase import create_client

load_dotenv()

# Normalize company names function
def normalize_company_names(df: pd.DataFrame, columns_to_clean: list) -> pd.DataFrame:
    """
    Standardizes company suffixes, converts text to lowercase, and removes all periods (.).
    """
    
    # Define the mapping of common suffixes to their standardized form
    # The regex (\.|) handles both 'word' and 'word.' variations.
    replacements = {
        r'\bbhd\b(\.|)': 'berhad',
        r'\bcorp\b(\.|)': 'corporation',
        r'\bltd\b(\.|)': 'limited'
    }

    # Iterate over each column name provided
    for col in columns_to_clean:
        if col in df.columns:
            # 1. Convert the entire column to lowercase
            df[col] = df[col].astype(str).str.lower()
            
            # 2. Apply all defined suffix replacements (handles bhd. -> berhad)
            for pattern, replacement in replacements.items():
                df[col] = df[col].str.replace(
                    pat=pattern, 
                    repl=replacement, 
                    regex=True
                )
            
            # 3. GLOBAL CLEANUP: Remove ALL periods (e.g., in acronyms like y.s.g.)
            # We use regex=False for simple literal string replacement of the dot
            df[col] = df[col].str.replace('.', '', regex=False)
            
        else:
            print(f"Warning: Column '{col}' not found in the DataFrame. Skipping.")
            
    return df

URL = "https://my.bursamalaysia.com/api/v1/market/stock-screener"
PAYLOAD = {
    "pageSize": 1088,
    "pageNo": 1,
    "shariaMode": False,
    "filters": [],
    "selection": {
        "sku": "overview",
        "sortBy": "percentage_change",
        "sortOrder": "desc",
        "searchBy": ""
    },
    "searchBy": "",
    "sku": "overview",
    "sortBy": "percentage_change",
    "sortOrder": "desc"
}
HEADERS = {
    "Content-Type": "application/json",
    "Referer": "https://my.bursamalaysia.com/",
    "Origin": "https://my.bursamalaysia.com",
    "Accept": "application/json, text/plain, */*",
}
CHALLENGE_MARKERS = (
    b"Just a moment",
    b"cf_chl",
    b"Attention Required",
    b"Enable JavaScript and cookies",
)
FINGERPRINTS = ("chrome", "firefox133", "safari17_0")


def _parse_payload(response):
    if response.status_code != 200:
        return None
    head = response.content[:4000]
    if any(marker in head for marker in CHALLENGE_MARKERS):
        return None
    try:
        data = response.json()
    except ValueError:
        return None
    return data if isinstance(data, dict) and isinstance(data.get("returnData"), list) else None


def fetch_klse_data(rounds=2):
    """Bursa's Cloudflare edge rejects plain requests' TLS fingerprint and
    answers with a challenge unless a Cookie header is present. Impersonate a
    browser, seed a cookie, and try the proxy route before direct."""
    proxy = os.getenv("proxy_url")
    routes = [{"http": proxy, "https": proxy}, None] if proxy else [None]
    tried = []
    for round_no in range(1, rounds + 1):
        for fingerprint in FINGERPRINTS:
            for proxies in routes:
                where = "proxy" if proxies else "direct"
                session = cffi_requests.Session(
                    impersonate=fingerprint, proxies=proxies, verify=False
                )
                try:
                    session.headers["Cookie"] = "nonce=1"
                    response = session.post(URL, headers=HEADERS, json=PAYLOAD, timeout=60)
                    data = _parse_payload(response)
                    if data is not None:
                        return data
                    tried.append(
                        f"{fingerprint}/{where}: HTTP {response.status_code} "
                        f"{response.headers.get('content-type', '')}"
                    )
                except Exception as error:
                    tried.append(
                        f"{fingerprint}/{where}: {type(error).__name__}: {str(error)[:80]}"
                    )
                finally:
                    session.close()
        if round_no < rounds:
            time.sleep(5 * round_no)
    raise RuntimeError("Bursa KLSE screener blocked every route: " + "; ".join(tried))


def main():
    data = fetch_klse_data()
    df = pd.DataFrame(data['returnData'])

    # Get existing companies from Supabase
    supabase_url = os.getenv("SUPABASE_URL")
    key = os.getenv("SUPABASE_KEY")
    supabase = create_client(supabase_url, key)

    curr_df = supabase.table("klse_companies").select("symbol",'name').execute()
    curr_df = curr_df.data
    curr_df = pd.DataFrame(curr_df)

    curr_df = normalize_company_names(curr_df, ['name'])
    df = normalize_company_names(df, ['name'])

    comb_df = curr_df.merge(df[['stock_code','name','sector_name',"sub_sector","id"]], left_on='name', right_on='name', how='inner')

    comb_df.rename(columns={"sector_name":"sector"}, inplace=True)

    klse_df = pd.read_csv("sectors_mapping/top 50 klse companies sectors.csv", delimiter=";")

    final_df = pd.concat([comb_df[~comb_df.symbol.isin(klse_df['symbol'].tolist())][["symbol","name","sector","sub_sector"]],klse_df[["symbol","name","sector","sub_sector"]]])

    for i in range(0,final_df.shape[0]):
        supabase.table("klse_companies").update(
            {"sector": final_df.iloc[i].sector,
            "sub_sector": final_df.iloc[i].sub_sector}
        ).eq("symbol", final_df.iloc[i].symbol).execute()


if __name__ == "__main__":
    main()
