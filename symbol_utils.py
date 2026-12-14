"""Shared symbol normalization for SG/MY scripts (repo root).

sgx_companies stores symbols with the exchange suffix ("D05.SI"); klse_companies
stores the bare Bursa code ("1155", no suffix). Yahoo tickers are built from
bare codes ("1155.KL"). db_symbol() normalizes to the DB write form at every
write boundary; bare_symbol() strips suffixes for Yahoo calls.
"""

import numpy as np
import pandas as pd

from sgx_counters import SECONDARY_COUNTERS as ALL_SECONDARY_COUNTERS

EXCHANGE_SUFFIXES = (".SI", ".KL")

# The pairs whose Yahoo columns are mirrored. Only amounts already converted to
# SGD and ratios are copied; prices, volume and price history stay per counter.
# MENU is the only pair audited for the Yahoo columns so far.
SECONDARY_COUNTERS = {s: ALL_SECONDARY_COUNTERS[s] for s in ("MENU.SI",)}


def is_valid_number(x) -> bool:
    """True for a real, finite numeric value (excludes None, NaN, inf, and
    non-numeric strings). Guards divisions and arithmetic against Yahoo's
    mixed None/NaN/str/0 responses."""
    if x is None or isinstance(x, bool):
        return False
    try:
        return bool(np.isfinite(float(x)))
    except (TypeError, ValueError):
        return False


def bare_symbol(symbol) -> str:
    """The ticker code without its exchange suffix ("D05.SI" -> "D05",
    "D05.SI.SI" -> "D05"). Strips repeated trailing suffixes. Idempotent."""
    symbol = str(symbol)
    changed = True
    while changed:
        changed = False
        for suffix in EXCHANGE_SUFFIXES:
            if symbol.endswith(suffix):
                symbol = symbol[: -len(suffix)]
                changed = True
                break
    return symbol


def db_symbol(symbol, country) -> str:
    """Normalize to the DB write form: SGX -> ".SI" suffix, KLSE -> bare code.
    Idempotent; strips any existing exchange suffix first."""
    if country.upper() == "SG":
        return bare_symbol(symbol) + ".SI"
    return bare_symbol(symbol)


def _has_value(value) -> bool:
    """False for None/NaN/NA: what a failed fetch leaves behind."""
    return value is not None and not (pd.api.types.is_scalar(value) and pd.isna(value))


def mirror_frame(df: pd.DataFrame, columns) -> pd.DataFrame:
    """Copy `columns` from each primary counter's row to its secondary counter's
    row (SECONDARY_COUNTERS). A pair with either row missing is left unchanged,
    and so is a column the primary has no value for: the secondary keeps its own."""
    if df.empty or "symbol" not in df.columns:
        return df
    df = df.copy()
    keys = df["symbol"].map(lambda s: db_symbol(s, "SG"))
    for secondary, primary in SECONDARY_COUNTERS.items():
        secondary_rows = keys == secondary
        primary_rows = df[keys == primary]
        if not secondary_rows.any() or primary_rows.empty:
            continue
        source = primary_rows.iloc[-1]
        for col in columns:
            if col in df.columns and _has_value(source[col]):
                df[col] = df[col].astype(object)
                for idx in df.index[secondary_rows]:
                    df.at[idx, col] = source[col]
    return df


def mirror_records(records, columns):
    """Same as mirror_frame, for a list of row dicts about to be upserted."""
    by_symbol = {db_symbol(r["symbol"], "SG"): r for r in records}
    for secondary, primary in SECONDARY_COUNTERS.items():
        target, source = by_symbol.get(secondary), by_symbol.get(primary)
        if target is None or source is None:
            continue
        for col in columns:
            if _has_value(source.get(col)):
                target[col] = source[col]
    return records


def with_suffix(symbol, country) -> str:
    """Deprecated alias kept for SGX-only callers: normalizes to "D05.SI".
    Use db_symbol() at write boundaries (it knows KLSE stores bare codes)."""
    return db_symbol(symbol, country)
