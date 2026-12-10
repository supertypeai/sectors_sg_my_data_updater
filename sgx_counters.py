"""SGX counters that share one issuer's data. Dependency-free, so the periodic
pipeline and the sgx_scrape scripts can import it as well as the Yahoo jobs.
"""

# Secondary counter -> the primary counter SGX files the issuer's results and
# dividends under. Same issuer on both (sgx_companies); stored dividends and
# statements are SGD on both, so a primary's row is copied as is.
SECONDARY_COUNTERS = {
    "MENU.SI": "MXNU.SI",  # Elite UK REIT: SGD <- GBP
    "P7VU.SI": "NS8U.SI",  # Hutchison Port Holdings Trust: SGD <- USD
    "SEB.SI": "SET.SI",  # Stoneweg Europe Stapled Trust: SGD <- EUR
    "Z77.SI": "Z74.SI",  # Singtel: SGD <- SGD
    "XWA.SI": "AWX.SI",  # AEM Holdings: USD <- SGD
    "8U7U.SI": "UD1U.SI",  # IREIT Global: EUR <- SGD
}

# Retired stock code -> the code it trades under now. Filings made after the
# change can still carry the old code.
CODE_ALIASES = {
    "BQF": "9PQ",  # XMH Holdings
}


def active_code(code):
    """The current bare code for a possibly retired one ("BQF" -> "9PQ")."""
    return CODE_ALIASES.get(code, code)


def secondaries_of(symbols):
    """The secondary counters of any primary in `symbols` (".SI" form)."""
    symbols = set(symbols)
    return [s for s, primary in SECONDARY_COUNTERS.items() if primary in symbols]


def mirror_rows(rows, key="date"):
    """`rows` plus a copy of each primary counter's row for its secondaries.
    A secondary's own row for the same `key` wins, and a copy carries no SGX
    `id` (unique per listing)."""
    own = {(r["symbol"], r[key]) for r in rows}
    copies = []
    for secondary, primary in SECONDARY_COUNTERS.items():
        for row in rows:
            if row["symbol"] == primary and (secondary, row[key]) not in own:
                copy = {**row, "symbol": secondary}
                if "id" in copy:
                    copy["id"] = None
                copies.append(copy)
    return rows + copies
