"""Dividend fields read from Yahoo, kept dependency-free so they can be tested without
pandas / numpy / yfinance.

Yahoo publishes `dividendRate` (per-share amount) and `dividendYield` (ratio) and sometimes
only the second one. Writing 0 for the missing amount makes "unknown" indistinguishable from
"the company paid nothing", which is what the report then shows as a measured 0.00%
(Guard #18). `forward_dividend()` derives the amount from the yield instead, and keeps 0
only when the yield is 0 too.
"""


def _missing(value):
    """None, NaN or a value that is not a number. NaN-safe without numpy (NaN != NaN)."""
    return value is None or value != value


def last_price(info):
    """First usable price from a yfinance `info` dict, NaN when there is none.

    `currentPrice` during the session, `regularMarketPrice` for the last session,
    `previousClose` as the last resort.
    """
    for key in ("currentPrice", "regularMarketPrice", "previousClose"):
        value = info.get(key)
        if not _missing(value) and value > 0:
            return value
    return float("nan")


def forward_dividend(rate, div_yield, price, fx=1.0):
    """Per-share forward dividend to store, in the reporting currency.

    rate      `dividendRate` from the vendor (per share, already FX-converted)
    div_yield `dividendYield` as a fraction (0.02 = 2%)
    price     last price in the vendor's quote currency
    fx        quote -> reporting currency multiplier (1.0 when both are the same)

    0 is returned only when the yield is 0 as well (company paid nothing in the last year).
    A rate that is 0 or NaN with a positive yield means "amount unknown, yield known", so it
    is derived as `yield x price`. When the price is unusable, or `fx` is NaN because the
    quote currency has no conversion rate, the original value is kept rather than guessing a
    figure in the wrong currency.
    """
    if not _missing(rate) and rate > 0:
        return rate
    if _missing(div_yield) or div_yield <= 0:
        return rate
    if _missing(price) or price <= 0:
        return rate
    if _missing(fx):
        return rate
    return div_yield * price * fx
