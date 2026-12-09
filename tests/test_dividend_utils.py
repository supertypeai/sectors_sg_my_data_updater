import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from dividend_utils import forward_dividend, last_price

NAN = float("nan")


# real shapes: 5IF 0.08 yield / rate 0, 5TJ 0.02 / 0, S69 0.0435 / 0
def test_keeps_vendor_rate_when_positive():
    assert forward_dividend(0.12, 0.03, 4.0) == 0.12


def test_derives_from_yield_when_rate_is_zero():
    assert round(forward_dividend(0, 0.08, 1.25), 6) == 0.1
    assert round(forward_dividend(0, 0.02, 0.5), 6) == 0.01
    assert round(forward_dividend(0, 0.0435, 0.46), 6) == 0.02001


def test_derives_from_yield_when_rate_is_missing():
    assert round(forward_dividend(NAN, 0.02, 0.5), 6) == 0.01
    assert round(forward_dividend(None, 0.02, 0.5), 6) == 0.01


def test_keeps_zero_when_yield_is_also_zero():
    # the 176 rows that legitimately report 0: no dividend in the last year
    assert forward_dividend(0, 0, 1.0) == 0
    assert forward_dividend(0, NAN, 1.0) == 0
    assert math.isnan(forward_dividend(NAN, NAN, 1.0))


def test_keeps_unknown_when_price_is_unusable():
    assert math.isnan(forward_dividend(NAN, 0.02, NAN))
    assert math.isnan(forward_dividend(NAN, 0.02, 0))
    assert forward_dividend(0, 0.02, 0) == 0


def test_converts_derived_amount_to_reporting_currency():
    assert round(forward_dividend(0, 0.05, 2.0, fx=1.4), 6) == 0.14


def test_keeps_vendor_value_when_conversion_is_unavailable():
    # fx NaN = the quote currency has no rate: derive nothing rather than guess a currency
    assert forward_dividend(0, 0.05, 2.0, fx=NAN) == 0
    assert forward_dividend(0.12, 0.05, 2.0, fx=NAN) == 0.12
    assert math.isnan(forward_dividend(NAN, 0.05, 2.0, fx=NAN))


def test_last_price_prefers_current_then_market_then_previous():
    assert last_price({"currentPrice": 1.0, "regularMarketPrice": 2.0, "previousClose": 3.0}) == 1.0
    assert last_price({"currentPrice": None, "regularMarketPrice": 2.0, "previousClose": 3.0}) == 2.0
    assert last_price({"currentPrice": 0, "previousClose": 3.0}) == 3.0
    assert last_price({"previousClose": 3.0}) == 3.0
    assert math.isnan(last_price({}))
