"""Behavioural checks for the SGX index prune predicate. No DB, no network."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sgx_scrape"))

import sgx_index_prune as prune


def test_null_zero_and_negative_prices_are_bad():
    assert prune.is_bad({"price": None})
    assert prune.is_bad({"price": 0})
    assert prune.is_bad({"price": 0.0})
    assert prune.is_bad({"price": -1.5})
    assert prune.is_bad({})                      # missing key behaves like NULL


def test_real_closes_are_kept():
    assert not prune.is_bad({"price": 4972.75})
    assert not prune.is_bad({"price": 0.001})    # tiny but real
    assert not prune.is_bad({"price": "123.45"})  # PostgREST can hand back strings


def test_scope_is_the_sgx_market_slice():
    assert prune.MARKET == "sgx"
    assert prune.TABLE == "index_daily_data"
