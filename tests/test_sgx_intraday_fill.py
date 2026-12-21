"""The intraday fallback must cover counters that did not trade (16 Oct 2026 was
stored with 371 of 581 counters), without inventing rows on market holidays."""
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sgx_scrape"))

import sgx_screener_scraper_daily as scraper

COLS = ["symbol", "date", "open", "high", "low", "close", "volume"]
BASE = pd.DataFrame({"symbol": ["D05.SI", "K6S.SI"], "api_symbol": ["D05", "K6S"],
                     "currency": ["SGD", "SGD"], "is_reit": [False, False]})


def _hist(*rows):
    return pd.DataFrame([(s, d, c, c, c, c, v) for s, d, c, v in rows], columns=COLS)


HIST = _hist(("D05", "2026-10-14", 73.0, 900), ("D05", "2026-10-15", 73.75, 1000),
             ("K6S", "2026-10-14", 17.0, 5), ("K6S", "2026-10-15", 17.8, 0))


def _tick(day, price, vl):
    return {"trading_time": f"{day}_170000", "lt": price, "vl": vl}


def _fill(monkeypatch, ticks, hist=HIST):
    class Response:
        def __init__(self, rows):
            self.rows = rows

        def raise_for_status(self):
            pass

        def json(self):
            return {"data": {"intraday": self.rows}}

    monkeypatch.setattr(scraper.requests, "get",
                        lambda url, **kw: Response(ticks.get(url.split("/code/")[1].split("/")[0], [])))
    out = scraper.build_intraday_fill(BASE, hist)
    return {} if out.empty else {(r["symbol"], r["date"]): r for r in out.to_dict("records")}


def test_untraded_counter_gets_last_close_not_the_stale_intraday_price(monkeypatch):
    rows = _fill(monkeypatch, {"D05": [_tick("20261016", 74.1, 5)], "K6S": [_tick("20261016", 15.0, 0)]})
    assert set(rows) == {("D05", "2026-10-16"), ("K6S", "2026-10-16")}
    assert rows["D05", "2026-10-16"]["close"] == 74.1
    assert rows["D05", "2026-10-16"]["volume"] == 5000
    k6s = rows["K6S", "2026-10-16"]
    assert [k6s[c] for c in ("open", "high", "low", "close", "volume")] == [17.8, 17.8, 17.8, 17.8, 0]


def test_holiday_gets_no_rows(monkeypatch):
    assert _fill(monkeypatch, {"D05": [_tick("20261016", 73.75, 0)], "K6S": [_tick("20261016", 17.8, 0)]}) == {}


def test_historic_rows_are_never_replaced(monkeypatch):
    assert _fill(monkeypatch, {"D05": [_tick("20261015", 1.0, 9)], "K6S": [_tick("20261015", 1.0, 0)]}) == {}


@pytest.mark.parametrize("ticks", [[], [_tick("20261016", 17.8, None)]])
def test_unknown_volume_is_not_treated_as_untraded(monkeypatch, ticks):
    rows = _fill(monkeypatch, {"D05": [_tick("20261016", 74.1, 5)], "K6S": ticks})
    assert set(rows) == {("D05", "2026-10-16")}


def test_carry_uses_a_trade_from_an_earlier_missing_session(monkeypatch):
    rows = _fill(monkeypatch, {"D05": [_tick("20261016", 74.1, 5), _tick("20261019", 74.5, 6)],
                               "K6S": [_tick("20261016", 18.2, 1), _tick("20261019", 15.0, 0)]})
    assert rows["K6S", "2026-10-19"]["close"] == 18.2


def test_counter_gone_from_the_last_historic_session_is_not_carried(monkeypatch):
    """A delisted counter keeps emitting flat intraday bars."""
    hist = HIST[~((HIST["symbol"] == "K6S") & (HIST["date"] == "2026-10-15"))]
    rows = _fill(monkeypatch, {"D05": [_tick("20261016", 74.1, 5)], "K6S": [_tick("20261016", 17.8, 0)]}, hist)
    assert set(rows) == {("D05", "2026-10-16")}


def test_session_the_historic_feed_carries_gets_no_carried_rows(monkeypatch):
    hist = pd.concat([HIST, _hist(("D05", "2026-10-16", 74.1, 5000))])
    assert _fill(monkeypatch, {"D05": [_tick("20261016", 74.1, 5)], "K6S": [_tick("20261016", 17.8, 0)]}, hist) == {}


def test_overnight_volume_reset_still_counts_as_traded(monkeypatch):
    """TCPD and C70 end the day on a tick whose cumulative volume is back to 0."""
    reset = {"trading_time": "20261016_230045", "lt": 18.2, "vl": 0}
    rows = _fill(monkeypatch, {"K6S": [_tick("20261016", 18.2, 11.3), reset]})
    assert rows["K6S", "2026-10-16"]["volume"] == 11300
    assert rows["K6S", "2026-10-16"]["close"] == 18.2
