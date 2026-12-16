"""Behavioural checks for sgx_index_membership. No DB, no network."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sgx_scrape"))

import sgx_index_membership as mem


def test_plan_adds_managed_code_and_keeps_the_rest():
    desired = {"STI": {"A17U.SI", "D05.SI"}}
    held = {"A17U.SI": ["OLD"], "D05.SI": [], "X.SI": ["SOMEOTHER"]}
    updates = mem.plan(desired, held, set(held))
    by = {u["symbol"]: u for u in updates}
    assert by["A17U.SI"]["indices"] == ["OLD", "STI"]        # foreign codes survive
    assert by["D05.SI"]["indices"] == ["STI"]
    assert "X.SI" not in by                                  # untouched


def test_plan_removes_a_code_that_left_the_index():
    desired = {"STI": {"A17U.SI"}}
    held = {"A17U.SI": ["STI"], "D05.SI": ["STI", "KEEP"]}
    updates = {u["symbol"]: u for u in mem.plan(desired, held, set(held))}
    assert updates["D05.SI"]["indices"] == ["KEEP"]
    assert updates["D05.SI"]["removed"] == ["STI"]


def test_plan_is_a_no_op_when_already_correct():
    desired = {"STI": {"A17U.SI"}}
    held = {"A17U.SI": ["STI"]}
    assert mem.plan(desired, held, set(held)) == []


def test_plan_reports_constituents_missing_from_the_company_table(caplog):
    updates = mem.plan({"STI": {"NOPE.SI"}}, {}, {"D05.SI"})
    assert updates == []
    assert "missing from sgx_companies" in caplog.text


def test_managed_counts_are_guarded():
    assert mem.MANAGED["sti"] == ("STI", 30)
    assert mem.MANAGED["sgn50n"] == ("SGN50N", 50)
    assert mem.MANAGED["sgn50ln"] == ("SGN50LN", 50)
    assert (mem.CSOP_COUNT, mem.LION_COUNT, mem.LION_SGX_COUNT, mem.EWS_COUNT, mem.EWS_SGX_COUNT) == (
        24, 40, 32, 14, 12
    )


def test_collect_refuses_a_shrunken_constituent_list(monkeypatch):
    """A page that silently loses constituents must abort, never shrink the tag set."""
    monkeypatch.setattr(mem, "cms_config", lambda: ("v", "https://example.invalid"))
    monkeypatch.setattr(mem, "constituents", lambda v, a, slug: ["A17U"] * 5)
    with pytest.raises(SystemExit):
        mem.collect()


def test_collect_builds_si_symbols_for_every_managed_index(monkeypatch):
    sizes = {"sti": 30, "sgn50n": 50, "sgn50ln": 50}

    def fake(v, a, slug):
        return [f"C{i}" for i in range(sizes[slug])]

    monkeypatch.setattr(mem, "cms_config", lambda: ("v", "https://example.invalid"))
    monkeypatch.setattr(mem, "constituents", fake)
    monkeypatch.setattr(mem, "fetch_csop", lambda: {"C38U.SI"})
    monkeypatch.setattr(mem, "fetch_lcv", lambda: {"D05.SI"})
    monkeypatch.setattr(mem, "fetch_ews", lambda: {"O39.SI"})
    out = mem.collect()
    assert set(out) == {"STI", "SGN50N", "SGN50LN", "SREITLSP", "SGLC40CN", "SIMSCI"}
    assert out["STI"] == {f"C{i}.SI" for i in range(30)}
    assert len(out["SGN50N"]) == 50
    assert out["SREITLSP"] == {"C38U.SI"}


def _csop_payload(tickers):
    rows = [{"ExchgTicker": f"{t} SP", "NameEN": t} for t in tickers]
    return {"data": {"total": str(len(rows)), "rows": rows}}


def test_csop_parser_maps_bloomberg_tickers():
    payload = _csop_payload(list(mem.CSOP_MAP))
    assert mem.parse_csop(payload) == {f"{c}.SI" for c in mem.CSOP_MAP.values()}


def test_csop_unknown_ticker_aborts():
    tickers = list(mem.CSOP_MAP)[:23] + ["NEWCO"]
    with pytest.raises(SystemExit):
        mem.parse_csop(_csop_payload(tickers))


def test_csop_wrong_count_aborts():
    with pytest.raises(SystemExit):
        mem.parse_csop(_csop_payload(list(mem.CSOP_MAP)[:23]))


def _lcv_text(isins):
    lines = []
    for i, isin in enumerate(isins):
        lines.append(
            f"Company {i} 1.23 SGD 1,000 {isin} B000001 RIC.SI 1.0 1.00"
        )
    return "\n".join(lines)


def test_lcv_parser_skips_non_sgx_constituents():
    text = _lcv_text(list(mem.LION_MAP))
    assert mem.parse_lcv(text) == {f"{c}.SI" for c in mem.LION_MAP.values() if c}


def test_lcv_unknown_isin_aborts():
    isins = list(mem.LION_MAP)[:39] + ["SG1X00000000"]
    with pytest.raises(SystemExit):
        mem.parse_lcv(_lcv_text(isins))


def test_lcv_wrong_row_count_aborts():
    with pytest.raises(SystemExit):
        mem.parse_lcv(_lcv_text(list(mem.LION_MAP)[:39]))


def _ews_text(tickers):
    lines = [
        'iShares MSCI Singapore ETF',
        'Fund Holdings as of,"Dec 14, 2026"',
        '',
        'Ticker,Name,Type,Sector,Asset Class,Market Value,Weight (%),Notional Value,Quantity,Price,Location,Exchange,Currency',
    ]
    for t in tickers:
        lines.append(f'{t},{t} EQ,EQUITY,Financials,Equity,"1.00",1.0,"1.00",1,1,SG,SGX,USD')
    lines.append('QZZ6,FUT,FUTURES,Index,Futures,"0.00",0.00,"0.00",1,1,US,CME,USD')
    lines.append('SGD,CASH,CASH,Cash,Cash,"0.10",0.00,"0.10",1,1,US,OTC,USD')
    return "\n".join(lines)


def test_ews_parser_skips_non_equity_rows():
    text = _ews_text(list(mem.EWS_MAP))
    assert mem.parse_ews(text) == {f"{c}.SI" for c in mem.EWS_MAP.values() if c}


def test_ews_unknown_ticker_aborts():
    tickers = list(mem.EWS_MAP)[:13] + ["NEW"]
    with pytest.raises(SystemExit):
        mem.parse_ews(_ews_text(tickers))


def test_ews_wrong_equity_count_aborts():
    with pytest.raises(SystemExit):
        mem.parse_ews(_ews_text(list(mem.EWS_MAP)[:13]))


class _FakeTable:
    def __init__(self, calls):
        self.calls = calls
        self._symbols = None

    def update(self, values):
        self._values = values
        return self

    def in_(self, column, symbols):
        self._symbols = list(symbols)
        return self

    def execute(self):
        self.calls.append((self._values, len(self._symbols)))
        return type("R", (), {"data": []})()


class _FakeClient:
    def __init__(self):
        self.calls = []

    def table(self, _name):
        return _FakeTable(self.calls)


def test_apply_batches_one_patch_per_distinct_array():
    """80 changed symbols must cost 2 round-trips, not 80."""
    client = _FakeClient()
    updates = ([{"symbol": f"S{i}.SI", "indices": ["STI"], "added": ["STI"], "removed": []}
                for i in range(30)]
               + [{"symbol": f"N{i}.SI", "indices": ["SGN50LN", "SGN50N"],
                   "added": ["SGN50LN", "SGN50N"], "removed": []} for i in range(50)])
    changed = mem.apply(updates, client)
    assert changed == 80
    assert client.calls == [({"indices": ["STI"]}, 30),
                            ({"indices": ["SGN50LN", "SGN50N"]}, 50)]
