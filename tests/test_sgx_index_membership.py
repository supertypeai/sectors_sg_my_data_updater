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
    out = mem.collect()
    assert set(out) == {"STI", "SGN50N", "SGN50LN"}
    assert out["STI"] == {f"C{i}.SI" for i in range(30)}
    assert len(out["SGN50N"]) == 50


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
