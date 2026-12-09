"""Behavioural checks for sgx_index_daily. No DB, no network.

Covers the four things that would silently corrupt `index_daily_data`:
  1. a leading-dot pid reaching the table (breaks the STI rows the frontend reads)
  2. a duplicate (index_code, date) pair (ON CONFLICT cannot touch a row twice)
  3. an empty 200 write (the API answers 200 for a retired series)
  4. a retired pid being fetched at all
"""

import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sgx_scrape"))

import sgx_index_daily as index


def _row(close, stamp="20261127_092000", name="Straits Times Index", pid=".STI"):
    return {"pid": pid, "n": name, "lp": close, "op": close, "h": close, "l": close,
            "vl": 1, "ig": "INDEX_EQ", "trading_time": stamp}


def test_index_code_strips_dot_and_uppercases():
    assert index.index_code(".STI") == "STI"
    assert index.index_code(".ftfstas") == "FTFSTAS"
    assert index.index_code("FSTACC") == "FSTACC"


def test_to_records_maps_date_and_close():
    records = index.to_records(".STI", "Straits Times Index", [_row(4995.234)])
    assert records == [{
        "date": "2026-11-27",
        "index_code": "STI",
        "price": 4995.23,
        "index_name": "Straits Times Index",
        "market": "sgx",
    }]


def test_to_records_uses_row_name_and_dedupes_the_same_day():
    rows = [
        _row(100.0, "20260102_092000", name="Old name"),   # 17:20 SGT, 01-02
        _row(101.5, "20260102_120000", name="New name"),   # 20:00 SGT, 01-02
        _row(102.0, "20260103_092000", name="New name"),   # 01-03
    ]
    records = index.to_records(".STI", "Catalogue name", rows)
    assert [r["date"] for r in records] == ["2026-01-02", "2026-01-03"]
    assert records[0]["price"] == 101.5                      # last print wins
    assert records[0]["index_name"] == "Catalogue name"      # catalogue wins over row name
    # no catalogue entry: the row name is used, stripped
    assert index.to_records(".STI", "", [_row(1.0, name="  Padded  ")])[0]["index_name"] == "Padded"


def test_sg_date_shifts_the_utc_midnight_print_to_the_next_sgt_day():
    """STI prints 09:20 UTC (same SGT day); Next 50 prints 16:00 UTC (next SGT day)."""
    assert index.sg_date("20261127_092000") == "2026-11-27"
    assert index.sg_date("20261126_160000") == "2026-11-27"   # Friday close, stamped Thu 16:00 UTC
    assert index.sg_date("20261129_160000") == "2026-11-30"   # Sunday stamp -> Monday session


def test_to_records_since_trims_the_front():
    rows = [_row(90.0, "20181228_092000"), _row(100.0, "20190102_092000")]
    records = index.to_records(".STI", "x", rows, since="2019-01-02")
    assert [r["date"] for r in records] == ["2019-01-02"]


def test_to_records_skips_rows_without_or_with_a_zero_close():
    rows = [_row(None), _row(0.0, "20261126_092000"), _row(50.0, "20261127_092000")]
    assert [r["price"] for r in index.to_records(".STI", "x", rows)] == [50.0]


def test_is_stale_uses_the_last_print_not_the_response():
    today = date(2026, 11, 30)
    assert not index.is_stale([_row(1.0, "20261127_092000")], today)
    old = (today - timedelta(days=index.STALE_DAYS + 1)).strftime("%Y%m%d")
    assert index.is_stale([_row(1.0, f"{old}_092000")], today)


def test_check_rows_flags_empty_and_soft_shortfalls():
    assert index.check_rows(".STI", 0, index.PERIOD_BACKFILL) == "no rows returned"
    assert index.check_rows(".FTFSTM", 10, index.PERIOD_BACKFILL)      # soft, warned
    assert index.check_rows(".FTFSTM", 2600, index.PERIOD_BACKFILL) is None
    assert index.check_rows(".STI", 20, index.PERIOD_INCREMENTAL) is None


def test_check_rows_refuses_a_hard_floor_breach():
    with pytest.raises(SystemExit):
        index.check_rows(".STI", 100, index.PERIOD_BACKFILL)


def test_collect_skips_retired_codes_without_fetching(monkeypatch):
    def fake_get(url, params=None):
        assert ".FTFSTAS8000" not in url and "FSTACT" not in url, "retired pid fetched"
        return {"data": [_row(4995.23)]}

    monkeypatch.setattr(index, "fetch_catalogue", lambda: {".STI": "Straits Times Index"})
    monkeypatch.setattr(index, "_get", fake_get)

    records, skipped = index.collect(index.PERIOD_INCREMENTAL, [".FTFSTAS8000", "FSTACT", ".STI"])
    assert len(records) == 1 and skipped[".FTFSTAS8000"].startswith("retired")
    assert skipped["FSTACT"].startswith("retired")


def test_collect_keeps_going_when_one_code_returns_nothing(monkeypatch):
    _payloads = {".STI": [_row(4995.23)], ".FTFSTM": []}

    monkeypatch.setattr(index, "fetch_catalogue", lambda: {".STI": "Straits", ".FTFSTM": "Mid Cap"})

    def fake_get(url, params=None):
        pid = next(p for p in _payloads if url.endswith(f"/{p}/{index.PERIOD_INCREMENTAL}"))
        return {"data": _payloads[pid]}

    _payloads = {".STI": [_row(4995.23)], ".FTFSTM": []}
    monkeypatch.setattr(index, "_get", fake_get)
    records, skipped = index.collect(index.PERIOD_INCREMENTAL, [".STI", ".FTFSTM"])
    assert [r["index_code"] for r in records] == ["STI"]
    assert skipped == {".FTFSTM": "no rows returned"}


def test_sg_date_survives_a_date_only_stamp():
    """A short stamp must not crash the run: fall back to the date as given."""
    assert index.sg_date("20261127") == "2026-11-27"
    assert index.to_records(".STI", "x", [_row(10.0, "20261127")])[0]["date"] == "2026-11-27"


def _recs(code, *days):
    return [{"index_code": code, "date": d, "price": 1.0} for d in days]


def test_next_50_may_trail_sti_by_one_session_but_not_two():
    sti = _recs("STI", "2026-12-04", "2026-12-07", "2026-12-08")
    one = sti + _recs("SGN50N", "2026-12-04", "2026-12-07") + _recs("SGN50LN", "2026-12-07")
    assert index.sessions_behind(one, [".STI", "SGN50N", "SGN50LN"]) == {}
    two = sti + _recs("SGN50N", "2026-12-04") + _recs("SGN50LN", "2026-12-04")
    assert index.sessions_behind(two, [".STI", "SGN50N", "SGN50LN"]) == {"SGN50N": 2, "SGN50LN": 2}


def test_a_tracked_code_with_no_rows_is_behind():
    sti = _recs("STI", "2026-12-07", "2026-12-08")
    assert index.sessions_behind(sti + _recs("SGN50N", "2026-12-07"), [".STI", "SGN50N", "SGN50LN"]) == {"SGN50LN": 2}


def test_lag_is_not_judged_without_the_reference():
    assert index.sessions_behind(_recs("SGN50N", "2026-12-07"), [".STI", "SGN50N"]) == {}


@pytest.mark.parametrize("flags, exit_code", [([], 0), (["--fail-on-lag"], 1)])
def test_lag_only_fails_the_run_when_asked(monkeypatch, flags, exit_code):
    lagging = (_recs("STI", "2026-12-04", "2026-12-07", "2026-12-08")
               + _recs("SGN50N", "2026-12-04") + _recs("SGN50LN", "2026-12-04"))
    monkeypatch.setattr(index, "collect", lambda *a, **k: (lagging, {}))
    monkeypatch.setattr(index, "create_supabase", lambda: None)
    monkeypatch.setattr(index, "upsert_records", lambda records, client: len(records))
    monkeypatch.setattr(sys, "argv", ["sgx_index_daily.py", "--codes", ".STI", "SGN50N", "SGN50LN",
                                      "--write", "--yes", *flags])
    assert index.main() == exit_code


def test_last_date_reads_the_stamp():
    assert index.last_date([_row(1.0, "20261127_092000")]) == date(2026, 11, 27)
    assert index.last_date([]) is None


def test_tracked_codes_are_unique_and_not_retired():
    assert len(index.CODES) == len(set(index.CODES))
    assert not set(index.CODES) & set(index.RETIRED)
    assert ".STI" in index.CODES
