import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[1]))

from sgx_counters import SECONDARY_COUNTERS, active_code, mirror_rows, secondaries_of


def test_pairs_verified_against_sgx_companies():
    assert SECONDARY_COUNTERS == {
        "MENU.SI": "MXNU.SI",
        "P7VU.SI": "NS8U.SI",
        "SEB.SI": "SET.SI",
        "Z77.SI": "Z74.SI",
        "XWA.SI": "AWX.SI",
        "8U7U.SI": "UD1U.SI",
    }


def test_active_code_maps_retired_code_only():
    assert active_code("BQF") == "9PQ"
    assert active_code("9PQ") == "9PQ"
    assert active_code("D05") == "D05"
    assert active_code(None) is None


def test_secondaries_of_primaries_only():
    assert secondaries_of(["NS8U.SI", "D05.SI"]) == ["P7VU.SI"]
    assert secondaries_of(["P7VU.SI"]) == []


def test_mirror_rows_copies_primary_dividends_without_id():
    rows = [{"symbol": "NS8U.SI", "date": "2026-07-28", "dividend": 0.0786, "id": 991}]
    out = mirror_rows(rows)
    assert out[0] == rows[0]
    assert out[1] == {"symbol": "P7VU.SI", "date": "2026-07-28", "dividend": 0.0786, "id": None}


def test_mirror_rows_keeps_secondary_own_row():
    rows = [
        {"symbol": "Z74.SI", "date": "2026-11-30", "dividend": 0.1},
        {"symbol": "Z77.SI", "date": "2026-11-30", "dividend": 0.09},
        {"symbol": "Z74.SI", "date": "2026-06-30", "dividend": 0.2},
    ]
    out = mirror_rows(rows)
    z77 = {r["date"]: r["dividend"] for r in out if r["symbol"] == "Z77.SI"}
    assert z77 == {"2026-11-30": 0.09, "2026-06-30": 0.2}


def test_mirror_rows_periodic_row_has_no_id_column():
    row = {"symbol": "SET.SI", "date": "2026-06-30", "income_statement": {"revenue": 1}}
    copy = mirror_rows([row])[1]
    assert copy == {**row, "symbol": "SEB.SI"}
    assert "id" not in copy


def test_mirror_rows_other_symbols_untouched():
    rows = [{"symbol": "D05.SI", "date": "2026-06-30"}]
    assert mirror_rows(rows) == rows
