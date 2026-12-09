import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sgx_scrape"))

import backfill_missing_prices as backfill


def test_only_dates_without_a_stored_row_are_missing():
    feed = pd.DataFrame({"date": ["2026-06-26", "2026-06-24", "2026-06-25"], "close": [1.0, 1.02, 1.003]})
    stored = pd.DataFrame({"date": ["2026-06-24"], "close": [1.02]})
    assert backfill.missing_rows(feed, stored)["date"].tolist() == ["2026-06-25", "2026-06-26"]
