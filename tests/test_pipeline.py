"""
test_pipeline.py
================
25 unit tests for the AWS data lake pipeline.

Run with:  pytest tests/ -v
No AWS, no Spark cluster, no internet required.
"""

import math
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../src"))

import pytest
from pipeline import (
    validate_record,
    compute_sma,
    compute_vwap,
    compute_daily_return,
    compute_bollinger_bands,
    generate_synthetic_data,
)


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def good_record(**overrides) -> dict:
    """Returns a valid OHLCV record, with optional field overrides."""
    base = {
        "ticker":     "AAPL",
        "trade_date": "2024-01-15",
        "open":       "150.00",
        "high":       "155.00",
        "low":        "148.00",
        "close":      "152.50",
        "volume":     "5000000",
    }
    base.update(overrides)
    return base


# ─────────────────────────────────────────────────────────────────────────────
# validate_record — 7 tests
# ─────────────────────────────────────────────────────────────────────────────

class TestValidateRecord:

    def test_valid_record_returns_no_errors(self):
        assert validate_record(good_record()) == []

    def test_missing_ticker_caught(self):
        errs = validate_record(good_record(ticker=""))
        assert any("MISSING:ticker" in e for e in errs)

    def test_missing_close_caught(self):
        errs = validate_record(good_record(close=None))
        assert any("MISSING:close" in e for e in errs)

    def test_non_numeric_close_caught(self):
        errs = validate_record(good_record(close="not_a_number"))
        assert any("TYPE" in e for e in errs)

    def test_negative_close_caught(self):
        errs = validate_record(good_record(close="-1.0"))
        assert any("RULE" in e for e in errs)

    def test_high_less_than_low_caught(self):
        errs = validate_record(good_record(high="100.00", low="200.00"))
        assert any("CONSISTENCY" in e for e in errs)

    def test_zero_volume_is_valid(self):
        assert validate_record(good_record(volume="0")) == []


# ─────────────────────────────────────────────────────────────────────────────
# compute_sma — 5 tests
# ─────────────────────────────────────────────────────────────────────────────

class TestComputeSMA:

    def test_correct_value_at_window_boundary(self):
        sma = compute_sma([1.0, 2.0, 3.0, 4.0, 5.0], window=3)
        assert sma[2] == pytest.approx(2.0, abs=1e-5)
        assert sma[4] == pytest.approx(4.0, abs=1e-5)

    def test_none_before_window_fills(self):
        sma = compute_sma([10.0] * 5, window=3)
        assert sma[0] is None
        assert sma[1] is None
        assert sma[2] is not None

    def test_window_one_equals_input(self):
        prices = [3.0, 7.0, 2.0]
        assert compute_sma(prices, window=1) == pytest.approx(prices, abs=1e-5)

    def test_output_length_equals_input_length(self):
        prices = list(range(1, 51))
        assert len(compute_sma(prices, window=20)) == 50

    def test_constant_series_returns_constant(self):
        sma = compute_sma([5.0] * 30, window=10)
        non_none = [v for v in sma if v is not None]
        assert all(v == pytest.approx(5.0, abs=1e-5) for v in non_none)


# ─────────────────────────────────────────────────────────────────────────────
# compute_vwap — 4 tests
# ─────────────────────────────────────────────────────────────────────────────

class TestComputeVWAP:

    def test_equal_volumes_gives_price_average(self):
        result = compute_vwap([10.0, 20.0, 30.0], [1, 1, 1])
        assert result == pytest.approx(20.0, abs=1e-5)

    def test_higher_volume_bar_weighted_more(self):
        # [100, 200], volumes [3, 1] → VWAP = (300+200)/4 = 125
        result = compute_vwap([100.0, 200.0], [3, 1])
        assert result == pytest.approx(125.0, abs=1e-5)

    def test_zero_total_volume_returns_zero(self):
        assert compute_vwap([100.0, 200.0], [0, 0]) == 0.0

    def test_single_price_single_volume(self):
        assert compute_vwap([42.0], [1000]) == pytest.approx(42.0, abs=1e-5)


# ─────────────────────────────────────────────────────────────────────────────
# compute_daily_return — 4 tests
# ─────────────────────────────────────────────────────────────────────────────

class TestComputeDailyReturn:

    def test_positive_return(self):
        r = compute_daily_return(110.0, 100.0)
        assert r is not None and r > 0

    def test_negative_return(self):
        r = compute_daily_return(90.0, 100.0)
        assert r is not None and r < 0

    def test_zero_prev_close_returns_none(self):
        assert compute_daily_return(100.0, 0.0) is None

    def test_flat_return_near_zero(self):
        r = compute_daily_return(100.0, 100.0)
        assert r is not None and abs(r) < 1e-4


# ─────────────────────────────────────────────────────────────────────────────
# compute_bollinger_bands — 3 tests
# ─────────────────────────────────────────────────────────────────────────────

class TestBollingerBands:

    def test_output_lengths_match_input(self):
        prices = [100.0 + float(i % 5) for i in range(30)]
        upper, lower = compute_bollinger_bands(prices, window=10)
        assert len(upper) == 30
        assert len(lower) == 30

    def test_upper_always_gte_lower_after_window(self):
        prices = [100.0 + float(i % 7) for i in range(30)]
        upper, lower = compute_bollinger_bands(prices, window=10)
        for u, l in zip(upper[9:], lower[9:]):
            assert u is not None and l is not None
            assert u >= l

    def test_none_before_window_fills(self):
        prices = [50.0] * 25
        upper, _ = compute_bollinger_bands(prices, window=20)
        assert upper[0] is None
        assert upper[18] is None
        assert upper[19] is not None


# ─────────────────────────────────────────────────────────────────────────────
# generate_synthetic_data — 2 tests
# ─────────────────────────────────────────────────────────────────────────────

class TestGenerateSyntheticData:

    def test_returns_requested_number_of_records(self):
        records = generate_synthetic_data(100)
        assert len(records) == 100

    def test_all_records_pass_validation(self):
        records = generate_synthetic_data(50)
        for r in records:
            errs = validate_record(r.copy())
            assert errs == [], f"Record {r['trade_date']} failed: {errs}"
