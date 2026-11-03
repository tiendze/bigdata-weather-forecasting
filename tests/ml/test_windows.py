import numpy as np
import pandas as pd
import pytest

from bdwf.common.splits import HORIZONS_VN, LOOKBACK, split_index_range
from bdwf.ml.windows import slice_window, window_starts

TS = pd.date_range("2010-01-01 00:00", "2025-12-31 21:00", freq="3h")

def test_grid_size_matches_spec():
    assert len(TS) == 46752

@pytest.mark.parametrize("h", HORIZONS_VN)
def test_boundary_targets_inside_split(h):
    t0, t1 = split_index_range(TS, "test")
    st = window_starts(len(TS), LOOKBACK, h, (t0, t1))
    assert TS[st[0] + LOOKBACK] == pd.Timestamp("2024-01-01 00:00")
    assert TS[st[-1] + LOOKBACK + h - 1] == pd.Timestamp("2025-12-31 21:00")
    assert len(st) == (t1 - t0) - h + 1

def test_lookback_may_reach_previous_split():
    t0, t1 = split_index_range(TS, "val")
    assert window_starts(len(TS), LOOKBACK, 8, (t0, t1))[0] < t0

def test_first_train_window_starts_at_zero():
    t0, t1 = split_index_range(TS, "train")
    assert window_starts(len(TS), LOOKBACK, 8, (t0, t1))[0] == 0

def test_split_too_short_gives_empty():
    assert window_starts(100, 96, 8, (90, 100)).size == 0

def test_test_targets_identical_across_lookbacks():
    # nhờ PD-9: đổi look-back không đổi tập điểm đích test (dùng ở Task 7)
    t0, t1 = split_index_range(TS, "test")
    tg = {L: window_starts(len(TS), L, 16, (t0, t1)) + L for L in (48, 96, 192, 336)}
    assert all(np.array_equal(tg[48], v) for v in tg.values())

def test_slice_window_shapes():
    x, y = slice_window(np.arange(200).reshape(100, 2), 3, 96, 1)
    assert x.shape == (96, 2) and y.shape == (1, 2) and x[0, 0] == 6
