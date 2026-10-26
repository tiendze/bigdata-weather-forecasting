import pandas as pd

from bdwf.common.splits import (HORIZONS_VN, HORIZONS_WEATHER, LOOKBACK, SPLITS,
                                STEP_HOURS, split_index_range)


def test_constants_match_spec():
    assert LOOKBACK == 96 and HORIZONS_VN == (8, 16, 40, 56)
    assert HORIZONS_WEATHER == (96, 192, 336, 720) and STEP_HOURS == 3
    assert SPLITS["train"] == ("2010-01-01 00:00", "2021-12-31 21:00")
    assert SPLITS["val"] == ("2022-01-01 00:00", "2023-12-31 21:00")
    assert SPLITS["test"] == ("2024-01-01 00:00", "2025-12-31 21:00")


def test_split_index_range_on_3h_grid():
    ts = pd.date_range("2021-12-31 00:00", "2022-01-01 06:00", freq="3h")
    assert split_index_range(ts, "train") == (0, 8)   # 00:00 … 21:00 ngày 31/12
    assert split_index_range(ts, "val") == (8, 11)
