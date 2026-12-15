from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from bdwf.ml.climatology import evaluate_climatology, fit_climatology
from bdwf.ml.evaluate import score


def test_climatology_groups_per_column_and_falls_back_on_missing_hours():
    ts = pd.DatetimeIndex(["2020-01-01 00:00", "2020-02-01 00:00", "2020-02-01 03:00",
                           "2021-01-01 00:00"], tz="UTC").tz_convert("Asia/Saigon")
    values = np.array([[2, 20], [10, 40], [14, 50], [6, 999]])
    mask = np.array([[1, 1], [1, 1], [1, 1], [1, 0]])

    means = fit_climatology(ts, values, mask)

    np.testing.assert_allclose(means[0, 0], [4, 20])
    np.testing.assert_allclose(means[0, 3], [14, 50])
    np.testing.assert_allclose(means[2, 0], [6, 30])
    np.testing.assert_allclose(means[1, 6], [8, 110 / 3])


def test_climatology_scores_overlapping_test_windows_from_train_only():
    ts = pd.DatetimeIndex(["2020-01-01 00:00", "2020-01-01 03:00", "2020-01-01 06:00",
                           "2020-01-02 00:00", "2020-01-03 00:00", "2020-01-03 03:00",
                           "2020-01-03 06:00"])
    values = np.array([[2, 1], [4, 2], [6, 3], [1000, 1000], [9, 4], [7, 6], [3, 1]])
    mask = np.ones_like(values)
    mask[5, 0] = 0
    arr = SimpleNamespace(ts=ts, values=values, mask=mask, mean=np.array([10.0, 0.0]),
                          std=np.array([2.0, 1.0]), columns=["A__temperature", "A__wind_dir_sin"],
                          channels=["temperature", "wind_dir_sin"],
                          splits={"train": (ts[0], ts[2]), "val": (ts[3], ts[3]), "test": (ts[4], ts[6])})
    targets = np.array([[4, 5], [5, 6]])
    expected = score(values[[[0, 1], [1, 2]]], values[targets], mask[targets], arr.mean, arr.std, arr.columns)

    actual = evaluate_climatology(arr, lookback=2, horizons=(2,), batch_windows=1)[2]

    assert actual["n_windows"] == 2
    assert actual["n_points"] == expected["n_points"] == 6
    assert actual["mse_norm"] == pytest.approx(expected["mse_norm"])
    assert actual["mae_norm"] == pytest.approx(expected["mae_norm"])
    for channel in arr.channels:
        assert actual["per_variable"][channel] == pytest.approx(expected["per_variable"][channel])
