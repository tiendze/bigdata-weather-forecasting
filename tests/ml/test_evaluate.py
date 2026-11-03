"""Code nhóm viết (không thuộc thuml). Test hàm chấm điểm chung (FR-ML-7)."""
from __future__ import annotations

import numpy as np
import pytest

from bdwf.ml.evaluate import (NO_PHYS_CHANNELS, score, station_to_wide,
                              wide_to_station)

STATIONS = ["VMS1", "VMS2"]
CHANNELS = ["temperature", "wind_dir_sin", "wind_dir_cos"]
# Bố cục wide như wide_values.parquet: trạm chậm nhất, kênh nhanh nhất (cột = s*K + k).
COLS = [f"{s}__{c}" for s in STATIONS for c in CHANNELS]
N, H, C = 6, 4, len(COLS)


def _data(seed=0):
    rng = np.random.default_rng(seed)
    pred = rng.normal(size=(N, H, C))
    target = rng.normal(size=(N, H, C))
    mask = (rng.random((N, H, C)) > 0.3).astype(np.float64)
    mean = rng.normal(size=C)
    std = rng.uniform(0.5, 3.0, size=C)
    return pred, target, mask, mean, std


def test_score_matches_manual():
    p, t, m, mu, sd = _data()
    s = score(p, t, m, mu, sd, COLS)
    sel = m > 0
    manual_mse = np.mean((p[sel] - t[sel]) ** 2)
    manual_mae = np.mean(np.abs(p[sel] - t[sel]))
    assert s["mse_norm"] == pytest.approx(manual_mse)
    assert s["mae_norm"] == pytest.approx(manual_mae)
    assert s["n_points"] == int(m.sum())
    # per_variable gộp mọi trạm của một kênh
    cols_t = [i for i, c in enumerate(COLS) if c.endswith("__temperature")]
    e = (p - t)[:, :, cols_t][m[:, :, cols_t] > 0]
    v = s["per_variable"]["temperature"]
    assert v["n"] == int((m[:, :, cols_t] > 0).sum())
    assert v["mse_norm"] == pytest.approx(np.mean(e ** 2))
    assert v["mae_norm"] == pytest.approx(np.mean(np.abs(e)))
    assert set(s["per_variable"]) == set(CHANNELS)


def test_score_ignores_garbage_at_mask_zero():
    p, t, m, mu, sd = _data()
    base = score(p, t, m, mu, sd, COLS)
    t_bad, p_bad = t.copy(), p.copy()
    t_bad[m == 0] = np.nan
    p_bad[m == 0] = np.inf
    bad = score(p_bad, t_bad, m, mu, sd, COLS)
    assert not np.isnan(bad["mse_norm"]) and not np.isnan(bad["mae_norm"])
    assert bad["mse_norm"] == base["mse_norm"]
    assert bad["mae_norm"] == base["mae_norm"]
    assert bad["n_points"] == base["n_points"]
    for ch in CHANNELS:
        for k, x in bad["per_variable"][ch].items():
            if x is not None:
                assert x == pytest.approx(base["per_variable"][ch][k])


def test_physical_units_scale_with_std():
    p, t, m, mu, _ = _data()
    s = score(p, t, m, mean=np.zeros(C), std=np.full(C, 2.0), columns=COLS)
    v = s["per_variable"]["temperature"]
    assert v["mae_phys"] == pytest.approx(2 * v["mae_norm"])
    assert v["rmse_phys"] == pytest.approx(2 * np.sqrt(v["mse_norm"]))


def test_physical_units_mixed_std_per_column():
    p, t, m, mu, sd = _data()
    s = score(p, t, m, mu, sd, COLS)
    cols_t = [i for i, c in enumerate(COLS) if c.endswith("__temperature")]
    pp = p[:, :, cols_t] * sd[cols_t] + mu[cols_t]
    tt = t[:, :, cols_t] * sd[cols_t] + mu[cols_t]
    sel = m[:, :, cols_t] > 0
    v = s["per_variable"]["temperature"]
    assert v["mae_phys"] == pytest.approx(np.mean(np.abs(pp - tt)[sel]))
    assert v["rmse_phys"] == pytest.approx(np.sqrt(np.mean(((pp - tt) ** 2)[sel])))


def test_sincos_has_no_physical_metric():
    p, t, m, mu, sd = _data()
    pv = score(p, t, m, mu, sd, COLS)["per_variable"]
    for ch in NO_PHYS_CHANNELS:
        assert pv[ch]["mae_phys"] is None and pv[ch]["rmse_phys"] is None
        assert pv[ch]["mae_norm"] is not None
    assert pv["temperature"]["mae_phys"] is not None


def test_station_wide_roundtrip():
    a = np.random.default_rng(0).random((5 * 3, 8, 8))
    assert np.array_equal(wide_to_station(station_to_wide(a, 3), 3), a)


def test_station_to_wide_index_convention():
    # trục đầu (N·S): cửa sổ n chậm, trạm s nhanh; wide[n, h, s*K + k] = a[n*S + s, h, k]
    S, K = 3, 2
    a = np.arange(4 * S * 5 * K, dtype=float).reshape(4 * S, 5, K)
    w = station_to_wide(a, S)
    assert w.shape == (4, 5, S * K)
    for n in range(4):
        for s in range(S):
            for k in range(K):
                assert np.array_equal(w[n, :, s * K + k], a[n * S + s, :, k])


def test_station_and_wide_layout_same_points():
    # A/B dự báo theo trạm rồi đổi sang wide -> cùng điểm với Proposed trên cùng mask
    p, t, m, mu, sd = _data()
    S = len(STATIONS)
    assert C % S == 0
    pa = wide_to_station(p, S)
    assert pa.shape == (N * S, H, C // S)
    pa_wide = station_to_wide(pa, S)
    assert np.array_equal(pa_wide, p)
    sa = score(pa_wide, t, m, mu, sd, COLS)
    sp = score(p, t, m, mu, sd, COLS)
    assert sa["n_points"] == sp["n_points"] == int(m.sum())
    assert sa["mse_norm"] == sp["mse_norm"]
    assert sa["per_variable"] == sp["per_variable"]
