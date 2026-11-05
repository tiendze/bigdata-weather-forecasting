"""Test phân tích thực nghiệm look-back / số trạm (Phase 4 Task 7). Dữ liệu và bản ghi giả, không cần checkpoint thật."""
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from bdwf.experiments import vn_analysis
from bdwf.experiments.vn_analysis import (build_lookback_table, build_stations_table, plot_lookback, plot_stations,
                                          rescore_subset)
from bdwf.ml.evaluate import score
from bdwf.ml.vn_data import VNArrays
from tests.helpers.tiny_export import CHANNELS, STATIONS, make_tiny_export

PNG_MAGIC = b"\x89PNG"
N_WIN, HORIZON = 5, 3
_counter = iter(range(10 ** 6))


# ---------- helper chấm lại trên tập con ----------

def tiny_arr(stations=("S1", "S2", "S3"), channels=("temperature", "wind_speed", "wind_dir_sin")) -> VNArrays:
    """VNArrays nhỏ, cột trạm-chính, mean/std khác nhau từng cột để bắt lỗi cắt sai cột."""
    columns = [f"{s}__{c}" for s in stations for c in channels]
    n = len(columns)
    return VNArrays(values=np.zeros((1, n), np.float32), mask=np.ones((1, n), np.float32),
                    ts=pd.DatetimeIndex(["2024-01-01"]), columns=columns, stations=list(stations),
                    channels=list(channels), mean=np.linspace(10, 30, n).astype(np.float32),
                    std=np.linspace(1, 4, n).astype(np.float32))


def fake_npz(tmp_path: Path, n_cols: int, name="test_preds.npz", seed=0, n_win=N_WIN, horizon=HORIZON):
    """Ghi pred/target/mask bố cục wide (N, H, C); mask ngẫu nhiên 0/1. Trả (đường dẫn, pred, target, mask)."""
    rng = np.random.default_rng(seed)
    pred = rng.normal(size=(n_win, horizon, n_cols)).astype(np.float32)
    target = rng.normal(size=(n_win, horizon, n_cols)).astype(np.float32)
    mask = (rng.random(size=(n_win, horizon, n_cols)) > 0.3).astype(np.float32)
    path = Path(tmp_path) / name
    path.parent.mkdir(parents=True, exist_ok=True)
    np.savez_compressed(path, pred=pred, target=target, mask=mask)
    return path, pred, target, mask


def expected_test_points(mask: np.ndarray, columns) -> int:
    """Đếm độc lập bằng vòng lặp Python: số điểm mask = 1 trên các cột đã cho."""
    cols = range(mask.shape[2])[columns] if isinstance(columns, slice) else list(columns)
    return sum(1 for i in range(mask.shape[0]) for j in range(mask.shape[1]) for c in cols if mask[i, j, c] > 0)


def test_rescore_subset_counts_only_subset(tmp_path):
    arr = tiny_arr()
    path, _, _, mask = fake_npz(tmp_path, len(arr.columns))
    r = rescore_subset(path, ["S2"], arr)
    assert r["n_points"] == expected_test_points(mask, slice(3, 6))
    assert r["n_points"] < expected_test_points(mask, slice(0, 9))
    assert set(r["per_variable"]) == {"temperature", "wind_speed", "wind_dir_sin"}


def test_rescore_full_set_equals_plain_score(tmp_path):
    arr = tiny_arr()
    path, pred, target, mask = fake_npz(tmp_path, len(arr.columns))
    r = rescore_subset(path, arr.stations, arr)
    ref = score(pred, target, mask, arr.mean, arr.std, arr.columns)
    assert r["n_points"] == ref["n_points"]
    assert r["mse_norm"] == pytest.approx(ref["mse_norm"]) and r["mae_norm"] == pytest.approx(ref["mae_norm"])
    for ch, v in ref["per_variable"].items():
        for k in ("mae_phys", "rmse_phys"):
            assert r["per_variable"][ch][k] == (pytest.approx(v[k]) if v[k] is not None else None)


def test_rescore_subset_matches_manual_slice_and_keeps_station_major_order(tmp_path):
    arr = tiny_arr()
    path, pred, target, mask = fake_npz(tmp_path, len(arr.columns))
    cols = [0, 1, 2, 6, 7, 8]                       # S1 và S3
    ref = score(pred[:, :, cols], target[:, :, cols], mask[:, :, cols], arr.mean[cols], arr.std[cols],
                [arr.columns[i] for i in cols])
    r = rescore_subset(path, ["S3", "S1"], arr)    # thứ tự đối số không đổi kết quả
    assert r["n_points"] == ref["n_points"] == expected_test_points(mask, cols)
    assert r["mse_norm"] == pytest.approx(ref["mse_norm"])
    assert r["per_variable"]["temperature"]["mae_phys"] == pytest.approx(ref["per_variable"]["temperature"]["mae_phys"])


def test_rescore_subset_rejects_unknown_station_and_wrong_width(tmp_path):
    arr = tiny_arr()
    path, *_ = fake_npz(tmp_path, len(arr.columns))
    with pytest.raises(ValueError, match="NOPE"):
        rescore_subset(path, ["NOPE"], arr)
    bad, *_ = fake_npz(tmp_path, 5, name="bad.npz")
    with pytest.raises(ValueError, match="cột"):
        rescore_subset(bad, ["S1"], arr)


# ---------- bản ghi giả cho bảng look-back / số trạm ----------

def write_run(root, model="A", horizon=16, lookback=96, stations_arg="all", seed=2021, n_points=1000, mse=0.5,
              timestamp="2026-11-01T10:00:00Z", commit="c0ffee1", n_stations=22, channels=("temperature", "wind_speed")):
    per_var = {c: {"mae_norm": 0.4, "mse_norm": 0.3, "n": n_points, "mae_phys": 1.5, "rmse_phys": 2.5}
               for c in channels}
    cfg = {"model": model, "network": "itransformer", "horizon": horizon, "lookback": lookback, "seed": seed,
           "stations": [f"S{i}" for i in range(n_stations)], "n_stations": n_stations, "data_dir": "data/vn_3h",
           "data_meta_commit": commit, "hparams": {}, "train": {"batch_size": 32}, "device": "cuda",
           "stations_arg": stations_arg}
    rec = {"experiment": "vn_accuracy", "timestamp_utc": timestamp, "git_commit": "abcdef1", "git_dirty": False,
           "config": cfg, "env": {}, "run_index": None, "notes": "",
           "metrics": {"mse_norm": mse, "mae_norm": 0.4, "n_points": n_points, "per_variable": per_var,
                       "best_val_loss": 0.4, "epochs_run": 3}}
    d = Path(root) / "vn_accuracy"
    d.mkdir(parents=True, exist_ok=True)
    p = d / f"{next(_counter):06d}_{model}_{lookback}.json"
    p.write_text(json.dumps(rec), encoding="utf-8")
    return p


def write_lookback_grid(root, lookbacks=(48, 96, 192, 336), models="ABP", **kw):
    for m in models:
        for L in lookbacks:
            write_run(root, model=m, lookback=L, mse=0.4 + L / 1000, **kw)


def test_lookback_table_builds_from_records(tmp_path):
    write_lookback_grid(tmp_path)
    t, missing = build_lookback_table(tmp_path)
    assert len(t) == 12 and missing == []
    assert list(t["model"]) == ["A"] * 4 + ["B"] * 4 + ["P"] * 4 and list(t["lookback"]) == [48, 96, 192, 336] * 3
    for col in ("mse_norm", "mae_norm", "temperature_mae_phys", "wind_speed_mae_phys", "n_points", "result_file"):
        assert col in t.columns
    assert t["n_points"].nunique() == 1 and t["mse_norm"].notna().all()


def test_lookback_table_rejects_unequal_n_points(tmp_path):
    write_lookback_grid(tmp_path, models="A")
    write_run(tmp_path, model="P", lookback=96, n_points=999)
    with pytest.raises(ValueError, match="n_points"):
        build_lookback_table(tmp_path)


def test_lookback_table_rejects_different_data_commit(tmp_path):
    write_run(tmp_path, model="A", lookback=96, commit="aaaaaaa")
    write_run(tmp_path, model="A", lookback=48, commit="bbbbbbb")
    with pytest.raises(ValueError, match="data_meta_commit"):
        build_lookback_table(tmp_path)


def test_lookback_table_ignores_nonstandard_and_takes_latest(tmp_path):
    write_run(tmp_path, model="A", lookback=96, mse=0.9, timestamp="2026-11-01T10:00:00Z")
    write_run(tmp_path, model="A", lookback=96, mse=0.1, timestamp="2026-11-02T10:00:00Z")        # mới hơn
    write_run(tmp_path, model="A", lookback=96, mse=7.0, timestamp="2026-11-03T10:00:00Z", seed=1)   # sai seed
    write_run(tmp_path, model="A", lookback=96, mse=8.0, timestamp="2026-11-03T10:00:00Z", horizon=8)
    write_run(tmp_path, model="A", lookback=96, mse=9.0, timestamp="2026-11-03T10:00:00Z", stations_arg="10")
    write_run(tmp_path, model="A", lookback=64, mse=6.0)                                              # ngoài tập look-back
    t, _ = build_lookback_table(tmp_path)
    assert len(t) == 1 and t.iloc[0]["mse_norm"] == pytest.approx(0.1)


def test_lookback_table_reports_missing_cells_without_crashing(tmp_path):
    write_lookback_grid(tmp_path, lookbacks=(96, 48), models="A")
    t, missing = build_lookback_table(tmp_path)
    assert len(t) == 2
    assert ("A", 192) in missing and ("B", 96) in missing and ("P", 336) in missing and len(missing) == 12 - 2


def test_lookback_empty_dir_gives_empty_table(tmp_path):
    t, missing = build_lookback_table(tmp_path)
    assert t.empty and len(missing) == 12


def test_plot_lookback_writes_png(tmp_path):
    write_lookback_grid(tmp_path / "res")
    t, _ = build_lookback_table(tmp_path / "res")
    out = plot_lookback(t, tmp_path / "f" / "lookback.png")
    assert out.is_file() and out.stat().st_size > 0 and out.read_bytes()[:4] == PNG_MAGIC


# ---------- bảng số trạm ----------

@pytest.fixture
def stations_env(tmp_path):
    """data (2 trạm x 8 kênh; VMS2 coverage cao hơn nên top-1 = VMS2), checkpoints A/B/P, kết quả P train trên 1 trạm."""
    data = make_tiny_export(tmp_path / "vn_3h")
    (data / "coverage.json").write_text(json.dumps(
        {"VMS1": {"coverage": 0.90, "kept": True}, "VMS2": {"coverage": 0.95, "kept": True}}), encoding="utf-8")
    n_cols = len(STATIONS) * len(CHANNELS)
    masks = {}
    for i, m in enumerate("ABP"):
        _, _, _, masks[m] = fake_npz(tmp_path / "checkpoints" / f"{m}_h16_l96", n_cols, seed=i)
    # A, B, P phải có cùng mask (cùng tập điểm đích) -> ghi lại P, B bằng mask của A
    base = np.load(tmp_path / "checkpoints" / "A_h16_l96" / "test_preds.npz")["mask"]
    for m in "BP":
        f = tmp_path / "checkpoints" / f"{m}_h16_l96" / "test_preds.npz"
        d = dict(np.load(f))
        d["mask"] = base
        np.savez_compressed(f, **d)
    sub_points = expected_test_points(base, slice(len(CHANNELS), 2 * len(CHANNELS)))   # VMS2 = 8 cột sau
    write_run(tmp_path / "results", model="P", horizon=16, lookback=96, stations_arg="1", n_points=sub_points,
              n_stations=1, commit="tiny", channels=CHANNELS)
    return {"root": tmp_path, "data": data, "ckpt": tmp_path / "checkpoints", "results": tmp_path / "results",
            "base_mask": base, "sub_points": sub_points}


def _build(env, **kw):
    return build_stations_table(env["results"], env["ckpt"], env["data"], sizes=(1,), **kw)


def test_stations_table_rows_and_same_n_points(stations_env):
    t, missing = _build(stations_env)
    assert missing == []
    assert len(t) == 4 + 3                              # N=1: A, B, P rescored + P trained; all: A, B, P rescored
    sub = t[t["n_stations"] == 1]
    assert set(sub["model_variant"]) == {"A_rescored", "B_rescored", "P_rescored", "P_trained_on_subset"}
    assert set(sub["n_points"]) == {stations_env["sub_points"]}
    full = t[t["n_stations"] == 2]
    assert set(full["model_variant"]) == {"A_rescored", "B_rescored", "P_rescored"}
    assert set(full["n_points"]) == {expected_test_points(stations_env["base_mask"], slice(0, 16))}
    assert "temperature_mae_phys" in t.columns and t["source"].notna().all()


def test_stations_table_rejects_unequal_n_points(stations_env):
    for p in (stations_env["results"] / "vn_accuracy").glob("*.json"):     # P train trên tập con báo n_points khác
        rec = json.loads(p.read_text(encoding="utf-8"))
        rec["metrics"]["n_points"] += 1
        p.write_text(json.dumps(rec), encoding="utf-8")
    with pytest.raises(ValueError, match="n_points"):
        _build(stations_env)


def test_stations_table_rejects_data_commit_mismatch(stations_env):
    for p in (stations_env["results"] / "vn_accuracy").glob("*.json"):
        rec = json.loads(p.read_text(encoding="utf-8"))
        rec["config"]["data_meta_commit"] = "other"
        p.write_text(json.dumps(rec), encoding="utf-8")
    with pytest.raises(ValueError, match="data_meta_commit"):
        _build(stations_env)


def test_stations_table_reports_missing_artifacts(stations_env):
    (stations_env["ckpt"] / "A_h16_l96" / "test_preds.npz").unlink()
    for p in (stations_env["results"] / "vn_accuracy").glob("*.json"):
        p.unlink()
    t, missing = _build(stations_env)
    assert len(t) == 2 + 2                              # B, P rescored cho N=1 và all
    assert not t["model_variant"].eq("A_rescored").any() and not t["model_variant"].eq("P_trained_on_subset").any()
    text = "\n".join(missing)
    assert "A_h16_l96" in text and "stations_arg" in text


def test_plot_stations_writes_png(stations_env, tmp_path):
    t, _ = _build(stations_env)
    out = plot_stations(t, tmp_path / "f" / "stations.png")
    assert out.is_file() and out.stat().st_size > 0 and out.read_bytes()[:4] == PNG_MAGIC


# ---------- CLI ----------

def test_cli_exits_nonzero_when_no_standard_lookback_rows(tmp_path):
    write_run(tmp_path / "res", model="A", lookback=48)
    with pytest.raises(SystemExit) as e:
        vn_analysis.main(["--results-dir", str(tmp_path / "res"), "--data", str(tmp_path / "nodata"),
                          "--checkpoints-dir", str(tmp_path / "none"), "--out-dir", str(tmp_path / "o"),
                          "--figures-dir", str(tmp_path / "f")])
    assert e.value.code not in (0, None)


def test_cli_writes_partial_tables_and_states_it_is_not_an_improvement(stations_env, tmp_path, capsys):
    write_run(stations_env["results"], model="A", lookback=96)          # chỉ có look-back 96 -> các ô khác thiếu
    out, figs = tmp_path / "o", tmp_path / "f"
    vn_analysis.main(["--results-dir", str(stations_env["results"]), "--data", str(stations_env["data"]),
                      "--checkpoints-dir", str(stations_env["ckpt"]), "--out-dir", str(out),
                      "--figures-dir", str(figs), "--sizes", "1"])
    assert (out / "lookback.csv").is_file() and (out / "stations.csv").is_file()
    assert (figs / "lookback.png").is_file() and (figs / "stations.png").is_file()
    txt = capsys.readouterr().out
    assert "không phải cải tiến" in txt and "thiếu" in txt.lower()
