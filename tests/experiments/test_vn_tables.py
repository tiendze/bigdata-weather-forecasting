"""Test bảng độ chính xác / chi phí trên tập VN (G4, FR-ML-3..6, E4). Dữ liệu giả có đúng khóa mà run_vn ghi."""
import json
import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from bdwf.common.results import result_directory
from bdwf.experiments.vn_tables import build_accuracy_table, build_cost_table, load_runs, main

CHANNELS = ["temperature", "wind_speed", "wind_dir_sin", "wind_dir_cos"]
NO_PHYS = ("wind_dir_sin", "wind_dir_cos")
_counter = iter(range(10 ** 6))


def fake_runs(root, models="ABP", horizons=(8, 16), n_points=None, sec_per_epoch=(10.0, 12.0),
              lookback=96, seed=2021, n_stations=3, stations_arg="all", data_meta_commit="c0ffee1",
              timestamp="2026-11-01T10:00:00Z", mse=0.5, n_params=1000):
    """Ghi mỗi (model, horizon) một cặp file vn_accuracy + E4 đúng bố cục run_vn/write_result.

    n_points: dict {model: số điểm}, mặc định 100 cho mọi model. stations_arg=None: bỏ khóa (bản ghi cũ).
    """
    n_points = n_points or {}
    paths = []
    for m in models:
        for h in horizons:
            config = {"model": m, "network": "dlinear" if m == "B" else "itransformer", "horizon": h,
                      "lookback": lookback, "seed": seed, "stations": [f"VMS{i}" for i in range(n_stations)],
                      "n_stations": n_stations, "data_dir": "data/vn_3h", "data_meta_commit": data_meta_commit,
                      "hparams": {}, "train": {"epochs": 2}, "device": "cuda"}
            if stations_arg is not None:
                config["stations_arg"] = stations_arg
            npts = n_points.get(m, 100)
            per_var = {c: {"mae_norm": 0.4, "mse_norm": 0.3, "n": npts,
                           "mae_phys": None if c in NO_PHYS else 1.5,
                           "rmse_phys": None if c in NO_PHYS else 2.5} for c in CHANNELS}
            acc = {"mse_norm": mse, "mae_norm": 0.4, "n_points": npts, "per_variable": per_var,
                   "best_val_loss": 0.45, "epochs_run": len(sec_per_epoch)}
            e4 = {"n_params": n_params, "sec_per_epoch": list(sec_per_epoch), "epochs_run": len(sec_per_epoch),
                  "train_seconds_total": sum(sec_per_epoch), "wall_seconds_total": sum(sec_per_epoch) + 1.0,
                  "n_points": npts, "n_train_samples": 5000, "peak_gpu_mem_mb": 800.0,
                  "latency_ms_per_batch": 12.5, "samples_per_s": 1000.0, "network_windows_per_s": 500.0,
                  "device": "cuda", "batch_size": 32}
            for exp, metrics in (("vn_accuracy", acc), ("E4", e4)):
                rec = {"experiment": exp, "timestamp_utc": timestamp, "git_commit": "abcdef1234", "git_dirty": False,
                       "config": config, "env": {"gpu": "T4"}, "metrics": metrics, "run_index": None,
                       "notes": "checkpoint: x"}
                d = result_directory(root, exp)
                d.mkdir(parents=True, exist_ok=True)
                p = d / f"{next(_counter):06d}_{m}_{h}.json"
                p.write_text(json.dumps(rec), encoding="utf-8")
                paths.append(p)
    return paths


def test_accuracy_table_one_row_per_model_horizon(tmp_path):
    fake_runs(tmp_path, models="ABP", horizons=(8, 16))
    t = build_accuracy_table(tmp_path)
    assert len(t) == 6 and set(t["model"]) == {"A", "B", "P"}
    assert list(t["model"]) == ["A", "A", "B", "B", "P", "P"] and list(t["horizon"]) == [8, 16] * 3


def test_unfair_runs_rejected(tmp_path):
    fake_runs(tmp_path, models="AP", horizons=(8,), n_points={"A": 100, "P": 99})
    with pytest.raises(ValueError, match="n_points"):
        build_accuracy_table(tmp_path)


def test_data_meta_commit_mismatch_rejected(tmp_path):
    fake_runs(tmp_path, models="A", horizons=(8,), data_meta_commit="aaaaaaa")
    fake_runs(tmp_path, models="P", horizons=(8,), data_meta_commit="bbbbbbb")
    with pytest.raises(ValueError, match="data_meta_commit"):
        build_accuracy_table(tmp_path)


def test_different_n_points_across_horizons_is_fine(tmp_path):
    fake_runs(tmp_path, models="AP", horizons=(8,), n_points={"A": 100, "P": 100})
    fake_runs(tmp_path, models="AP", horizons=(16,), n_points={"A": 90, "P": 90})
    assert len(build_accuracy_table(tmp_path)) == 4


def test_cost_table_train_seconds_total(tmp_path):
    fake_runs(tmp_path, models="A", horizons=(8,), sec_per_epoch=[10.0, 12.0])
    t = build_cost_table(tmp_path)
    assert t.loc[0, "train_seconds_total"] == 22.0
    assert t.loc[0, "sec_per_epoch_mean"] == 11.0
    assert {"n_params", "epochs_run", "peak_gpu_mem_mb", "latency_ms_per_batch", "samples_per_s",
            "network_windows_per_s", "device", "model", "horizon"} <= set(t.columns)
    assert t.loc[0, "device"] == "cuda" and t.loc[0, "n_params"] == 1000


def test_non_standard_runs_ignored(tmp_path):
    fake_runs(tmp_path, models="A", horizons=(8,), mse=0.5)
    fake_runs(tmp_path, models="A", horizons=(8,), mse=0.1, lookback=48, timestamp="2026-11-02T10:00:00Z")
    fake_runs(tmp_path, models="A", horizons=(8,), mse=0.2, seed=7, timestamp="2026-11-02T10:00:00Z")
    fake_runs(tmp_path, models="A", horizons=(8,), mse=0.3, n_stations=10, stations_arg="10",
              timestamp="2026-11-02T10:00:00Z")
    t = build_accuracy_table(tmp_path)
    assert len(t) == 1 and t.loc[0, "mse_norm"] == 0.5
    c = build_cost_table(tmp_path)
    assert len(c) == 1


def test_only_subset_stations_runs_give_empty_tables_and_cli_error(tmp_path):
    fake_runs(tmp_path, models="ABP", horizons=(8,), n_stations=10, stations_arg="10")
    assert build_accuracy_table(tmp_path).empty and build_cost_table(tmp_path).empty
    with pytest.raises(SystemExit) as e:
        main(["--results-dir", str(tmp_path), "--out-dir", str(tmp_path / "out")])
    assert "stations_arg" in str(e.value) and not (tmp_path / "out" / "accuracy.csv").exists()


def test_legacy_record_without_stations_arg_ignored(tmp_path):
    fake_runs(tmp_path, models="A", horizons=(8,), mse=0.9, stations_arg=None, timestamp="2026-11-05T10:00:00Z")
    assert load_runs(tmp_path, "vn_accuracy").loc[0, "stations_arg"] is None
    assert build_accuracy_table(tmp_path).empty
    fake_runs(tmp_path, models="A", horizons=(8,), mse=0.4)  # bản chuẩn cũ hơn vẫn được chọn, không bị bản cũ-không-khóa đè
    t = build_accuracy_table(tmp_path)
    assert len(t) == 1 and t.loc[0, "mse_norm"] == 0.4


def _edit_e4(paths, model, mutate):
    p = next(q for q in paths if q.parent.name == "E4" and q.name.endswith(f"_{model}_8.json"))
    rec = json.loads(p.read_text(encoding="utf-8"))
    mutate(rec)
    p.write_text(json.dumps(rec), encoding="utf-8")


def test_cost_table_rejects_e4_n_points_mismatch(tmp_path):
    paths = fake_runs(tmp_path, models="AP", horizons=(8,))
    _edit_e4(paths, "P", lambda r: r["metrics"].update(n_points=99))
    with pytest.raises(ValueError) as e:
        build_cost_table(tmp_path)
    assert "n_points" in str(e.value) and "P" in str(e.value) and "8" in str(e.value)


def test_cost_table_rejects_e4_data_meta_commit_mismatch(tmp_path):
    paths = fake_runs(tmp_path, models="A", horizons=(8,))
    _edit_e4(paths, "A", lambda r: r["config"].update(data_meta_commit="other"))
    with pytest.raises(ValueError, match="data_meta_commit"):
        build_cost_table(tmp_path)


def test_latest_timestamp_wins_and_result_file_points_to_it(tmp_path):
    fake_runs(tmp_path, models="A", horizons=(8,), mse=0.9, timestamp="2026-11-01T10:00:00Z")
    (new,) = [p for p in fake_runs(tmp_path, models="A", horizons=(8,), mse=0.4, timestamp="2026-11-03T10:00:00Z")
              if p.parent.name == "runs"]
    fake_runs(tmp_path, models="A", horizons=(8,), mse=0.7, timestamp="2026-11-02T10:00:00Z")
    t = build_accuracy_table(tmp_path)
    assert len(t) == 1 and t.loc[0, "mse_norm"] == 0.4 and t.loc[0, "result_file"] == new.as_posix()


def test_dedup_is_deterministic_on_equal_timestamps(tmp_path):
    fake_runs(tmp_path, models="A", horizons=(8,), mse=0.9)
    (last,) = [p for p in fake_runs(tmp_path, models="A", horizons=(8,), mse=0.4) if p.parent.name == "runs"]
    t = build_accuracy_table(tmp_path)
    assert t.loc[0, "result_file"] == last.as_posix()  # hòa timestamp: file có tên (sắp xếp) sau cùng


def test_physical_columns_only_for_channels_with_physical_metric(tmp_path):
    fake_runs(tmp_path, models="A", horizons=(8,))
    t = build_accuracy_table(tmp_path)
    assert {"temperature_mae_phys", "temperature_rmse_phys", "wind_speed_mae_phys", "wind_speed_rmse_phys"} <= set(t.columns)
    assert not any(c.startswith("wind_dir_") for c in t.columns)
    assert t.loc[0, "temperature_mae_phys"] == 1.5 and t.loc[0, "temperature_rmse_phys"] == 2.5


def test_none_physical_metric_becomes_nan_when_channel_has_others(tmp_path):
    paths = fake_runs(tmp_path, models="AB", horizons=(8,))
    p = next(q for q in paths if q.parent.name == "runs" and q.name.endswith("_B_8.json"))
    rec = json.loads(p.read_text(encoding="utf-8"))
    rec["metrics"]["per_variable"]["wind_speed"]["mae_phys"] = None
    p.write_text(json.dumps(rec), encoding="utf-8")
    t = build_accuracy_table(tmp_path).set_index("model")
    assert np.isnan(t.loc["B", "wind_speed_mae_phys"]) and t.loc["A", "wind_speed_mae_phys"] == 1.5


def test_load_runs_flattens_records(tmp_path):
    fake_runs(tmp_path, models="AP", horizons=(8, 16))
    df = load_runs(tmp_path, "vn_accuracy")
    assert len(df) == 4 and {"model", "horizon", "lookback", "seed", "n_stations", "data_meta_commit",
                             "timestamp_utc", "result_file", "metrics"} <= set(df.columns)
    assert load_runs(tmp_path, "E4").loc[0, "metrics"]["n_params"] == 1000


def test_load_runs_ignores_other_experiments_and_missing_dir(tmp_path):
    fake_runs(tmp_path, models="A", horizons=(8,))
    assert load_runs(tmp_path, "weather_repro").empty
    assert load_runs(tmp_path / "nope", "E4").empty


def test_empty_results_dir_gives_empty_tables_with_base_columns(tmp_path):
    a, c = build_accuracy_table(tmp_path), build_cost_table(tmp_path)
    assert a.empty and c.empty
    assert {"model", "horizon", "mse_norm", "mae_norm", "n_points", "result_file"} <= set(a.columns)
    assert {"model", "horizon", "n_params", "train_seconds_total", "device"} <= set(c.columns)


def test_cli_writes_csvs(tmp_path, capsys):
    fake_runs(tmp_path / "results", models="ABP", horizons=(8, 16))
    out = tmp_path / "out"
    acc, cost = main(["--results-dir", str(tmp_path / "results"), "--out-dir", str(out)])
    assert len(acc) == len(cost) == 6
    assert len(pd.read_csv(out / "accuracy.csv")) == 6 and len(pd.read_csv(out / "cost.csv")) == 6
    assert "6" in capsys.readouterr().out


def test_cli_empty_results_exits_with_error(tmp_path):
    with pytest.raises(SystemExit) as e:
        main(["--results-dir", str(tmp_path), "--out-dir", str(tmp_path / "out")])
    assert "vn_accuracy" in str(e.value)


def test_cli_module_runs_as_script_with_cp1252_stdout(tmp_path):
    fake_runs(tmp_path / "results", models="A", horizons=(8,))
    env = {k: v for k, v in os.environ.items() if k not in ("PYTHONUTF8", "PYTHONIOENCODING")}
    env["PYTHONIOENCODING"] = "cp1252"
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    r = subprocess.run([sys.executable, "-m", "bdwf.experiments.vn_tables", "--results-dir",
                        str(tmp_path / "results"), "--out-dir", str(tmp_path / "out")],
                       capture_output=True, env=env)
    assert r.returncode == 0, r.stderr.decode("utf-8", "replace")
    assert "Đã ghi 1 dòng" in r.stdout.decode("utf-8")
    assert "CẢNH BÁO" in r.stderr.decode("utf-8")  # 1 dòng thay vì 12
    assert (tmp_path / "out" / "accuracy.csv").exists()
