import csv
import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from bdwf.experiments import x3_scaling
from bdwf.ml.evaluate import score_station_subset


@pytest.mark.parametrize(("available", "expected"), [(1, [1]), (6, [6]), (23, [6, 12, 23]),
                                                     (25, [6, 12, 25]), (63, [6, 12, 25, 50, 63])])
def test_token_ladder(available, expected):
    assert x3_scaling.token_ladder(available) == expected


def test_token_ladder_rejects_empty_dataset():
    with pytest.raises(ValueError):
        x3_scaling.token_ladder(0)


def _record(tmp_path, name, *, stations, oom=False, points=24):
    runs = tmp_path / "benchmarks/X3/runs"
    runs.mkdir(parents=True, exist_ok=True)
    config = {"session": "s1", "model": "P", "n_stations": stations, "n_tokens": stations * 8,
              "score_stations": ["US_A"], "data_meta_commit": "demo", "seed": 2021, "horizon": 24, "lookback": 96}
    metrics = {"oom": oom, "mse_norm": None if oom else 0.42, "n_points": None if oom else points,
               "sec_per_epoch": None if oom else [2, 4], "peak_gpu_mem_mb": None if oom else 120,
               "network_windows_per_s": None if oom else 20}
    (runs / f"{name}.json").write_text(json.dumps({"experiment": "X3", "timestamp_utc": name,
                                                   "config": config, "metrics": metrics}), encoding="utf-8")


def test_summary_keeps_oom_and_uses_matched_stations(tmp_path):
    _record(tmp_path, "a", stations=6)
    _record(tmp_path, "b", stations=12, oom=True)
    with x3_scaling.write_summary(tmp_path, "s1").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert [row["n_tokens"] for row in rows] == ["48", "96"]
    assert rows[0]["sec_per_epoch_mean"] == "3"
    assert rows[1]["oom"] == "true" and not rows[1]["mse_norm"]
    plots = x3_scaling.plot_summary(tmp_path, "s1")
    assert all(path.read_bytes().startswith(b"\x89PNG\r\n\x1a\n") for path in plots)


def test_summary_rejects_different_test_masks(tmp_path):
    _record(tmp_path, "a", stations=6)
    _record(tmp_path, "b", stations=12, points=20)
    with pytest.raises(ValueError, match="n_points"):
        x3_scaling.write_summary(tmp_path, "s1")


def test_run_plan_ranks_stations_once_and_uses_same_scoring_group(tmp_path):
    (tmp_path / "meta.json").write_text(json.dumps({"scope": "region", "step_hours": 1, "git_commit": "demo",
                                                 "stations": ["US_A", "US_B", "US_C"], "channels": ["temperature"]}))
    (tmp_path / "coverage.json").write_text(json.dumps({s: {"kept": True, "coverage": coverage}
        for s, coverage in [("US_A", .85), ("US_B", .95), ("US_C", .9)]}))
    plan = x3_scaling.make_run_plan(tmp_path, ("P", "A"), (1, 3))
    assert [(row["model"], row["n_stations"], row["n_tokens"]) for row in plan] == [("P", 1, 1), ("A", 1, 1), ("P", 3, 3), ("A", 3, 3)]
    assert {tuple(row["score_stations"]) for row in plan} == {("US_B",)}


def test_score_station_subset_excludes_added_stations_and_keeps_mask():
    columns = ["US_A__temperature", "US_B__temperature", "US_B__pressure"]
    result = score_station_subset(np.array([[[100, 2, 99]]]), np.zeros((1, 1, 3)),
                                  np.array([[[1, 1, 0]]]), np.zeros(3), np.ones(3), columns, ["US_B"])
    assert result["n_points"] == 1 and result["mse_norm"] == 4
    with pytest.raises(ValueError, match="US_C"):
        score_station_subset(np.zeros((1, 1, 3)), np.zeros((1, 1, 3)), np.ones((1, 1, 3)),
                             np.zeros(3), np.ones(3), columns, ["US_C"])


def test_train_records_cuda_oom_and_continues_to_next_level(tmp_path, monkeypatch):
    import torch

    from bdwf.ml import run_vn

    args = SimpleNamespace(data=tmp_path, results_dir=tmp_path, checkpoints=tmp_path / "ckpt",
                           horizon=24, seed=2021, epochs=1, device="cuda")
    plan = [{"model": "P", "n_stations": n, "n_tokens": n * 8, "score_stations": ["US_A"]} for n in (1, 2)]
    saved = []

    def fake_train(cmd):
        options = dict(zip(cmd[::2], cmd[1::2]))
        assert options["--score-stations"] == "1"
        if options["--stations"] == "1":
            raise torch.cuda.OutOfMemoryError("CUDA out of memory")
        work = Path(options["--results-dir"])
        config = {"score_stations": ["US_A"], "train": {"epochs": 1}}
        accuracy = work / "accuracy.json"
        accuracy.write_text(json.dumps({"config": config, "metrics": {"n_points": 24, "mse_norm": 0.42}}))
        cost = work / "benchmarks/E4/cost.json"
        cost.parent.mkdir(parents=True)
        cost.write_text(json.dumps({"config": config, "metrics": {"n_points": 24, "sec_per_epoch": [3]}}))
        return accuracy

    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
    monkeypatch.setattr(torch.cuda, "empty_cache", lambda: None)
    monkeypatch.setattr(run_vn, "main", fake_train)
    monkeypatch.setattr(x3_scaling, "write_result", lambda _, cfg, metrics, **kw: saved.append((cfg, metrics)))
    x3_scaling._train(plan, args)
    assert [r[0]["n_stations"] for r in saved] == [1, 2]
    assert [r[1]["oom"] for r in saved] == [True, False]
