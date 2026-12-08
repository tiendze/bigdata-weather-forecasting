import csv
import json

import pytest

from bdwf.common.channels import CHANNELS
from bdwf.common.splits import HORIZONS_VN, SPLITS
from bdwf.experiments.model_analysis.spatial_vn import write_summary


def _save(path, record):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record), encoding="utf-8")
    return path


def _record(role, horizon, kind):
    spatial = role.startswith("P-V")
    config = {"model": role, "network": "dlinear" if role == "B" else "itransformer",
              "horizon": horizon, "lookback": 96, "seed": 2021, "stations": ["VN_A"], "n_stations": 1,
              "data_meta_commit": "example", "hparams": {"width": 16},
              "train": {"epochs": 10, "batch_size": 32, "patience": 3, "lr": 1e-4}}
    if spatial:
        config.update(run_id=f"{role}-{horizon}", variant={"P-V2": "position", "P-V3": "distance"}[role],
                      columns=[f"VN_A__{channel}" for channel in CHANNELS],
                      splits={key: list(value) for key, value in SPLITS.items()}, metadata_sha256="abc")
    metrics = {"n_points": 500, "epochs_run": 3}
    if kind == "accuracy":
        metrics.update(mse_norm=0.5, per_variable={"temperature": {"rmse_phys": 1.5}})
        experiment = "vn_spatial_accuracy" if spatial else "vn_accuracy"
    else:
        metrics.update(n_params=1000, sec_per_epoch=[9, 10, 11], train_seconds_total=30,
                       peak_gpu_mem_mb=40, network_windows_per_s=200, device="cuda", batch_size=32)
        experiment = "vn_spatial_cost" if spatial else "E4"
    return {"experiment": experiment, "timestamp_utc": "2026-12-08T00:00:00Z", "git_commit": "abc123",
            "env": {"gpu": "Tesla T4", "packages": {"torch": "2.0"}}, "config": config, "metrics": metrics}


@pytest.fixture
def results(tmp_path):
    root = tmp_path / "alternate-results"
    vietnam = root / "models/vietnam"
    for kind in ("accuracy", "cost"):
        index = vietnam / "summary" / f"{kind}.csv"
        index.parent.mkdir(parents=True, exist_ok=True)
        with index.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["model", "horizon", "result_file"])
            for horizon in HORIZONS_VN:
                for role in ("A", "B", "P"):
                    path = _save(vietnam / "legacy" / f"{kind}-{role}-{horizon}.json", _record(role, horizon, kind))
                    writer.writerow([role, horizon, f"results/{path.relative_to(root).as_posix()}"])
                for role in ("P-V2", "P-V3"):
                    _save(vietnam / "spatial/runs" / kind / f"{role}-{horizon}.json", _record(role, horizon, kind))
    return root


def _rows(path):
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def test_summary_matches_three_variants_across_four_horizons(results):
    newest = _record("P-V2", 8, "accuracy")
    newest["config"]["run_id"] = "newest"
    newest["metrics"]["mse_norm"] = 0.6  # Chọn lượt gần nhất dù MSE xấu hơn.
    newest["timestamp_utc"] = "2026-12-08T01:00:00Z"
    cost = _record("P-V2", 8, "cost")
    cost["config"]["run_id"] = "newest"
    cost["timestamp_utc"] = "2026-12-08T01:01:00Z"
    for kind, r in (("accuracy", newest), ("cost", cost)):
        _save(results / "models/vietnam/spatial/runs" / kind / "newest.json", r)
    rows = _rows(write_summary(results))
    assert len(rows) == 12
    assert {row["model"] for row in rows} == {"P-V1", "P-V2", "P-V3"}
    assert {int(row["horizon"]) for row in rows} == set(HORIZONS_VN)
    row = next(row for row in rows if row["model"] == "P-V2" and row["horizon"] == "8")
    assert row["accuracy_file"].endswith("accuracy/newest.json")
    assert row["cost_file"].endswith("cost/newest.json")
    assert float(row["mse_delta_pct"]) == pytest.approx(20.0)
    assert "columns" in rows[0]["baseline_metadata_note"]


@pytest.mark.parametrize("problem", ["missing", "baseline", "dataset", "columns", "seed", "points"])
def test_summary_rejects_missing_or_mismatched_evidence(results, problem):
    root = results / "models/vietnam"
    if problem == "missing":
        (root / "spatial/runs/accuracy/P-V2-8.json").unlink()
    elif problem == "baseline":
        (root / "legacy/accuracy-P-8.json").unlink()
    else:
        for kind in ("accuracy", "cost"):
            path = root / "spatial/runs" / kind / "P-V2-8.json"
            r = json.loads(path.read_text(encoding="utf-8"))
            if problem == "points":
                r["metrics"]["n_points"] = 100
            else:
                name, value = {"dataset": ("data_meta_commit", "other"),
                               "columns": ("columns", ["VN_A__wrong"]), "seed": ("seed", 7)}[problem]
                r["config"][name] = value
            _save(path, r)
    with pytest.raises(ValueError):
        write_summary(results)
    assert not (root / "spatial/summary.csv").exists()


def test_summary_flags_incomparable_speed_and_can_include_a_b(results):
    path = results / "models/vietnam/spatial/runs/cost/P-V3-8.json"
    r = json.loads(path.read_text(encoding="utf-8"))
    r["env"]["gpu"] = "GPU khác"
    _save(path, r)
    rows = _rows(write_summary(results, include_baselines=True))
    assert len(rows) == 20 and {r["model"] for r in rows} == {"A", "B", "P-V1", "P-V2", "P-V3"}
    row = next(row for row in rows if row["model"] == "P-V3" and row["horizon"] == "8")
    assert row["speed_comparable"] == "false"
    assert row["throughput_delta_pct"] == ""
    assert float(row["network_windows_per_s"]) == 200
