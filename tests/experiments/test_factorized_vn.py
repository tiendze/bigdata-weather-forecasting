import csv
import json

import pytest

SESSION = "0123456789abcdef" * 2
DIGEST = "a" * 64
METADATA_DIGEST = "b" * 64


def _write_records(tmp_path, mode="smoke", with_position=False):
    models = ("P-V1", "P-V4")
    metadata = {}
    if with_position:
        models = ("P-V4", "P-V5")
        metadata["metadata_sha256"] = METADATA_DIGEST
    root = tmp_path / "models/vietnam/factorized/sessions" / SESSION
    (root / "runs/accuracy").mkdir(parents=True)
    (root / "runs/cost").mkdir(parents=True)
    (root / "session.json").write_text(json.dumps({"session_id": SESSION, "mode": mode, "seed": 2021,
                                                  "dataset_sha256": DIGEST, **metadata}), encoding="utf-8")
    for horizon in ((8,) if mode == "smoke" else (8, 16, 40, 56)):
        for model in models:
            run_id = f"{model}-{horizon}"
            config = {"model": model, "seed": 2021, "horizon": horizon, "lookback": 96,
                      "session_id": SESSION, "run_id": run_id, "dataset_sha256": DIGEST,
                      "columns": ["A__temperature"], "splits": {"test": ["2024-01-01", "2025-01-01"]},
                      "data_meta_commit": "tiny", "train": {"epochs": 1 if mode == "smoke" else 10},
                      "hparams": {"n_heads": 2, "d_model": 8}, "network": "itransformer", "device": "cuda"}
            if model == "P-V5":
                config.update(variant="position", factorized=True, **metadata)
            shared = {"config": config, "git_commit": "fixture", "git_dirty": False,
                      "env": {"hostname": "kaggle", "gpu": "T4", "packages": {"torch": "2"}}}
            accuracy = {"n_points": 100, "mse_norm": 0.4, "per_variable": {"temperature": {"rmse_phys": 2.3}}}
            cost = {"n_points": 100, "sec_per_epoch": [4], "n_params": 12 if model != "P-V5" else 44,
                    "peak_gpu_mem_mb": 100, "network_windows_per_s": 200, "batch_size": 32}
            for kind, metrics in (("accuracy", accuracy), ("cost", cost)):
                (root / "runs" / kind / f"{run_id}.json").write_text(json.dumps({**shared, "metrics": metrics}),
                                                                       encoding="utf-8")
    return root


def test_fingerprint_detects_changes_in_mask(tmp_path):
    from bdwf.experiments.model_analysis.factorized_vn import dataset_fingerprint

    for name in ("meta.json", "coverage.json", "stats.json", "wide_values.parquet", "wide_mask.parquet"):
        (tmp_path / name).write_bytes(b"fixture")
    original = dataset_fingerprint(tmp_path)
    assert len(original) == 64 and original == dataset_fingerprint(tmp_path)
    (tmp_path / "wide_mask.parquet").write_bytes(b"fixturE")
    assert dataset_fingerprint(tmp_path) != original


@pytest.mark.parametrize("mode,count", [("smoke", 2), ("full", 8)])
@pytest.mark.parametrize("with_position", [False, True])
def test_summary_includes_all_expected_pairs(tmp_path, mode, count, with_position):
    from bdwf.experiments.model_analysis.factorized_vn import write_summary

    root = _write_records(tmp_path, mode, with_position)
    output = write_summary(tmp_path, SESSION)
    assert output == root / "summary.csv"
    with output.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == count
    expected = {("P-V4", "2.3"), ("P-V5" if with_position else "P-V1", "2.3")}
    assert {(r["model"], r["temperature_rmse"]) for r in rows} == expected


@pytest.mark.parametrize("field,value", [
    ("metadata_sha256", "c" * 64),
    ("variant", "distance"),
    ("n_params", 12),
])
def test_position_summary_rejects_wrong_embedding_record(tmp_path, field, value):
    from bdwf.experiments.model_analysis.factorized_vn import write_summary

    root = _write_records(tmp_path, with_position=True)
    for path in (root / "runs").glob("*/P-V5-8.json"):
        record = json.loads(path.read_text(encoding="utf-8"))
        if field == "n_params":
            if path.parent.name != "cost":
                continue
            record["metrics"][field] = value
        else:
            record["config"][field] = value
        path.write_text(json.dumps(record), encoding="utf-8")
    with pytest.raises(ValueError, match=field):
        write_summary(tmp_path, SESSION)


def test_full_rejects_horizon_missing_for_both_variants(tmp_path):
    from bdwf.experiments.model_analysis.factorized_vn import write_summary

    root = _write_records(tmp_path, "full")
    for path in (root / "runs").glob("*/*-56.json"):
        path.unlink()
    with pytest.raises(ValueError, match="56"):
        write_summary(tmp_path, SESSION)


@pytest.mark.parametrize("field,value", [("session_id", "1" * 32), ("dataset_sha256", "b" * 64),
                                         ("columns", ["B__temperature"]), ("seed", 42),
                                         ("train", {"epochs": 1, "batch_size": 8})])
def test_summary_rejects_mismatched_metadata(tmp_path, field, value):
    from bdwf.experiments.model_analysis.factorized_vn import write_summary

    root = _write_records(tmp_path)
    for path in (root / "runs").glob("*/P-V4-8.json"):
        record = json.loads(path.read_text(encoding="utf-8"))
        record["config"][field] = value
        path.write_text(json.dumps(record), encoding="utf-8")
    with pytest.raises(ValueError, match=field):
        write_summary(tmp_path, SESSION)


def test_summary_rejects_duplicate_runs_and_different_scoring_counts(tmp_path):
    from bdwf.experiments.model_analysis.factorized_vn import write_summary

    root = _write_records(tmp_path)
    accuracy = root / "runs/accuracy/P-V4-8.json"
    duplicate = accuracy.with_name("duplicate.json")
    duplicate.write_bytes(accuracy.read_bytes())
    with pytest.raises(ValueError, match="Trùng run_id"):
        write_summary(tmp_path, SESSION)
    duplicate.unlink()
    for path in (root / "runs").glob("*/P-V4-8.json"):
        record = json.loads(path.read_text(encoding="utf-8"))
        record["metrics"]["n_points"] -= 1
        path.write_text(json.dumps(record), encoding="utf-8")
    with pytest.raises(ValueError, match="n_points"):
        write_summary(tmp_path, SESSION)
