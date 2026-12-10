"""Code nhóm viết (không thuộc thuml). Test CLI run_vn trên export tổng hợp nhỏ (CPU, 1 epoch)."""
import hashlib
import json

import numpy as np
import pandas as pd
import pytest
import torch

import tests.helpers.tiny_export as tiny
from bdwf.common import splits
from bdwf.ml import run_vn
from bdwf.ml.export import load_torchscript_cpu
from bdwf.ml.factorized_models import attach_factorized
from bdwf.ml.models import build_model, count_params, load_config
from bdwf.ml.run_vn import main
from bdwf.ml.spatial_metadata import SpatialMetadata, load_spatial_metadata
from bdwf.ml.spatial_models import attach_spatial
from bdwf.ml.train import TrainResult

N = 200          # 200 mốc 3 giờ từ 2010-01-01: train 120, val 40, test 40
LB, HZ = 8, 4
N_TEST_WINDOWS = 40 - HZ + 1   # input có thể nằm ở split trước, chỉ điểm đích nằm trong test


@pytest.fixture
def long_export(tmp_path, monkeypatch):
    """Export hợp lệ 2 trạm x 8 kênh, 200 mốc và mask có khoảng 10% số 0."""
    monkeypatch.setattr(tiny, "N_STEPS", N)
    d = tiny.make_tiny_export(tmp_path / "vn_3h")
    ts = pd.date_range(tiny.START, periods=N, freq="3h")
    fmt = "%Y-%m-%d %H:%M"
    monkeypatch.setattr(splits, "SPLITS", {"train": (ts[0].strftime(fmt), ts[119].strftime(fmt)),
                                           "val": (ts[120].strftime(fmt), ts[159].strftime(fmt)),
                                           "test": (ts[160].strftime(fmt), ts[199].strftime(fmt))})
    meta_path = d / "meta.json"
    meta = read(meta_path)
    meta["splits"] = {name: list(bounds) for name, bounds in splits.SPLITS.items()}
    meta_path.write_text(json.dumps(meta), encoding="utf-8")
    mask = pd.read_parquet(d / "wide_mask.parquet")
    cols = [c for c in mask.columns if c != "ts"]
    rng = np.random.default_rng(1)
    mask[cols] = (rng.random((N, len(cols))) > 0.1).astype("int32")
    mask.to_parquet(d / "wide_mask.parquet", index=False)
    return d


def run(model, d, tmp_path, *extra):
    return main(["--model", model, "--horizon", str(HZ), "--lookback", str(LB), "--data", str(d),
                 "--out", str(tmp_path / "ckpt"), "--results-dir", str(tmp_path / "results"),
                 "--epochs", "1", "--device", "cpu", "--num-workers", "0", *extra])


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize("model,flags,message", [
    ("A", ["--factorized"], "--factorized chỉ dùng với --model P"),
    ("P", ["--factorized", "--spatial", "position"], "--spatial cần --station-metadata"),
    ("P", ["--factorized", "--spatial", "distance"], "--factorized không dùng chung"),
    ("P", ["--comparison-session", "0" * 32], "--comparison-session và --dataset-sha256"),
    ("P", ["--comparison-session", "../escape", "--dataset-sha256", "a" * 64], "--comparison-session phải"),
])
def test_factorized_cli_rejects_invalid_flags(model, flags, message, capsys):
    with pytest.raises(SystemExit) as exc:
        main(["--model", model, "--horizon", str(HZ), *flags])
    assert exc.value.code == 2
    assert message in capsys.readouterr().err


@pytest.mark.parametrize("with_position", [False, True])
def test_factorized_pair_records_use_session_and_same_points(long_export, tmp_path, monkeypatch, capsys, with_position):
    from bdwf.experiments.model_analysis.factorized_vn import dataset_fingerprint, start_session, write_summary

    cfg = load_config()
    cfg["itransformer"]["params"].update(d_model=8, d_ff=8, n_heads=2, e_layers=1)
    monkeypatch.setattr(run_vn, "load_config", lambda: cfg)
    fingerprint = dataset_fingerprint(long_export)
    position_flags = ()
    session_options = {}
    roles = ["P-V1", "P-V4"]
    if with_position:
        stations = tmp_path / "stations.csv"
        source = b"GHCN_ID,LATITUDE,LONGITUDE,ELEVATION\nVMS2,21.2,105.8,200\nVMS1,10.8,106.7,50\n"
        stations.write_bytes(source)
        session_options["metadata_sha256"] = hashlib.sha256(source).hexdigest()
        position_flags = ("--spatial", "position", "--station-metadata", str(stations))
        roles = ["P-V4", "P-V5"]
    session = start_session(tmp_path / "results", "smoke", 2021, fingerprint, **session_options)
    args = ("--comparison-session", session, "--dataset-sha256", fingerprint, "--lookback", "96", "--horizon", "8")
    reference_flags = ()
    if with_position:
        with pytest.raises(SystemExit):
            run("P", long_export, tmp_path, *args)
        assert "P-V1" in capsys.readouterr().err
        stations.write_bytes(source + b"\n")
        with pytest.raises(SystemExit):
            run("P", long_export, tmp_path, *args, "--factorized", *position_flags)
        assert "metadata_sha256" in capsys.readouterr().err
        stations.write_bytes(source)
        reference_flags = ("--factorized",)
    reference = run("P", long_export, tmp_path, *args, *reference_flags)
    candidate = run("P", long_export, tmp_path, *args, "--factorized", *position_flags)
    session_dir = tmp_path / "results/models/vietnam/factorized/sessions" / session
    assert reference.parent == candidate.parent == session_dir / "runs/accuracy"
    records = [read(path) for path in (reference, candidate)]
    assert [r["config"]["model"] for r in records] == roles
    assert all(r["config"]["session_id"] == session and r["config"]["dataset_sha256"] == fingerprint for r in records)
    assert records[0]["metrics"]["n_points"] == records[1]["metrics"]["n_points"] > 0
    assert np.isfinite(records[1]["metrics"]["mse_norm"])
    costs = {r["config"]["run_id"]: r for r in (read(p) for p in (session_dir / "runs/cost").glob("*.json"))}
    assert all(costs[r["config"]["run_id"]]["config"] == r["config"] for r in records)
    params = [costs[r["config"]["run_id"]]["metrics"]["n_params"] for r in records]
    assert params[1] - params[0] == (32 if with_position else 0)
    (model_path,) = (session_dir / "checkpoints").glob(f"{roles[1]}_*/model.ts")
    traced = load_torchscript_cpu(model_path)
    x = torch.randn(1, 96, 16)
    assert traced(x).shape == (1, 8, 16)
    if with_position:
        checkpoint = read(model_path.with_name("config.json"))
        assert checkpoint["factorized"] and checkpoint["variant"] == "position"
        assert checkpoint["metadata_sha256"] == session_options["metadata_sha256"]
        assert records[1]["config"]["metadata_sha256"] == checkpoint["metadata_sha256"]
        geo = load_spatial_metadata(stations, checkpoint["columns"])
        rebuilt = build_model("itransformer", 16, 96, 8, checkpoint["hparams"])
        attach_spatial(rebuilt, geo, "position")
        attach_factorized(rebuilt, checkpoint["stations"], checkpoint["channels"], checkpoint["columns"])
        rebuilt.load_state_dict(torch.load(model_path.with_name("state_dict.pt"), map_location="cpu", weights_only=True))
        with torch.no_grad():
            torch.testing.assert_close(traced(x), rebuilt.eval()(x), atol=1e-5, rtol=1e-5)
    summary = pd.read_csv(write_summary(tmp_path / "results", session))
    assert summary["model"].tolist() == roles
    assert summary["dataset_sha256"].tolist() == [fingerprint, fingerprint]


def test_run_vn_writes_results_and_checkpoint(long_export, tmp_path):
    path = run("P", long_export, tmp_path, "--save-preds")
    assert path.parent == tmp_path / "results" / "models" / "vietnam" / "runs"
    assert (tmp_path / "results" / "models" / "vietnam" / "runs").exists() and (tmp_path / "results" / "benchmarks/E4").exists()
    run_dir = tmp_path / "ckpt" / f"P_h{HZ}_l{LB}"
    assert (run_dir / "best_state.pt").exists() and (run_dir / "test_preds.npz").exists()

    acc = read(path)
    assert acc["experiment"] == "vn_accuracy"
    cfg = acc["config"]
    assert cfg["model"] == "P" and cfg["horizon"] == HZ and cfg["lookback"] == LB and cfg["seed"] == 2021
    assert cfg["data_meta_commit"] == "tiny" and cfg["stations"] == ["VMS1", "VMS2"] and cfg["device"] == "cpu"
    assert cfg["stations_arg"] == "all"
    assert cfg["hparams"]["e_layers"] == 3 and cfg["train"]["lr"] == 1e-4
    mt = acc["metrics"]
    assert {"mse_norm", "mae_norm", "n_points", "per_variable", "best_val_loss", "epochs_run"} <= set(mt)
    assert mt["epochs_run"] == 1 and mt["n_points"] > 0 and np.isfinite(mt["mse_norm"])
    assert set(mt["per_variable"]) == set(tiny.CHANNELS)

    npz = np.load(run_dir / "test_preds.npz")
    assert npz["pred"].shape == npz["target"].shape == npz["mask"].shape == (N_TEST_WINDOWS, HZ, 16)

    (e4_path,) = list((tmp_path / "results" / "benchmarks/E4").glob("*.json"))
    e4 = read(e4_path)["metrics"]
    assert {"n_params", "sec_per_epoch", "epochs_run", "train_seconds_total", "peak_gpu_mem_mb",
            "latency_ms_per_batch", "samples_per_s", "network_windows_per_s", "device", "batch_size"} <= set(e4)
    assert len(e4["sec_per_epoch"]) == 1 and e4["peak_gpu_mem_mb"] is None
    assert e4["network_windows_per_s"] == pytest.approx(e4["samples_per_s"])  # P: một mẫu = một cửa sổ cả mạng


def test_all_three_models_scored_on_same_points(long_export, tmp_path):
    out = {m: run(m, long_export, tmp_path, "--save-preds") for m in ("A", "B", "P")}
    n = {m: read(p)["metrics"]["n_points"] for m, p in out.items()}
    assert len(set(n.values())) == 1 and n["A"] > 0
    # cùng đích và cùng mask trên bố cục wide, kể cả A/B qua station_to_wide
    npz = {m: np.load(tmp_path / "ckpt" / f"{m}_h{HZ}_l{LB}" / "test_preds.npz") for m in out}
    for m in ("A", "B"):
        np.testing.assert_array_equal(npz[m]["target"], npz["P"]["target"])
        np.testing.assert_array_equal(npz[m]["mask"], npz["P"]["mask"])
    assert npz["P"]["pred"].shape == (N_TEST_WINDOWS, HZ, 16)
    # config công bằng giống nhau giữa ba mô hình
    cfgs = {m: read(p)["config"] for m, p in out.items()}
    for key in ("horizon", "lookback", "seed", "stations", "data_dir", "data_meta_commit", "train", "device"):
        assert cfgs["A"][key] == cfgs["B"][key] == cfgs["P"][key]
    assert [cfgs[m]["network"] for m in ("A", "B", "P")] == ["itransformer", "dlinear", "itransformer"]


def test_vn_tables_round_trip_on_real_run_output(long_export, tmp_path, monkeypatch):
    """Kết quả run_vn thật đi qua vn_tables không KeyError, bộ lọc chuẩn giữ đủ 3 dòng (Task 6)."""
    from bdwf.experiments import vn_tables
    for m in ("A", "B", "P"):
        run(m, long_export, tmp_path)
    run("B", long_export, tmp_path, "--stations", "1")  # lần chạy tập con: phải bị bỏ qua
    results = tmp_path / "results"
    runs = vn_tables.load_runs(results, "vn_accuracy")
    assert len(runs) == 4 and set(runs["stations_arg"]) == {"all", "1"} and set(runs["lookback"]) == {LB}
    assert len(vn_tables.load_runs(results, "E4")) == 4
    # lookback của test là LB (8) chứ không phải 96: thay hằng LOOKBACK mà vn_tables đọc lúc gọi, đỡ phải huấn luyện 96
    monkeypatch.setattr(vn_tables, "LOOKBACK", LB)
    acc, cost = vn_tables.build_accuracy_table(results), vn_tables.build_cost_table(results)
    assert list(acc["model"]) == list(cost["model"]) == ["A", "B", "P"] and set(acc["horizon"]) == {HZ}
    assert acc["n_points"].nunique() == 1 and acc["mse_norm"].notna().all()
    assert "temperature_mae_phys" in acc.columns and not any(c.startswith("wind_dir_") for c in acc.columns)
    assert (cost["train_seconds_total"] > 0).all()


def test_e4_network_windows_per_s_divides_by_stations_for_station_models(long_export, tmp_path):
    run("A", long_export, tmp_path)
    (e4_path,) = list((tmp_path / "results" / "benchmarks/E4").glob("*.json"))
    e4 = read(e4_path)["metrics"]
    assert e4["network_windows_per_s"] == pytest.approx(e4["samples_per_s"] / 2)


def test_stations_option_keeps_top_n(long_export, tmp_path):
    cfg = read(run("B", long_export, tmp_path, "--stations", "1"))["config"]
    assert cfg["stations"] == ["VMS1"] and cfg["n_stations"] == 1 and cfg["stations_arg"] == "1"


def test_same_seed_same_result(long_export, tmp_path):
    a = read(run("B", long_export, tmp_path / "a"))["metrics"]
    b = read(run("B", long_export, tmp_path / "b"))["metrics"]
    assert a["mse_norm"] == b["mse_norm"] and a["best_val_loss"] == b["best_val_loss"]


def test_e4_fields_consistent_with_accuracy(long_export, tmp_path):
    acc = read(run("B", long_export, tmp_path))
    (e4_path,) = list((tmp_path / "results" / "benchmarks/E4").glob("*.json"))
    e4 = read(e4_path)
    m = e4["metrics"]
    assert m["train_seconds_total"] == pytest.approx(sum(m["sec_per_epoch"]))
    assert m["wall_seconds_total"] >= m["train_seconds_total"] > 0
    assert m["n_points"] == acc["metrics"]["n_points"]
    assert m["n_train_samples"] == (120 - LB - HZ + 1) * 2  # B: (cửa sổ, trạm); train bắt đầu ở mốc 0 nên input không lùi về trước
    assert e4["config"]["seed"] == acc["config"]["seed"] == 2021
    assert e4["config"]["data_meta_commit"] == "tiny"
    assert e4["config"]["stations_arg"] == acc["config"]["stations_arg"] == "all"


def test_checkpoint_dir_only_standard_for_default_run(long_export, tmp_path):
    ck = tmp_path / "ckpt"
    run("B", long_export, tmp_path)
    run("B", long_export, tmp_path, "--stations", "1")
    run("B", long_export, tmp_path, "--seed", "7")
    run("B", long_export, tmp_path, "--stations", "1", "--seed", "7")
    names = sorted(p.name for p in ck.iterdir())
    assert names == sorted([f"B_h{HZ}_l{LB}", f"B_h{HZ}_l{LB}_s1", f"B_h{HZ}_l{LB}_seed7",
                            f"B_h{HZ}_l{LB}_s1_seed7"])


def test_results_and_preds_written_before_export_failure(long_export, tmp_path, monkeypatch):
    """Export lỗi không được làm mất kết quả của lần huấn luyện đắt tiền (Controller Ruling 5)."""
    def boom(*a, **k):
        raise RuntimeError("export hỏng")
    monkeypatch.setattr("bdwf.ml.run_vn.export_checkpoint", boom)
    with pytest.raises(RuntimeError, match="export hỏng"):
        run("P", long_export, tmp_path, "--save-preds")
    assert len(list((tmp_path / "results" / "models" / "vietnam" / "runs").glob("*.json"))) == 1
    assert len(list((tmp_path / "results" / "benchmarks/E4").glob("*.json"))) == 1
    run_dir = tmp_path / "ckpt" / f"P_h{HZ}_l{LB}"
    assert (run_dir / "test_preds.npz").exists() and (run_dir / "best_state.pt").exists()


def test_vn_accuracy_records_epoch_history_and_best_epoch(long_export, tmp_path, capsys):
    """Log từng epoch in ra stdout và nằm trong metrics (không phải config) của vn_accuracy."""
    path = run("B", long_export, tmp_path, "--epochs", "3")
    acc = read(path)
    mt = acc["metrics"]
    hist = mt["epoch_history"]
    assert mt["epochs_run"] == len(hist) and 1 <= len(hist) <= 3
    assert all(set(h) == {"epoch", "train_loss", "val_loss", "lr", "sec_train"} for h in hist)
    assert [h["epoch"] for h in hist] == list(range(1, len(hist) + 1))
    assert all(np.isfinite(h["train_loss"]) and np.isfinite(h["val_loss"]) for h in hist)
    vals = [h["val_loss"] for h in hist]
    assert mt["best_val_loss"] == min(vals) and mt["best_epoch"] == max(
        i + 1 for i, v in enumerate(vals) if v == min(vals))
    assert "epoch_history" not in acc["config"] and "best_epoch" not in acc["config"]
    lines = [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("epoch ")]
    assert len(lines) == len(hist) and lines[0].startswith("epoch 1/3 ")


@pytest.mark.parametrize(("model", "spatial_args", "message"), [
    ("A", ["--spatial", "position"], "--spatial chỉ dùng với --model P"),
    ("P", ["--spatial", "distance"], "--spatial cần --station-metadata"),
    ("P", ["--spatial", "distance", "--station-metadata", "does-not-exist.csv"], "Không tìm thấy --station-metadata"),
    ("P", ["--station-metadata", "stations.csv"], "--station-metadata cần --spatial"),
])
def test_spatial_cli_validates_model_and_metadata(model, spatial_args, message, capsys):
    with pytest.raises(SystemExit) as exc:
        main(["--model", model, "--horizon", "8", *spatial_args])
    assert exc.value.code == 2
    assert message in capsys.readouterr().err


@pytest.mark.parametrize(("variant", "label"), [("position", "P-V2"), ("distance", "P-V3")])
def test_spatial_runs_keep_wide_shapes_and_separate_outputs(long_export, tmp_path, monkeypatch, variant, label):
    stations = tmp_path / "stations.csv"
    stations.write_text("GHCN_ID,LATITUDE,LONGITUDE,ELEVATION\nVMS2,21.2,105.8,200\nVMS1,10.8,106.7,50\n",
                        encoding="utf-8")
    cfg = load_config()
    cfg["itransformer"]["params"].update(d_model=16, d_ff=16, e_layers=1, n_heads=2)
    monkeypatch.setattr(run_vn, "load_config", lambda: cfg)
    monkeypatch.setattr(run_vn, "train", lambda model, *_: TrainResult(
        model.state_dict(), 0.5, 1, sec_per_epoch=[0.1], n_params=count_params(model)))
    monkeypatch.setattr(run_vn, "measure_inference", lambda *_: {
        "latency_ms_per_batch": 1.0, "samples_per_s": 200.0, "device": "cpu", "batch_size": 32,
    })
    monkeypatch.setattr(run_vn, "station_to_wide", lambda *_: pytest.fail("Expected native wide forecast"))

    path = run("P", long_export, tmp_path, "--spatial", variant, "--station-metadata", str(stations), "--save-preds")

    results = tmp_path / "results"
    pair_root = results / "models" / "vietnam" / "spatial" / "runs"
    assert path.parent == pair_root / "accuracy"
    (cost_path,) = (pair_root / "cost").glob("*.json")
    accuracy, cost = read(path), read(cost_path)
    config = accuracy["config"]
    assert accuracy["experiment"] == "vn_spatial_accuracy" and cost["experiment"] == "vn_spatial_cost"
    assert config["model"] == label and config["variant"] == variant
    assert config["run_id"] and config["run_id"] == cost["config"]["run_id"]
    assert config["metadata_sha256"] == hashlib.sha256(stations.read_bytes()).hexdigest()
    assert config["columns"] == read(long_export / "meta.json")["columns"]
    assert cost["metrics"]["network_windows_per_s"] == 200 and cost["metrics"]["n_points"] == accuracy["metrics"]["n_points"]
    assert not (results / "models" / "vietnam" / "runs").exists() and not (results / "benchmarks" / "E4").exists()

    (run_dir,) = (tmp_path / "ckpt").glob(f"{label}_h{HZ}_l{LB}_*")
    assert (run_dir / "best_state.pt").is_file()
    with np.load(run_dir / "test_preds.npz") as forecasts:
        assert forecasts["pred"].shape == forecasts["target"].shape == forecasts["mask"].shape == (N_TEST_WINDOWS, HZ, 16)
    checkpoint = read(run_dir / "config.json")
    assert checkpoint["role"] == label and checkpoint["run_id"] == config["run_id"]
    stored = checkpoint["spatial_metadata"]
    geo = SpatialMetadata(tuple(checkpoint["stations"]), np.array(stored["token_to_station"], dtype=np.int64),
                          np.array(stored["position_features"], dtype=np.float32),
                          np.array(stored["distance_bins"], dtype=np.int64), checkpoint["metadata_sha256"])
    rebuilt = attach_spatial(build_model("itransformer", 16, LB, HZ, checkpoint["hparams"]), geo, variant).eval()
    rebuilt.load_state_dict(torch.load(run_dir / "state_dict.pt", map_location="cpu", weights_only=True))
    traced = load_torchscript_cpu(run_dir / "model.ts")
    x = torch.randn(3, LB, 16)
    with torch.no_grad():
        torch.testing.assert_close(traced(x), rebuilt(x), atol=1e-5, rtol=1e-5)


def test_score_stations_uses_export_splits_and_preserves_wide_predictions(long_export, tmp_path, monkeypatch):
    cfg = load_config()
    cfg["itransformer"]["params"].update(d_model=16, d_ff=16, e_layers=1, n_heads=2)
    monkeypatch.setattr(splits, "SPLITS", tiny.SPLITS)
    monkeypatch.setattr(run_vn, "load_config", lambda: cfg)

    result = read(run("P", long_export, tmp_path, "--score-stations", "1", "--save-preds"))
    assert result["config"]["score_stations"] == ["VMS1"]
    assert result["config"]["splits"] == read(long_export / "meta.json")["splits"]
    run_dir = tmp_path / "ckpt" / f"P_h{HZ}_l{LB}_score1"
    with np.load(run_dir / "test_preds.npz") as forecasts:
        assert forecasts["pred"].shape == (N_TEST_WINDOWS, HZ, 16)
        assert result["metrics"]["n_points"] == np.count_nonzero(forecasts["mask"][..., :8])
