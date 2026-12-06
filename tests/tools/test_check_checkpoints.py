"""Test scripts/check_checkpoints.py: bằng chứng checkpoint chạy được trên CPU và khớp dự báo GPU (Phase 4, FR-ML-9)."""
import importlib.util
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import torch

from bdwf.common import splits
from bdwf.ml.export import export_checkpoint
from bdwf.ml.models import build_model
from bdwf.ml.vn_data import VNArrays
from bdwf.ml.windows import window_starts
from tests.ml.test_run_vn import HZ, LB, long_export, run  # noqa: F401  (fixture long_export)

REPO = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("check_checkpoints", REPO / "scripts" / "check_checkpoints.py")
chk = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(chk)

L, H, K, S, T = 8, 4, 8, 2, 40            # 2 trạm x 8 kênh, 40 mốc 3 giờ; test = 20 mốc cuối
CHANNELS = [f"ch{i}" for i in range(K)]
STATIONS = ["VMS1", "VMS2"]
COLUMNS = [f"{s}__{c}" for s in STATIONS for c in CHANNELS]
TINY_HP = {"itransformer": {"e_layers": 1, "d_model": 16, "d_ff": 16, "factor": 1, "d_layers": 1, "label_len": 4,
                            "n_heads": 2, "dropout": 0.0, "activation": "gelu", "embed": "timeF", "freq": "h"},
           "dlinear": {"label_len": 4}}
NETWORK = {"A": "itransformer", "B": "dlinear", "P": "itransformer"}


@pytest.fixture
def arr(monkeypatch):
    ts = pd.date_range("2010-01-01", periods=T, freq="3h")
    fmt = "%Y-%m-%d %H:%M"
    monkeypatch.setattr(splits, "SPLITS", {"train": (ts[0].strftime(fmt), ts[9].strftime(fmt)),
                                           "val": (ts[10].strftime(fmt), ts[19].strftime(fmt)),
                                           "test": (ts[20].strftime(fmt), ts[39].strftime(fmt))})
    rng = np.random.default_rng(0)
    return VNArrays(values=rng.normal(size=(T, S * K)).astype(np.float32), mask=np.ones((T, S * K), np.float32), ts=ts,
                    columns=COLUMNS, stations=STATIONS, channels=CHANNELS,
                    mean=np.full(S * K, 0.5, np.float32), std=np.full(S * K, 2.0, np.float32))


def make_ckpt(tmp_path, arr, role, *, with_npz=True, name=None):
    """Export checkpoint nhỏ + test_preds.npz wide (N, H, S*K) tính từ mô hình EAGER, đúng bố cục run_vn."""
    torch.manual_seed(0)
    net = NETWORK[role]
    n_ch = S * K if role == "P" else K
    model = build_model(net, n_ch, L, H, TINY_HP[net]).eval()
    d = export_checkpoint(model, {
        "model": net, "role": role, "n_channels": n_ch, "lookback": L, "horizon": H, "hparams": TINY_HP[net],
        "channels": CHANNELS, "columns": COLUMNS, "stations": STATIONS, "mean": arr.mean.tolist(),
        "std": arr.std.tolist(), "data_meta_commit": "tiny", "seed": 2021}, tmp_path / (name or f"{role}_h{H}_l{L}"),
        torch.from_numpy(arr.values[None, :L, :n_ch]).repeat(2, 1, 1))
    if with_npz:
        starts = window_starts(T, L, H, splits.split_index_range(arr.ts, "test"))
        x = torch.from_numpy(np.stack([arr.values[s:s + L] for s in starts]))
        with torch.no_grad():
            pred = (model(x) if role == "P" else
                    torch.cat([model(x[:, :, s * K:(s + 1) * K]) for s in range(S)], dim=2)).numpy()
        np.savez_compressed(d / "test_preds.npz", pred=pred, target=pred, mask=np.ones_like(pred))
    return d


@pytest.mark.parametrize("role", ["A", "B", "P"])
def test_ok_against_saved_gpu_preds(tmp_path, arr, role):
    d = make_ckpt(tmp_path, arr, role)
    r = chk.check_checkpoint(d, lambda stations: arr, n_windows=3)
    assert r["status"] == "ok" and r["reason"] is None, r
    assert r["name"] == f"{role}_h{H}_l{L}" and r["role"] == role and r["n_windows"] == 3
    assert r["out_shape"] == [3, H, S * K if role == "P" else K]
    assert 0 <= r["max_abs_diff_vs_gpu"] <= chk.TOLERANCE_ABS


def test_no_npz_gives_null_diff_but_ok(tmp_path, arr):
    r = chk.check_checkpoint(make_ckpt(tmp_path, arr, "P", with_npz=False), lambda stations: arr)
    assert r["status"] == "ok" and r["max_abs_diff_vs_gpu"] is None


def test_corrupted_npz_fails_and_reports_diff(tmp_path, arr):
    d = make_ckpt(tmp_path, arr, "A")
    with np.load(d / "test_preds.npz") as z:
        pred = z["pred"] + 1e-2
    np.savez_compressed(d / "test_preds.npz", pred=pred)
    r = chk.check_checkpoint(d, lambda stations: arr)
    assert r["status"] == "fail" and "CPU - GPU" in r["reason"]
    assert r["max_abs_diff_vs_gpu"] == pytest.approx(1e-2, rel=0.01)


def test_wrong_npz_shape_fails(tmp_path, arr):
    d = make_ckpt(tmp_path, arr, "P")
    np.savez_compressed(d / "test_preds.npz", pred=np.zeros((3, H, S * K), np.float32))
    r = chk.check_checkpoint(d, lambda stations: arr)
    assert r["status"] == "fail" and "test_preds.npz" in r["reason"]


def test_missing_config_key_fails_naming_the_key(tmp_path, arr):
    d = make_ckpt(tmp_path, arr, "P")
    cfg = json.loads((d / "config.json").read_text(encoding="utf-8"))
    del cfg["code_commit"]
    (d / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
    r = chk.check_checkpoint(d, lambda stations: arr)
    assert r["status"] == "fail" and "code_commit" in r["reason"]


def test_mean_mismatch_with_data_fails(tmp_path, arr):
    d = make_ckpt(tmp_path, arr, "P")
    arr.mean = arr.mean + 1.0
    r = chk.check_checkpoint(d, lambda stations: arr)
    assert r["status"] == "fail" and "mean/std" in r["reason"]


def test_main_on_real_run_vn_output_writes_result(long_export, tmp_path, capsys):
    """Toàn luồng: run_vn thật (A và P, 1 epoch CPU, --save-preds) -> main() kiểm lại và ghi file kết quả."""
    for role in ("A", "P"):
        run(role, long_export, tmp_path, "--save-preds")
    code = chk.main(["--checkpoints-dir", str(tmp_path / "ckpt"), "--data", str(long_export),
                     "--results-dir", str(tmp_path / "res"), "--n-windows", "3"])
    assert code == 0
    (path,) = (tmp_path / "res" / "models" / "vietnam" / "checks").glob("*.json")
    rec = json.loads(path.read_text(encoding="utf-8"))
    m = rec["metrics"]
    assert rec["experiment"] == "vn_ckpt_check" and rec["config"]["tolerance_abs"] == chk.TOLERANCE_ABS
    assert m["n_checked"] == 2 and m["n_ok"] == 2 and m["all_ok"] is True
    assert {c["name"] for c in m["checkpoints"]} == {f"A_h{HZ}_l{LB}", f"P_h{HZ}_l{LB}"}
    assert all(c["max_abs_diff_vs_gpu"] is not None and c["max_abs_diff_vs_gpu"] <= chk.TOLERANCE_ABS
               for c in m["checkpoints"])
    assert "n_checked=2 n_ok=2 all_ok=True" in capsys.readouterr().out


def test_main_exit_1_when_no_checkpoint(tmp_path, long_export):
    code = chk.main(["--checkpoints-dir", str(tmp_path / "none"), "--data", str(long_export),
                     "--results-dir", str(tmp_path / "res")])
    assert code == 1
    (path,) = (tmp_path / "res" / "models" / "vietnam" / "checks").glob("*.json")
    assert json.loads(path.read_text(encoding="utf-8"))["metrics"]["all_ok"] is False
