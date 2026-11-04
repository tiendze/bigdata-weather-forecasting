"""Code nhóm viết (không thuộc thuml). Test export checkpoint nạp được trên CPU (FR-ML-9)."""
import json
import subprocess
import sys

import numpy as np
import pytest
import torch

from bdwf.ml.export import export_checkpoint, load_torchscript_cpu
from bdwf.ml.models import build_model, load_config
from bdwf.ml.run_vn import main
from bdwf.ml.train import predict
from bdwf.ml.vn_data import StationWindowDataset, WideWindowDataset, load_vn_arrays
from tests.ml.test_run_vn import HZ, LB, long_export, run  # noqa: F401  (fixture long_export)

CFG = load_config()
HP = {"itransformer": CFG["itransformer"]["params"], "dlinear": CFG["dlinear"]["params"]}
C, L, H = 8, 96, 8


def make_meta(name, role="A", n=C, lookback=L, horizon=H):
    return {"model": name, "role": role, "n_channels": n, "lookback": lookback, "horizon": horizon,
            "hparams": HP[name], "channels": [f"ch{i}" for i in range(n)], "stations": ["VMS1", "VMS2"],
            "columns": [f"c{i}" for i in range(n)], "mean": [0.5] * n, "std": [2.0] * n,
            "data_meta_commit": "tiny", "seed": 2021}


def exported(tmp_path, name="itransformer", batch=4):
    torch.manual_seed(0)
    m = build_model(name, C, L, H, HP[name]).eval()
    return m, export_checkpoint(m, make_meta(name), tmp_path, torch.randn(batch, L, C))


@pytest.mark.parametrize("name", ["itransformer", "dlinear"])
def test_traced_equals_eager(tmp_path, name):
    m, d = exported(tmp_path, name)
    ts = load_torchscript_cpu(d / "model.ts")
    x = torch.randn(4, L, C)
    with torch.no_grad():
        assert torch.allclose(ts(x), m(x), atol=1e-5)


@pytest.mark.parametrize("name", ["itransformer", "dlinear"])
@pytest.mark.parametrize("b", [1, 4, 7, 64])
def test_traced_handles_other_batch_sizes(tmp_path, name, b):
    m, d = exported(tmp_path, name)
    ts = load_torchscript_cpu(d / "model.ts")
    x = torch.randn(b, L, C)
    with torch.no_grad():
        out = ts(x)
        assert out.shape == (b, H, C) and torch.allclose(out, m(x), atol=1e-5)


def test_config_json_fields(tmp_path):
    _, d = exported(tmp_path)
    c = json.loads((d / "config.json").read_text(encoding="utf-8"))
    assert {"model", "role", "n_channels", "lookback", "horizon", "channels", "data_meta_commit",
            "code_commit"} <= set(c)
    assert {"mean", "std", "hparams", "torch_version", "columns", "stations", "seed"} <= set(c)
    assert len(c["mean"]) == len(c["std"]) == c["n_channels"] == C
    assert c["hparams"] == HP["itransformer"] and c["torch_version"] == torch.__version__
    assert isinstance(c["code_commit"], str) and len(c["code_commit"]) >= 7


def test_missing_meta_key_raises(tmp_path):
    m = build_model("dlinear", C, L, H, HP["dlinear"]).eval()
    meta = make_meta("dlinear")
    del meta["role"]
    with pytest.raises(ValueError, match="role"):
        export_checkpoint(m, meta, tmp_path, torch.randn(2, L, C))


def test_state_dict_reloads_and_matches_traced(tmp_path):
    m, d = exported(tmp_path)
    sd = torch.load(d / "state_dict.pt", map_location="cpu", weights_only=True)
    fresh = build_model("itransformer", C, L, H, HP["itransformer"]).eval()
    fresh.load_state_dict(sd)
    ts = load_torchscript_cpu(d / "model.ts")
    x = torch.randn(3, L, C)
    with torch.no_grad():
        assert torch.allclose(fresh(x), ts(x), atol=1e-6)


def test_export_leaves_model_untouched(tmp_path):
    m = build_model("dlinear", C, L, H, HP["dlinear"]).train()
    before = {k: v.clone() for k, v in m.state_dict().items()}
    export_checkpoint(m, make_meta("dlinear"), tmp_path, torch.randn(2, L, C))
    assert all(torch.equal(before[k], v) for k, v in m.state_dict().items())


def test_loads_without_thuml_on_path(tmp_path):
    _, d = exported(tmp_path)
    p = (d / "model.ts").as_posix()
    code = ("import importlib.util as u, torch; "
            "assert all(u.find_spec(n) is None for n in ('bdwf', 'models', 'layers')); "
            f"m=torch.jit.load(r'{p}', map_location='cpu'); print(tuple(m(torch.randn(2,{L},{C})).shape))")
    out = subprocess.run([sys.executable, "-I", "-W", "ignore", "-c", code], capture_output=True,
                         text=True, cwd=tmp_path)
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == f"(2, {H}, {C})"


@pytest.mark.parametrize("role", ["A", "P"])
def test_run_vn_exports_checkpoint(long_export, tmp_path, role):  # noqa: F811
    run(role, long_export, tmp_path)
    run_dir = tmp_path / "ckpt" / f"{role}_h{HZ}_l{LB}"
    assert all((run_dir / f).exists() for f in ("model.ts", "config.json", "state_dict.pt"))
    cfg = json.loads((run_dir / "config.json").read_text(encoding="utf-8"))
    arr = load_vn_arrays(long_export)
    assert cfg["role"] == role and cfg["model"] == "itransformer" and cfg["horizon"] == HZ
    assert cfg["lookback"] == LB and cfg["data_meta_commit"] == "tiny" and cfg["seed"] == 2021
    assert cfg["columns"] == arr.columns and cfg["stations"] == arr.stations and cfg["channels"] == arr.channels
    np.testing.assert_allclose(cfg["mean"], arr.mean, rtol=1e-6)
    np.testing.assert_allclose(cfg["std"], arr.std, rtol=1e-6)
    assert cfg["n_channels"] == (len(arr.columns) if role == "P" else len(arr.channels))

    # mô hình đã export tái tạo đúng đầu ra `predict` (trọng số tốt nhất) trên cùng batch
    ds_cls = WideWindowDataset if role == "P" else StationWindowDataset
    test_ds = ds_cls(arr, "test", LB, HZ)
    sd = torch.load(run_dir / "state_dict.pt", map_location="cpu", weights_only=True)
    eager = build_model(cfg["model"], cfg["n_channels"], LB, HZ, cfg["hparams"])
    eager.load_state_dict(sd)
    pred, _, _ = predict(eager, test_ds, 16, "cpu")
    ts = load_torchscript_cpu(run_dir / "model.ts")
    x = torch.stack([test_ds[i][0] for i in range(len(test_ds))])
    with torch.no_grad():
        np.testing.assert_allclose(ts(x).numpy(), pred, atol=1e-5)
