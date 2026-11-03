"""Code nhóm viết (không thuộc thuml). Test vòng train có mask (FR-ML-5, FR-ML-6, FR-ML-7, E4)."""
import copy

import numpy as np
import pytest
import torch
from torch.utils.data import Dataset

from bdwf.ml.models import build_model, load_config
from bdwf.ml.train import EarlyStopping, TrainConfig, eval_loss, measure_inference, predict, train

CFG = load_config()
HP = {"itransformer": CFG["itransformer"]["params"], "dlinear": CFG["dlinear"]["params"]}
# iTransformer thu nhỏ cho test nhanh, vẫn có dropout để kiểm tra tính tái lập
SMALL_IT = {**HP["itransformer"], "d_model": 16, "d_ff": 16, "e_layers": 1, "n_heads": 2, "dropout": 0.1}
L, H, C = 16, 4, 2


class ToyDS(Dataset):
    """Chuỗi sin 2 kênh, cửa sổ bước 1; mask = 0 ở khoảng 20% điểm đích."""

    def __init__(self, start: int, n: int, seed: int = 0):
        t = np.arange(start, start + n + L + H, dtype=np.float32)
        self.s = np.stack([np.sin(t / 5.0), np.cos(t / 7.0)], axis=1).astype(np.float32)
        self.n = n
        rng = np.random.default_rng(seed + start)
        self.m = (rng.random((n, H, C)) > 0.2).astype(np.float32)

    def __len__(self):
        return self.n

    def __getitem__(self, i):
        x = torch.from_numpy(self.s[i:i + L])
        y = torch.from_numpy(self.s[i + L:i + L + H])
        return x, y, torch.from_numpy(self.m[i])


class Corrupt(Dataset):
    """Sửa tensor y TRẢ VỀ ở chỗ m = 0 (không đụng mảng nguồn)."""

    def __init__(self, ds, value: float):
        self.ds, self.value = ds, value

    def __len__(self):
        return len(self.ds)

    def __getitem__(self, i):
        x, y, m = self.ds[i]
        y = y.clone()
        y[m == 0] = self.value
        return x, y, m


@pytest.fixture
def toy():
    return ToyDS(0, 160), ToyDS(1000, 48)


def cfg(**kw):
    base = dict(epochs=3, lr=1e-2, batch_size=16, patience=3, device="cpu", num_workers=0)
    return TrainConfig(**{**base, **kw})


def test_early_stopping():
    es = EarlyStopping(patience=2)
    assert [es.step(v) for v in [1.0, 0.9, 0.95, 0.96]] == [False, False, False, True]


def test_early_stopping_resets_on_improvement_and_ignores_nan():
    es = EarlyStopping(patience=2)
    assert [es.step(v) for v in [1.0, 1.1, 0.5, 0.6]] == [False, False, False, False]
    assert es.step(float("nan")) is True


def test_train_reduces_val_loss_on_toy(toy):
    train_ds, val_ds = toy
    model = build_model("dlinear", C, L, H, HP["dlinear"])
    initial = eval_loss(model, val_ds, 16, "cpu")
    r = train(model, train_ds, val_ds, cfg())
    assert r.best_val_loss < initial
    assert len(r.sec_per_epoch) == r.epochs_run and 1 <= r.epochs_run <= 3
    assert r.peak_gpu_mem_mb is None
    assert r.n_params == sum(p.numel() for p in model.parameters())
    assert all(v.device.type == "cpu" for v in r.best_state.values())
    # mô hình đã nạp lại trạng thái tốt nhất
    assert eval_loss(model, val_ds, 16, "cpu") == pytest.approx(r.best_val_loss)


@pytest.mark.parametrize("garbage", [float("nan"), 1e6])
@pytest.mark.parametrize("name", ["dlinear", "itransformer"])
def test_garbage_at_mask_zero_does_not_change_training(toy, name, garbage):
    # cùng trọng số khởi tạo, cùng seed; wrapper chỉ sửa tensor y TRẢ VỀ ở chỗ m = 0 (không sửa mảng dùng chung,
    # vì các vị trí đó còn là look-back của cửa sổ khác) -> best_val_loss giống hệt
    train_ds, val_ds = toy
    torch.manual_seed(2021)
    base = build_model(name, C, L, H, SMALL_IT if name == "itransformer" else HP[name])
    r_clean = train(copy.deepcopy(base), train_ds, val_ds, cfg())
    r_garbage = train(copy.deepcopy(base), Corrupt(train_ds, garbage), Corrupt(val_ds, garbage), cfg())
    assert np.isfinite(r_garbage.best_val_loss)
    assert r_clean.best_val_loss == r_garbage.best_val_loss
    assert all(torch.equal(r_clean.best_state[k], r_garbage.best_state[k]) for k in r_clean.best_state)


def test_predict_keeps_dataset_order(toy):
    _, val_ds = toy
    model = build_model("dlinear", C, L, H, HP["dlinear"])
    pred, y, m = predict(model, val_ds, 10, "cpu")
    assert pred.shape == y.shape == m.shape == (len(val_ds), H, C)
    np.testing.assert_array_equal(y, np.stack([val_ds[i][1].numpy() for i in range(len(val_ds))]))
    np.testing.assert_array_equal(m, val_ds.m)


def test_measure_inference_fields(toy):
    _, val_ds = toy
    model = build_model("dlinear", C, L, H, HP["dlinear"])
    r = measure_inference(model, val_ds, 8, "cpu", n_batches=2, warmup=1)
    assert {"latency_ms_per_batch", "samples_per_s", "device", "batch_size"} <= set(r)
    assert r["latency_ms_per_batch"] > 0 and r["samples_per_s"] > 0
    assert r["device"] == "cpu" and r["batch_size"] == 8


def test_train_rejects_empty_split(toy):
    train_ds, _ = toy
    model = build_model("dlinear", C, L, H, HP["dlinear"])
    with pytest.raises(ValueError, match="rỗng"):
        train(model, train_ds, ToyDS(0, 0), cfg())


def test_nan_first_val_loss_does_not_freeze_best_state(toy, monkeypatch):
    import bdwf.ml.train as T

    train_ds, val_ds = toy
    seq = iter([float("nan"), 0.5, 0.4])
    monkeypatch.setattr(T, "eval_loss", lambda *a, **k: next(seq))
    model = build_model("dlinear", C, L, H, HP["dlinear"])
    r = train(model, train_ds, val_ds, cfg(epochs=3, patience=5))
    assert r.epochs_run == 3 and r.best_val_loss == 0.4
