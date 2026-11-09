"""Code nhóm viết (không thuộc thuml).

Vòng huấn luyện có mask dùng chung cho Baseline A, B và Proposed (FR-ML-5, FR-ML-6, FR-ML-7, E4).
Theo cách TSLib huấn luyện (Adam, lịch lr type1, early stopping), chỉ thay MSE thường bằng `masked_mse`.
Mỗi batch của Dataset là (x, y, m); mọi mô hình có `forward(x) -> (B, H, C)`.
"""
from __future__ import annotations

import random
import time
from dataclasses import dataclass, field

import numpy as np
import torch
from torch import nn
from torch.utils.data import DataLoader, Dataset

from bdwf.ml.masked import masked_mse
from bdwf.ml.models import count_params


@dataclass
class TrainConfig:
    epochs: int
    lr: float
    batch_size: int
    patience: int
    seed: int = 2021
    device: str = "cuda"
    num_workers: int = 2


class EarlyStopping:
    """Giống `utils/tools.py:EarlyStopping` của TSLib: val không tốt hơn mức tốt nhất thì tăng bộ đếm,
    bằng nhau vẫn tính là không tệ hơn (TSLib dùng `score < best_score + delta` với delta = 0).
    NaN không bao giờ là tốt hơn."""

    def __init__(self, patience: int):
        self.patience = patience
        self.best = float("inf")
        self.counter = 0

    def step(self, val_loss: float) -> bool:
        """True = dừng."""
        if val_loss <= self.best:
            self.best = val_loss
            self.counter = 0
        else:
            self.counter += 1
        return self.counter >= self.patience


@dataclass
class TrainResult:
    best_state: dict
    best_val_loss: float
    epochs_run: int
    sec_per_epoch: list[float] = field(default_factory=list)
    peak_gpu_mem_mb: float | None = None
    n_params: int = 0
    # Mỗi epoch một dict {"epoch", "train_loss", "val_loss", "lr", "sec_train"} (float, ghi được vào JSON).
    history: list[dict] = field(default_factory=list)
    best_epoch: int = 0  # epoch (đếm từ 1) có trọng số đang nằm trong `best_state`


def set_seed(seed: int) -> None:
    """random, numpy, torch, torch.cuda (run.py:10-13 của TSLib chỉ đặt 3 cái đầu; thêm cuda cho GPU)."""
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    torch.cuda.manual_seed_all(seed)


def _is_cuda(device: str) -> bool:
    return torch.device(device).type == "cuda"


def _sync(device: str) -> None:
    if _is_cuda(device):
        torch.cuda.synchronize()


def eval_loss(model: nn.Module, ds: Dataset, batch_size: int, device: str, num_workers: int = 0) -> float:
    """MSE có mask trên cả tập: Σ mask·(p−t)² / Σ mask (không phải trung bình của trung bình từng batch)."""
    model.eval()
    total, count = 0.0, 0
    loader = DataLoader(ds, batch_size=batch_size, shuffle=False, num_workers=num_workers)
    with torch.no_grad():
        for x, y, m in loader:
            x, y, m = x.to(device), y.to(device), m.to(device)
            n = int((m > 0).sum())
            if n:
                total += float(masked_mse(model(x), y, m)) * n
                count += n
    return total / max(count, 1)


def train(model: nn.Module, train_ds: Dataset, val_ds: Dataset, cfg: TrainConfig) -> TrainResult:
    """Huấn luyện bằng `masked_mse`; trả trạng thái tốt nhất theo val loss (đã nạp lại vào `model`).

    - Optimizer Adam, lr epoch k (1-based) = lr * 0.5 ** max(k - 2, 0): `adjust_learning_rate` type1 của TSLib
      chạy sau early-stopping ở cuối mỗi epoch (exp_long_term_forecasting.py:158-161).
    - `sec_per_epoch` chỉ đo vòng batch huấn luyện (giống "cost time" của TSLib), không gồm validation.
    - Cuối mỗi epoch in MỘT dòng (flush) để grep được từ log:
      `epoch e/E train_loss=… val_loss=… lr=… sec_train=… best_val=… [*]`, dấu `*` = epoch tốt nhất mới.
      `train_loss` là trung bình các `masked_mse` theo batch của epoch (đúng đại lượng đang tối ưu, khác `val_loss`
      là MSE có mask trên cả tập); `lr` là lr đã dùng trong epoch đó. Khi early stopping dừng thì in thêm một dòng.
      Cùng số liệu nằm trong `TrainResult.history`; `best_epoch` là epoch của `best_state`.
    - Loss huấn luyện cộng dồn trên thiết bị (`loss_sum += loss.detach()`, bất đồng bộ phía thiết bị); vòng batch
      không thêm đồng bộ host nào (không `.item()` mỗi bước) nên `sec_per_epoch` không bị lệch bởi sync mỗi bước.
      `.item()` chỉ gọi một lần sau `_sync` và sau khi đã ghi thời gian epoch.
    - Mọi dòng in ra chỉ gồm ASCII (stdout Windows pipe/tee dùng cp1252, ký tự tiếng Việt làm `print` lỗi).
    """
    if len(train_ds) == 0 or len(val_ds) == 0:
        raise ValueError(f"tập train ({len(train_ds)}) hoặc val ({len(val_ds)}) rỗng")
    set_seed(cfg.seed)
    device = cfg.device
    cuda = _is_cuda(device)
    model.to(device)
    if cuda:
        torch.cuda.reset_peak_memory_stats()
    gen = torch.Generator().manual_seed(cfg.seed)
    loader = DataLoader(train_ds, batch_size=cfg.batch_size, shuffle=True, generator=gen,
                        num_workers=cfg.num_workers, pin_memory=cuda)
    optim = torch.optim.Adam(model.parameters(), lr=cfg.lr)
    stopper = EarlyStopping(cfg.patience)

    best_state, best_val, best_epoch = None, float("inf"), 0
    sec_per_epoch: list[float] = []
    history: list[dict] = []
    epochs_run = 0
    for epoch in range(1, cfg.epochs + 1):
        model.train()
        _sync(device)
        lr_used = float(optim.param_groups[0]["lr"])
        loss_sum, n_batches = torch.zeros((), device=device), 0
        t0 = time.perf_counter()
        for x, y, m in loader:
            x, y, m = x.to(device), y.to(device), m.to(device)
            optim.zero_grad()
            loss = masked_mse(model(x), y, m)
            loss.backward()
            optim.step()
            loss_sum += loss.detach()
            n_batches += 1
        _sync(device)
        sec_per_epoch.append(time.perf_counter() - t0)
        epochs_run = epoch
        train_loss = loss_sum.item() / max(n_batches, 1)  # đọc ra SAU khi đã ghi thời gian epoch

        val = eval_loss(model, val_ds, cfg.batch_size, device, cfg.num_workers)
        # best_val không hữu hạn (NaN ở epoch đầu) thì mọi so sánh `<=` đều sai: cho phép thay bằng giá trị hữu hạn.
        is_best = best_state is None or not np.isfinite(best_val) or val <= best_val
        if is_best:
            best_val, best_epoch = val, epoch
            best_state = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}
        history.append({"epoch": epoch, "train_loss": float(train_loss), "val_loss": float(val),
                        "lr": lr_used, "sec_train": float(sec_per_epoch[-1])})
        print(f"epoch {epoch}/{cfg.epochs} train_loss={train_loss:.6f} val_loss={val:.6f} lr={lr_used:.3e} "
              f"sec_train={sec_per_epoch[-1]:.1f} best_val={best_val:.6f}{' *' if is_best else ''}", flush=True)
        if stopper.step(val):
            print(f"early stopping tai epoch {epoch} (patience {cfg.patience}); best epoch: {best_epoch}",
                  flush=True)
            break
        for g in optim.param_groups:
            g["lr"] = cfg.lr * 0.5 ** (epoch - 1)

    model.load_state_dict(best_state)
    return TrainResult(best_state=best_state, best_val_loss=best_val, epochs_run=epochs_run,
                       sec_per_epoch=sec_per_epoch,
                       peak_gpu_mem_mb=torch.cuda.max_memory_allocated() / 2**20 if cuda else None,
                       n_params=count_params(model), history=history, best_epoch=best_epoch)


def predict(model: nn.Module, ds: Dataset, batch_size: int, device: str):
    """(pred, y, m) numpy float32 theo đúng thứ tự mẫu và bố cục của `ds` (không xáo trộn)."""
    model.to(device).eval()
    ps, ys, ms = [], [], []
    with torch.no_grad():
        for x, y, m in DataLoader(ds, batch_size=batch_size, shuffle=False, num_workers=0):
            ps.append(model(x.to(device)).cpu().numpy())
            ys.append(y.numpy())
            ms.append(m.numpy())
    return np.concatenate(ps), np.concatenate(ys), np.concatenate(ms)


def measure_inference(model: nn.Module, ds: Dataset, batch_size: int, device: str,
                      n_batches: int = 50, warmup: int = 5) -> dict:
    """Đo độ trễ suy luận trên MỘT batch đầu của `ds` lặp lại (độ trễ không phụ thuộc giá trị đầu vào).

    `batch_size` trong kết quả là cỡ batch thực đã đo (nhỏ hơn `batch_size` nếu `ds` ngắn hơn).
    """
    model.to(device).eval()
    x = next(iter(DataLoader(ds, batch_size=batch_size, shuffle=False, num_workers=0)))[0].to(device)
    with torch.no_grad():
        for _ in range(warmup):
            model(x)
        _sync(device)
        t0 = time.perf_counter()
        for _ in range(n_batches):
            model(x)
        _sync(device)
        sec = time.perf_counter() - t0
    return {"latency_ms_per_batch": 1000.0 * sec / n_batches,
            "samples_per_s": x.shape[0] * n_batches / sec,
            "device": device, "batch_size": int(x.shape[0])}
