"""Code nhóm viết (không thuộc thuml).

Bọc `Model` của Time-Series-Library (TSLib, ghim ở `third_party/`, không sửa) thành `ThumlForecaster`
nhận (B, L, C) và trả (B, H, C) (FR-ML-3, FR-ML-4). Chỉ thêm thư mục TSLib vào `sys.path`
khi gọi `build_model` lần đầu (PD-3); không đổi file nào trong `third_party/`.
"""
from __future__ import annotations

import contextlib
import importlib
import importlib.machinery
import sys
import types
from pathlib import Path
from types import SimpleNamespace

import torch
import yaml
from torch import Tensor, nn

REPO_ROOT = Path(__file__).resolve().parents[3]
TSLIB_ROOT = REPO_ROOT / "third_party" / "Time-Series-Library"
CONFIG_PATH = REPO_ROOT / "config" / "vn_models.yaml"

_TSLIB_MODULES = {"itransformer": "models.iTransformer", "dlinear": "models.DLinear"}


def load_config(path: str | Path | None = None) -> dict:
    """Đọc `config/vn_models.yaml` -> {"itransformer": {...}, "dlinear": {...}, "train": {...}}.
    Mỗi khóa có `source` (file:dòng) và `params` (giá trị thật sự đưa vào mô hình / vòng train)."""
    return yaml.safe_load(Path(path or CONFIG_PATH).read_text(encoding="utf-8"))


@contextlib.contextmanager
def _optional_package_stubs():
    # `layers/SelfAttention_Family.py` (TSLib) import `reformer_pytorch` và `einops` ngay đầu file, nhưng chỉ
    # `ReformerLayer` và `TwoStageAttentionLayer` dùng chúng; iTransformer/DLinear chỉ dùng `FullAttention`,
    # `AttentionLayer`. Gói nào CHƯA cài (xem third_party/Time-Series-Library/requirements.txt: einops==0.8.1,
    # reformer-pytorch==1.4.4; requirements-ml.txt cài einops) thì đặt module thay thế (có __spec__, chỉ báo lỗi
    # khi bị GỌI) vào sys.modules CHỈ trong lúc import TSLib, rồi gỡ ra. Module TSLib đã giữ tham chiếu nên vẫn
    # chạy; phần còn lại của tiến trình không thấy gói giả (find_spec / import thật vẫn đúng). Gói thật đã cài
    # thì không đụng tới.
    def _unavailable(name: str):
        def _fn(*_a, **_k):
            raise ImportError(f"{name} chưa cài; nhóm không dùng nhánh này của TSLib")
        return _fn

    installed = []
    for pkg, attrs in (("reformer_pytorch", ("LSHSelfAttention",)), ("einops", ("rearrange", "repeat"))):
        if pkg in sys.modules:
            continue
        try:
            importlib.import_module(pkg)
        except ImportError:
            stub = types.ModuleType(pkg)
            stub.__spec__ = importlib.machinery.ModuleSpec(pkg, None)
            for a in attrs:
                setattr(stub, a, _unavailable(f"{pkg}.{a}"))
            sys.modules[pkg] = stub
            installed.append(pkg)
    try:
        yield
    finally:
        for pkg in installed:
            sys.modules.pop(pkg, None)


def _tslib_model_class(name: str):
    if name not in _TSLIB_MODULES:
        raise ValueError(f"model không hỗ trợ: {name!r}; chọn một trong {sorted(_TSLIB_MODULES)}")
    root = str(TSLIB_ROOT)
    if root not in sys.path:
        sys.path.insert(0, root)
    with _optional_package_stubs():
        return importlib.import_module(_TSLIB_MODULES[name]).Model


class ThumlForecaster(nn.Module):
    """x (B, L, C) -> (B, H, C). Gọi `Model(x, None, dec_zeros, None)` của TSLib với task `long_term_forecast`
    (đầu ra TSLib đã là `[:, -pred_len:, :]`: iTransformer.py:122, DLinear.py:100).

    `dec_zeros` có hình (B, label_len + H, C): TSLib dựng decoder-input từ y thật ở `label_len` mốc đầu
    (exp_long_term_forecasting.py:109-112) nhưng cả iTransformer lẫn DLinear không đọc `x_dec`, nên đưa
    số 0 là tương đương và không rò y.
    """

    def __init__(self, model: nn.Module, label_len: int, pred_len: int, *, n_channels: int | None = None):
        super().__init__()
        self.model = model
        self.label_len = label_len
        self.pred_len = pred_len
        self.n_channels = n_channels

    def forward(self, x: Tensor) -> Tensor:
        b, _, c = x.shape
        dec = torch.zeros(b, self.label_len + self.pred_len, c, dtype=x.dtype, device=x.device)
        return self.model(x, None, dec, None)


def build_model(name: str, n_channels: int, lookback: int, horizon: int, hparams: dict) -> ThumlForecaster:
    """`name` ∈ {"itransformer", "dlinear"}; `hparams` = `load_config()[name]["params"]`.

    `configs` là SimpleNamespace chỉ chứa các trường mà TSLib đọc (xem third_party/README.md §6)."""
    model_cls = _tslib_model_class(name)
    hp = dict(hparams)
    label_len = int(hp.get("label_len", 48))
    configs = SimpleNamespace(
        task_name="long_term_forecast", seq_len=lookback, pred_len=horizon, label_len=label_len,
        enc_in=n_channels, dec_in=n_channels, c_out=n_channels,
        d_model=hp.get("d_model", 512), d_ff=hp.get("d_ff", 2048), n_heads=hp.get("n_heads", 8),
        e_layers=hp.get("e_layers", 2), d_layers=hp.get("d_layers", 1), factor=hp.get("factor", 1),
        dropout=hp.get("dropout", 0.1), activation=hp.get("activation", "gelu"),
        embed=hp.get("embed", "timeF"), freq=hp.get("freq", "h"), moving_avg=hp.get("moving_avg", 25),
    )
    return ThumlForecaster(model_cls(configs).float(), label_len, horizon, n_channels=n_channels)


def count_params(model: nn.Module) -> int:
    return sum(p.numel() for p in model.parameters())
