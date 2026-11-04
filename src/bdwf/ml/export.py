"""Code nhóm viết (không thuộc thuml).

Export checkpoint nạp được trên CPU (FR-ML-9; dùng lại ở Phase 6 dự báo phân tán và Phase 7 streaming).
Mỗi lần chạy ghi 3 file vào `out_dir`:

- `model.ts`      TorchScript (`torch.jit.trace`, CPU, `eval()`): nạp bằng `torch.jit.load`, KHÔNG cần code
                  TSLib/`bdwf`/`einops` (đã kiểm thử bằng tiến trình `python -I` không có `src` và TSLib trên path).
- `state_dict.pt` trọng số (`torch.load(..., weights_only=True)`) để dựng lại bằng `build_model` khi cần.
- `config.json`   siêu tham số + metadata + `mean`/`std` (nhúng để executor Spark không cần đọc lại stats).

Lý do chọn `torch.jit.trace` (không đổi sang `torch.export`): brief cho phép đổi nếu trace cố định cỡ batch.
Đã kiểm tra thực nghiệm (tests/ml/test_export.py) trace ở batch 4 chạy đúng ở batch 1, 7, 64 cho cả iTransformer
và DLinear, vì `ThumlForecaster.forward` lấy `b` từ `x.shape` (trace ghi nhận là giá trị động). Nên giữ trace.

Hai cảnh báo của torch được lọc có chủ đích, chỉ trong lúc trace/load:
1. FutureWarning "`torch.jit.trace`/`torch.jit.load` is deprecated": brief chọn định dạng TorchScript.
2. TracerWarning "Converting a tensor to a Python float" ở `FullAttention` (TSLib): hệ số
   `1/sqrt(E)` với E = d_model / n_heads cố định theo trọng số, không phụ thuộc batch nên coi là hằng là đúng.
"""
from __future__ import annotations

import copy
import json
import warnings
from pathlib import Path

import torch
from torch import Tensor, nn

from bdwf.common.env import git_commit

_JIT_DEPRECATED = r".*torch\.jit\..* is deprecated"
REQUIRED_META = ("model", "role", "n_channels", "lookback", "horizon", "hparams", "channels",
                 "data_meta_commit", "mean", "std")


def _quiet_trace(model: nn.Module, example_input: Tensor) -> torch.jit.ScriptModule:
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message=_JIT_DEPRECATED, category=FutureWarning)
        warnings.filterwarnings("ignore", message="Converting a tensor to a Python float",
                                category=torch.jit.TracerWarning)
        with torch.no_grad():
            return torch.jit.trace(model, example_input)


def export_checkpoint(model: nn.Module, meta: dict, out_dir: str | Path, example_input: Tensor) -> Path:
    """Ghi `state_dict.pt`, `config.json`, `model.ts` vào `out_dir`; trả về `out_dir`.

    `meta` (JSON-hóa được) gồm tối thiểu: model (itransformer|dlinear), role (A|B|P), n_channels, lookback,
    horizon, hparams, channels, data_meta_commit, mean, std (list độ dài n_channels hoặc len(columns));
    thêm `columns` (P) hoặc `stations` (A/B) và `seed` nếu có. Hàm thêm `code_commit`, `code_dirty`,
    `torch_version`. Mô hình gốc không bị đổi (làm việc trên bản sao CPU, `eval()`).
    """
    missing = [k for k in REQUIRED_META if k not in meta]
    if missing:
        raise ValueError(f"meta thiếu khóa: {missing}")
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)

    cpu_model = copy.deepcopy(model).cpu().eval()
    state = {k: v.detach().cpu().clone() for k, v in cpu_model.state_dict().items()}
    torch.save(state, out / "state_dict.pt")

    commit, dirty = git_commit()
    config = {**meta, "code_commit": commit, "code_dirty": dirty, "torch_version": torch.__version__}
    (out / "config.json").write_text(json.dumps(config, indent=2, ensure_ascii=False), encoding="utf-8")

    traced = _quiet_trace(cpu_model, example_input.detach().cpu())
    traced.save(str(out / "model.ts"))
    return out


def load_torchscript_cpu(path: str | Path) -> torch.jit.ScriptModule:
    """Nạp `model.ts` lên CPU, chế độ `eval()`."""
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message=_JIT_DEPRECATED, category=FutureWarning)
        m = torch.jit.load(str(path), map_location="cpu")
    return m.eval()
