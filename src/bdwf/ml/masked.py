"""Code nhóm viết (không thuộc thuml).

Loss/metric có mask cho huấn luyện (FR-ML-7): chỉ tính tại điểm đích có mask = 1.
NaN/Inf ở chỗ mask = 0 không lan ra giá trị loss lẫn gradient.
"""
from __future__ import annotations

import torch
from torch import Tensor


def _masked_mean(err: Tensor, mask: Tensor) -> Tensor:
    # err đã bằng 0 ở chỗ mask = 0 (xem _diff) nên chỉ cần chia cho số điểm hợp lệ.
    return err.sum() / (mask > 0).sum().clamp(min=1)


def _diff(pred: Tensor, target: Tensor, mask: Tensor) -> Tensor:
    # Thay pred/target bằng 0 ở chỗ mask = 0 TRƯỚC khi trừ, vì torch.where chỉ che
    # giá trị chứ gradient qua nhánh NaN vẫn có thể ra NaN.
    keep = mask > 0
    zero = torch.zeros_like(pred)
    return torch.where(keep, pred, zero) - torch.where(keep, target, zero)


def masked_mse(pred: Tensor, target: Tensor, mask: Tensor) -> Tensor:
    """Σ mask·(p−t)² / max(Σ mask, 1); mask rỗng cho 0."""
    return _masked_mean(_diff(pred, target, mask) ** 2, mask)


def masked_mae(pred: Tensor, target: Tensor, mask: Tensor) -> Tensor:
    """Σ mask·|p−t| / max(Σ mask, 1); mask rỗng cho 0."""
    return _masked_mean(_diff(pred, target, mask).abs(), mask)
