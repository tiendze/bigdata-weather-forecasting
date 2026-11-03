"""Code nhóm viết (không thuộc thuml). Test loss/metric có mask (FR-ML-7)."""
from __future__ import annotations

import torch
import torch.nn.functional as F

from bdwf.ml.masked import masked_mae, masked_mse


def test_full_mask_equals_plain_mse():
    g = torch.Generator().manual_seed(0)
    p, t = torch.randn(4, 8, 3, generator=g), torch.randn(4, 8, 3, generator=g)
    assert torch.allclose(masked_mse(p, t, torch.ones_like(p)), F.mse_loss(p, t))
    assert torch.allclose(masked_mae(p, t, torch.ones_like(p)), F.l1_loss(p, t))


def test_masked_points_ignored_even_if_nan():
    p = torch.zeros(1, 2, 1)
    t = torch.tensor([[[1.0], [float("nan")]]])
    m = torch.tensor([[[1.0], [0.0]]])
    assert masked_mse(p, t, m).item() == 1.0
    assert masked_mae(p, t, m).item() == 1.0


def test_nan_in_pred_at_masked_point_ignored():
    p = torch.tensor([[[0.0], [float("nan")]]])
    t = torch.tensor([[[2.0], [5.0]]])
    m = torch.tensor([[[1.0], [0.0]]])
    assert masked_mse(p, t, m).item() == 4.0
    assert masked_mae(p, t, m).item() == 2.0


def test_empty_mask_returns_zero_not_nan():
    args = (torch.ones(1, 2, 1), torch.zeros(1, 2, 1), torch.zeros(1, 2, 1))
    assert masked_mse(*args).item() == 0.0
    assert masked_mae(*args).item() == 0.0


def test_gradient_zero_at_masked_points():
    p = torch.zeros(1, 2, 1, requires_grad=True)
    masked_mse(p, torch.ones(1, 2, 1), torch.tensor([[[1.0], [0.0]]])).backward()
    assert p.grad[0, 1, 0] == 0
    assert p.grad[0, 0, 0] != 0


def test_gradient_finite_with_nan_target_at_masked_point():
    for fn in (masked_mse, masked_mae):
        p = torch.zeros(1, 2, 1, requires_grad=True)
        t = torch.tensor([[[1.0], [float("nan")]]])
        fn(p, t, torch.tensor([[[1.0], [0.0]]])).backward()
        assert torch.isfinite(p.grad).all()
        assert p.grad[0, 1, 0] == 0
