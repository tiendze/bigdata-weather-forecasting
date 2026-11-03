"""Code nhóm viết (không thuộc thuml). Test bọc model TSLib (FR-ML-3, FR-ML-4)."""
import subprocess

import pytest
import torch

from bdwf.ml.models import TSLIB_ROOT, ThumlForecaster, build_model, count_params, load_config

CFG = load_config()
HP = {"itransformer": CFG["itransformer"]["params"], "dlinear": CFG["dlinear"]["params"]}
TSLIB = str(TSLIB_ROOT)


@pytest.mark.parametrize("name", ["itransformer", "dlinear"])
@pytest.mark.parametrize("c", [8, 240])
def test_output_shape(name, c):
    m = build_model(name, c, 96, 16, HP[name])
    assert isinstance(m, ThumlForecaster)
    assert m(torch.randn(2, 96, c)).shape == (2, 16, c)


@pytest.mark.parametrize("name", ["itransformer", "dlinear"])
def test_output_shape_short_lookback(name):
    # look-back ngắn hơn moving_avg = 25 của DLinear vẫn chạy (dữ liệu test nhỏ dùng look-back 4..16)
    m = build_model(name, 3, 4, 2, HP[name])
    assert m(torch.randn(5, 4, 3)).shape == (5, 2, 3)


def test_same_seed_same_init():
    torch.manual_seed(2021)
    a = build_model("itransformer", 8, 96, 8, HP["itransformer"])
    torch.manual_seed(2021)
    b = build_model("itransformer", 8, 96, 8, HP["itransformer"])
    assert all(torch.equal(p, q) for p, q in zip(a.parameters(), b.parameters()))


def test_backward_gives_finite_grads():
    m = build_model("itransformer", 4, 16, 4, HP["itransformer"])
    m(torch.randn(2, 16, 4)).sum().backward()
    assert all(torch.isfinite(p.grad).all() for p in m.parameters() if p.grad is not None)


def test_count_params_matches_sum():
    m = build_model("dlinear", 8, 96, 8, HP["dlinear"])
    # DLinear dùng chung tham số giữa các kênh: 2 Linear(96 -> 8) có bias
    assert count_params(m) == 2 * (96 * 8 + 8)


def test_unknown_model_name():
    with pytest.raises(ValueError, match="không hỗ trợ"):
        build_model("autoformer", 8, 96, 8, {})


def test_config_has_source_for_every_section():
    for key in ("itransformer", "dlinear", "train"):
        assert CFG[key]["source"] and CFG[key]["params"]


def test_third_party_untouched():
    out = subprocess.run(["git", "-C", TSLIB, "status", "--porcelain"], capture_output=True, text=True)
    assert out.returncode == 0 and out.stdout == ""
