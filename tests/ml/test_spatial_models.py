"""Kiểm tra hai phần mở rộng không gian với iTransformer nhỏ trên CPU."""
import copy
import math

import pytest
import torch

from bdwf.ml.export import export_checkpoint, load_torchscript_cpu
from bdwf.ml.models import build_model
from bdwf.ml.spatial_metadata import load_spatial_metadata
from bdwf.ml.spatial_models import attach_spatial


@pytest.fixture
def metadata(tmp_path):
    path = tmp_path / "stations.csv"
    path.write_text("GHCN_ID,LATITUDE,LONGITUDE,ELEVATION\nVN_B,0,1.5,500\nVN_A,0,0,0\n", encoding="utf-8")
    return load_spatial_metadata(path, ["VN_A__temperature", "VN_A__pressure", "VN_B__temperature"])


def _base_model(n_channels=3):
    torch.manual_seed(2021)
    return build_model("itransformer", n_channels, 8, 2,
                       {"d_model": 16, "d_ff": 16, "e_layers": 2, "n_heads": 2, "dropout": 0.1})


@pytest.mark.parametrize("variant", ["position", "distance"])
def test_position_and_distance_match_original_at_zero(metadata, variant):
    base = _base_model().eval()
    spatial = attach_spatial(copy.deepcopy(base), metadata, variant).eval()
    if variant == "position":
        torch.nn.init.zeros_(spatial.model.enc_embedding.position_projection.weight)
    else:
        for layer in spatial.model.encoder.attn_layers:
            bias = layer.attention.inner_attention.distance_bias
            assert bias.shape == (2, 6)
            assert torch.count_nonzero(bias) == 0

    x = torch.randn(2, 8, 3)
    with torch.no_grad():
        actual = spatial(x)
        expected = base(x)
    assert actual.shape == (2, 2, 3)
    torch.testing.assert_close(actual, expected, rtol=1e-5, atol=1e-6)


def test_position_reuses_station_vector_and_trains(metadata):
    base = _base_model().eval()
    original = base.model.enc_embedding
    spatial = attach_spatial(base, metadata, "position").eval()
    embedding = spatial.model.enc_embedding
    weight = embedding.position_projection.weight
    x = torch.randn(2, 8, 3)
    with torch.no_grad():
        weight.zero_()
        weight[0, -1] = 2
        added = embedding(x, None) - original(x, None)
    torch.testing.assert_close(added[:, 0], added[:, 1])
    torch.testing.assert_close(added[:, 2, 0], torch.ones(2))

    spatial(x).square().mean().backward()
    assert weight.grad is not None and torch.isfinite(weight.grad).all()
    assert torch.count_nonzero(weight.grad) > 0


def test_bias_is_added_before_softmax(metadata):
    base = _base_model().eval()
    projection = base.model.encoder.attn_layers[0].attention.query_projection
    spatial = attach_spatial(base, metadata, "distance").eval()
    layer = spatial.model.encoder.attn_layers[0].attention
    assert layer.query_projection is projection
    attention = layer.inner_attention
    other_station = int(metadata.distance_bins[0, 1])
    with torch.no_grad():
        attention.distance_bias[0, other_station] = math.log(2)

    q = torch.zeros(2, 3, 2, 8)
    values = torch.zeros_like(q)
    values[:, 2] = 1
    out, weights = attention(q, q, values, None)
    assert weights is None
    torch.testing.assert_close(out[:, 0, 0, 0], torch.full((2,), 0.5))
    torch.testing.assert_close(out[:, 1, 0, 0], out[:, 0, 0, 0])
    torch.testing.assert_close(out[:, 0, 1, 0], torch.full((2,), 1 / 3))
    out[:, 0, 0, 0].sum().backward()
    grad = attention.distance_bias.grad
    assert grad is not None and torch.isfinite(grad).all()
    assert grad[0, other_station] > 0


@pytest.mark.parametrize("variant", ["position", "distance"])
def test_spatial_rejects_metadata_for_a_different_token_count(metadata, variant):
    with pytest.raises(ValueError, match="token"):
        attach_spatial(_base_model(n_channels=4), metadata, variant)


def test_spatial_keeps_position_and_distance_as_separate_variants(metadata):
    distance = attach_spatial(_base_model(), metadata, "distance")
    with pytest.raises(ValueError, match="đã gắn bias"):
        attach_spatial(distance, metadata, "position")


@pytest.mark.parametrize("variant", ["position", "distance"])
def test_spatial_export_preserves_inference(metadata, variant, tmp_path):
    model = attach_spatial(_base_model(), metadata, variant).eval()
    info = {"model": "itransformer", "role": variant, "n_channels": 3, "lookback": 8, "horizon": 2,
            "hparams": {}, "channels": ["temperature", "pressure"], "data_meta_commit": "tiny",
            "mean": [0.0] * 3, "std": [1.0] * 3}
    out = export_checkpoint(model, info, tmp_path, torch.randn(2, 8, 3))
    restored = load_torchscript_cpu(out / "model.ts")
    with torch.no_grad():
        for batch in (1, 3):
            x = torch.randn(batch, 8, 3)
            torch.testing.assert_close(restored(x), model(x), atol=1e-5, rtol=1e-5)
