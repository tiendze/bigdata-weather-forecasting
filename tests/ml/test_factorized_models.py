"""Kiểm tra bố cục và TorchScript của P-V4 trên fixture CPU nhỏ."""
import pytest
import torch
from torch import nn

from bdwf.ml.export import export_checkpoint, load_torchscript_cpu
from bdwf.ml.models import build_model, count_params

STATIONS = ("S1", "S2", "S3")
CHANNELS = ("temperature", "pressure")
COLUMNS = tuple(f"{station}__{channel}" for station in STATIONS for channel in CHANNELS)


def _base(network="itransformer"):
    return build_model(network, 6, 8, 2, {"d_model": 8, "d_ff": 8, "e_layers": 1, "n_heads": 2})


def test_factorized_uses_two_grouped_axes_in_station_major_order():
    from bdwf.ml.factorized_models import attach_factorized

    class MeanAttention(nn.Module):
        def __init__(self):
            super().__init__()
            self.inputs = []

        def forward(self, queries, keys, values, attn_mask, **kwargs):
            self.inputs.append(queries.detach().clone())
            return values.mean(dim=1, keepdim=True).expand_as(values), None

    model = attach_factorized(_base(), STATIONS, CHANNELS, COLUMNS)
    attention = model.model.encoder.attn_layers[0].attention
    probe = MeanAttention()
    attention.attention = probe
    x = torch.arange(6, dtype=torch.float32).reshape(1, 6, 1)
    output, weights = attention(x, x, x, None)

    assert weights is None
    torch.testing.assert_close(probe.inputs[0].squeeze(-1), torch.tensor([[0., 1.], [2., 3.], [4., 5.]]))
    torch.testing.assert_close(probe.inputs[1].squeeze(-1), torch.tensor([[0.5, 4.5, 8.5], [1.5, 5.5, 9.5]]))
    assert output.flatten().tolist() == [5., 6., 7., 8., 9., 10.]


def test_factorized_matches_parameter_budget_and_has_finite_gradients():
    from bdwf.ml.factorized_models import attach_factorized

    base = _base()
    parameters = count_params(base)
    model = attach_factorized(base, STATIONS, CHANNELS, COLUMNS)
    assert count_params(model) == parameters
    y = model(torch.randn(2, 8, 6))
    assert y.shape == (2, 2, 6) and torch.isfinite(y).all()
    y.square().mean().backward()
    assert all(p.grad is not None and torch.isfinite(p.grad).all() for p in model.parameters())


@pytest.mark.parametrize("network,stations,columns", [
    ("itransformer", STATIONS, COLUMNS[::-1]),
    ("itransformer", ("S1", "S1", "S3"), COLUMNS),
    ("itransformer", STATIONS, COLUMNS[:-1]),
    ("dlinear", STATIONS, COLUMNS),
])
def test_factorized_rejects_incompatible_layouts(network, stations, columns):
    from bdwf.ml.factorized_models import attach_factorized

    with pytest.raises(ValueError):
        attach_factorized(_base(network), stations, CHANNELS, columns)


def test_factorized_torchscript_round_trip_for_two_batch_sizes(tmp_path):
    from bdwf.ml.factorized_models import attach_factorized

    model = attach_factorized(_base(), STATIONS, CHANNELS, COLUMNS).eval()
    metadata = {"model": "itransformer", "role": "P-V4", "n_channels": 6, "lookback": 8, "horizon": 2,
                "hparams": {}, "channels": CHANNELS, "data_meta_commit": "tiny",
                "mean": [0.] * 6, "std": [1.] * 6}
    out = export_checkpoint(model, metadata, tmp_path, torch.randn(2, 8, 6))
    traced = load_torchscript_cpu(out / "model.ts")
    with torch.no_grad():
        for batch_size in (1, 3):
            x = torch.randn(batch_size, 8, 6)
            torch.testing.assert_close(traced(x), model(x), rtol=1e-5, atol=1e-6)
