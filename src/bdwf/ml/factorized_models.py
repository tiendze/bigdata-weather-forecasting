"""Attention theo biến và theo trạm cho iTransformer gộp trạm."""
from __future__ import annotations

from collections.abc import Sequence

from torch import Tensor, nn

from bdwf.ml.models import ThumlForecaster


class _FactorizedAttention(nn.Module):
    """Hai lượt self-attention dùng lại cùng các bộ chiếu trong một lớp encoder."""

    def __init__(self, attention: nn.Module, n_stations: int, n_channels: int):
        super().__init__()
        self.attention = attention
        self.n_stations = n_stations
        self.n_channels = n_channels

    def forward(self, queries: Tensor, keys: Tensor, values: Tensor, attn_mask,
                tau=None, delta=None) -> tuple[Tensor, None]:
        # Encoder iTransformer truyền cùng tensor vào Q, K, V và không dùng mask attention.
        if attn_mask is not None or tau is not None or delta is not None:
            raise ValueError("P-V4 chỉ hỗ trợ self-attention của encoder iTransformer")
        batch, _, width = queries.shape
        st, ch = self.n_stations, self.n_channels
        by_station = queries.reshape(batch * st, ch, width)
        variable_update, _ = self.attention(by_station, by_station, by_station, None)

        by_channel = (by_station + variable_update).reshape(batch, st, ch, width).transpose(1, 2)
        by_channel = by_channel.reshape(batch * ch, st, width)
        station_update, _ = self.attention(by_channel, by_channel, by_channel, None)
        station_update = station_update.reshape(batch, ch, st, width).transpose(1, 2)
        combined = variable_update.reshape(batch, st, ch, width) + station_update
        return combined.reshape(batch, st * ch, width), None


def attach_factorized(base: ThumlForecaster, stations: Sequence[str], channels: Sequence[str],
                      columns: Sequence[str]) -> ThumlForecaster:
    """Thay attention của encoder, giữ nguyên embedding, FFN và đầu dự báo."""
    if not stations or not channels or len(set(stations)) != len(stations) or len(set(channels)) != len(channels):
        raise ValueError("Danh sách trạm và biến phải có dữ liệu và không trùng")
    expected = [f"{station}__{channel}" for station in stations for channel in channels]
    if len(expected) != base.n_channels or list(columns) != expected:
        raise ValueError("Các token phải theo đúng thứ tự trạm rồi đến biến trong metadata")

    layers = getattr(getattr(base.model, "encoder", None), "attn_layers", None)
    if not layers or any(not hasattr(getattr(layer, "attention", None), "query_projection") for layer in layers):
        raise ValueError("Cần encoder iTransformer gốc để gắn P-V4")
    for layer in layers:
        attention = layer.attention
        layer.attention = _FactorizedAttention(attention, len(stations), len(channels)).train(attention.training)
    return base
