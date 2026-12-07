"""Hai phần mở rộng không gian cho Proposed, giữ nguyên các lớp TSLib gốc."""
from __future__ import annotations

from typing import Literal

import torch
from torch import Tensor, nn

from bdwf.ml.models import ThumlForecaster
from bdwf.ml.spatial_metadata import N_DISTANCE_BINS, SpatialMetadata


class _PositionEmbedding(nn.Module):
    def __init__(self, temporal: nn.Module, metadata: SpatialMetadata):
        super().__init__()
        self.temporal = temporal
        weight = temporal.value_embedding.weight
        self.position_projection = nn.Linear(4, temporal.value_embedding.out_features, bias=False,
                                             device=weight.device, dtype=weight.dtype)
        self.register_buffer("position_features", torch.tensor(metadata.position_features,
                                                                device=weight.device, dtype=weight.dtype))
        self.register_buffer("token_to_station", torch.tensor(metadata.token_to_station, device=weight.device))

    def forward(self, x: Tensor, x_mark: Tensor | None) -> Tensor:
        per_station = self.position_projection(self.position_features)
        per_token = per_station.index_select(0, self.token_to_station)
        return self.temporal(x, x_mark) + per_token.reshape(1, x.size(-1), per_token.size(-1))


class _DistanceAttention(nn.Module):
    def __init__(self, layer: nn.Module, token_bins: Tensor):
        super().__init__()
        attention = layer.inner_attention
        self.dropout = attention.dropout
        self.output_attention = attention.output_attention
        head_width = layer.query_projection.out_features // layer.n_heads
        self.scale = attention.scale or head_width ** -0.5
        self.register_buffer("token_bins", token_bins)
        self.distance_bias = nn.Parameter(layer.query_projection.weight.new_zeros((layer.n_heads, N_DISTANCE_BINS)))

    def forward(self, queries: Tensor, keys: Tensor, values: Tensor, attn_mask,
                tau=None, delta=None) -> tuple[Tensor, Tensor | None]:
        """Attention toàn phần của encoder iTransformer, với bias theo head và nhóm khoảng cách."""
        scores = self.scale * torch.einsum("blhe,bshe->bhls", queries, keys)
        bias = self.distance_bias[:, self.token_bins].to(dtype=scores.dtype)
        bias = bias.reshape(scores.size(1), scores.size(2), scores.size(3))
        attention = self.dropout(torch.softmax(scores + bias, dim=-1))
        output = torch.einsum("bhls,bshd->blhd", attention, values).contiguous()
        return output, attention if self.output_attention else None


def attach_spatial(base: ThumlForecaster, metadata: SpatialMetadata,
                   variant: Literal["position", "distance"]) -> ThumlForecaster:
    """Gắn đúng một phần mở rộng vào mô hình iTransformer vừa tạo."""
    if variant not in ("position", "distance"):
        raise ValueError(f"Chế độ không gian không hỗ trợ: {variant!r}")
    if base.n_channels != len(metadata.token_to_station):
        raise ValueError(f"Số token trong metadata ({len(metadata.token_to_station)}) không khớp mô hình ({base.n_channels})")
    model = base.model
    embedding = getattr(model, "enc_embedding", None)
    if not hasattr(embedding, "value_embedding") or not hasattr(model, "encoder"):
        raise ValueError("Cần mô hình iTransformer gốc để gắn thông tin không gian")
    layers = model.encoder.attn_layers
    if any(isinstance(layer.attention.inner_attention, _DistanceAttention) for layer in layers):
        raise ValueError("Mô hình đã gắn bias khoảng cách")

    if variant == "position":
        model.enc_embedding = _PositionEmbedding(embedding, metadata)
    else:
        device = embedding.value_embedding.weight.device
        station_bins = torch.tensor(metadata.distance_bins, device=device)
        index = torch.tensor(metadata.token_to_station, device=device)
        token_bins = station_bins[index[:, None], index[None, :]]
        for encoder_layer in layers:
            layer = encoder_layer.attention
            layer.inner_attention = _DistanceAttention(layer, token_bins)
    return base
