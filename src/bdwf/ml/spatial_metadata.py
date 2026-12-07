"""Ghép metadata địa lý NOAA với các token trạm × biến của tập Việt Nam."""
from __future__ import annotations

import csv
import hashlib
import io
import math
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import numpy as np
from numpy.typing import NDArray


_EARTH_RADIUS_KM = 6371.0088
_DISTANCE_EDGES_KM = (100, 300, 700, 1200)
N_DISTANCE_BINS = len(_DISTANCE_EDGES_KM) + 2
_POSITION_COLUMNS = ("LATITUDE", "LONGITUDE", "ELEVATION")


@dataclass(frozen=True)
class SpatialMetadata:
    stations: tuple[str, ...]
    token_to_station: NDArray[np.int64]
    position_features: NDArray[np.float32]
    distance_bins: NDArray[np.int64]
    source_sha256: str


def _read_positions(source: bytes, stations: tuple[str, ...]) -> NDArray[np.float64]:
    reader = csv.DictReader(io.StringIO(source.decode("utf-8-sig"), newline=""))
    required = {"GHCN_ID", *_POSITION_COLUMNS}
    if missing := required.difference(reader.fieldnames or []):
        raise ValueError(f"CSV metadata NOAA thiếu cột: {', '.join(sorted(missing))}")

    needed = set(stations)
    positions: dict[str, tuple[float, float, float]] = {}
    for row in reader:
        station = (row["GHCN_ID"] or "").strip()
        if station not in needed:
            continue
        values = []
        for name in _POSITION_COLUMNS:
            try:
                value = float(row[name] or "")
            except ValueError as exc:
                raise ValueError(f"Trạm {station} có {name} không phải số") from exc
            if not math.isfinite(value):
                raise ValueError(f"Trạm {station} có {name} không hữu hạn")
            values.append(value)
        latitude, longitude, elevation = values
        if not -90 <= latitude <= 90:
            raise ValueError(f"Trạm {station} có LATITUDE ngoài [-90, 90]")
        if not -180 <= longitude <= 180:
            raise ValueError(f"Trạm {station} có LONGITUDE ngoài [-180, 180]")
        if elevation <= -999:
            raise ValueError(f"Trạm {station} thiếu ELEVATION hợp lệ")
        position = latitude, longitude, elevation
        if station in positions and positions[station] != position:
            raise ValueError(f"Trạm {station} có nhiều tọa độ hoặc độ cao mâu thuẫn")
        positions[station] = position

    if missing := needed.difference(positions):
        raise ValueError(f"CSV metadata NOAA thiếu trạm: {', '.join(sorted(missing))}")
    return np.asarray([positions[station] for station in stations], dtype=np.float64)


def _distance_bins(latitude: NDArray[np.float64], longitude: NDArray[np.float64]) -> NDArray[np.int64]:
    delta_lat = latitude[:, None] - latitude[None, :]
    delta_lon = longitude[:, None] - longitude[None, :]
    cos_lat = np.cos(latitude)
    haversine = np.sin(delta_lat / 2) ** 2 + np.outer(cos_lat, cos_lat) * np.sin(delta_lon / 2) ** 2
    distance_km = 2 * _EARTH_RADIUS_KM * np.arcsin(np.sqrt(np.clip(haversine, 0, 1)))
    bins = (np.searchsorted(_DISTANCE_EDGES_KM, distance_km, side="left") + 1).astype(np.int64)
    np.fill_diagonal(bins, 0)
    return bins


def load_spatial_metadata(path: Path, columns: Sequence[str]) -> SpatialMetadata:
    """Đọc CSV trạm NOAA và giữ nguyên thứ tự token trong các cột `<trạm>__<kênh>`."""
    token_stations = []
    for column in columns:
        station, _, channel = column.partition("__")
        if not station or not channel:
            raise ValueError(f"Tên cột không đúng dạng <trạm>__<kênh>: {column!r}")
        token_stations.append(station)
    if not token_stations:
        raise ValueError("Danh sách cột token trống")

    stations = tuple(dict.fromkeys(token_stations))
    station_index = {station: index for index, station in enumerate(stations)}
    token_to_station = np.asarray([station_index[station] for station in token_stations], dtype=np.int64)
    source = path.read_bytes()
    latitude_deg, longitude_deg, elevation_m = _read_positions(source, stations).T
    latitude = np.radians(latitude_deg)
    longitude = np.radians(longitude_deg)
    cos_lat = np.cos(latitude)
    position_features = np.column_stack((
        cos_lat * np.cos(longitude), cos_lat * np.sin(longitude), np.sin(latitude), elevation_m / 1000,
    )).astype(np.float32)
    return SpatialMetadata(stations, token_to_station, position_features, _distance_bins(latitude, longitude),
                           hashlib.sha256(source).hexdigest())
