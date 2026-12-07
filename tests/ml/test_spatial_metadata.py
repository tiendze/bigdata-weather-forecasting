"""Kiểm tra ghép metadata trạm và chia nhóm khoảng cách cho Spatial iTransformer."""
import csv
import hashlib
import math

import numpy as np
import pytest

from bdwf.ml.spatial_metadata import load_spatial_metadata


def _station_csv(tmp_path, rows):
    path = tmp_path / "stations.csv"
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["GHCN_ID", "LATITUDE", "LONGITUDE", "ELEVATION"])
        writer.writerows(rows)
    return path


def test_metadata_follows_columns_not_csv_order(tmp_path):
    path = _station_csv(tmp_path, [("VN_B", 0, 90, 500), ("VN_A", 0, 0, 250), ("VN_A", 0, 0, 250)])
    columns = ["VN_A__temperature", "VN_B__temperature", "VN_A__pressure", "VN_B__pressure"]

    result = load_spatial_metadata(path, columns)

    assert list(result.stations) == ["VN_A", "VN_B"]
    assert result.token_to_station.tolist() == [0, 1, 0, 1]
    np.testing.assert_allclose(result.position_features, [[1, 0, 0, 0.25], [0, 1, 0, 0.5]], atol=1e-7)
    assert result.source_sha256 == hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.mark.parametrize(("rows", "message"), [
    ([("VN_B", 0, 0, 10)], "VN_A"),
    ([("VN_A", 91, 0, 10)], "LATITUDE"),
    ([("VN_A", 0, -181, 10)], "LONGITUDE"),
    ([("VN_A", 0, 0, -999)], "ELEVATION"),
    ([("VN_A", 0, 0, "nan")], "ELEVATION"),
    ([("VN_A", 0, 0, 10), ("VN_A", 0, 1, 10)], "VN_A"),
])
def test_bad_station_metadata(tmp_path, rows, message):
    with pytest.raises(ValueError, match=message):
        load_spatial_metadata(_station_csv(tmp_path, rows), ["VN_A__temperature"])


def test_missing_station_id_header(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("NAME,LATITUDE,LONGITUDE,ELEVATION\nA,0,0,10\n", encoding="utf-8")
    with pytest.raises(ValueError, match="GHCN_ID"):
        load_spatial_metadata(path, ["VN_A__temperature"])


def test_distance_groups(tmp_path):
    distances = [0, 0, 99.99, 100.01, 299.99, 300.01, 699.99, 700.01, 1199.99, 1200.01]
    entries = [(f"S{i}", 0, math.degrees(km / 6371.0088), 0) for i, km in enumerate(distances)]
    path = _station_csv(tmp_path, entries)

    bins = load_spatial_metadata(path, [f"{station}__temperature" for station, *_ in entries]).distance_bins

    np.testing.assert_array_equal(bins, bins.T)
    np.testing.assert_array_equal(np.diag(bins), np.zeros(len(distances), dtype=int))
    assert bins[0].tolist() == [0, 1, 1, 2, 2, 3, 3, 4, 4, 5]
