"""Make the offline station basemap from the Natural Earth GeoJSON in ASSET_CREDITS.md."""

import argparse
import json
import math
from pathlib import Path

BOUNDS = (96, 122, 4, 28)
PLACES = {
    "Hanoi": "Hà Nội",
    "Haiphong": "Hải Phòng",
    "Da Nang": "Đà Nẵng",
    "Hue": "Huế",
    "Ho Chi Minh City": "TP. Hồ Chí Minh",
    "Nha Trang": "Nha Trang",
    "Can Tho": "Cần Thơ",
    "Vientiane": "Viêng Chăn",
    "Phnom Penh": "Phnôm Pênh",
    "Bangkok": "Bangkok",
    "Haikou": "Hải Khẩu",
}
OFFSHORE = [
    ["Vịnh Bắc Bộ", 107.6, 19.25, "sea"],
    ["Biển Đông", 112.5, 13.2, "sea"],
    ["Hoàng Sa", 112.25, 16.5, "islands"],
    ["Trường Sa", 114, 10, "islands"],
]


def read_features(source, name):
    return json.loads((source / name).read_text(encoding="utf-8"))["features"]


def clip_ring(ring):
    """Clip a land ring one axis-aligned edge at a time."""
    for axis, edge, direction in ((0, BOUNDS[0], 1), (0, BOUNDS[1], -1),
                                  (1, BOUNDS[2], 1), (1, BOUNDS[3], -1)):
        if not ring:
            break
        clipped = []
        previous = ring[-1]
        for point in ring:
            inside = direction * (point[axis] - edge) >= 0
            if inside != (direction * (previous[axis] - edge) >= 0):
                other = 1 - axis
                fraction = (edge - previous[axis]) / (point[axis] - previous[axis])
                intersection = [edge, edge]
                intersection[other] = previous[other] + fraction * (point[other] - previous[other])
                clipped.append(intersection)
            if inside:
                clipped.append(point)
            previous = point
        ring = clipped
    return ring


def simplify(points, tolerance):
    if len(points) < 3:
        return points
    (x0, y0), (x1, y1) = points[0], points[-1]
    dx, dy = x1 - x0, y1 - y0
    length = math.hypot(dx, dy)
    distances = (abs(dx * (y - y0) - dy * (x - x0)) / length if length else math.hypot(x - x0, y - y0)
                 for x, y in points[1:-1])
    distance, index = max((distance, index) for index, distance in enumerate(distances, start=1))
    if distance <= tolerance:
        return [points[0], points[-1]]
    return simplify(points[:index + 1], tolerance)[:-1] + simplify(points[index:], tolerance)


def compact(points):
    return [[round(lon, 4), round(lat, 4)] for lon, lat in points]


def land(source, name, tolerance):
    polygons = []
    for feature in read_features(source, name):
        geometry = feature["geometry"]
        coordinates = geometry["coordinates"]
        for polygon in coordinates if geometry["type"] == "MultiPolygon" else [coordinates]:
            rings = []
            for ring in polygon:
                cropped = clip_ring(ring[:-1])
                if len(cropped) < 3:
                    continue
                points = simplify([*cropped, cropped[0]], tolerance)[:-1]
                if len(points) < 3:
                    continue
                rings.append(compact(points))
            if rings:
                polygons.append(rings)
    return polygons


def boundary_lines(source):
    left, right, bottom, top = BOUNDS
    segments = []
    for feature in read_features(source, "ne-boundary.json"):
        geometry = feature["geometry"]
        coordinates = geometry["coordinates"]
        for line in coordinates if geometry["type"] == "MultiLineString" else [coordinates]:
            if any(left <= lon <= right and bottom <= lat <= top for lon, lat in line):
                segments.append(compact(simplify(line, 0.012)))
    return segments


def populated_places(source):
    labels = []
    for feature in read_features(source, "ne-places.json"):
        name = feature["properties"]["NAME"]
        if name in PLACES:
            lon, lat = feature["geometry"]["coordinates"]
            labels.append([PLACES[name], round(lon, 4), round(lat, 4), "city"])
    return sorted(labels)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    args = parser.parse_args()
    result = {
        "land": land(args.source, "ne-land.json", 0.012),
        "islands": land(args.source, "ne-islands.json", 0.001),
        "boundaries": boundary_lines(args.source),
        "labels": [*populated_places(args.source), *OFFSHORE],
    }
    target = Path(__file__).with_name("src") / "assets" / "station-basemap.json"
    target.write_text(json.dumps(result, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
