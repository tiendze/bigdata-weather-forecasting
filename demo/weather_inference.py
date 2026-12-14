"""Serve on-demand inference from trusted, local BDWF TorchScript exports."""

from __future__ import annotations

import argparse
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from functools import cached_property, lru_cache
from importlib.util import find_spec
import json
import math
import os
from pathlib import Path
import sys
from time import perf_counter
import traceback
from zipfile import is_zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
LOOKBACK = 96
HORIZONS = (8, 16, 40, 56)
ROLES = ("A", "B", "P-V1", "P-V2", "P-V3", "P-V4", "P-V5")
SPATIAL = {"P-V2": "position", "P-V3": "distance", "P-V5": "position"}
STEP = timedelta(hours=3)
# Spark to_grid chooses observations within +/- 30 minutes and exports only the grid timestamp.
GRID_LAG = timedelta(minutes=30)
FILES = ("meta.json", "stats.json", "wide_values.parquet", "wide_mask.parquet")
RUNTIME = ("numpy", "pandas", "pyarrow", "torch")


class WeatherError(ValueError):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def iso(timestamp):
    return timestamp.isoformat().replace("+00:00", "Z") + ("Z" if timestamp.tzinfo is None else "")


def parse_grid_time(value):
    if not isinstance(value, str) or not value.endswith("Z"):
        raise WeatherError("Mốc lưới cuối phải là một mốc UTC.")
    try:
        return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise WeatherError("Mốc lưới UTC không hợp lệ.") from exc


def known_input(values, mask):
    """Remove prefilled trailing cells whose right interpolation anchor was unknown at issue time."""
    import numpy as np

    trailing = ~np.logical_or.accumulate(mask[::-1] > 0, axis=0)[::-1]
    return np.where(trailing, 0.0, values).astype(np.float32), int(np.count_nonzero(trailing & (values != 0)))


@lru_cache(maxsize=2)
def load_model(path: Path):
    from bdwf.ml.export import load_torchscript_cpu

    return load_torchscript_cpu(path)


class WeatherEngine:
    def __init__(self, data: Path, checkpoints: Path, metadata: Path):
        self.data = data
        self.checkpoints = checkpoints
        self.metadata = metadata

    @cached_property
    def meta(self):
        if not all((self.data / file).is_file() for file in FILES):
            raise WeatherError("Thiếu feature dataset Việt Nam. Kiểm tra BDWF_FORECAST_DATA.", 503)
        meta = read_json(self.data / "meta.json")
        stations = meta["stations"]
        columns = [f"{station}__{channel}" for station in stations for channel in meta["channels"]]
        if (meta.get("scope") != "vn" or meta.get("step_hours") != 3 or len(stations) != 22
                or len(set(stations)) != 22 or columns != meta["columns"]):
            raise WeatherError("Ứng dụng cần tập Việt Nam 22 trạm với lưới 3 giờ và đúng thứ tự token.", 503)
        if meta.get("stats_fallback_stations"):
            raise WeatherError("Tập này có thống kê dự phòng ngoài split train.", 503)
        return meta

    @cached_property
    def stats(self):
        return read_json(self.data / "stats.json")

    @cached_property
    def fingerprint(self):
        from bdwf.experiments.model_analysis.factorized_vn import dataset_fingerprint

        return dataset_fingerprint(self.data)

    @cached_property
    def spatial(self):
        from bdwf.ml.spatial_metadata import load_spatial_metadata

        return load_spatial_metadata(self.metadata, self.meta["columns"])

    @cached_property
    def arrays(self):
        import pandas as pd

        from bdwf.ml.vn_data import load_vn_arrays

        arr = load_vn_arrays(self.data)
        axis = pd.date_range(self.meta["start"], self.meta["end"], freq=STEP, tz=arr.ts.tz)
        if not arr.ts.equals(axis):
            raise WeatherError("Trục Parquet không khớp lưới thời gian 3 giờ trong metadata.", 503)
        return arr

    def _compatible(self, cfg, role):
        meta = self.meta
        columns = meta["columns"]
        if cfg.get("lookback") != LOOKBACK or cfg.get("horizon") not in HORIZONS:
            raise ValueError("look-back hoặc horizon không thuộc giao thức demo")
        if cfg.get("data_meta_commit") != meta["git_commit"]:
            raise ValueError("data_meta_commit khác tập đang phục vụ")
        if cfg.get("columns") != columns or cfg.get("channels") != meta["channels"] or cfg.get("stations") != meta["stations"]:
            raise ValueError("thứ tự token, kênh hoặc trạm không khớp")
        expected_channels = len(meta["channels"]) if role in ("A", "B") else len(columns)
        if cfg.get("n_channels") != expected_channels or cfg.get("model") != ("dlinear" if role == "B" else "itransformer"):
            raise ValueError("kiến trúc hoặc số kênh không khớp")
        for key in ("mean", "std"):
            values = cfg[key]
            if len(values) != len(columns) or any(not math.isfinite(got) or (key == "std" and got <= 0)
                                                or not math.isclose(got, self.stats[col][key], rel_tol=1e-6, abs_tol=1e-6)
                                                for col, got in zip(columns, values)):
                raise ValueError(f"{key} của checkpoint không khớp thống kê train")
        if cfg.get("dataset_sha256") and cfg["dataset_sha256"] != self.fingerprint:
            raise ValueError("SHA-256 tập xuất không khớp checkpoint")
        if bool(cfg.get("factorized")) != (role in ("P-V4", "P-V5")) or cfg.get("variant") != SPATIAL.get(role):
            raise ValueError("cấu hình factorized/không gian không khớp tên biến thể")
        if role in SPATIAL:
            import numpy as np

            if cfg.get("metadata_sha256") and cfg["metadata_sha256"] != self.spatial.source_sha256:
                raise ValueError("SHA-256 metadata trạm không khớp checkpoint")
            saved = cfg["spatial_metadata"]
            for key in ("token_to_station", "position_features", "distance_bins"):
                if not np.array_equal(saved[key], getattr(self.spatial, key).tolist()):
                    raise ValueError(f"metadata không gian khác ở {key}")

    @cached_property
    def catalog(self):
        demo_stations = set(self.meta["stations"])
        missing = [name for name in RUNTIME if find_spec(name) is None]
        entries, warnings = {}, []
        if missing:
            warnings.append(f"Python chạy dashboard thiếu {', '.join(missing)}. Kiểm tra BDWF_PYTHON.")
        paths = sorted(self.checkpoints.rglob("model.ts")) if self.checkpoints.is_dir() else []
        if not paths:
            warnings.append("Chưa tìm thấy model.ts trong thư mục checkpoint. Kiểm tra BDWF_FORECAST_CHECKPOINTS.")
        if missing:
            return entries, warnings
        for path in paths:
            checkpoint_id = path.parent.relative_to(self.checkpoints).as_posix()
            try:
                cfg = read_json(path.with_name("config.json"))
                role = "P-V1" if cfg["role"] == "P" else cfg["role"]
                if role not in ROLES:
                    continue
                # The same checkpoint root also holds look-back and station-count experiments.
                stations = cfg["stations"]
                if cfg["lookback"] in (48, 192, 336) or set(stations) < demo_stations:
                    continue
                self._compatible(cfg, role)
                if not is_zipfile(path):
                    raise ValueError("model.ts không phải gói TorchScript")
                key = (role, cfg["horizon"])
                old = entries.get(key)
                if old is None or (cfg.get("seed") == 2021 and old[1].get("seed") != 2021):
                    entries[key] = (path, cfg, checkpoint_id)
            except (OSError, ValueError, KeyError, TypeError) as exc:
                warnings.append(f"{checkpoint_id}: {exc}")
        return entries, warnings

    def options(self):
        entries, warnings = self.catalog
        models = [{"role": role, "horizons": [h for h in HORIZONS if (role, h) in entries]}
                  for role in ROLES if any((role, h) in entries for h in HORIZONS)]
        start, end = (datetime.fromisoformat(value) for value in self.meta["splits"]["test"])
        return {"models": models, "warnings": warnings[:12], "stations": self.meta["stations"],
                "channels": self.meta["channels"], "testStart": iso(start), "testEnd": iso(end),
                "stepHours": 3, "lookback": LOOKBACK, "availabilityLagMinutes": GRID_LAG.seconds // 60,
                "source": self.data_source()}

    def data_source(self):
        path = self.data.relative_to(ROOT).as_posix() if self.data.is_relative_to(ROOT) else self.data.name
        return {"kind": "local-feature-export", "path": path, "commit": self.meta["git_commit"]}

    def _window(self, request):
        import pandas as pd
        from bdwf.common.splits import split_index_range
        from bdwf.ml.windows import window_starts

        arr = self.arrays
        horizon = request.get("horizon")
        issue = parse_grid_time(request.get("gridAt"))
        ts = pd.Timestamp(issue)
        ts = ts.tz_localize(None) if arr.ts.tz is None else ts
        issue_idx = arr.ts.get_indexer([ts])[0]
        split = split_index_range(arr.ts, "test", arr.splits)
        starts = window_starts(len(arr.ts), LOOKBACK, horizon, split)
        start = int(issue_idx + 1 - LOOKBACK)
        if issue_idx < split[0] or len(starts) == 0 or not starts[0] <= start <= starts[-1]:
            raise WeatherError("Chọn mốc UTC cách nhau 3 giờ trong tập test và để đủ toàn bộ horizon.")
        n_channels = len(arr.channels)
        col = arr.stations.index(request["station"]) * n_channels
        return start, int(issue_idx), slice(col, col + n_channels)

    def _selection(self, request):
        station, horizon = request.get("station"), request.get("horizon")
        if station not in self.meta["stations"] or type(horizon) is not int or horizon not in HORIZONS:
            raise WeatherError("Trạm hoặc horizon không thuộc tập Việt Nam.")
        parse_grid_time(request.get("gridAt"))
        return horizon

    def _rows(self, first, values, mask=None):
        rows = []
        for i, vector in enumerate(values):
            row = {key: float(value) if math.isfinite(value) and (mask is None or mask[i, j] > 0) else None
                   for j, (key, value) in enumerate(zip(self.arrays.channels, vector))}
            rows.append({"at": iso(self.arrays.ts[first + i]), "values": row})
        return rows

    def _network_history(self, start, raw, mask):
        """Package the observed history used by the charts without including any targets."""
        import numpy as np

        arr = self.arrays
        shape = (len(arr.stations), len(arr.channels))
        physical = raw * arr.std + arr.mean
        valid = (mask > 0) & np.isfinite(physical)
        recent = max(0, len(raw) - 12)
        history = np.where(valid[recent:], physical[recent:], None).reshape(-1, *shape).tolist()
        latest = []
        for token in valid.T:
            indices = np.flatnonzero(token)
            latest.append(iso(arr.ts[start + indices[-1]]) if len(indices) else None)
        return {
            "stations": arr.stations, "channels": arr.channels,
            "history": [{"at": iso(arr.ts[start + recent + i]), "values": values} for i, values in enumerate(history)],
            "lastObserved": [latest[i:i + shape[1]] for i in range(0, len(latest), shape[1])],
        }

    def observations(self, request):
        horizon = self._selection(request)
        if not self.catalog[0]:
            raise WeatherError("Chưa có cấu hình mô hình khả dụng để kiểm chứng.", 503)
        _, issue, station = self._window(request)
        target = slice(issue + 1, issue + 1 + horizon)
        arr = self.arrays
        actual = arr.values[target, station] * arr.std[station] + arr.mean[station]
        return {"actual": self._rows(issue + 1, actual, arr.mask[target, station])}

    def forecast(self, request, *, check=False):
        horizon = self._selection(request)
        entries, warnings = self.catalog
        if not entries:
            raise WeatherError(" ".join(warnings[:2]) or "Chưa có checkpoint tương thích.", 503)
        roles = request.get("models")
        if (not isinstance(roles, list) or not 1 <= len(roles) <= 2 or any(not isinstance(role, str) for role in roles)
                or len(set(roles)) != len(roles) or any((role, horizon) not in entries for role in roles)):
            raise WeatherError("Chọn một hoặc hai mô hình có checkpoint ở cùng horizon.")

        import numpy as np
        import torch
        from bdwf.ml.windows import slice_window

        wall = perf_counter()
        start, issue, station = self._window(request)
        arr = self.arrays
        # Both input slices stop at the last available grid slot. Future targets are read only in observations().
        raw = arr.values[start:issue + 1]
        input_mask = arr.mask[start:issue + 1]
        history = raw[:, station] * arr.std[station] + arr.mean[station]
        include_network = request.get("includeNetwork") is True
        predictions = []
        for role in roles:
            path, cfg, checkpoint_id = entries[role, horizon]
            single_station = role in ("A", "B")
            selection = station if single_station else slice(None)
            x, removed = known_input(raw[:, selection], input_mask[:, selection])
            xb = torch.from_numpy(np.ascontiguousarray(x[None]))
            loading = perf_counter()
            model = load_model(path)
            load_ms = (perf_counter() - loading) * 1000
            with torch.inference_mode():
                begin = perf_counter()
                result = model(xb)
                forward_ms = (perf_counter() - begin) * 1000
                if list(result.shape) != [1, horizon, cfg["n_channels"]] or not torch.isfinite(result).all():
                    raise WeatherError(f"Đầu ra của {role} sai kích thước hoặc có NaN/Inf.", 503)
                network = None
                if include_network and not single_station:
                    wide = result[0].numpy().astype(np.float64) * arr.std + arr.mean
                    network = wide.reshape(horizon, len(arr.stations), len(arr.channels)).tolist()
                    physical = wide[:, station]
                else:
                    norm = result[0] if single_station else result[0, :, station]
                    physical = norm.numpy().astype(np.float64) * arr.std[station] + arr.mean[station]
                parity = None
                if check:
                    # The existing checkpoint checker uses this canonical window and a direct CPU forward.
                    canonical = slice_window(arr.values, start, LOOKBACK, horizon)[0][:, selection]
                    reference = model(torch.from_numpy(np.ascontiguousarray(canonical[None])))
                    parity = {"sameInput": bool(np.array_equal(canonical, x)),
                              "maxAbsNormalizedDiff": float(torch.max(torch.abs(reference - result)))}
            predictions.append({"role": role, "checkpoint": checkpoint_id, "inputShape": list(xb.shape),
                                "outputShape": list(result.shape), "inputStations": 1 if single_station else len(arr.stations),
                                "forwardMs": forward_ms, "loadMs": load_ms, "cutoffCells": removed, "parity": parity,
                                "points": self._rows(issue + 1, physical)})
            if network is not None:
                predictions[-1]["network"] = network
        extra = {"network": self._network_history(start, raw, input_mask)} if any("network" in item for item in predictions) else {}
        return {"station": request["station"], "gridAt": iso(arr.ts[issue]), "issued": iso(arr.ts[issue] + GRID_LAG),
                "lookback": LOOKBACK, "horizon": horizon,
                "device": "CPU", "backend": "PyTorch TorchScript · một máy", "source": self.data_source(),
                "wallMs": (perf_counter() - wall) * 1000,
                "history": self._rows(start, history, input_mask[:, station]), "predictions": predictions, **extra}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=ROOT / "data/vn_3h")
    parser.add_argument("--checkpoints", type=Path, default=ROOT / "checkpoints")
    parser.add_argument("--metadata", type=Path, default=ROOT / "data/ghcnh-station-list.csv")
    parser.add_argument("--check", choices=ROLES)
    parser.add_argument("--horizon", type=int, default=16)
    parser.add_argument("--station", default="VMI0000VVNB")
    parser.add_argument("--grid-at", default="2024-01-06T06:00:00Z", help="mốc lưới cuối, trước giờ phát 30 phút")
    args = parser.parse_args()
    engine = WeatherEngine(args.data.resolve(), args.checkpoints.resolve(), args.metadata.resolve())
    os.environ.setdefault("OMP_NUM_THREADS", "4")
    os.environ.setdefault("MKL_NUM_THREADS", "4")
    if args.check:
        try:
            report = engine.forecast({"station": args.station, "gridAt": args.grid_at, "horizon": args.horizon,
                                      "models": [args.check]}, check=True)
        except WeatherError as exc:
            parser.exit(1, f"{exc}\n")
        report.pop("history")
        report["predictions"][0].pop("points")
        print(json.dumps(report, ensure_ascii=True, allow_nan=False))
        parity = report["predictions"][0]["parity"]
        if parity["sameInput"] and parity["maxAbsNormalizedDiff"] > 1e-4:
            sys.exit("Sai lệch đầu ra vượt dung sai của script kiểm checkpoint.")
        return
    for line in sys.stdin:
        request = {}
        try:
            request = json.loads(line)
            with redirect_stdout(sys.stderr):
                if request["action"] == "options":
                    data = engine.options()
                elif request["action"] == "verify":
                    data = engine.observations(request["data"])
                else:
                    data = engine.forecast(request["data"])
            response = {"status": 200, "data": data}
        except WeatherError as exc:
            response = {"status": exc.status, "data": {"message": str(exc)}}
        except Exception:
            traceback.print_exc()
            response = {"status": 503, "data": {"message": "Không chạy được dự báo. Kiểm tra checkpoint, PyTorch và log Vite."}}
        print(json.dumps({"id": request.get("id"), **response}, ensure_ascii=True, allow_nan=False), flush=True)


if __name__ == "__main__":
    main()
