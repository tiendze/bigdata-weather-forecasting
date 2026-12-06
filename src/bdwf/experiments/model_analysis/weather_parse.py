"""Code nhóm viết (không thuộc thuml).

Đọc output của run.py (iTransformer chính thức và Time-Series-Library) khi tái hiện Weather rồi ghi
mỗi (cấu hình x horizon) thành một file kết quả JSON qua `write_result` (FR-ML-1, FR-ML-2, FR-EXP-1).

Đầu vào, do notebook `notebooks/kaggle_weather_repro.ipynb` tạo:
    logs/weather/env.json
    logs/weather/<repo>/result_long_term_forecast.txt   (repo = iTransformer | TSLib)
    logs/weather/<repo>/<model>_<pred_len>.log
    logs/weather/<repo>/gpu_mem_<model>_<pred_len>.csv  (tùy chọn, mỗi lần chạy một file)

Chạy: python -m bdwf.experiments.weather_parse --logs logs/weather --out results
Định dạng dựa trên third_party/README.md mục 3, 4, 5.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

from bdwf.common.env import git_commit
from bdwf.common.results import result_directory, write_result

# Seed cố định trong run.py của từng repo (third_party/README.md mục 5); không có cờ --seed có tác dụng.
SEEDS = {"iTransformer": 2023, "TSLib": 2021}
# Thư mục submodule ứng với từng repo, dùng để lấy commit khi không truyền --commits.
THIRD_PARTY_DIRS = {"iTransformer": "iTransformer", "TSLib": "Time-Series-Library"}

# 3 cấu hình (iTransformer, TSLib iTransformer, TSLib DLinear) x 4 horizon.
EXPECTED_FILES = 12

# TSLib: nhãn khớp giá trị. `model_id` có thể chứa '_', nên neo vào đoạn _ft<features>_sl_ll_pl_ (README mục 3.1).
_TSLIB_SETTING = re.compile(
    r"^long_term_forecast_(?P<model_id>.+)_(?P<model>[A-Za-z][A-Za-z0-9]*)_(?P<data>[A-Za-z][A-Za-z0-9]*)"
    r"_ft(?P<features>[A-Z]+)_sl(?P<seq_len>\d+)_ll(?P<label_len>\d+)_pl(?P<pred_len>\d+)_")
# iTransformer chính thức: nhãn LỆCH một vị trí (README mục 3.1), nên đọc theo vị trí:
#   _ft<seq_len>_sl<label_len>_ll<pred_len>_pl<d_model>_  (nhãn ll thực ra là pred_len).
_OFFICIAL_SETTING = re.compile(
    r"^(?P<model_id>.+)_(?P<model>[A-Za-z][A-Za-z0-9]*)_(?P<data>[A-Za-z][A-Za-z0-9]*)_(?P<features>[A-Z]+)"
    r"_ft(?P<seq_len>\d+)_sl(?P<label_len>\d+)_ll(?P<pred_len>\d+)_pl(?P<d_model>\d+)_")
# Bản chính thức: `mse:X, mae:Y`; TSLib thêm `, dtw:Not calculated`.
_METRIC = re.compile(r"^mse:(?P<mse>\S+), mae:(?P<mae>[^,\s]+)(?:, dtw:.*)?$")
_EPOCH_TIME = re.compile(r"Epoch: \d+ cost time: ([0-9.eE+-]+)")
_MIB = re.compile(r",\s*(\d+)\s*MiB\s*$")


def _parse_setting(setting: str) -> dict:
    m = _TSLIB_SETTING.match(setting) or _OFFICIAL_SETTING.match(setting)
    if m is None:
        raise ValueError(f"Không nhận ra định dạng setting: {setting!r}")
    return {"model": m["model"], "seq_len": int(m["seq_len"]), "pred_len": int(m["pred_len"])}


def parse_thuml_result(text: str) -> list[dict]:
    """Đọc nội dung result_long_term_forecast.txt (bản chính thức hoặc TSLib).

    Mỗi khối gồm dòng `setting` rồi dòng `mse:..., mae:...[, dtw:...]`; bỏ qua dòng trống và khoảng trắng thừa.
    Trả về list {"setting", "model", "seq_len", "pred_len", "mse", "mae"} theo thứ tự trong file.
    """
    rows, setting = [], None
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        metric = _METRIC.match(line)
        if metric is None:
            setting = line
            continue
        if setting is None:
            raise ValueError(f"Dòng metric không có setting đứng trước: {line!r}")
        rows.append({"setting": setting, **_parse_setting(setting),
                     "mse": float(metric["mse"]), "mae": float(metric["mae"])})
        setting = None
    return rows


def parse_epoch_times(log_text: str) -> list[float]:
    """Giây/epoch theo thứ tự, từ dòng `Epoch: N cost time: S` (chưa gồm thời gian validation/test)."""
    return [float(s) for s in _EPOCH_TIME.findall(log_text)]


def _peak_gpu_mem_mb(csv_path: Path) -> int | None:
    """Max cột memory.used (MiB) của `nvidia-smi --query-gpu=timestamp,memory.used --format=csv -l 1`.

    Mỗi (model, pred_len) có file riêng nên đỉnh tính theo từng lần chạy. Hạn chế: nvidia-smi đo cả GPU,
    gồm mọi tiến trình khác dùng GPU lúc ấy. Không có file hoặc không có mẫu nào thì trả về None.
    """
    if not csv_path.exists():
        return None
    values = [int(m[1]) for line in csv_path.read_text(encoding="utf-8").splitlines()
              if (m := _MIB.search(line))]
    return max(values) if values else None


def collect_weather_run(result_txt: Path, log_dir: Path, env_json: Path, repo: str, repo_commit: str,
                        out_dir: Path = Path("results")) -> list[Path]:
    """Ghi một file kết quả JSON cho mỗi dòng trong result_txt (experiment `weather_repro`).

    log_dir chứa `<model>_<pred_len>.log` và `gpu_mem_<model>_<pred_len>.csv` của repo. Thiếu log thì các số đo
    thời gian là None; thiếu file gpu_mem của lần chạy đó thì peak_gpu_mem_mb là None (không bịa số). Chạy lại trên result_txt đã có nhiều khối cùng
    cấu hình sẽ ghi nhiều file; không loại trùng.
    """
    env = json.loads(Path(env_json).read_text(encoding="utf-8"))
    paths = []
    for row in parse_thuml_result(Path(result_txt).read_text(encoding="utf-8")):
        log = Path(log_dir) / f"{row['model']}_{row['pred_len']}.log"
        peak = _peak_gpu_mem_mb(Path(log_dir) / f"gpu_mem_{row['model']}_{row['pred_len']}.csv")
        times = parse_epoch_times(log.read_text(encoding="utf-8", errors="replace")) if log.exists() else []
        config = {"repo": repo, "repo_commit": repo_commit, "model": row["model"], "seq_len": row["seq_len"],
                  "pred_len": row["pred_len"], "setting": row["setting"], "seed": SEEDS[repo]}
        metrics = {"mse": row["mse"], "mae": row["mae"],
                   "sec_per_epoch_mean": sum(times) / len(times) if times else None,
                   "n_epochs": len(times) if times else None, "peak_gpu_mem_mb": peak}
        notes = "" if times else f"Không có hoặc không đọc được log epoch: {log.name}"
        paths.append(write_result("weather_repro", config, metrics, out_dir=out_dir, env=env, notes=notes))
    return paths


def main(argv: list[str] | None = None) -> list[Path]:
    ap = argparse.ArgumentParser(description="Thu output thuml Weather thành file kết quả JSON")
    ap.add_argument("--logs", default="logs/weather", help="thư mục chứa env.json và <repo>/")
    ap.add_argument("--out", default="results")
    ap.add_argument("--commits", default="", help="vd iTransformer=<sha>,TSLib=<sha>; bỏ trống thì đọc từ third_party/")
    ap.add_argument("--third-party", default="third_party")
    args = ap.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):  # stdout bị pipe trên Windows mặc định cp1252, không in được tiếng Việt
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")

    commits = dict(kv.split("=", 1) for kv in args.commits.split(",") if kv)
    logs = Path(args.logs)
    paths = []
    for repo in THIRD_PARTY_DIRS:
        repo_dir = logs / repo
        if not (repo_dir / "result_long_term_forecast.txt").exists():
            continue
        commit = commits.get(repo) or git_commit(Path(args.third_party) / THIRD_PARTY_DIRS[repo])[0]
        paths += collect_weather_run(repo_dir / "result_long_term_forecast.txt", repo_dir, logs / "env.json",
                                     repo, commit, out_dir=Path(args.out))
    for p in paths:
        print(p)
    if not paths:
        sys.exit(f"LỖI: không tìm thấy {{{', '.join(THIRD_PARTY_DIRS)}}}/result_long_term_forecast.txt trong {logs}")
    if len(paths) != EXPECTED_FILES:
        print(f"CẢNH BÁO: kỳ vọng {EXPECTED_FILES} file (3 cấu hình x 4 horizon), thực tế {len(paths)}", file=sys.stderr)
    print(f"Đã ghi {len(paths)} file JSON vào {result_directory(args.out, 'weather_repro')}")
    return paths


if __name__ == "__main__":
    main()
