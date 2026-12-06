"""Code nhóm viết (không thuộc thuml).

Export tập Việt Nam 3 giờ cho huấn luyện (FR-PRO-5): ghép các part Parquet của `/features/vn_3h/wide_*` thành một
file mỗi loại, kiểm tra toàn vẹn và sinh metadata cho Kaggle Dataset. Thư mục local `data/vn_3h/` gồm
`wide_values.parquet`, `wide_mask.parquet`, `stats.json`, `meta.json`, `coverage.json`, `dataset-metadata.json`.

Chỉ cần pyarrow + pandas (không import Spark) để test và Kaggle dùng được. Dùng qua CLI (do `export_vn.ps1` gọi):
    python -m bdwf.spark.export --local-dir data/vn_3h [--merge-from <thư mục đã hdfs get>] [--slug owner/name]
        [--write-result --hdfs-path /features/vn_3h]
"""
from __future__ import annotations

import argparse
import json
import re
import shutil
import sys
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

JSON_FILES = ("stats.json", "meta.json", "coverage.json")
STATS_KEYS = ("mean", "std", "n", "std_was_zero")
SLUG_RE = re.compile(r"^[A-Za-z0-9_-]+/[A-Za-z0-9_-]+$")


def _fail(msg: str) -> None:
    raise AssertionError(msg)


def _head(items, k: int = 5) -> str:
    items = list(items)
    return ", ".join(map(str, items[:k])) + (f", ... (+{len(items) - k})" if len(items) > k else "")


def merge_parquet_parts(src_dir: Path, dst_file: Path) -> Path:
    """Ghép mọi `*.parquet` trong `src_dir` (thư mục part của Spark) thành MỘT file Parquet `dst_file`.

    Giữ thứ tự cột của part đầu tiên; sắp theo `ts` nếu có cột này. Bỏ qua `_SUCCESS`, `.crc`.
    """
    src_dir, dst_file = Path(src_dir), Path(dst_file)
    parts = sorted(src_dir.glob("*.parquet"))
    if not parts:
        raise FileNotFoundError(f"không có file *.parquet trong {src_dir}")
    table = pa.concat_tables([pq.read_table(p) for p in parts])
    if "ts" in table.column_names:
        table = table.sort_by("ts")
    dst_file.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, dst_file)
    return dst_file


def check_export(local_dir: Path) -> dict:
    """Kiểm tra tính toàn vẹn của `local_dir`; trả về `{"n_steps", "n_columns", "mask_ratio", "ok": True}`.

    Mọi lỗi ném `AssertionError` có thông báo rõ: (a) wide_values/wide_mask cùng cột == `meta["columns"]`,
    (c) `ts` tăng chặt, mỗi bước đúng `step_hours`, (b) số dòng == `n_steps`, (g) `ts` đầu/cuối == `start`/`end`,
    (d) mask chỉ 0/1, (e) mask = 1 thì giá trị khác null, (f) `stats.json` đủ mọi cột, std > 0.
    Giá trị null ở nơi mask = 0 là hợp lệ (khoảng thiếu dài) và giá trị khác null với mask = 0 cũng hợp lệ (nội suy).
    """
    d = Path(local_dir)
    meta = json.loads((d / "meta.json").read_text(encoding="utf-8"))
    stats = json.loads((d / "stats.json").read_text(encoding="utf-8"))
    columns = list(meta["columns"])
    step = int(meta["step_hours"])
    values = pq.read_table(d / "wide_values.parquet").to_pandas()
    mask = pq.read_table(d / "wide_mask.parquet").to_pandas()

    expected = ["ts"] + columns
    for name, df in (("wide_values", values), ("wide_mask", mask)):
        got = list(df.columns)
        if got != expected:
            missing = [c for c in expected if c not in got]
            extra = [c for c in got if c not in expected]
            _fail(f"{name}: columns khác meta['columns'] (thiếu: {_head(missing) or '-'}; "
                  f"thừa: {_head(extra) or '-'}; số cột {len(got)} so với {len(expected)}"
                  f"{'; chỉ lệch thứ tự' if not missing and not extra else ''})")

    ts = pd.to_datetime(values["ts"], utc=True)
    if not ts.equals(pd.to_datetime(mask["ts"], utc=True)):
        _fail("ts của wide_values và wide_mask khác nhau")
    delta = ts.diff().iloc[1:]
    bad = delta[delta != pd.Timedelta(hours=step)]
    if len(bad):
        i = int(bad.index[0])
        _fail(f"ts không liên tục theo bước {step}h tại dòng {i}: {ts.iloc[i - 1]} -> {ts.iloc[i]} "
              f"({len(bad)} chỗ lệch)")

    n_steps = int(meta["n_steps"])
    if len(values) != n_steps:
        _fail(f"số dòng {len(values)} khác meta n_steps {n_steps}")
    start, end = pd.Timestamp(meta["start"], tz="UTC"), pd.Timestamp(meta["end"], tz="UTC")
    if ts.iloc[0] != start:
        _fail(f"ts đầu {ts.iloc[0]} khác meta start {start}")
    if ts.iloc[-1] != end:
        _fail(f"ts cuối {ts.iloc[-1]} khác meta end {end}")

    m = mask[columns]
    v = values[columns]
    if m.isna().any().any() or not m.isin([0, 1]).all().all():
        col = next(c for c in columns if m[c].isna().any() or not m[c].isin([0, 1]).all())
        _fail(f"wide_mask phải chỉ gồm giá trị trong {{0, 1}} (vi phạm đầu tiên ở cột {col})")
    bad_cells = (m == 1) & v.isna()
    if bad_cells.any().any():
        col = next(c for c in columns if bad_cells[c].any())
        _fail(f"{int(bad_cells.values.sum())} ô có mask = 1 nhưng giá trị null (đầu tiên ở cột {col}, "
              f"dòng {int(bad_cells[col].idxmax())})")

    missing = [c for c in columns if c not in stats]
    if missing:
        _fail(f"stats.json thiếu {len(missing)} cột: {_head(missing)}")
    for c in columns:
        entry = stats[c]
        absent = [k for k in STATS_KEYS if k not in entry]
        if absent:
            _fail(f"stats.json cột {c} thiếu khóa {_head(absent)}")
        if not entry["std"] > 0:
            _fail(f"stats.json cột {c} có std = {entry['std']} (phải > 0)")

    return {"n_steps": int(len(values)), "n_columns": len(columns),
            "mask_ratio": float(m.values.sum() / m.size), "ok": True}


def write_kaggle_metadata(local_dir: Path, dataset_slug: str) -> Path:
    """Ghi `<local_dir>/dataset-metadata.json` cho `kaggle datasets create`. `dataset_slug` dạng `owner/name`."""
    if not isinstance(dataset_slug, str) or not SLUG_RE.match(dataset_slug):
        raise ValueError(f"dataset_slug phải có dạng <owner>/<name> (chỉ chữ, số, '-', '_'), nhận {dataset_slug!r}")
    local_dir = Path(local_dir)
    meta_path = local_dir / "meta.json"
    detail = ""
    if meta_path.exists():
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        detail = (f" Gồm {len(meta.get('stations', []))} trạm x {len(meta.get('channels', []))} kênh "
                  f"= {len(meta.get('columns', []))} cột, {meta.get('n_steps')} mốc.")
    description = (
        "Tập dữ liệu thời tiết Việt Nam theo lưới 3 giờ, 2010-2025 (UTC), dựng từ NOAA GHCNh bằng pipeline "
        "Spark/HDFS của đồ án IE405 (dự báo thời tiết trên dữ liệu lớn)." + detail + "\n\n"
        "Files: wide_values.parquet (ts + cột <trạm>__<kênh>, null khi thiếu), wide_mask.parquet (cùng cột), "
        "stats.json (mean/std tính chỉ trên train 2010-2021), meta.json, coverage.json.\n\n"
        "Ý nghĩa mask: mask = 1 là giá trị quan sát gốc; mask = 0 là thiếu (giá trị null) hoặc điểm nội suy tuyến "
        "tính cho khoảng thiếu ngắn (tối đa 2 mốc, giá trị có nhưng mask = 0). Loss/metric chỉ tính tại mask = 1. "
        "Không nội suy 3 giờ xuống 1 giờ. Hướng gió được mã hóa sin/cos (lặng gió -> 0, 0)."
    )
    obj = {"title": "Vietnam Weather 3h NOAA GHCNh 2010-2025",
           "id": dataset_slug,
           "licenses": [{"name": "CC0-1.0"}],
           "subtitle": "Thời tiết Việt Nam lưới 3 giờ 2010-2025 (UTC) từ NOAA GHCNh, kèm mask",
           "description": description}
    path = local_dir / "dataset-metadata.json"
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):  # console cp1252 / locale C không in được tiếng Việt
        stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Ghép, kiểm tra và đóng gói tập VN 3 giờ cho huấn luyện.")
    parser.add_argument("--local-dir", required=True, type=Path, help="thư mục đích, ví dụ data/vn_3h")
    parser.add_argument("--merge-from", type=Path,
                        help="thư mục chứa wide_values/, wide_mask/ (thư mục part) và 3 file JSON đã hdfs get")
    parser.add_argument("--slug", help="<owner>/<name>: ghi dataset-metadata.json (và config của --write-result)")
    parser.add_argument("--write-result", action="store_true", help="ghi results/pipeline/export sau khi kiểm tra qua")
    parser.add_argument("--hdfs-path", default="/features/vn_3h", help="đường dẫn HDFS nguồn (ghi vào config)")
    parser.add_argument("--results-dir", default="results", type=Path)
    args = parser.parse_args(argv)

    local = args.local_dir
    if args.merge_from:
        local.mkdir(parents=True, exist_ok=True)
        for name in ("wide_values", "wide_mask"):
            merge_parquet_parts(args.merge_from / name, local / f"{name}.parquet")
        for name in JSON_FILES:
            shutil.copyfile(args.merge_from / name, local / name)
    try:
        result = check_export(local)
    except AssertionError as e:
        print(f"check_export THẤT BẠI: {e}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if args.slug:
        print(f"đã ghi {write_kaggle_metadata(local, args.slug)}")
    if args.write_result:
        from bdwf.common.results import write_result  # import muộn: kéo theo collect_env/git
        path = write_result("p3_export", config={"slug": args.slug, "hdfs_path": args.hdfs_path},
                            metrics=result, out_dir=args.results_dir)
        print(f"đã ghi {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
