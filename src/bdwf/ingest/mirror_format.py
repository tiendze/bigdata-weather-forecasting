"""Code nhóm viết (không thuộc thuml).

Tạo manifest "song sinh" của một định dạng khác (thường PSV -> Parquet) cho E1: cùng trạm, cùng năm, size thật lấy
từ danh sách NOAA (ingest kiểm size tải về so với manifest). Mỗi song sinh nằm cùng node với file nguồn.

    python -m bdwf.ingest.mirror_format --format parquet --year 2023 \\
        --from results/cluster/manifests/ladder_1_node-1.csv --from results/cluster/manifests/ladder_1_node-2.csv \\
        --from results/cluster/manifests/ladder_1_node-3.csv --from results/cluster/manifests/VM_2023_psv.csv \\
        --out-prefix e1_parquet_1
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from bdwf.common.env import git_commit
from bdwf.ingest.manifest import write_planned_manifest
from bdwf.ingest.noaa import RemoteFile, list_files, parse_key

GB = 10**9


def mirror_files(src: list[RemoteFile], listing: list[RemoteFile]) -> tuple[list[RemoteFile], list[str]]:
    """Với mỗi file nguồn tìm file của `listing` cùng (trạm, năm). Trả về (song sinh theo thứ tự nguồn, các trạm
    không có song sinh). Song sinh là đúng đối tượng của `listing` (key và size thật). Một (trạm, năm) xuất hiện hai
    lần trong `listing` thì ValueError."""
    by_id: dict[tuple[str, int], RemoteFile] = {}
    for f in listing:
        if (f.station, f.year) in by_id:
            raise ValueError(f"danh sách NOAA có hai file cho trạm {f.station} năm {f.year}")
        by_id[(f.station, f.year)] = f
    twins: list[RemoteFile] = []
    missing: list[str] = []
    for s in src:
        t = by_id.get((s.station, s.year))
        if t is None:
            missing.append(s.station)
        else:
            twins.append(t)
    return twins, missing


def _read_rows(path: Path) -> list[tuple[RemoteFile, str]]:
    """(file, node của dòng đó). `read_manifest` không trả node nên đọc cột `node` ở đây."""
    with open(path, encoding="utf-8", newline="") as fh:
        return [(parse_key(r["key"], int(r["size_bytes"])), r["node"]) for r in csv.DictReader(fh)]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Tạo manifest song sinh (định dạng khác) cho E1, giữ nguyên node")
    ap.add_argument("--format", required=True, choices=["parquet", "psv"], help="định dạng của song sinh")
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--from", dest="sources", action="append", required=True, type=Path, metavar="MANIFEST",
                    help="manifest nguồn (cột node theo từng dòng); lặp lại được, key trùng thì manifest đứng trước thắng")
    ap.add_argument("--out-prefix", required=True, help="ghi <out-dir>/<prefix>_<node>.csv và <prefix>_summary.json")
    ap.add_argument("--out-dir", type=Path, default=Path("results/cluster/manifests"))
    args = ap.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")

    per_node: dict[str, list[RemoteFile]] = {}
    seen: set[str] = set()
    try:
        for m in args.sources:
            for f, node in _read_rows(m):
                if f.key not in seen:
                    seen.add(f.key)
                    per_node.setdefault(node, []).append(f)
    except (OSError, KeyError, ValueError) as e:
        ap.error(f"không đọc được manifest nguồn: {e!r}")

    listing = list_files(args.year, args.format)
    listed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    twins_by_node: dict[str, list[RemoteFile]] = {}
    missing: list[str] = []
    try:
        for node in sorted(per_node):
            twins, miss = mirror_files(per_node[node], listing)
            twins_by_node[node] = twins
            missing += miss
    except ValueError as e:
        ap.error(str(e))

    commit, dirty = git_commit()
    summary = {
        "created_at_utc": listed_at, "git_commit": commit, "git_dirty": dirty,
        "format": args.format, "year": args.year, "source_manifests": [str(m) for m in args.sources],
        "n_files": sum(len(t) for t in twins_by_node.values()),
        "total_bytes": sum(f.size for t in twins_by_node.values() for f in t),
        "nodes": {n: {"n_files": len(t), "bytes": sum(f.size for f in t)} for n, t in twins_by_node.items()},
        "missing_stations": sorted(missing),
    }
    for node, twins in twins_by_node.items():
        write_planned_manifest(twins, args.out_dir / f"{args.out_prefix}_{node}.csv", node)
        print(f"{node}: {len(twins)} file, {summary['nodes'][node]['bytes'] / GB:.3f} GB")
    print(f"tổng: {summary['n_files']} file, {summary['total_bytes'] / GB:.3f} GB")
    print(f"trạm không có song sinh {args.format} ({len(missing)}): {', '.join(sorted(missing)) or '(không)'}")
    out = args.out_dir / f"{args.out_prefix}_summary.json"
    out.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"summary={out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
