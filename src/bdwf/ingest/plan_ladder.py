"""Code nhóm viết (không thuộc thuml).

Thang dữ liệu E2/E3 và chia file theo node cho ingest phân tán (FR-ING-2, FR-ING-4, E2, E3).
**GB = 10^9 byte** (không phải GiB).

- `plan_ladder`: các mức lồng nhau; mức = tiền tố dài nhất của danh sách file (sắp theo key) có tổng size <= target.
  Tên mức là target viết gọn (`1`, `5`, `20`, `80`, `1.5`), dùng trong tên manifest `ladder_<mức>_<node>.csv`.
- `assign_nodes`: chạy MỘT lần trên mức lớn nhất; file nào về node nào là cố định ở mọi mức
  (`split_level` chiếu phép chia đó lên từng mức). Mỗi file đi tới node có `bytes/weight` thấp nhất.

    python -m bdwf.ingest.plan_ladder --year 2023 --format psv --targets 1,5,20,80 \\
        --weights node-1=500,node-2=300,node-3=200 --pin node-1=results/cluster/manifests/VM_2023_psv.csv
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from bdwf.common.env import git_commit
from bdwf.ingest.manifest import read_manifest, write_planned_manifest
from bdwf.ingest.noaa import RemoteFile, list_files

GB = 10**9


def level_name(target_gb: float) -> str:
    return f"{target_gb:g}"


def plan_ladder(files: list[RemoteFile], targets_gb: list[float]) -> dict[str, list[RemoteFile]]:
    """Mỗi target (GB = 10^9 byte, tăng ngặt, > 0) -> tiền tố dài nhất của `files` (sắp theo key) có tổng <= target.
    Mức nhỏ là tiền tố của mức lớn nên tập con của nó. Tên mức: `level_name`."""
    if not targets_gb or any(t <= 0 for t in targets_gb) or any(a >= b for a, b in zip(targets_gb, targets_gb[1:])):
        raise ValueError(f"targets_gb phải không rỗng, dương, tăng ngặt: {targets_gb}")
    ordered = sorted(files, key=lambda f: f.key)
    levels: dict[str, list[RemoteFile]] = {}
    for t in targets_gb:
        used = n = 0
        for f in ordered:
            if used + f.size > t * GB:
                break
            used += f.size
            n += 1
        levels[level_name(t)] = ordered[:n]
    return levels


def assign_nodes(files: list[RemoteFile], weights: dict[str, float], *,
                 pinned: dict[str, str] | None = None) -> dict[str, list[RemoteFile]]:
    """Chia file cho node theo tỉ lệ `weights` (ổ trống), tất định. File ghim (`pinned`: key -> node, key không có
    trong `files` thì bỏ qua) vào node của nó trước và tính vào byte của node đó; phần còn lại duyệt theo key, mỗi file
    đi tới node có `byte đã gán / weight` thấp nhất (hòa thì theo tên node). Mỗi file đúng một node.
    Độ lệch so với phần tỉ lệ <= một file lớn nhất khi weight bằng nhau (đo thực nghiệm với weight thực tế cũng vậy);
    chặn lý thuyết cho weight lệch nhiều là (số node - 1) file lớn nhất. Ghim làm lệch thêm theo phần đã ghim."""
    if not weights or any(w <= 0 for w in weights.values()):
        raise ValueError(f"weights phải không rỗng và > 0: {weights}")
    pinned = pinned or {}
    unknown = sorted(set(pinned.values()) - set(weights))
    if unknown:
        raise ValueError(f"pin tới node không có trong weights: {unknown}")
    out: dict[str, list[RemoteFile]] = {n: [] for n in sorted(weights)}
    used = {n: 0 for n in out}
    rest = []
    for f in sorted(files, key=lambda f: f.key):
        if f.key in pinned:
            out[pinned[f.key]].append(f)
            used[pinned[f.key]] += f.size
        else:
            rest.append(f)
    for f in rest:
        n = min(out, key=lambda n: (used[n] / weights[n], n))
        out[n].append(f)
        used[n] += f.size
    return out


def split_level(assignment: dict[str, list[RemoteFile]], level: list[RemoteFile]) -> dict[str, list[RemoteFile]]:
    """Chiếu phép chia của mức lớn nhất lên một mức: file nằm cùng node ở mọi mức. Thứ tự theo key."""
    keys = {f.key for f in level}
    return {n: [f for f in sorted(fs, key=lambda f: f.key) if f.key in keys] for n, fs in assignment.items()}


def _parse_weights(spec: str) -> dict[str, float]:
    try:
        weights = {k: float(v) for k, v in (p.split("=", 1) for p in spec.split(","))}
    except ValueError:
        raise ValueError(f"--weights phải dạng node-1=500,node-2=300 (gặp {spec!r})") from None
    return weights


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Lập thang dữ liệu E2/E3 và chia file theo node")
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--format", required=True, choices=["parquet", "psv"])
    ap.add_argument("--targets", default="1,5,20,80", help="các mức GB (10^9 byte), tăng dần")
    ap.add_argument("--weights", required=True, help="node-1=W1,node-2=W2,node-3=W3 (ví dụ ổ trống GB)")
    ap.add_argument("--pin", action="append", default=[], metavar="NODE=MANIFEST",
                    help="ghim mọi key trong manifest vào NODE (file đã có trong HDFS của node đó); lặp lại được")
    ap.add_argument("--out-dir", type=Path, default=Path("results/cluster/manifests"))
    args = ap.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    try:
        targets = [float(t) for t in args.targets.split(",")]
        weights = _parse_weights(args.weights)
        pinned: dict[str, str] = {}
        for spec in args.pin:
            node, _, manifest = spec.partition("=")
            if not manifest:
                raise ValueError(f"--pin phải dạng NODE=MANIFEST (gặp {spec!r})")
            pinned.update({f.key: node for f in read_manifest(Path(manifest))})
    except ValueError as e:
        ap.error(str(e))

    files = list_files(args.year, args.format)
    listed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    try:
        levels = plan_ladder(files, targets)
        largest = levels[level_name(targets[-1])]
        assignment = assign_nodes(largest, weights, pinned=pinned)
    except ValueError as e:
        ap.error(str(e))
    in_ladder = sum(1 for f in largest if f.key in pinned)

    commit, dirty = git_commit()
    summary = {
        "created_at_utc": listed_at, "git_commit": commit, "git_dirty": dirty,
        "source": {"year": args.year, "fmt": args.format, "n_files": len(files),
                   "total_bytes": sum(f.size for f in files), "listed_at_utc": listed_at},
        "gb_definition": "1e9 bytes", "targets_gb": targets, "weights": weights,
        "pinned": {"given": len(pinned), "in_ladder": in_ladder}, "levels": {},
    }
    for name, level in levels.items():
        per_node = split_level(assignment, level)
        for node, nf in per_node.items():
            write_planned_manifest(nf, args.out_dir / f"ladder_{name}_{node}.csv", node)
        summary["levels"][name] = {
            "n_files": len(level), "bytes": sum(f.size for f in level),
            "nodes": {n: {"n_files": len(nf), "bytes": sum(f.size for f in nf)} for n, nf in per_node.items()},
        }
        print(f"mức {name} GB: {len(level)} file, {sum(f.size for f in level) / GB:.3f} GB")
        for n, info in summary["levels"][name]["nodes"].items():
            print(f"  {n}: {info['n_files']} file, {info['bytes'] / GB:.3f} GB")
    print(f"pin: {len(pinned)} key, {in_ladder} nằm trong mức lớn nhất")
    out = args.out_dir / "ladder_summary.json"
    out.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"summary={out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
