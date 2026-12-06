"""Code nhóm viết (không thuộc thuml).

Đọc output `hdfs fsck <path> -files -blocks -locations` và tóm tắt phân bố block, hệ số nhân bản thực tế
(G2, FR-INF-3, NFR-4, Phase 5 Task 3).

Đầu vào: file log fsck (stdout của lệnh trên, Hadoop 3.x).
Đầu ra: results/cluster/fsck/<ts>_<commit7>.json (qua bdwf.common.results.write_result) với metrics:
    n_files              số file (kể cả file 0 block như _SUCCESS; dòng <dir> không tính)
    n_blocks             số dòng block ("N. BP-...:blk_... len=... Live_repl=R [...]")
    replication_hist     {Live_repl: số block}
    blocks_per_datanode  {IP DataNode (không kèm cổng): số bản sao block nằm trên DataNode đó}
Hadoop 3 in IP trong DatanodeInfoWithStorage, không in hostname; ánh xạ IP -> node làm ở báo cáo, không ở đây.

Chạy: python -m bdwf.experiments.fsck_report --in <log fsck> --path <đường dẫn HDFS> [--out-dir results]
"""
from __future__ import annotations

import argparse
import re
from collections import Counter

from bdwf.common.results import write_result

# "/features/vn_3h/meta.json 7097 bytes, replicated: replication=1, 1 block(s):  OK"
_FILE = re.compile(r"^/.* \d+ bytes, replicated:")
# "0. BP-...:blk_1073745600_4776 len=7097 Live_repl=1  [DatanodeInfoWithStorage[IP:9866,DS-...,DISK], ...]"
# Block lỗi không có Live_repl, ví dụ "0. BP-...:blk_1_1 len=10 MISSING!": vẫn đếm là block, nhân bản 0.
_BLOCK = re.compile(r"^\d+\. BP-\S+:blk_\S+(.*)$")
_LIVE_REPL = re.compile(r"Live_repl=(\d+)")
_DATANODE = re.compile(r"DatanodeInfoWithStorage\[([^:,\]]+):")


def parse_fsck(text: str) -> dict:
    n_files = 0
    hist: Counter[int] = Counter()
    per_node: Counter[str] = Counter()
    for line in text.splitlines():
        if _FILE.match(line):
            n_files += 1
            continue
        m = _BLOCK.match(line)
        if m:
            live = _LIVE_REPL.search(m.group(1))
            hist[int(live.group(1)) if live else 0] += 1
            for ip in _DATANODE.findall(m.group(1)):
                per_node[ip] += 1
    return {
        "n_files": n_files,
        "n_blocks": sum(hist.values()),
        "replication_hist": dict(sorted(hist.items())),
        "blocks_per_datanode": dict(sorted(per_node.items())),
    }


def main(argv: list[str] | None = None) -> dict:
    ap = argparse.ArgumentParser(description="Tóm tắt output hdfs fsck -files -blocks -locations thành file kết quả")
    ap.add_argument("--in", dest="log", required=True, help="file log fsck")
    ap.add_argument("--path", required=True, help="đường dẫn HDFS đã chạy fsck, ví dụ /features/vn_3h")
    ap.add_argument("--out-dir", default="results", help="thư mục gốc ghi kết quả (mặc định results)")
    args = ap.parse_args(argv)

    with open(args.log, encoding="utf-8") as f:
        metrics = parse_fsck(f.read())
    path = write_result("fsck", {"hdfs_path": args.path, "source_log": args.log}, metrics, out_dir=args.out_dir)
    print(path.as_posix())
    return metrics


if __name__ == "__main__":
    main()
