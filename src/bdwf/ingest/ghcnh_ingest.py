"""Code nhóm viết (không thuộc thuml).

Tải file NOAA GHCNh rồi đưa vào HDFS: chạy lại được (bỏ qua file đã có), thử lại khi lỗi,
không để file dở trong HDFS, ghi manifest CSV (FR-ING-1, FR-ING-3, FR-ING-4).

    python -m bdwf.ingest.ghcnh_ingest --years 2023 --format parquet --country VM --node node-1
    python -m bdwf.ingest.ghcnh_ingest --manifest-in results/manifests/ladder_80_node-2.csv --replication 1 --workers 4 --node node-2
"""
from __future__ import annotations

import argparse
import logging
import os
import posixpath
import sys
import tempfile
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

import requests

from bdwf.ingest.hdfs import HdfsCli, HdfsClient, HdfsFileExists
from bdwf.ingest.manifest import ManifestWriter, planned_nodes, read_manifest
from bdwf.ingest.noaa import NOAA_BASE, RemoteFile, hdfs_path_for, list_files, parse_years

log = logging.getLogger(__name__)


@dataclass
class IngestReport:
    downloaded: list[RemoteFile] = field(default_factory=list)
    skipped: list[RemoteFile] = field(default_factory=list)
    failed: list[tuple[RemoteFile, str]] = field(default_factory=list)


def http_download(url: str, dest: Path) -> None:
    """Tải stream về `dest` (timeout 60 s mỗi lần chờ dữ liệu)."""
    with requests.get(url, stream=True, timeout=60) as r:
        r.raise_for_status()
        with open(dest, "wb") as fh:
            for chunk in r.iter_content(chunk_size=1 << 20):
                fh.write(chunk)


def _permanent(e: Exception) -> bool:
    """HTTP 403/404 (S3 trả 403 cho key không có): thử lại cũng vô ích."""
    return isinstance(e, requests.HTTPError) and getattr(e.response, "status_code", None) in (403, 404)


def ingest(files: list[RemoteFile], hdfs: HdfsClient, download: Callable[[str, Path], None],
           tmp_dir: Path, *, raw_root: str = "/raw/ghcnh", retries: int = 7,
           sleep: Callable[[float], None] = time.sleep, replication: int | None = None,
           on_result: Callable[[RemoteFile, str, str], None] = lambda f, status, err: None,
           workers: int = 1) -> IngestReport:
    """Mỗi file: bỏ qua nếu đã có trong HDFS; không thì tải vào `tmp_dir/<tên>.part`, so kích thước
    với `RemoteFile.size`, `hdfs.put`, xóa file tạm. Lỗi thì thử lại tối đa `retries` lần, chờ 2**i giây
    (mặc định 7 lần: 1+2+4+8+16+32 = 63 s, đủ qua một đợt mất DNS ~1 phút; HTTP 403/404 không thử lại);
    hết lượt thì ghi vào `failed` (không raise). `replication` (nếu có) áp cho file ghi vào HDFS, E2/E3 dùng 1.
    `hdfs.put` báo đích đã có (`HdfsFileExists`, tiến trình khác vừa ghi) thì tính là skipped, không thử lại.
    `on_result(file, status, err)` được gọi ngay khi từng file xong (status: downloaded | skipped | failed).
    `workers` > 1: nhiều file xử lý song song bằng thread pool (việc chủ yếu chờ mạng/`hdfs`), tối đa `workers` file
    đang dở cùng lúc, mỗi file một `.part` riêng (tên file đã gồm năm/định dạng/trạm). Ngắt (KeyboardInterrupt) hay
    lỗi bất ngờ trong một luồng: ngừng nhận file mới, file đang dở chạy nốt rồi ném lại lỗi (các dòng đã ghi vẫn giữ)."""
    if workers < 1:
        raise ValueError(f"workers phải >= 1: {workers}")
    tmp_dir = Path(tmp_dir)
    tmp_dir.mkdir(parents=True, exist_ok=True)
    report = IngestReport()
    existing: dict[str, set[str]] = {}  # mỗi thư mục HDFS chỉ liệt kê một lần
    lock = threading.Lock()  # báo cáo, `existing`, `on_result`
    stop = threading.Event()

    def finish(f: RemoteFile, status: str, err: str = "") -> None:
        with lock:
            if status == "failed":
                report.failed.append((f, err))
            else:
                (report.skipped if status == "skipped" else report.downloaded).append(f)
            on_result(f, status, err)

    def one(f: RemoteFile) -> None:
        hdfs_path = hdfs_path_for(f, raw_root)
        d, name = posixpath.dirname(hdfs_path), posixpath.basename(hdfs_path)
        with lock:
            if d not in existing:
                existing[d] = set(hdfs.list_names(d))
            already = name in existing[d]
        if already:
            finish(f, "skipped")
            return
        part = tmp_dir / f"{name}.part"
        err, raced = "retries < 1", False
        for i in range(retries):
            try:
                download(f"{NOAA_BASE}/{f.key}", part)
                got = part.stat().st_size
                if got != f.size:
                    raise OSError(f"size mismatch: tải {got} byte, NOAA báo {f.size}")
                hdfs.put(part, hdfs_path, replication=replication)
                err = ""
                break
            except HdfsFileExists:
                err, raced = "", True
                break
            except Exception as e:
                err = f"{type(e).__name__}: {e}"
                log.warning("%s lần %d/%d lỗi: %s", name, i + 1, retries, err)
                if _permanent(e):
                    break
            finally:
                part.unlink(missing_ok=True)
            if stop.is_set():
                break
            if i + 1 < retries:
                sleep(2 ** i)
        if err:
            finish(f, "failed", err)
            return
        with lock:
            existing[d].add(name)
        finish(f, "skipped" if raced else "downloaded")
        log.info("%s %s", "đã có sẵn (bỏ qua)" if raced else "đã nạp", hdfs_path)

    if workers == 1:
        for f in files:
            one(f)
        return report
    with ThreadPoolExecutor(workers, thread_name_prefix="ingest") as pool:
        pending: set = set()
        try:
            for f in files:
                if len(pending) >= workers:  # không tải trước: tối đa `workers` file đang dở
                    done, pending = wait(pending, return_when=FIRST_COMPLETED)
                    for fut in done:
                        fut.result()  # lỗi bất ngờ trong luồng thì ném ra ở đây
                pending.add(pool.submit(one, f))
            for fut in wait(pending)[0]:
                fut.result()
        except BaseException:
            stop.set()  # thoát `with` sẽ chờ các file đang dở chạy nốt
            raise
    return report


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Ingest NOAA GHCNh vào HDFS")
    ap.add_argument("--years", default=None, help='"2023" | "2010-2025" | "2019,2023" (bắt buộc nếu không có --manifest-in)')
    ap.add_argument("--format", default=None, choices=["parquet", "psv"],
                    help="bắt buộc nếu không có --manifest-in")
    ap.add_argument("--country", default=None, help="tiền tố mã trạm, ví dụ VM (Việt Nam)")
    ap.add_argument("--node", required=True, help="tên node ghi vào manifest")
    ap.add_argument("--max-files", type=int, default=None)
    ap.add_argument("--manifest-in", type=Path, default=None,
                    help="đọc danh sách file từ manifest thay vì liệt kê NOAA (không cần --years/--format)")
    ap.add_argument("--replication", type=int, default=None,
                    help="số bản sao cho file ghi vào HDFS (mặc định: theo cụm; E2/E3 dùng 1)")
    ap.add_argument("--workers", type=int, default=1,
                    help="số file xử lý song song (mặc định 1 = tuần tự); mạng chậm/chi phí cố định mỗi file lớn thì tăng (4)")
    ap.add_argument("--manifest", type=Path, default=None,
                    help="đường dẫn manifest ghi ra (mặc định results/manifests/<country|ALL>_<years>_<fmt>.csv; "
                         "với --manifest-in: results/manifests/ingested_<tên manifest bỏ 'ladder_'>.csv)")
    args = ap.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):  # stdout bị pipe trên Windows mặc định cp1252
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    node_env = os.environ.get("NODE_NAME")  # container nhận từ infra/compose/.env; chạy thường thì không có
    if node_env and node_env != args.node:
        ap.error(f"--node {args.node!r} nhưng máy này là NODE_NAME={node_env!r}: chạy nhầm máy "
                 f"(file sẽ nằm trên DataNode của {node_env})")
    if args.workers < 1:
        ap.error("--workers phải >= 1")
    if not args.manifest_in and (not args.years or not args.format):
        ap.error("cần --years và --format khi không có --manifest-in")
    if args.manifest_in:
        files = read_manifest(args.manifest_in)
        wrong = planned_nodes(args.manifest_in) - {args.node}
        if wrong:  # manifest kế hoạch của node khác (hoặc gõ nhầm --node): dừng trước khi ghi gì
            ap.error(f"--node {args.node!r} không khớp node trong {args.manifest_in}: {sorted(wrong)}")
    if args.manifest:
        out = args.manifest
    elif args.manifest_in:
        out = Path("results/manifests") / f"ingested_{args.manifest_in.stem.removeprefix('ladder_')}.csv"
    else:
        out = Path(f"results/manifests/{args.country or 'ALL'}_{args.years}_{args.format}.csv")
    try:  # mở manifest ghi ra TRƯỚC mọi việc liệt kê/tải: ingest nhiều giờ không được chết vì quyền ghi ở dòng cuối
        writer = ManifestWriter(out, args.node)
    except OSError as e:
        ap.error(f"không ghi được manifest {out}: {e}")
    try:
        if not args.manifest_in:
            files = [f for y in parse_years(args.years) for f in list_files(y, args.format, args.country)]
        if args.max_files is not None:
            files = files[: args.max_files]
        log.info("cần xử lý %d file (%s)", len(files),
                 args.manifest_in or f"{args.years}, {args.format}, {args.country or 'ALL'}")
        with tempfile.TemporaryDirectory(prefix="bdwf_ingest_") as tmp:
            report = ingest(files, HdfsCli(), http_download, Path(tmp), replication=args.replication,
                            on_result=writer.record, workers=args.workers)
    finally:
        writer.close()
    for f, err in report.failed:
        print(f"FAILED {f.key}: {err}", file=sys.stderr)
    print(f"manifest={out}")
    print(f"downloaded={len(report.downloaded)} skipped={len(report.skipped)} failed={len(report.failed)}")
    return 1 if report.failed else 0


if __name__ == "__main__":
    sys.exit(main())
