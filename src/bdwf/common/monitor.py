"""Code nhóm viết (không thuộc thuml).

Bộ đo CPU/RAM/mạng/đĩa của một node bằng psutil (FR-EXP-2, FR-EXP-4):
- `sample_once`: một mẫu đo.
- `sample_forever`: ghi mẫu đo nối tiếp vào CSV theo chu kỳ (chạy làm service `monitor` trong container).
- `summarize_interval`: tóm tắt các mẫu rơi vào một khoảng thời gian của một lần chạy thí nghiệm.

Chạy: `python -m bdwf.common.monitor --node node-1 --out /logs/monitor/node-1.csv [--interval 1.0]`.

Quy ước:
- `ts_utc`: ISO 8601 UTC, độ chính xác mili giây, đuôi "Z" (ví dụ 2026-11-16T08:00:01.250Z).
  So sánh thời điểm bằng cách parse, không so chuỗi.
- Bộ nhớ tính bằng GB = byte / 1e9. Mạng/đĩa tính bằng MB = byte / 1e6.
- `net_*_mb`, `disk_*_mb` là bộ đếm TÍCH LŨY từ lúc máy khởi động; lượng dùng trong một khoảng là
  hiệu giá trị mẫu cuối và mẫu đầu (xem `summarize_interval`). Máy không cung cấp bộ đếm thì ghi nan.
- `cpu_per_core` trong CSV là một cột, các giá trị cách nhau bằng ";".
"""
from __future__ import annotations

import argparse
import csv
import math
import signal
import time
from datetime import datetime, timezone
from pathlib import Path

import psutil

COLUMNS = ["ts_utc", "node", "cpu_pct", "cpu_per_core", "mem_used_gb", "mem_total_gb",
           "net_sent_mb", "net_recv_mb", "disk_read_mb", "disk_write_mb"]


def now_utc_iso() -> str:
    """Thời điểm hiện tại, ISO 8601 UTC, mili giây, đuôi Z."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def parse_utc(ts: str) -> datetime:
    """Parse chuỗi ISO 8601 (đuôi Z hoặc offset; thiếu múi giờ thì coi là UTC) thành datetime có múi giờ."""
    t = ts.strip()
    if t.endswith("Z"):
        t = t[:-1] + "+00:00"
    dt = datetime.fromisoformat(t)
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def sample_once(node: str) -> dict:
    """Một mẫu đo. Lưu ý: `psutil.cpu_percent(interval=None)` đo từ lần gọi trước và trả 0.0 ở lần
    gọi đầu tiên của tiến trình; muốn số có nghĩa thì gọi một lần "mồi" trước (sample_forever đã làm).
    """
    mem = psutil.virtual_memory()
    net = psutil.net_io_counters()
    try:
        disk = psutil.disk_io_counters()
    except Exception:  # một số môi trường không có /proc/diskstats
        disk = None
    nan = float("nan")
    per_core = [float(x) for x in psutil.cpu_percent(interval=None, percpu=True)]
    return {
        "ts_utc": now_utc_iso(),
        "node": node,
        "cpu_pct": float(psutil.cpu_percent(interval=None)),
        "cpu_per_core": per_core,
        "mem_used_gb": mem.used / 1e9,
        "mem_total_gb": mem.total / 1e9,
        "net_sent_mb": net.bytes_sent / 1e6 if net else nan,
        "net_recv_mb": net.bytes_recv / 1e6 if net else nan,
        "disk_read_mb": disk.read_bytes / 1e6 if disk else nan,
        "disk_write_mb": disk.write_bytes / 1e6 if disk else nan,
    }


def sample_forever(out_csv: str | Path, interval_s: float = 1.0, node: str = "",
                   *, max_samples: int | None = None) -> None:
    """Ghi mẫu đo nối tiếp vào `out_csv` mỗi `interval_s` giây.

    Header chỉ ghi khi file chưa có/rỗng; mỗi dòng được flush ngay nên bị kill chỉ mất tối đa một dòng.
    Thoát sạch khi nhận KeyboardInterrupt (main() đổi SIGTERM thành KeyboardInterrupt). `max_samples`
    (mặc định None = chạy mãi) chỉ để test.
    """
    out = Path(out_csv)
    out.parent.mkdir(parents=True, exist_ok=True)
    new_file = not out.exists() or out.stat().st_size == 0
    torn_tail = False
    if not new_file:
        with open(out, "rb") as rf:  # lần chạy trước bị kill giữa dòng thì dòng cuối thiếu xuống dòng
            rf.seek(-1, 2)
            torn_tail = rf.read(1) != b"\n"
    psutil.cpu_percent(interval=None)  # mồi: lần gọi đầu luôn trả 0.0
    psutil.cpu_percent(interval=None, percpu=True)
    n = 0
    with open(out, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if torn_tail:
            f.write("\n")  #tách dòng cụt khỏi dòng mới; dòng cụt sẽ bị summarize_interval bỏ qua
        if new_file:
            w.writerow(COLUMNS)
            f.flush()
        try:
            while max_samples is None or n < max_samples:
                s = sample_once(node)
                s["cpu_per_core"] = ";".join(f"{x:.1f}" for x in s["cpu_per_core"])
                w.writerow([s[c] for c in COLUMNS])
                f.flush()
                n += 1
                if max_samples is not None and n >= max_samples:
                    break
                time.sleep(interval_s)
        except KeyboardInterrupt:
            pass


def _parse_row(row: list[str]) -> tuple[datetime, dict] | None:
    """Dòng CSV hợp lệ -> (thời điểm, dict theo COLUMNS); dòng cụt/dính/trường hỏng -> None."""
    if len(row) != len(COLUMNS):
        return None
    r = dict(zip(COLUMNS, row))
    try:
        t = parse_utc(r["ts_utc"])
        for c in COLUMNS[2:]:
            if c != "cpu_per_core":
                float(r[c])
    except ValueError:
        return None
    return t, r


def summarize_interval(monitor_csv: Path, start_utc: str, end_utc: str) -> dict:
    """Tóm tắt các mẫu có `start_utc <= ts_utc <= end_utc` (cả hai đầu gồm).

    Trả: n_samples; n_skipped_rows; cpu_pct_mean, cpu_pct_max; mem_used_gb_max; net_sent_mb,
    net_recv_mb, disk_read_mb, disk_write_mb = giá trị ở mẫu cuối trừ giá trị ở mẫu đầu trong khoảng
    (bộ đếm tích lũy).
    - Dòng sai số trường, ts hoặc trường số không parse được (ví dụ dòng cụt sau khi kill) bị bỏ qua;
      số dòng bỏ qua trong cả file được trả ở n_skipped_rows.
    - Khoảng không có mẫu hợp lệ nào thì ném ValueError, không trả số 0 bịa ra.
    - Dưới 2 mẫu, hoặc hiệu âm (bộ đếm bị đặt lại do khởi động lại máy/WSL) thì lượng net/disk
      tương ứng là nan, vì không có số đo đáng tin.
    """
    t0, t1 = parse_utc(start_utc), parse_utc(end_utc)
    rows = []
    skipped = 0
    with open(monitor_csv, newline="", encoding="utf-8") as f:
        for raw in csv.reader(f):
            if not raw or raw == COLUMNS:
                continue
            parsed = _parse_row(raw)
            if parsed is None:
                skipped += 1
            elif t0 <= parsed[0] <= t1:
                rows.append(parsed)
    if not rows:
        raise ValueError(f"không có mẫu đo hợp lệ nào trong [{start_utc}, {end_utc}] của {monitor_csv}")
    rows.sort(key=lambda x: x[0])
    cpu = [float(r["cpu_pct"]) for _, r in rows]
    first, last = rows[0][1], rows[-1][1]

    def delta(col: str) -> float:
        if len(rows) < 2:
            return float("nan")
        d = float(last[col]) - float(first[col])
        return d if d >= 0 else float("nan")

    return {
        "n_samples": len(rows),
        "n_skipped_rows": skipped,
        "cpu_pct_mean": math.fsum(cpu) / len(cpu),
        "cpu_pct_max": max(cpu),
        "mem_used_gb_max": max(float(r["mem_used_gb"]) for _, r in rows),
        "net_sent_mb": delta("net_sent_mb"),
        "net_recv_mb": delta("net_recv_mb"),
        "disk_read_mb": delta("disk_read_mb"),
        "disk_write_mb": delta("disk_write_mb"),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="Ghi CPU/RAM/mạng/đĩa của node vào CSV theo chu kỳ.")
    ap.add_argument("--node", required=True, help="tên node, ví dụ node-1")
    ap.add_argument("--out", required=True, help="file CSV đầu ra (ghi nối tiếp)")
    ap.add_argument("--interval", type=float, default=1.0, help="chu kỳ lấy mẫu, giây")
    a = ap.parse_args()

    def _stop(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _stop)  # docker stop
    sample_forever(a.out, a.interval, a.node)


if __name__ == "__main__":
    main()
