"""Code nhóm viết (không thuộc thuml).

Chạy lặp một thí nghiệm hệ thống (FR-EXP-3, FR-EXP-4): 1 lần đầu ghi riêng + n lần đo,
mỗi lần ghi thời điểm bắt đầu/kết thúc UTC (để cắt khoảng trong CSV của `bdwf.common.monitor`).
"""
from __future__ import annotations

from typing import Callable

from bdwf.common.monitor import now_utc_iso
from bdwf.common.stats import summarize_runs
from bdwf.common.timing import Timer


def _is_number(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def run_repeated(fn: Callable[[], dict], n_measured: int = 3, *,
                 stop_after_first: Callable[[dict], bool] | None = None) -> dict:
    """Gọi `fn` đúng `n_measured + 1` lần (lần 1 là lần đầu, ghi riêng).

    `n_measured < 3` thì ném ValueError ngay, trước khi gọi `fn`.
    Mỗi lần ghi {"start_utc", "end_utc", "seconds" (thời gian thực do runner đo), "metrics": dict của fn}.
    Trả {"first_run": bản ghi lần 1, "runs": bản ghi các lần 2..n+1,
    "summary": {tên: summarize_runs([lần đầu, *các lần đo])}}.
    summary gồm "seconds" và mỗi metric là int/float (không tính bool) ở TẤT CẢ các lần; metric
    thiếu hoặc không phải số ở bất kỳ lần nào (ví dụ "status": "oom") thì không được tóm tắt
    nhưng vẫn nằm trong "metrics" của từng lần.

    `stop_after_first(bản ghi lần 1)` (tùy chọn, E5 --max-first-run-s): trả True thì dừng ngay sau lần 1, trả
    {"first_run": bản ghi lần 1, "runs": [], "summary": {}, "stopped_after_first": True}. Không truyền (hoặc trả False)
    thì y như cũ và kết quả không có khóa "stopped_after_first".
    """
    if n_measured < 3:
        raise ValueError("n_measured phải >= 3 (summarize_runs cần 1 lần đầu + >= 3 lần đo)")
    records = []
    for _ in range(n_measured + 1):
        start = now_utc_iso()
        with Timer() as t:
            metrics = fn()
        records.append({"start_utc": start, "end_utc": now_utc_iso(),
                        "seconds": t.seconds, "metrics": metrics})
        if len(records) == 1 and stop_after_first is not None and stop_after_first(records[0]):
            return {"first_run": records[0], "runs": [], "summary": {}, "stopped_after_first": True}

    summary = {}
    for name in records[0]["metrics"]:
        vals = [r["metrics"].get(name) for r in records]
        if all(_is_number(v) for v in vals):
            summary[name] = summarize_runs([float(v) for v in vals])
    summary["seconds"] = summarize_runs([r["seconds"] for r in records])
    return {"first_run": records[0], "runs": records[1:], "summary": summary}
