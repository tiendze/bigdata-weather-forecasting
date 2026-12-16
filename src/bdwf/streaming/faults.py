"""Code nhóm viết (không thuộc thuml).

Tạo lỗi có kiểm soát cho luồng phát lại (E7b): cứ `EVERY` mốc thật chọn một trạm rồi nhân đôi, hoãn hoặc bỏ bản tin của nó.
Không ngẫu nhiên, nên biết trước kết quả đúng. Không đụng tới bản tin warm-up.
"""
from __future__ import annotations

from itertools import groupby

SCENARIOS = ("clean", "duplicate", "out_of_order", "missing", "late")
EVERY = 5           # một mốc lỗi mỗi 5 mốc
LATE_STEPS = 15     # "late": gửi sau 15 mốc (3.600x: 45 giây), đủ lâu để mốc đã chốt dù có micro-batch chậm


def apply_scenario(messages: list[dict], scenario: str) -> tuple[list[dict], dict]:
    """Bản tin thật (đã sắp theo ts, trạm) -> (danh sách theo thứ tự gửi mới, mô tả lỗi).

    - duplicate: gửi lại bản tin ngay sau bản gốc và thêm lần nữa ở mốc kế tiếp.
    - out_of_order: đảo thứ tự trạm trong mọi mốc; bản tin được chọn gửi sau mốc kế tiếp (vẫn trong hạn chờ).
    - missing: không gửi. late: gửi sau `LATE_STEPS` mốc, khi mốc của nó đã chốt.
    Mô tả: `lost` = [[trạm, ts], ...] các bản tin job không dùng được, `n_dup`, `n_late` = số đếm job phải báo."""
    if scenario not in SCENARIOS:
        raise ValueError(f"scenario phải thuộc {SCENARIOS}, nhận {scenario!r}")
    steps = [list(g) for _, g in groupby(messages, key=lambda m: m["ts"])]
    info = {"scenario": scenario, "lost": [], "n_dup": 0, "n_late": 0}
    if scenario == "clean":
        return messages, info
    out = [list(reversed(s)) if scenario == "out_of_order" else list(s) for s in steps]
    for i in range(2, len(steps) - LATE_STEPS, EVERY):
        msg = steps[i][i % len(steps[i])]
        if scenario == "duplicate":
            out[i].append(dict(msg))
            out[i + 1].append(dict(msg))
            info["n_dup"] += 2
            continue
        out[i].remove(msg)
        if scenario == "out_of_order":
            out[i + 1].append(msg)
        else:
            info["lost"].append([msg["station"], msg["ts"]])
            if scenario == "late":
                out[i + LATE_STEPS].append(msg)
                info["n_late"] += 1
    return [m for step in out for m in step], info
