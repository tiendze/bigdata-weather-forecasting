"""Code nhóm viết (không thuộc thuml).

State toàn mạng cho E7b: ghép bản tin của S trạm theo mốc 3 giờ, giữ 96 mốc LIÊN TIẾP đã chốt và phát một cửa sổ
(96, S x 8) mỗi mốc mới. Một khóa state duy nhất ("network") vì Main Proposed cần đủ trạm trong cùng một mẫu.

Chính sách:
- Mốc chốt theo đúng thứ tự thời gian, khi đủ S trạm hoặc đã chờ quá `timeout_ms` (tính từ lúc job thấy bản tin đầu tiên
  của mốc đó hoặc của mốc sau nó; đồng hồ là processing time của micro-batch, Spark lưu trong checkpoint nên chạy lại
  cho cùng kết quả). Chốt thiếu trạm: các ô của trạm đó coi là thiếu.
- Trùng (cùng trạm, cùng mốc): giữ bản gửi trước, đếm `n_dup`. Tới sau khi mốc đã chốt: bỏ, đếm `n_late`. Sai thứ tự mà
  mốc chưa chốt: vẫn nhận. Trạm lạ hoặc lệch lưới 3 giờ: bỏ, đếm `n_invalid`.
- Ô thiếu = 0 sau z-score (trung bình train). Khoảng thiếu <= 2 mốc chỉ được nội suy tuyến tính SAU KHI giá trị thật phía
  sau đã tới, nên cửa sổ phát tại mốc T không chứa thông tin của mốc > T. Giá trị nội suy sẵn trong lưới phát lại
  (mask = 0) phải bị bỏ từ lúc đọc bản tin (`network_stream_job.parse_network_messages`).
- Mất liên lạc toàn mạng dài hơn cả cửa sổ: bắt đầu lại cửa sổ mới.

Không import pyspark (test chạy trên host).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable, Iterator

import numpy as np
import pandas as pd

from bdwf.common.channels import CHANNELS
from bdwf.streaming.producer import STEP_S
from bdwf.streaming.state import _epoch_to_datetime, station_mean_std

K = len(CHANNELS)
MAX_GAP = 2                     # như meta.json của tập Việt Nam (PD-7)
COUNTERS = ("n_dup", "n_late", "n_incomplete", "n_invalid")
NETWORK_STATE_SCHEMA = ("next_ts bigint, x array<float>, present array<bigint>, gap array<int>, "
                        "p_ts array<bigint>, p_station array<int>, p_z array<float>, p_sent array<double>, "
                        "p_warm array<boolean>, p_seen array<bigint>, " + ", ".join(f"{c} bigint" for c in COUNTERS))
# sent_at: bản tin TỚI CUỐI của mốc; n_missing_stations: của mốc cuối cửa sổ; các bộ đếm COUNTERS: cộng dồn
NETWORK_WINDOW_SCHEMA = ("t_start timestamp, ts_last timestamp, x array<float>, sent_at double, warmup boolean, "
                         "n_missing_stations int, " + ", ".join(f"{c} bigint" for c in COUNTERS))


@dataclass
class NetworkState:
    n_stations: int
    lookback: int
    next_ts: int = 0                                                 # mốc kế tiếp cần chốt; 0 = chưa chốt mốc nào
    x: np.ndarray = None                                             # (<= lookback, S*K) float32, ô thiếu = 0
    present: list[int] = field(default_factory=list)                 # mỗi mốc đã chốt: bit s = trạm s có bản tin
    gap: np.ndarray = None                                           # (S*K,) số mốc thiếu liên tiếp ở cuối mỗi token
    pending: dict[int, dict[int, tuple]] = field(default_factory=dict)  # ts -> {trạm: (z, sent_at, warmup)}
    seen: dict[int, int] = field(default_factory=dict)               # ts -> lúc job thấy mốc lần đầu (ms)
    counts: dict[str, int] = field(default_factory=lambda: dict.fromkeys(COUNTERS, 0))

    def __post_init__(self):
        if self.x is None:
            self._clear()

    def _clear(self) -> None:
        width = self.n_stations * K
        self.x, self.present = np.empty((0, width), dtype=np.float32), []
        self.gap = np.full(width, MAX_GAP + 1)                       # chưa có giá trị thật nào bên trái: không nội suy

    def add(self, station: int, ts: int, z: np.ndarray, sent_at: float, warmup: bool, now_ms: int) -> None:
        """Xếp một bản tin vào mốc đang chờ, hoặc đếm nó là trùng / trễ / không hợp lệ."""
        if station < 0 or ts % STEP_S:
            self.counts["n_invalid"] += 1
        elif ts < self.next_ts:
            i = len(self.present) - (self.next_ts - ts) // STEP_S
            known = i >= 0 and self.present[i] >> station & 1
            self.counts["n_dup" if known else "n_late"] += 1
        elif station in self.pending.get(ts, ()):
            self.counts["n_dup"] += 1
        else:
            self.pending.setdefault(ts, {})[station] = (z, sent_at, warmup)
            self.seen.setdefault(ts, now_ms)

    def close_ready(self, now_ms: int, timeout_ms: int) -> list[dict]:
        """Chốt lần lượt các mốc đủ trạm hoặc hết hạn chờ; trả các cửa sổ phát ra."""
        windows = []
        while self.pending:
            ts = self.next_ts or min(self.pending)
            if len(self.pending.get(ts, ())) < self.n_stations:
                if now_ms - min(self.seen.values()) < timeout_ms:
                    break
                if min(self.pending) - ts > self.lookback * STEP_S:
                    self._clear()
                    self.next_ts = min(self.pending)
                    continue
                self.counts["n_incomplete"] += 1
            window = self._close(ts)
            if window:
                windows.append(window)
        return windows

    def _close(self, ts: int) -> dict | None:
        rows = self.pending.pop(ts, {})
        self.seen.pop(ts, None)
        row = np.full((self.n_stations, K), np.nan, dtype=np.float32)
        for station, (z, _, _) in rows.items():
            row[station] = z
        row = row.reshape(-1)
        observed = ~np.isnan(row)
        for c in np.flatnonzero(observed & (self.gap >= 1) & (self.gap <= MAX_GAP)):
            g = int(self.gap[c])
            left = self.x[-g - 1, c]
            self.x[-g:, c] = left + (row[c] - left) * np.arange(1, g + 1) / (g + 1)
        self.gap = np.where(observed, 0, np.minimum(self.gap + 1, MAX_GAP + 1))
        self.x = np.concatenate([self.x, np.nan_to_num(row, nan=0.0)[None]])[-self.lookback:]
        self.present = [*self.present, sum(1 << s for s in rows)][-self.lookback:]
        self.next_ts = ts + STEP_S
        if len(self.x) < self.lookback:
            return None
        return {"t_start": ts - (self.lookback - 1) * STEP_S, "ts_last": ts, "x": self.x.reshape(-1).copy(),
                "sent_at": max((sent for _, sent, _ in rows.values()), default=np.nan),
                "warmup": any(warm for _, _, warm in rows.values()),
                "n_missing_stations": self.n_stations - len(rows), **self.counts}

    def to_tuple(self) -> tuple:
        """Giá trị Python thuần theo `NETWORK_STATE_SCHEMA` (state được pickle sang JVM)."""
        flat = [(ts, s, *v) for ts, rows in self.pending.items() for s, v in rows.items()]
        return (int(self.next_ts), self.x.reshape(-1).tolist(), self.present, self.gap.tolist(),
                [f[0] for f in flat], [f[1] for f in flat], [float(v) for f in flat for v in f[2]],
                [float(f[3]) for f in flat], [bool(f[4]) for f in flat], [int(self.seen[f[0]]) for f in flat],
                *(int(self.counts[c]) for c in COUNTERS))

    @classmethod
    def from_tuple(cls, value: tuple, n_stations: int, lookback: int) -> NetworkState:
        next_ts, x, present, gap, p_ts, p_station, p_z, p_sent, p_warm, p_seen, *counts = value
        state = cls(n_stations, lookback, next_ts, np.array(x, dtype=np.float32).reshape(-1, n_stations * K),
                    list(present), np.array(gap), counts=dict(zip(COUNTERS, counts)))
        z = np.array(p_z, dtype=np.float32).reshape(-1, K)
        for i, ts in enumerate(p_ts):
            state.pending.setdefault(ts, {})[p_station[i]] = (z[i], p_sent[i], p_warm[i])
            state.seen[ts] = p_seen[i]
        return state


def network_windows_frame(windows: list[dict]) -> pd.DataFrame:
    """Các cửa sổ -> DataFrame theo `NETWORK_WINDOW_SCHEMA` (rỗng vẫn đủ cột, đúng kiểu)."""
    def col(key, dtype):
        return np.array([w[key] for w in windows], dtype=dtype)

    return pd.DataFrame({"t_start": _epoch_to_datetime([w["t_start"] for w in windows]),
                         "ts_last": _epoch_to_datetime([w["ts_last"] for w in windows]),
                         "x": pd.Series([w["x"] for w in windows], dtype=object),
                         "sent_at": col("sent_at", np.float64), "warmup": col("warmup", bool),
                         "n_missing_stations": col("n_missing_stations", np.int32),
                         **{c: col(c, np.int64) for c in COUNTERS}})


def update_network_state(key: tuple, pdf_iter: Iterable[pd.DataFrame], state, *, stations: list[str], stats: dict,
                         lookback: int, timeout_ms: int) -> Iterator[pd.DataFrame]:
    """Hàm cho `applyInPandasWithState` (ProcessingTimeTimeout). `stations` theo thứ tự token của checkpoint; kênh theo
    `CHANNELS`; z-score theo `stats`. Được gọi khi có bản tin mới hoặc khi hết hạn chờ (không có bản tin)."""
    net = (NetworkState.from_tuple(state.get, len(stations), lookback) if state.exists
           else NetworkState(len(stations), lookback))
    now_ms = state.getCurrentProcessingTimeMs()
    frames = [pdf for pdf in pdf_iter if len(pdf)]
    if frames:
        new = pd.concat(frames, ignore_index=True).sort_values("sent_at", kind="stable")
        index = new["station"].map({s: i for i, s in enumerate(stations)}).fillna(-1).astype(int).to_numpy()
        mean, std = (np.stack(v) for v in zip(*(station_mean_std(stats, s) for s in stations)))
        z = ((new[list(CHANNELS)].astype("float64").to_numpy() - mean[index]) / std[index]).astype(np.float32)
        for row in zip(index.tolist(), new["ts"].tolist(), z, new["sent_at"].tolist(), new["warmup"].tolist()):
            net.add(*row, now_ms)
    windows = net.close_ready(now_ms, timeout_ms)
    state.update(net.to_tuple())
    if net.pending:
        state.setTimeoutDuration(max(1, min(net.seen.values()) + timeout_ms - now_ms))
    yield network_windows_frame(windows)
