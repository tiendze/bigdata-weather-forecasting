"""Code nhóm viết (không thuộc thuml).

Producer phát lại lưới 3 giờ của tập Việt Nam vào Kafka như một luồng quan trắc (FR-SRV-3, X1).
- `iter_messages` / `warmup_messages`: hàm thuần pandas, tạo message theo thứ tự thời gian rồi theo trạm.
- `replay`: gửi message theo lịch tuyệt đối (1 mốc 3 giờ = `10800 / speedup` giây), gắn `sent_at` ngay trước khi gửi.
Không import pyspark; kafka-python chỉ được import lười trong `replay` khi không truyền producer.

Message (JSON UTF-8, key Kafka = station): `station`, `ts` (epoch giây UTC), 8 kênh (float hoặc null),
8 khóa `mask_<kênh>` (0/1), `warmup` (bool), `sent_at` (epoch giây, do `replay` gắn).
Dòng toàn null vẫn được gửi để job streaming giữ đúng lưới 3 giờ.

Chạy: python -m bdwf.streaming.producer --grid <thư mục Parquet> --bootstrap localhost:9092 --topic observations \
        --start "2024-01-01 00:00" --end "2024-01-02 00:00" --speedup 3600
"""
from __future__ import annotations

import argparse
import json
import time
from typing import Iterable, Iterator

import pandas as pd

from bdwf.common.channels import CHANNELS
from bdwf.common.splits import LOOKBACK
from bdwf.streaming.faults import SCENARIOS, apply_scenario

STEP_S = 10800  # một mốc 3 giờ
MASKS = [f"mask_{c}" for c in CHANNELS]
MESSAGE_KEYS = ("station", "ts", *CHANNELS, *MASKS, "warmup", "sent_at")
_EPOCH = pd.Timestamp("1970-01-01", tz="UTC")


def _utc(value) -> pd.Timestamp:
    ts = pd.Timestamp(value)
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def _rows(grid_df: pd.DataFrame, lo: pd.Timestamp, hi: pd.Timestamp, warmup: bool) -> Iterator[dict]:
    ts = pd.to_datetime(grid_df["ts"], utc=True)  # naive được coi là UTC
    df = grid_df.loc[(ts >= lo) & (ts <= hi)].copy()
    df["_epoch"] = (ts[df.index] - _EPOCH) // pd.Timedelta(seconds=1)
    df = df.sort_values(["_epoch", "station"], kind="stable")
    cols = {"station": df["station"].astype(str).tolist(), "ts": [int(v) for v in df["_epoch"].tolist()]}
    for c in CHANNELS:
        cols[c] = [None if v != v else float(v) for v in df[c].astype("float64").tolist()]
    for m in MASKS:
        cols[m] = [int(v) for v in df[m].tolist()]
    for i in range(len(df)):
        msg = {k: v[i] for k, v in cols.items()}
        msg["warmup"] = warmup
        yield msg


def iter_messages(grid_df: pd.DataFrame, start: str, end: str) -> Iterator[dict]:
    """Message của mọi dòng grid trong [start, end] (UTC, gồm hai đầu), theo ts rồi station; warmup=False."""
    return _rows(grid_df, _utc(start), _utc(end), False)


def warmup_messages(grid_df: pd.DataFrame, start: str, steps: int) -> Iterator[dict]:
    """Message của đúng `steps` mốc 3 giờ ngay trước `start` (nạp sẵn cửa sổ look-back); warmup=True."""
    t = _utc(start)
    step = pd.Timedelta(seconds=STEP_S)
    return _rows(grid_df, t - steps * step, t - step, True)


def replay(bootstrap: str, topic: str, messages: Iterable[dict], speedup: float, clock=time, producer=None, *,
           warmup_pause: float = 0.0) -> dict:
    """Gửi message vào Kafka. Warm-up gửi ngay; mốc thứ k không-warm-up gửi lúc t0 + k*10800/speedup (lịch tuyệt đối).
    Message của mốc cũ hơn (E7b, gửi sai thứ tự) đi ngay, không tính là mốc mới. `warmup_pause` (E7b): nghỉ ngần ấy giây
    giữa warm-up và mốc thật đầu tiên để warm-up không lẫn vào số đo.

    `sent_at` được gắn vào CHÍNH dict message truyền vào (sửa tại chỗ) ngay trước khi gửi. Producer do hàm tự tạo
    (không truyền `producer`) luôn được close, kể cả khi gửi lỗi giữa chừng."""
    if speedup <= 0:
        raise ValueError(f"speedup phải > 0, gặp {speedup}")
    own = producer is None
    if own:
        from kafka import KafkaProducer  # import lười: host/test không có kafka-python
        producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            value_serializer=lambda v: json.dumps(v, allow_nan=False).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"), acks=1, linger_ms=0)
    interval = STEP_S / speedup
    started = clock.time()
    total = warm = steps = 0
    t0 = cur_ts = first_ts = None
    max_lag = 0.0
    try:
        for msg in messages:
            if msg["warmup"]:
                warm += 1
            else:
                if cur_ts is None or msg["ts"] > cur_ts:
                    cur_ts = msg["ts"]
                    if t0 is None:
                        if warm and warmup_pause:
                            producer.flush()
                            clock.sleep(warmup_pause)
                        t0, first_ts = clock.time(), cur_ts
                    target = t0 + steps * interval
                    wait = target - clock.time()
                    if wait > 0:
                        clock.sleep(wait)
                    max_lag = max(max_lag, clock.time() - target)
                    steps += 1
            total += 1
            msg["sent_at"] = clock.time()
            producer.send(topic, key=msg["station"], value=msg)
        producer.flush()
    finally:
        if own:
            producer.close()        # KafkaProducer.close() cũng flush phần còn chờ
    return {"messages": total, "warmup_messages": warm, "steps": steps, "seconds": clock.time() - started,
            "speedup": speedup, "step_interval_s": interval, "max_lag_s": max_lag,
            "first_ts": first_ts, "last_ts": cur_ts}


def main(argv=None) -> dict:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--grid", required=True, help="thư mục Parquet grid cục bộ")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="observations")
    ap.add_argument("--start", required=True, help='"YYYY-MM-DD HH:MM" UTC')
    ap.add_argument("--end", required=True, help='"YYYY-MM-DD HH:MM" UTC (gồm cả đầu mút)')
    ap.add_argument("--speedup", type=float, required=True, help="1 mốc 3 giờ = 10800/speedup giây")
    ap.add_argument("--warmup-steps", type=int, default=LOOKBACK)
    ap.add_argument("--stations", type=int, default=None, help="chỉ N trạm đầu theo tên")
    ap.add_argument("--summary", default=None, help="ghi JSON tóm tắt vào đường dẫn này")
    ap.add_argument("--warmup-pause", type=float, default=0.0, help="E7b: giây nghỉ sau warm-up")
    ap.add_argument("--scenario", choices=SCENARIOS, default="clean", help="E7b: tạo lỗi có kiểm soát")
    a = ap.parse_args(argv)

    lo = _utc(a.start) - a.warmup_steps * pd.Timedelta(seconds=STEP_S)
    df = pd.read_parquet(a.grid, columns=["station", "ts", *CHANNELS, *MASKS])
    ts = pd.to_datetime(df["ts"], utc=True)
    df = df.loc[(ts >= lo) & (ts <= _utc(a.end))]
    if a.stations:
        df = df[df["station"].isin(sorted(df["station"].unique())[:a.stations])]
    msgs, faults = iter_messages(df, a.start, a.end), None
    if a.scenario != "clean":
        msgs, faults = apply_scenario(list(msgs), a.scenario)
    if a.warmup_steps:
        from itertools import chain
        msgs = chain(warmup_messages(df, a.start, a.warmup_steps), msgs)
    out = replay(a.bootstrap, a.topic, msgs, a.speedup, warmup_pause=a.warmup_pause)
    out.update(bootstrap=a.bootstrap, topic=a.topic, start=a.start, end=a.end,
               warmup_steps=a.warmup_steps, n_stations=int(df["station"].nunique()))
    if faults:
        out["faults"] = faults
    text = json.dumps(out, ensure_ascii=False, indent=2)
    print(text)
    if a.summary:
        with open(a.summary, "w", encoding="utf-8") as f:
            f.write(text + "\n")
    return out


if __name__ == "__main__":
    main()
