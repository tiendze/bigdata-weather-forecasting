"""Code nhóm viết (không thuộc thuml).

Test producer Kafka phát lại lưới 3 giờ (FR-SRV-3): thứ tự, định dạng message, pacing theo lịch tuyệt đối.
Chạy trên host không có pyspark/kafka: producer và đồng hồ đều là đồ giả.
"""
import json

import numpy as np
import pandas as pd
import pytest

from bdwf.common.channels import CHANNELS
from bdwf.streaming.producer import MESSAGE_KEYS, iter_messages, replay, warmup_messages

T0 = "2024-01-01 00:00"
EPOCH_T0 = 1704067200  # 2024-01-01 00:00 UTC


def make_grid(tz="UTC", n_steps=12, stations=("VM_B", "VM_A", "VM_C")):
    ts = pd.date_range("2023-12-31 12:00", periods=n_steps, freq="3h", tz=tz)
    rows = []
    for t in ts:
        for s in stations:
            row = {"station": s, "country": "VM", "ts": t}
            for i, c in enumerate(CHANNELS):
                row[c] = float(i)
                row["mask_" + c] = 1
            rows.append(row)
    df = pd.DataFrame(rows)
    # một ô NaN, một dòng toàn null (mask 0)
    df.loc[0, "temperature"] = np.nan
    df.loc[0, "mask_temperature"] = 0
    last = len(df) - 1
    for c in CHANNELS:
        df.loc[last, c] = np.nan
        df.loc[last, "mask_" + c] = 0
    return df


class FakeClock:
    def __init__(self, send_cost=0.0):
        self.now = 1000.0
        self.sleeps = []
        self.send_cost = send_cost

    def time(self):
        return self.now

    def sleep(self, s):
        self.sleeps.append(s)
        self.now += s


class FakeProducer:
    def __init__(self, clock=None):
        self.sent, self.clock, self.flushed = [], clock, False

    def send(self, topic, key, value):
        self.sent.append((topic, key, dict(value)))
        if self.clock:
            self.clock.now += self.clock.send_cost

    def flush(self):
        self.flushed = True


@pytest.mark.parametrize("tz", ["UTC", None])
def test_order_is_ts_then_station_and_range_is_inclusive(tz):
    msgs = list(iter_messages(make_grid(tz), T0, "2024-01-01 06:00"))
    assert [(m["ts"], m["station"]) for m in msgs] == [
        (EPOCH_T0 + dt, s) for dt in (0, 10800, 21600) for s in ("VM_A", "VM_B", "VM_C")]
    assert all(m["warmup"] is False for m in msgs)


def test_all_null_row_is_still_sent():
    msgs = list(iter_messages(make_grid(), "2024-01-01 21:00", "2024-01-01 21:00"))
    last = [m for m in msgs if m["station"] == "VM_C"][0]  # dòng cuối của grid giả là (mốc cuối, VM_C)
    assert all(last[c] is None for c in CHANNELS) and all(last["mask_" + c] == 0 for c in CHANNELS)


def test_message_has_all_keys_nan_is_none_and_json_safe():
    msgs = list(iter_messages(make_grid(), "2023-12-31 12:00", "2023-12-31 12:00"))
    first = next(m for m in msgs if m["station"] == "VM_B")
    assert first["temperature"] is None and first["mask_temperature"] == 0
    assert first["dew_point_temperature"] == 1.0
    for m in msgs:
        assert set(m) == set(MESSAGE_KEYS) - {"sent_at"}
        assert type(m["ts"]) is int and type(m["warmup"]) is bool and type(m["mask_pressure"]) is int
        assert all(v is None or type(v) is float for v in (m[c] for c in CHANNELS))
        json.dumps(m, allow_nan=False)
    assert len(MESSAGE_KEYS) == 2 + 8 + 8 + 2


def test_warmup_messages_are_the_steps_before_start():
    msgs = list(warmup_messages(make_grid(), T0, 2))
    assert [m["ts"] for m in msgs] == [EPOCH_T0 - 21600] * 3 + [EPOCH_T0 - 10800] * 3
    assert all(m["warmup"] is True for m in msgs)


def run(speedup, send_cost=0.0, steps=3):
    grid = make_grid()
    msgs = list(warmup_messages(grid, T0, 2)) + list(iter_messages(grid, T0, f"2024-01-01 {3 * (steps - 1):02d}:00"))
    clock = FakeClock(send_cost)
    prod = FakeProducer(clock)
    out = replay("unused", "observations", msgs, speedup, clock=clock, producer=prod)
    return out, prod, clock


def test_pacing_speedup_3600_is_3_seconds_per_step_and_warmup_does_not_sleep():
    out, prod, clock = run(3600)
    warm = [m for _, _, m in prod.sent if m["warmup"]]
    live = [m for _, _, m in prod.sent if not m["warmup"]]
    assert len(warm) == 6 and all(m["sent_at"] == 1000.0 for m in warm)
    firsts = [live[i]["sent_at"] for i in (0, 3, 6)]
    assert firsts == [1000.0, 1003.0, 1006.0]
    assert [m["sent_at"] for m in live[:3]] == [1000.0] * 3  # cùng mốc gửi liền nhau
    assert clock.sleeps == [3.0, 3.0]
    assert out["max_lag_s"] == 0.0


def test_schedule_is_absolute_and_lag_is_reported_when_send_is_slow():
    out, prod, clock = run(3600, send_cost=1.0)  # 3 message/mốc x 1 s = 3 s: đúng bằng khoảng lịch
    live = [m for _, _, m in prod.sent if not m["warmup"]]
    assert [live[i]["sent_at"] - live[0]["sent_at"] for i in (0, 3, 6)] == [0.0, 3.0, 6.0]  # không trôi
    out2, prod2, _ = run(3600, send_cost=2.0)  # chậm hơn lịch -> trễ tích lũy
    assert out2["max_lag_s"] > 0
    assert out["max_lag_s"] == 0.0


def test_replay_summary_and_flush():
    out, prod, clock = run(3600)
    assert prod.flushed
    assert out["messages"] == 15 and out["warmup_messages"] == 6 and out["steps"] == 3
    assert out["step_interval_s"] == 3.0 and out["speedup"] == 3600
    assert out["first_ts"] == EPOCH_T0 and out["last_ts"] == EPOCH_T0 + 2 * 10800
    assert out["seconds"] == 6.0
    assert all(t == "observations" and k == m["station"] for t, k, m in prod.sent)


def test_replay_without_live_messages_has_none_timestamps():
    out = replay("x", "t", [], 1.0, clock=FakeClock(), producer=FakeProducer())
    assert out["steps"] == 0 and out["first_ts"] is None and out["last_ts"] is None


def test_own_producer_is_closed_when_send_fails(monkeypatch):
    """replay tự tạo KafkaProducer: lỗi giữa chừng vẫn phải close (try/finally); sent_at gắn vào chính dict truyền vào."""
    import sys
    import types

    made = []

    class Boom(FakeProducer):
        def __init__(self, **kw):
            super().__init__()
            self.closed = False
            made.append(self)

        def send(self, topic, key, value):
            if self.sent:
                raise RuntimeError("broker mất kết nối")
            super().send(topic, key, value)

        def close(self):
            self.closed = True

    monkeypatch.setitem(sys.modules, "kafka", types.SimpleNamespace(KafkaProducer=Boom))
    msgs = list(iter_messages(make_grid(), T0, T0))
    with pytest.raises(RuntimeError, match="broker"):
        replay("x", "t", msgs, 3600.0, clock=FakeClock())
    assert made[0].closed
    assert "sent_at" in msgs[0]


@pytest.mark.parametrize("speedup", [0, -1])
def test_non_positive_speedup_raises(speedup):
    with pytest.raises(ValueError):
        replay("x", "t", [], speedup, clock=FakeClock(), producer=FakeProducer())
