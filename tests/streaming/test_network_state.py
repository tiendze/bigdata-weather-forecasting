"""Code nhóm viết (không thuộc thuml).

Test state toàn mạng E7b trên host (không pyspark): ghép trạm, cửa sổ 96 mốc liên tiếp, thiếu / trùng / sai thứ tự /
timeout, không dùng dữ liệu tương lai, khôi phục từ state đã lưu. Tham chiếu là `batch_windows` (dựng thẳng từ mảng).
"""
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from bdwf.common.channels import CHANNELS
from bdwf.experiments.e7b_stream import WARMUP_STEPS, batch_windows, refill
from bdwf.streaming.faults import apply_scenario
from bdwf.streaming.network_state import COUNTERS, NETWORK_STATE_SCHEMA, update_network_state
from bdwf.streaming.producer import STEP_S, iter_messages, warmup_messages

L, K = 96, len(CHANNELS)
STATIONS = ["VMS2", "VMS1", "VMS3"]             # cố ý khác thứ tự chữ cái: thứ tự token phải theo checkpoint
N = 150
TIMEOUT = 15_000
T0 = pd.Timestamp("2023-12-20")


class FakeState:
    """Phần GroupState mà hàm state dùng; `update` chỉ nhận giá trị Python thuần như khi pickle sang JVM."""

    def __init__(self):
        self.value, self.now, self.timeout = None, 0, None

    exists = property(lambda self: self.value is not None)
    get = property(lambda self: self.value)

    def getCurrentProcessingTimeMs(self):
        return self.now

    def setTimeoutDuration(self, ms):
        assert type(ms) is int and ms > 0
        self.timeout = ms

    def update(self, value):
        assert len(value) == len(NETWORK_STATE_SCHEMA.split(","))
        for v in value:
            assert type(v) in (int, list) and all(type(i) in (int, float, bool) for i in (v if type(v) is list else []))
        self.value, self.timeout = value, None


def make_data(seed=0):
    """Lưới như Phase 3: giá trị thật có mask 1, khoảng thiếu <= 2 đã nội suy (mask 0), thiếu dài = NaN."""
    rng = np.random.default_rng(seed)
    width = len(STATIONS) * K
    raw = rng.normal(size=(N, width)) * 4 + 20
    mask = (rng.random((N, width)) > 0.15).astype(np.float32)
    mask[110:120, 3] = 0
    stats = {f"{s}__{c}": {"mean": 15 + i * 0.3, "std": 2 + i * 0.1}
             for i, (s, c) in enumerate((s, c) for s in STATIONS for c in CHANNELS)}
    mean = np.array([v["mean"] for v in stats.values()])
    std = np.array([v["std"] for v in stats.values()])
    ts = pd.date_range(T0, periods=N, freq="3h")
    z = refill(((raw - mean) / std).astype(np.float32), mask)
    grid_values = np.where((z != 0) | (mask > 0), z * std + mean, np.nan)
    grid = pd.concat([pd.DataFrame({"station": s, "ts": ts,
                                    **{c: grid_values[:, i * K + j] for j, c in enumerate(CHANNELS)},
                                    **{f"mask_{c}": mask[:, i * K + j].astype(int) for j, c in enumerate(CHANNELS)}})
                      for i, s in enumerate(STATIONS)], ignore_index=True)
    return grid, stats, SimpleNamespace(values=z, mask=mask, ts=ts, stations=STATIONS)


GRID, STATS, ARR = make_data()
LIVE0 = WARMUP_STEPS


def messages(scenario="clean"):
    start, end = (str(GRID["ts"].iloc[i]) for i in (LIVE0, N - 1))
    live, info = apply_scenario(list(iter_messages(GRID, start, end)), scenario)
    out = [dict(m) for m in [*warmup_messages(GRID, start, WARMUP_STEPS), *live]]
    for i, m in enumerate(out):
        m["sent_at"] = float(i)
    return out, info


def frame(batch):
    """Như parse_network_messages: ô có mask = 0 thành null."""
    df = pd.DataFrame(batch)
    for c in CHANNELS:
        df[c] = df[c].astype(float).where(df[f"mask_{c}"] == 1)
    return df[["station", "ts", *CHANNELS, "sent_at", "warmup"]]


def feed(state, batch, now=0):
    state.now = now
    frames = iter([frame(batch)] if batch else [])
    return pd.concat(update_network_state(("network",), frames, state, stations=STATIONS, stats=STATS, lookback=L,
                                          timeout_ms=TIMEOUT))


def run(batches, step_ms=3000):
    state = FakeState()
    outs = [feed(state, b, i * step_ms) for i, b in enumerate(batches)]
    return pd.concat(outs, ignore_index=True), state


def chunks(msgs, size):
    return [msgs[i:i + size] for i in range(0, len(msgs), size)]


def assert_equals_batch(got, lost=()):
    live = got[~got["warmup"]].reset_index(drop=True)
    assert live["ts_last"].tolist() == ARR.ts[LIVE0:].tolist()                 # đủ, đúng thứ tự, không trùng
    assert (live["ts_last"] - live["t_start"] == pd.Timedelta(hours=3 * (L - 1))).all()
    want = batch_windows(ARR, np.arange(LIVE0, N), tuple(map(tuple, lost)))
    np.testing.assert_allclose(np.stack(live["x"]).reshape(want.shape), want, atol=2e-6)


@pytest.mark.parametrize("size", [1, 7, 66, 10_000])
def test_clean_stream_equals_batch_windows_for_any_batching(size):
    msgs, _ = messages()
    got, state = run(chunks(msgs, size), step_ms=1)
    assert_equals_batch(got)
    assert got["warmup"].sum() == WARMUP_STEPS - L + 1
    assert got.iloc[-1][list(COUNTERS)].tolist() == [0, 0, 0, 0] and (got["n_missing_stations"] == 0).all()
    assert state.timeout is None                                               # không còn gì chờ
    first = got.iloc[0]
    assert first["sent_at"] == max(m["sent_at"] for m in msgs[:L * len(STATIONS)])


@pytest.mark.parametrize("scenario", ["duplicate", "out_of_order", "missing", "late"])
def test_fault_scenarios(scenario):
    msgs, info = messages(scenario)
    warm = WARMUP_STEPS * len(STATIONS)
    got, _ = run([msgs[:warm], *chunks(msgs[warm:], len(STATIONS))])           # ~1 mốc mỗi 3 giây; hạn chờ 5 mốc
    assert_equals_batch(got, info["lost"])
    n_lost_steps = len({t for _, t in info["lost"]})
    assert got.iloc[-1][list(COUNTERS)].tolist() == [info["n_dup"], info["n_late"], n_lost_steps, 0]
    assert (got["n_missing_stations"] == 1).sum() == n_lost_steps
    assert (scenario in ("missing", "late")) == (n_lost_steps > 0)


def test_future_anchor_is_not_used_until_it_arrives():
    """Thay giá trị tương lai không được làm đổi cửa sổ đã phát trước đó."""
    msgs, _ = messages()
    cut = ARR.ts[130].value // 10**9
    other = [dict(m, **{c: 999.0 for c in CHANNELS}) if m["ts"] > cut else m for m in msgs]
    a, _ = run(chunks(msgs, 50))
    b, _ = run(chunks(other, 50))
    past = (a["ts_last"] <= ARR.ts[130]).to_numpy()
    assert 0 < past.sum() < len(a)
    np.testing.assert_array_equal(np.stack(a["x"][past]), np.stack(b["x"][past]))
    assert not np.array_equal(np.stack(a["x"][~past]), np.stack(b["x"][~past]))


def test_incomplete_step_waits_then_closes_on_timeout_without_new_messages():
    msgs, _ = messages()
    state = FakeState()
    head, last = msgs[:-1], msgs[-1]
    got = feed(state, head, 1000)
    assert got["ts_last"].iloc[-1] == ARR.ts[N - 2] and state.timeout == TIMEOUT
    assert feed(state, [], 1000 + TIMEOUT - 1).empty and state.timeout == 1
    closed = feed(state, [], 1000 + TIMEOUT)
    assert closed["ts_last"].tolist() == [ARR.ts[N - 1]] and closed["n_missing_stations"].tolist() == [1]
    assert closed["n_incomplete"].tolist() == [1] and state.timeout is None
    assert feed(state, [last], 2000 + TIMEOUT).empty                           # tới sau khi chốt: không dự báo lại
    assert state.value[-4:] == (0, 1, 1, 0)
    feed(state, [msgs[-2]], 3000 + TIMEOUT)                                    # đã nhận rồi: trùng, không phải trễ
    assert state.value[-4:] == (1, 1, 1, 0)


def test_whole_step_missing_keeps_windows_consecutive():
    msgs, _ = messages()
    gone = ARR.ts[120].value // 10**9
    got, _ = run([[m for m in msgs if m["ts"] != gone], []], step_ms=TIMEOUT)
    live = got[~got["warmup"]]
    assert live["ts_last"].tolist() == ARR.ts[LIVE0:].tolist()
    row = live[live["ts_last"] == ARR.ts[120]].iloc[0]
    assert row["n_missing_stations"] == len(STATIONS) and np.isnan(row["sent_at"])
    assert_equals_batch(got, [(s, gone) for s in STATIONS])


def test_outage_longer_than_window_restarts_the_window():
    msgs, _ = messages()
    shift = 200 * STEP_S
    again = [dict(m, ts=m["ts"] + (N * STEP_S) + shift) for m in msgs]
    got, _ = run([msgs, again, []], step_ms=TIMEOUT)
    assert len(got) == 2 * (N - L + 1)                                         # không có dự báo từ 200 mốc trống
    assert (got["ts_last"] - got["t_start"] == pd.Timedelta(hours=3 * (L - 1))).all()


def test_unknown_station_and_off_grid_time_are_counted_and_ignored():
    msgs, _ = messages()
    bad = [dict(msgs[0], station="VMX"), dict(msgs[0], ts=msgs[0]["ts"] + 60)]
    got, state = run([bad + msgs])
    assert_equals_batch(got)
    assert state.value[-1] == 2
