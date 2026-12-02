"""Code nhóm viết (không thuộc thuml).

Test hàm state của job streaming (FR-SRV-3, X1): `bdwf.streaming.state.update_station_state` giữ tối đa 96 mốc/trạm
và phát cửa sổ khi đủ 96. Chạy trên host không có pyspark: GroupState là đồ giả tối giản (exists/get là property như
PySpark, update chỉ nhận giá trị Python thuần vì state được pickle sang JVM). Cửa sổ phát ra phải TRÙNG từng phần tử
với `bdwf.spark.windows.station_windows` của Phase 6 trên cùng chuỗi.
"""
import numpy as np
import pandas as pd
import pytest

from bdwf.common.channels import CHANNELS
from bdwf.spark.windows import station_windows
from bdwf.streaming.producer import iter_messages, warmup_messages
from bdwf.streaming.state import STATE_SCHEMA, WINDOW_OUT_SCHEMA, update_station_state

L = 96
H = 8
K = len(CHANNELS)
STATIONS = ["VMS1", "VMS2"]
N_STEPS = 120
START_IDX = L                       # mốc thật đầu tiên; L mốc trước đó là warm-up


class FakeState:
    """Giống GroupState của PySpark 3.5: `exists`/`get` là property; `update` nhận tuple giá trị Python thuần."""

    def __init__(self):
        self._value = None

    @property
    def exists(self):
        return self._value is not None

    @property
    def get(self):
        assert self._value is not None
        return self._value

    def update(self, value):
        ts, x, n_dup, n_late = value
        assert type(ts) is list and all(type(v) is int for v in ts)
        assert type(x) is list and all(type(v) is float for v in x)
        assert type(n_dup) is int and type(n_late) is int
        self._value = tuple(value)

    def remove(self):
        self._value = None


def make_grid():
    """2 trạm x 120 mốc 3 giờ; có khoảng NaN dài (VMS1 temperature) và một dòng toàn null (VMS2)."""
    ts = pd.date_range("2023-12-20 00:00", periods=N_STEPS, freq="3h")
    rng = np.random.default_rng(0)
    parts = []
    for st in STATIONS:
        df = pd.DataFrame({"station": st, "country": "VM", "ts": ts})
        for c in CHANNELS:
            df[c] = rng.normal(size=N_STEPS) * 5 + 10
            df["mask_" + c] = 1
        parts.append(df)
    grid = pd.concat(parts, ignore_index=True)
    gap = (grid["station"] == "VMS1") & grid.index.isin(range(90, 105))
    grid.loc[gap, "temperature"] = np.nan
    grid.loc[gap, "mask_temperature"] = 0
    row = grid.index[(grid["station"] == "VMS2")][100]
    for c in CHANNELS:
        grid.loc[row, c] = np.nan
        grid.loc[row, "mask_" + c] = 0
    return grid


def make_stats():
    keys = [f"{s}__{c}" for s in STATIONS for c in CHANNELS]
    return {k: {"mean": 0.3 * (i + 1), "std": 0.5 + 0.25 * i} for i, k in enumerate(keys)}


GRID = make_grid()
STATS = make_stats()
START = GRID["ts"].iloc[START_IDX].strftime("%Y-%m-%d %H:%M")
END = GRID["ts"].iloc[-1].strftime("%Y-%m-%d %H:%M")


def messages():
    """Warm-up 96 mốc + mốc thật như producer; sent_at duy nhất cho mỗi message để kiểm cửa sổ mang đúng message."""
    msgs = list(warmup_messages(GRID, START, L)) + list(iter_messages(GRID, START, END))
    for i, m in enumerate(msgs):
        m["sent_at"] = 1000.0 + i
    return msgs


def feed(batches, states=None):
    """Đưa từng micro-batch (list message) qua hàm state theo trạm; mỗi trạm chia thành 2 khung pandas như Arrow.

    Trả về (DataFrame mọi cửa sổ phát ra, dict state theo trạm)."""
    states = {} if states is None else states
    outs = []
    for batch in batches:
        if not batch:
            continue
        pdf = pd.DataFrame(batch)
        for st, g in pdf.groupby("station", sort=True):
            g = g[["station", "ts", *CHANNELS, "sent_at", "warmup"]]
            half = len(g) // 2
            chunks = iter([g.iloc[:half], g.iloc[half:]])
            outs.extend(update_station_state((st,), chunks, states.setdefault(st, FakeState()), stats=STATS, lookback=L))
            assert len(states[st].get[0]) <= L                       # state giữ tối đa 96 mốc
    return pd.concat(outs, ignore_index=True), states


def split(msgs, sizes):
    """Chia msgs thành các batch theo danh sách kích thước (phần còn lại thành batch cuối)."""
    out, i = [], 0
    for n in sizes:
        out.append(msgs[i:i + n])
        i += n
    out.append(msgs[i:])
    return out


def expected(station, grid=GRID):
    return station_windows(grid[grid["station"] == station], STATS, L, H, target_range=None)


def assert_same_windows(got, station, grid=GRID):
    got = got[got["station"] == station].reset_index(drop=True)
    exp = expected(station, grid)
    assert len(got) == len(exp) > 0
    assert [pd.Timestamp(t) for t in got["t_start"]] == [pd.Timestamp(t) for t in exp["t_start"]]
    for a, b in zip(got["x"], exp["x"]):
        assert a.dtype == np.float32 and np.array_equal(a, b)


def test_schema_strings():
    assert STATE_SCHEMA == "ts array<bigint>, x array<float>, n_dup bigint, n_late bigint"
    assert WINDOW_OUT_SCHEMA == ("station string, t_start timestamp, ts_last timestamp, x array<float>, sent_at double, "
                                 "warmup boolean, n_dup bigint, n_late bigint")


def test_fewer_than_lookback_emits_nothing_and_state_keeps_rows():
    msgs = [m for m in messages() if m["station"] == "VMS1"][:L - 1]
    got, states = feed(split(msgs, [10, 1, 40]))
    assert got.empty
    assert list(got.columns) == ["station", "t_start", "ts_last", "x", "sent_at", "warmup", "n_dup", "n_late"]
    assert str(got["t_start"].dtype) == "datetime64[ns]" and str(got["ts_last"].dtype) == "datetime64[ns]"
    ts, x, n_dup, n_late = states["VMS1"].get
    assert ts == [m["ts"] for m in msgs] and len(x) == (L - 1) * K and (n_dup, n_late) == (0, 0)


@pytest.mark.parametrize("sizes", [[], [2 * L], [1, 7, 150, 3], [2 * L - 2, 1, 1, 2, 5]], ids=str)
def test_windows_identical_to_station_windows(sizes):
    msgs = messages()
    got, states = feed(split(msgs, sizes))
    for st in STATIONS:
        assert_same_windows(got, st)
        assert len(states[st].get[0]) == L
    n_live = N_STEPS - L                                            # mỗi mốc thật một cửa sổ + một cửa sổ khi warm-up đủ
    assert len(got) == len(STATIONS) * (n_live + 1)
    assert got["ts_last"].map(pd.Timestamp).tolist() == [
        pd.Timestamp(t) + pd.Timedelta(hours=3 * (L - 1)) for t in got["t_start"]]


def test_sent_at_and_warmup_come_from_last_message():
    msgs = messages()
    by_key = {(m["station"], m["ts"]): m for m in msgs}
    got, _ = feed(split(msgs, [5, 200, 1]))
    for r in got.itertuples():
        m = by_key[(r.station, int(pd.Timestamp(r.ts_last).value // 10**9))]
        assert r.sent_at == m["sent_at"] and r.warmup == m["warmup"]
    first = got.groupby("station")["warmup"].first()
    assert first.all()                                              # cửa sổ đầu kết thúc ở mốc warm-up cuối
    assert got["warmup"].sum() == len(STATIONS)


def test_duplicates_do_not_shift_windows_and_are_counted():
    msgs = messages()
    batches = split(msgs, [2 * L, 4, 6])
    dup_same = [dict(m, sent_at=9e9) for m in batches[1][:2]]       # trùng trong cùng batch
    dup_later = [dict(m, sent_at=9e9) for m in batches[1][2:4]]     # trùng ở batch sau (ts còn trong buffer)
    batches[1] = batches[1] + dup_same
    batches[2] = dup_later + batches[2]
    got, states = feed(batches)
    for st in STATIONS:
        assert_same_windows(got, st)
        assert states[st].get[2:] == (2, 0)                         # mỗi trạm: 1 trùng cùng batch + 1 trùng batch sau
    assert (got["sent_at"] != 9e9).all()
    last = got.groupby("station").last()
    assert (last["n_dup"] == 2).all() and (last["n_late"] == 0).all()


def test_late_messages_are_dropped_and_counted():
    msgs = messages()
    held = next(m for m in msgs if m["station"] == "VMS1" and m["ts"] == int(
        GRID["ts"].iloc[110].value // 10**9))                       # mốc 110 của VMS1 bị giữ lại, gửi sau mốc 111
    rest = [m for m in msgs if m is not held]
    idx = next(i for i, m in enumerate(rest) if m["ts"] > held["ts"])
    old = dict(next(m for m in msgs if m["station"] == "VMS1"), sent_at=9e9)   # mốc 0: đã bị đẩy khỏi buffer
    batches = [rest[:idx + 2], [held, old], rest[idx + 2:]]
    got, states = feed(batches)
    assert states["VMS1"].get[2:] == (0, 2) and states["VMS2"].get[2:] == (0, 0)
    without = GRID.drop(index=GRID.index[(GRID["station"] == "VMS1") & (GRID["ts"] == GRID["ts"].iloc[110])])
    assert_same_windows(got, "VMS1", without)                      # cửa sổ sau đó vẫn đúng trên chuỗi đã nhận
    assert_same_windows(got, "VMS2")
    assert (got["sent_at"] != 9e9).all()
    v1 = got[got["station"] == "VMS1"]
    assert v1["n_late"].iloc[-1] == 2 and v1["n_late"].iloc[0] == 0
