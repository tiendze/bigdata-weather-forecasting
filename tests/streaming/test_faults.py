"""Code nhóm viết (không thuộc thuml). Test bộ tạo lỗi của E7b và lịch gửi khi bản tin sai thứ tự."""
import pytest

from bdwf.streaming.faults import LATE_STEPS, apply_scenario
from bdwf.streaming.producer import STEP_S, replay
from tests.streaming.test_producer import FakeClock, FakeProducer

STATIONS = ("A", "B", "C")
MSGS = [{"station": s, "ts": t * STEP_S, "warmup": False} for t in range(1, 41) for s in STATIONS]


def keys(msgs):
    return [(m["station"], m["ts"]) for m in msgs]


def test_clean_is_untouched():
    out, info = apply_scenario(MSGS, "clean")
    assert out is MSGS and info["lost"] == []


def test_duplicate_only_adds_copies():
    out, info = apply_scenario(MSGS, "duplicate")
    assert len(out) == len(MSGS) + info["n_dup"] and set(keys(out)) == set(keys(MSGS))
    assert len({id(m) for m in out}) == len(out)                    # replay gắn sent_at vào từng dict: không dùng chung


def test_missing_and_late_lose_the_same_messages():
    missing, a = apply_scenario(MSGS, "missing")
    late, b = apply_scenario(MSGS, "late")
    assert a["lost"] == b["lost"] and len(a["lost"]) == b["n_late"] == 5
    assert len(missing) == len(MSGS) - 5 and sorted(keys(late)) == sorted(keys(MSGS))
    for station, ts in b["lost"]:
        pos = keys(late).index((station, ts))
        assert late[pos - 1]["ts"] >= ts + LATE_STEPS * STEP_S


def test_out_of_order_keeps_every_message_and_the_schedule():
    out, info = apply_scenario(MSGS, "out_of_order")
    assert sorted(keys(out)) == sorted(keys(MSGS)) and keys(out) != keys(MSGS) and info["lost"] == []
    clock = FakeClock()
    res = replay("x", "t", out, 3600, clock=clock, producer=FakeProducer(clock))
    assert res["steps"] == 40 and len(clock.sleeps) == 39           # bản tin cũ không tạo thêm nhịp chờ
    assert (res["first_ts"], res["last_ts"]) == (STEP_S, 40 * STEP_S)


def test_warmup_pause_comes_before_the_first_live_step():
    warm = [{"station": "A", "ts": 0, "warmup": True}]
    for pause, want in ((0.0, 1000.0), (20.0, 1020.0)):
        clock = FakeClock()
        prod = FakeProducer(clock)
        replay("x", "t", [dict(m) for m in warm + MSGS[:3]], 3600, clock=clock, producer=prod, warmup_pause=pause)
        assert prod.sent[0][2]["sent_at"] == 1000.0 and prod.sent[1][2]["sent_at"] == want


def test_unknown_scenario():
    with pytest.raises(ValueError, match="scenario"):
        apply_scenario(MSGS, "khac")
