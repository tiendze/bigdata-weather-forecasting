"""Code nhóm viết (không thuộc thuml).

Test `wait_until_stop` của bdwf.streaming.stream_job (R20) với query/tracker giả và đồng hồ giả, không cần Spark:
idle chỉ tính khi không còn dữ liệu chờ (query.status["isDataAvailable"] False), không tính lúc một batch có dữ liệu
đang chạy lâu (không có sự kiện progress nào tới).
"""
import pytest

from bdwf.streaming import stream_job as S


class Clock:
    def __init__(self):
        self.t = 1000.0

    def time(self):
        return self.t


class FakeQuery:
    """awaitTermination(1) đẩy đồng hồ 1 s; isDataAvailable True khi t < busy_until."""

    def __init__(self, clock, busy_until, terminate_at=None):
        self.clock, self.busy_until, self.terminate_at = clock, busy_until, terminate_at

    def awaitTermination(self, timeout):
        self.clock.t += timeout
        return self.terminate_at is not None and self.clock.t >= self.terminate_at

    @property
    def status(self):
        busy = self.clock.t < self.busy_until
        return {"message": "Processing new data" if busy else "Waiting for data to arrive",
                "isDataAvailable": busy, "isTriggerActive": busy}


class Tracker:
    def __init__(self, last_rows_at):
        self.last_rows_at = last_rows_at


@pytest.fixture
def clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(S, "time", c)
    return c


def test_long_running_batch_with_data_does_not_trigger_idle(clock):
    # progress cuối có dòng lúc t=1000, rồi một batch backlog chạy 100 s (không có progress) -> chưa được dừng
    q = FakeQuery(clock, busy_until=1100.0)
    assert S.wait_until_stop(q, Tracker(1000.0), idle_stop=30, max_seconds=0) == "idle"
    assert clock.t >= 1100.0 + 30 - 1 and clock.t <= 1100.0 + 31


def test_idle_after_idle_stop_when_nothing_pending(clock):
    q = FakeQuery(clock, busy_until=0.0)
    assert S.wait_until_stop(q, Tracker(1000.0), idle_stop=30, max_seconds=0) == "idle"
    assert clock.t == pytest.approx(1030.0)


def test_no_rows_yet_never_idle_and_max_seconds_kept(clock):
    q = FakeQuery(clock, busy_until=0.0)
    assert S.wait_until_stop(q, Tracker(None), idle_stop=30, max_seconds=200) == "max_seconds"
    assert clock.t == pytest.approx(1200.0)
    q2 = FakeQuery(clock, busy_until=0.0, terminate_at=clock.t + 5)
    assert S.wait_until_stop(q2, Tracker(None), idle_stop=30, max_seconds=0) == "terminated"
