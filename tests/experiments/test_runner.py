"""Code nhóm viết (không thuộc thuml).

Kiểm run_repeated (FR-EXP-3, FR-EXP-4): gọi fn đúng n_measured + 1 lần, lần đầu ghi riêng,
tóm tắt đúng ngữ nghĩa summarize_runs, bỏ qua trường không phải số.
"""
from datetime import datetime

import pytest

from bdwf.experiments.runner import run_repeated


def _counter(values, extra=None):
    state = {"calls": 0}

    def fn():
        i = state["calls"]
        state["calls"] += 1
        d = {"score": values[i]}
        if extra:
            d.update(extra(i))
        return d

    return fn, state


def test_calls_n_plus_one_and_first_run_separate():
    fn, st = _counter([10.0, 4.0, 5.0, 6.0])
    r = run_repeated(fn)
    assert st["calls"] == 4
    assert r["first_run"]["metrics"]["score"] == 10.0
    assert [x["metrics"]["score"] for x in r["runs"]] == [4.0, 5.0, 6.0]


def test_stop_after_first_true_returns_only_first_run():
    fn, st = _counter([10.0, 4.0, 5.0, 6.0])
    r = run_repeated(fn, stop_after_first=lambda rec: rec["metrics"]["score"] > 5)
    assert st["calls"] == 1 and r["stopped_after_first"] is True
    assert r["first_run"]["metrics"]["score"] == 10.0 and r["runs"] == [] and r["summary"] == {}
    assert set(r["first_run"]) == {"start_utc", "end_utc", "seconds", "metrics"}


def test_stop_after_first_false_behaves_like_default():
    fn, st = _counter([1.0, 4.0, 5.0, 6.0])
    r = run_repeated(fn, stop_after_first=lambda rec: False)
    assert st["calls"] == 4 and "stopped_after_first" not in r and len(r["runs"]) == 3 and r["summary"]["score"]


def test_stop_after_first_still_validates_n_measured_first():
    fn, st = _counter([1.0])
    with pytest.raises(ValueError):
        run_repeated(fn, n_measured=2, stop_after_first=lambda rec: True)
    assert st["calls"] == 0


def test_custom_n_measured():
    fn, st = _counter([1.0, 2.0, 3.0, 4.0, 5.0, 6.0])
    r = run_repeated(fn, n_measured=5)
    assert st["calls"] == 6 and len(r["runs"]) == 5


def test_records_have_utc_times_and_seconds():
    fn, _ = _counter([1.0, 2.0, 3.0, 4.0])
    r = run_repeated(fn)
    for rec in [r["first_run"], *r["runs"]]:
        assert set(rec) == {"start_utc", "end_utc", "seconds", "metrics"}
        s = datetime.fromisoformat(rec["start_utc"].replace("Z", "+00:00"))
        e = datetime.fromisoformat(rec["end_utc"].replace("Z", "+00:00"))
        assert e >= s and rec["seconds"] >= 0.0


def test_summary_matches_summarize_runs_semantics():
    fn, _ = _counter([10.0, 4.0, 5.0, 6.0])
    s = run_repeated(fn)["summary"]["score"]
    assert s["first_run"] == 10.0 and s["mean"] == 5.0 and s["n_measured"] == 3
    assert s["std"] == pytest.approx(1.0)
    assert "seconds" in run_repeated(_counter([1, 2, 3, 4])[0])["summary"]


def test_non_numeric_and_bool_fields_not_summarized():
    fn, _ = _counter([1.0, 2.0, 3.0, 4.0],
                     extra=lambda i: {"status": "ok", "flag": True, "rows": 100 + i})
    s = run_repeated(fn)["summary"]
    assert set(s) == {"score", "rows", "seconds"}
    assert s["rows"]["mean"] == pytest.approx(102.0)


def test_metric_missing_in_some_run_not_summarized():
    fn, _ = _counter([1.0, 2.0, 3.0, 4.0],
                     extra=lambda i: {"only_late": 1.0} if i >= 1 else {})
    r = run_repeated(fn)
    assert "only_late" not in r["summary"]
    assert "only_late" in r["runs"][0]["metrics"]


def test_status_string_kept_in_run_metrics():
    fn, _ = _counter([1.0, 2.0, 3.0, 4.0], extra=lambda i: {"status": "oom" if i == 2 else "ok"})
    r = run_repeated(fn)
    assert [x["metrics"]["status"] for x in r["runs"]] == ["ok", "oom", "ok"]


def test_n_measured_below_three_rejected_before_calling_fn():
    fn, st = _counter([1.0, 2.0, 3.0])
    with pytest.raises(ValueError):
        run_repeated(fn, n_measured=2)
    assert st["calls"] == 0
