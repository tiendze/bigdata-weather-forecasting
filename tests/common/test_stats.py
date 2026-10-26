import pytest

from bdwf.common.stats import summarize_runs


def test_summarize_runs_excludes_first():
    s = summarize_runs([10.0, 4.0, 5.0, 6.0])
    assert s["first_run"] == 10.0 and s["mean"] == 5.0 and s["n_measured"] == 3
    assert s["std"] == pytest.approx(1.0)   # độ lệch chuẩn mẫu (ddof=1)


def test_summarize_runs_needs_four():
    with pytest.raises(ValueError):
        summarize_runs([1.0, 2.0, 3.0])
