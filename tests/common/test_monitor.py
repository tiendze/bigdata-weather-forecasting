"""Code nhóm viết (không thuộc thuml).

Kiểm bộ đo CPU/RAM (FR-EXP-2): khóa của sample_once, tóm tắt theo khoảng thời gian trên CSV tự tạo,
và vòng ghi CSV liên tục (header một lần, ghi nối tiếp, thoát sạch khi bị ngắt).
Không đo thật dài: chỉ vài mẫu với chu kỳ rất ngắn.
"""
import csv
import math
from datetime import datetime, timezone

import pytest

from bdwf.common import monitor

KEYS = {"ts_utc", "node", "cpu_pct", "cpu_per_core", "mem_used_gb", "mem_total_gb",
        "net_sent_mb", "net_recv_mb", "disk_read_mb", "disk_write_mb"}


def _write_csv(path, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(monitor.COLUMNS)
        for r in rows:
            w.writerow(r)


def _read_rows(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.reader(f))


def _row(ts, cpu, mem, sent, recv, rd, wr):
    return [ts, "node-1", cpu, "1.0;2.0", mem, 16.0, sent, recv, rd, wr]


def test_sample_once_has_exact_keys_and_types():
    s = monitor.sample_once("node-1")
    assert set(s) == KEYS
    assert s["node"] == "node-1"
    assert s["ts_utc"].endswith("Z")
    datetime.fromisoformat(s["ts_utc"].replace("Z", "+00:00"))  # phải parse được
    assert isinstance(s["cpu_pct"], float) and 0.0 <= s["cpu_pct"] <= 100.0
    assert isinstance(s["cpu_per_core"], list) and s["cpu_per_core"]
    assert all(isinstance(x, float) for x in s["cpu_per_core"])
    assert 0.0 < s["mem_used_gb"] <= s["mem_total_gb"]
    for k in ("net_sent_mb", "net_recv_mb", "disk_read_mb", "disk_write_mb"):
        assert isinstance(s[k], float)
        assert s[k] >= 0.0 or math.isnan(s[k])  # nan nếu máy không cung cấp bộ đếm


def test_summarize_interval_mean_max_and_deltas(tmp_path):
    p = tmp_path / "m.csv"
    _write_csv(p, [
        _row("2026-11-16T08:00:00.000Z", 99.0, 15.0, 1000.0, 1000.0, 500.0, 500.0),   # trước khoảng
        _row("2026-11-16T08:00:01.000Z", 10.0, 4.0, 10.0, 20.0, 1.0, 2.0),
        _row("2026-11-16T08:00:02.000Z", 30.0, 6.0, 15.0, 50.0, 4.0, 2.5),
        _row("2026-11-16T08:00:03.000Z", 20.0, 5.0, 25.0, 80.0, 9.0, 3.0),
        _row("2026-11-16T08:00:04.000Z", 99.0, 15.0, 9000.0, 9000.0, 9000.0, 9000.0),  # sau khoảng
    ])
    s = monitor.summarize_interval(p, "2026-11-16T08:00:01Z", "2026-11-16T08:00:03.000Z")
    assert s["n_samples"] == 3
    assert s["cpu_pct_mean"] == pytest.approx(20.0)
    assert s["cpu_pct_max"] == 30.0
    assert s["mem_used_gb_max"] == 6.0
    assert s["net_sent_mb"] == pytest.approx(15.0)    # 25 - 10
    assert s["net_recv_mb"] == pytest.approx(60.0)    # 80 - 20
    assert s["disk_read_mb"] == pytest.approx(8.0)    # 9 - 1
    assert s["disk_write_mb"] == pytest.approx(1.0)   # 3 - 2


def test_summarize_interval_compares_by_time_not_string(tmp_path):
    # "…:01Z" và "…:01.500Z" so theo chuỗi sẽ sai thứ tự; phải so theo thời điểm.
    p = tmp_path / "m.csv"
    _write_csv(p, [
        _row("2026-11-16T08:00:01.500Z", 50.0, 5.0, 2.0, 2.0, 2.0, 2.0),
        _row("2026-11-16T08:00:02.000Z", 70.0, 5.0, 4.0, 4.0, 4.0, 4.0),
    ])
    s = monitor.summarize_interval(p, "2026-11-16T08:00:01Z", "2026-11-16T08:00:02Z")
    assert s["n_samples"] == 2 and s["cpu_pct_mean"] == pytest.approx(60.0)


def test_summarize_interval_empty_raises(tmp_path):
    p = tmp_path / "m.csv"
    _write_csv(p, [_row("2026-11-16T08:00:00.000Z", 1.0, 1.0, 1.0, 1.0, 1.0, 1.0)])
    with pytest.raises(ValueError):
        monitor.summarize_interval(p, "2026-11-16T09:00:00Z", "2026-11-16T09:00:10Z")


def test_sample_forever_writes_header_then_rows_and_appends(tmp_path):
    out = tmp_path / "sub" / "node-1.csv"
    monitor.sample_forever(out, interval_s=0.01, node="node-1", max_samples=3)
    monitor.sample_forever(out, interval_s=0.01, node="node-1", max_samples=2)  # nối tiếp
    rows = _read_rows(out)
    assert rows[0] == monitor.COLUMNS
    assert len(rows) == 1 + 3 + 2
    assert sum(1 for r in rows if r == monitor.COLUMNS) == 1   # chỉ một header
    d = dict(zip(monitor.COLUMNS, rows[1]))
    assert d["node"] == "node-1"
    assert all(x != "" for x in d["cpu_per_core"].split(";"))
    stamps = [datetime.fromisoformat(r[0].replace("Z", "+00:00")) for r in rows[1:]]
    assert stamps == sorted(stamps) and stamps[0].tzinfo == timezone.utc


def test_sample_forever_exits_cleanly_on_interrupt(tmp_path, monkeypatch):
    out = tmp_path / "n.csv"
    calls = {"n": 0}

    def fake_sleep(_):
        calls["n"] += 1
        if calls["n"] >= 2:
            raise KeyboardInterrupt

    monkeypatch.setattr(monitor.time, "sleep", fake_sleep)
    monitor.sample_forever(out, interval_s=1.0, node="n")   # không được ném ra ngoài
    rows = _read_rows(out)
    assert len(rows) == 1 + 2


def test_summarize_interval_skips_malformed_rows_and_counts_them(tmp_path):
    p = tmp_path / "m.csv"
    _write_csv(p, [
        _row("2026-11-16T08:00:01.000Z", 10.0, 4.0, 10.0, 20.0, 1.0, 2.0),
        _row("2026-11-16T08:00:02.000Z", 30.0, 6.0, 15.0, 50.0, 4.0, 2.5),
    ])
    with open(p, "a", newline="", encoding="utf-8") as f:
        f.write("2026-11-16T08:00:02.500Z,node-1,5.0\r\n")                    # dòng bị cụt (trong khoảng)
        f.write("khong-phai-thoi-gian,node-1,1,1.0,1,1,1,1,1,1\r\n")           # ts hỏng
        f.write("2026-11-16T08:00:02.600Z,node-1,abc,1.0,1,1,1,1,1,1\r\n")     # trường số hỏng
        f.write("2026-11-16T09:00:00.000Z,node-1,5.0\r\n")                     # dòng cụt (ngoài khoảng)
        f.write("2026-11-16T08:00:03.000Z,node-1,20.0,1.0,5.0,16.0,25.0,80.0,9.0,3.0\r\n")
    s = monitor.summarize_interval(p, "2026-11-16T08:00:01Z", "2026-11-16T08:00:03Z")
    assert s["n_skipped_rows"] == 4
    assert s["n_samples"] == 3
    assert s["cpu_pct_mean"] == pytest.approx(20.0)
    assert s["net_sent_mb"] == pytest.approx(15.0)


def test_summarize_interval_no_skipped_rows_reports_zero(tmp_path):
    p = tmp_path / "m.csv"
    _write_csv(p, [_row("2026-11-16T08:00:01.000Z", 1.0, 1.0, 1.0, 1.0, 1.0, 1.0)])
    s = monitor.summarize_interval(p, "2026-11-16T08:00:00Z", "2026-11-16T08:00:02Z")
    assert s["n_skipped_rows"] == 0


def test_summarize_interval_single_sample_deltas_are_nan(tmp_path):
    p = tmp_path / "m.csv"
    _write_csv(p, [_row("2026-11-16T08:00:01.000Z", 7.0, 3.0, 10.0, 20.0, 1.0, 2.0)])
    s = monitor.summarize_interval(p, "2026-11-16T08:00:00Z", "2026-11-16T08:00:02Z")
    assert s["n_samples"] == 1 and s["cpu_pct_mean"] == 7.0
    for k in ("net_sent_mb", "net_recv_mb", "disk_read_mb", "disk_write_mb"):
        assert math.isnan(s[k])


def test_summarize_interval_counter_reset_gives_nan_for_that_metric_only(tmp_path):
    p = tmp_path / "m.csv"
    _write_csv(p, [  # net_sent giảm (khởi động lại); các bộ đếm khác tăng bình thường
        _row("2026-11-16T08:00:01.000Z", 10.0, 4.0, 900.0, 20.0, 1.0, 2.0),
        _row("2026-11-16T08:00:02.000Z", 10.0, 4.0, 5.0, 50.0, 4.0, 2.5),
    ])
    s = monitor.summarize_interval(p, "2026-11-16T08:00:00Z", "2026-11-16T08:00:03Z")
    assert math.isnan(s["net_sent_mb"])
    assert s["net_recv_mb"] == pytest.approx(30.0)
    assert s["disk_read_mb"] == pytest.approx(3.0)


def test_sample_forever_appends_newline_after_torn_last_line(tmp_path):
    out = tmp_path / "n.csv"
    monitor.sample_forever(out, interval_s=0.01, node="n", max_samples=1)
    with open(out, "ab") as f:
        f.write(b"2026-11-16T08:00:09.000Z,n,5.0")   # bị kill giữa dòng, không có xuống dòng
    monitor.sample_forever(out, interval_s=0.01, node="n", max_samples=1)
    rows = _read_rows(out)
    assert rows[2] == ["2026-11-16T08:00:09.000Z", "n", "5.0"]      # dòng cụt đứng riêng
    assert len(rows[3]) == len(monitor.COLUMNS)                      # dòng mới không dính vào nó
