"""Test manifest CSV (FR-ING-4)."""
import builtins
import csv
import logging
import threading

import pytest

from bdwf.ingest.ghcnh_ingest import IngestReport
from bdwf.ingest import manifest as mf
from bdwf.ingest.manifest import (COLUMNS, ManifestWriter, planned_nodes, read_manifest,
                                   write_manifest, write_planned_manifest)
from bdwf.ingest.noaa import parse_key

A = parse_key("hourly/access/by-year/2023/parquet/GHCNh_VMM00048820_2023.parquet", 10)
B = parse_key("hourly/access/by-year/2023/parquet/GHCNh_VMM00048825_2023.parquet", 20)
C = parse_key("hourly/access/by-year/2023/parquet/GHCNh_VMM00048830_2023.parquet", 30)


def test_manifest_roundtrip(tmp_path):
    report = IngestReport(downloaded=[A], skipped=[B], failed=[(C, "OSError: boom")])
    write_manifest(report, tmp_path / "m.csv", node="node-1")
    rows = list(csv.DictReader(open(tmp_path / "m.csv", encoding="utf-8")))
    assert rows[0].keys() >= {"key", "hdfs_path", "size_bytes", "status", "fetched_at_utc", "node", "error"}
    assert [r["status"] for r in rows] == ["downloaded", "skipped", "failed"]
    assert rows[0]["hdfs_path"] == "/raw/ghcnh/parquet/year=2023/GHCNh_VMM00048820_2023.parquet"
    assert rows[0]["node"] == "node-1" and rows[0]["fetched_at_utc"] and rows[2]["error"] == "OSError: boom"
    assert read_manifest(tmp_path / "m.csv") == report.downloaded + report.skipped + [f for f, _ in report.failed]


def test_manifest_creates_parent_dir(tmp_path):
    write_manifest(IngestReport([A], [], []), tmp_path / "a" / "b" / "m.csv", node="node-1")
    assert (tmp_path / "a" / "b" / "m.csv").exists()


def rows_of(path):
    return list(csv.DictReader(open(path, encoding="utf-8")))


def test_writer_flushes_each_row_with_its_own_time(tmp_path, monkeypatch):
    times = iter(["T1", "T2"])
    monkeypatch.setattr(mf, "_now", lambda: next(times))
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    w.record(A, "downloaded")
    assert [(r["key"], r["fetched_at_utc"]) for r in rows_of(tmp_path / "o.csv")] == [(A.key, "T1")]  # chưa close
    w.record(B, "downloaded")
    w.record(C, "failed", "boom")
    w.close()
    rows = rows_of(tmp_path / "o.csv")
    assert [(r["status"], r["fetched_at_utc"], r["node"], r["error"]) for r in rows] == [
        ("downloaded", "T1", "node-1", ""), ("downloaded", "T2", "node-1", ""), ("failed", "", "node-1", "boom")]
    assert read_manifest(tmp_path / "o.csv") == [A, B, C]


def test_writer_resume_keeps_earlier_downloaded_rows_and_has_no_duplicates(tmp_path, monkeypatch):
    times = iter(["T1", "T2", "T3"])
    monkeypatch.setattr(mf, "_now", lambda: next(times))
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    w.record(A, "downloaded")
    w.record(B, "failed", "boom")
    w.close()
    w = ManifestWriter(tmp_path / "o.csv", "node-9")  # tên node khác: dòng cũ giữ nguyên
    w.record(A, "skipped")      # giờ đã có trong HDFS: giữ dòng downloaded cũ
    w.record(B, "downloaded")   # thất bại lần trước, nay tải được
    w.record(C, "skipped")
    w.close()
    rows = rows_of(tmp_path / "o.csv")
    assert [(r["key"], r["status"], r["fetched_at_utc"], r["node"]) for r in rows] == [
        (A.key, "downloaded", "T1", "node-1"), (B.key, "downloaded", "T2", "node-9"), (C.key, "skipped", "", "node-9")]


def test_writer_replaced_row_leaves_no_duplicate_key(tmp_path):
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    w.record(A, "downloaded")
    w.close()
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    w.record(A, "failed", "gone")  # từng downloaded nhưng nay tải lại hỏng
    w.close()
    assert [(r["key"], r["status"]) for r in rows_of(tmp_path / "o.csv")] == [(A.key, "failed")]


def test_writer_survives_torn_last_line(tmp_path):
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    w.record(A, "downloaded")
    w.record(B, "downloaded")
    w.close()
    text = (tmp_path / "o.csv").read_text(encoding="utf-8")
    (tmp_path / "o.csv").write_text(text[: text.rindex(",node-1") - 5], encoding="utf-8")  # cắt dở dòng cuối
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    w.record(B, "downloaded")
    w.close()
    assert [(r["key"], r["status"]) for r in rows_of(tmp_path / "o.csv")] == [(A.key, "downloaded"), (B.key, "downloaded")]


def test_writer_survives_garbage_previous_file(tmp_path):
    (tmp_path / "o.csv").write_bytes(b"\xff\xfe\x00garbage\x00\nnot,a,manifest\n")
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    w.record(A, "downloaded")
    w.close()
    assert [r["key"] for r in rows_of(tmp_path / "o.csv")] == [A.key]


def test_writer_fails_fast_when_path_unwritable(tmp_path):
    (tmp_path / "o.csv").mkdir()  # đường dẫn trỏ vào một thư mục: mở để ghi luôn lỗi
    with pytest.raises(OSError):
        ManifestWriter(tmp_path / "o.csv", "node-1", sleep=lambda s: None)


def test_planned_nodes_only_from_planned_rows(tmp_path):
    write_planned_manifest([A], tmp_path / "p.csv", "node-2")
    write_manifest(IngestReport([B], [], []), tmp_path / "d.csv", node="node-1")
    assert planned_nodes(tmp_path / "p.csv") == {"node-2"}
    assert planned_nodes(tmp_path / "d.csv") == set()


def _lock_open(monkeypatch, fail_times, exc=PermissionError(13, "Permission denied")):
    """`open` của module manifest ném `exc` `fail_times` lần đầu mở file ghi manifest (OneDrive giữ khóa tạm thời)."""
    state = {"left": fail_times}
    real = builtins.open

    def fake(file, mode="r", *a, **k):
        if state["left"] > 0 and str(file).endswith("o.csv") and "a" in mode:
            state["left"] -= 1
            raise exc
        return real(file, mode, *a, **k)

    monkeypatch.setattr(mf, "open", fake, raising=False)
    return state


def test_writer_retries_permission_error_then_succeeds(tmp_path, monkeypatch, caplog):
    waits = []
    state = _lock_open(monkeypatch, 3)
    with caplog.at_level(logging.WARNING, logger="bdwf.ingest.manifest"):
        w = ManifestWriter(tmp_path / "o.csv", "node-1", sleep=waits.append)
    w.record(A, "downloaded")
    w.close()
    assert state["left"] == 0 and len(waits) == 3 and 10 <= sum(mf.LOCK_WAITS) <= 15
    assert sum("o.csv" in r.getMessage() for r in caplog.records if r.levelno == logging.WARNING) == 3
    assert [r["key"] for r in rows_of(tmp_path / "o.csv")] == [A.key]


def test_writer_gives_up_after_all_retries(tmp_path, monkeypatch):
    waits = []
    _lock_open(monkeypatch, 99)
    with pytest.raises(PermissionError):
        ManifestWriter(tmp_path / "o.csv", "node-1", sleep=waits.append)
    assert waits == list(mf.LOCK_WAITS)


def test_writer_does_not_retry_other_oserrors(tmp_path, monkeypatch):
    waits = []
    _lock_open(monkeypatch, 99, exc=OSError(28, "No space left on device"))
    with pytest.raises(OSError, match="No space"):
        ManifestWriter(tmp_path / "o.csv", "node-1", sleep=waits.append)
    assert waits == []


def test_close_survives_failed_dedupe_rewrite(tmp_path, monkeypatch, caplog):
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    w.record(A, "downloaded")
    w.close()
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    w.record(A, "failed", "gone")  # thay dòng cũ -> close phải ghi lại file
    monkeypatch.setattr(mf.os, "replace", lambda *a: (_ for _ in ()).throw(PermissionError(13, "locked")))
    with caplog.at_level(logging.WARNING, logger="bdwf.ingest.manifest"):
        w.close()  # không được ném
    assert any("o.csv" in r.getMessage() for r in caplog.records)
    monkeypatch.undo()
    # dòng đã nằm trên đĩa (trùng key); lần khởi động sau tự khử trùng
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    w.close()
    assert [r["key"] for r in rows_of(tmp_path / "o.csv")].count(A.key) <= 1


def test_writer_serialises_overlapping_records(tmp_path, spy_lock):
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    w._lock = spy_lock()
    second, inside, peak, guard = spy_lock.contended, [0], [0], threading.Lock()
    real = w._csv

    class SlowCsv:
        def writerow(self, row):
            with guard:
                inside[0] += 1
                peak[0] = max(peak[0], inside[0])
                if inside[0] == 2:
                    second.set()  # sai: hai luồng cùng ghi
            assert second.wait(5)  # giữ chỗ tới khi luồng kia thật sự đang ở trong `record`
            real.writerow(row)
            with guard:
                inside[0] -= 1

    w._csv = SlowCsv()
    threads = [threading.Thread(target=w.record, args=(f, "downloaded")) for f in (A, B)]
    [t.start() for t in threads]
    [t.join(10) for t in threads]
    w.close()
    assert peak[0] == 1 and sorted(r["key"] for r in rows_of(tmp_path / "o.csv")) == [A.key, B.key]


def test_writer_record_is_thread_safe_one_intact_line_per_file(tmp_path):
    files = [parse_key(f"hourly/access/by-year/2023/psv/GHCNh_ST{i:05d}_2023.psv", 10 + i) for i in range(200)]
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    start = threading.Barrier(4)

    def work(chunk):
        start.wait()
        for f in chunk:
            w.record(f, "downloaded")

    threads = [threading.Thread(target=work, args=(files[i::4],)) for i in range(4)]
    [t.start() for t in threads]
    [t.join(30) for t in threads]
    w.close()
    rows = rows_of(tmp_path / "o.csv")
    assert sorted(r["key"] for r in rows) == sorted(f.key for f in files)
    assert all(len(r) == len(COLUMNS) and r["status"] == "downloaded" for r in rows)
