"""Test ingest chạy lại được, không để file dở trong HDFS (FR-ING-1, FR-ING-3)."""
import logging
import posixpath
import signal
import sys
import threading
from types import SimpleNamespace

import pytest

from bdwf.ingest.ghcnh_ingest import ingest
import requests

from bdwf.ingest import ghcnh_ingest as ghi
from bdwf.ingest.hdfs import HdfsFileExists
from bdwf.ingest.noaa import hdfs_path_for, parse_key

A = parse_key("hourly/access/by-year/2023/parquet/GHCNh_VMM00048820_2023.parquet", 10)
B = parse_key("hourly/access/by-year/2023/parquet/GHCNh_VMM00048825_2023.parquet", 20)
A_PATH, B_PATH = hdfs_path_for(A), hdfs_path_for(B)
DIR, A_NAME, B_NAME = posixpath.dirname(A_PATH), posixpath.basename(A_PATH), posixpath.basename(B_PATH)


class FakeHdfs:
    """Giả HDFS: dict thư mục -> {tên: bytes}."""

    def __init__(self, existing=None):
        self.dirs = {}
        for p in existing or []:
            self.dirs.setdefault(posixpath.dirname(p), {})[posixpath.basename(p)] = b"x"
        self.list_calls = 0
        self.replications = []

    def list_names(self, hdfs_dir):
        self.list_calls += 1
        return set(self.dirs.get(hdfs_dir, {}))

    def put(self, local, hdfs_path, replication=None):
        self.replications.append(replication)
        self.dirs.setdefault(posixpath.dirname(hdfs_path), {})[posixpath.basename(hdfs_path)] = local.read_bytes()


def ok_download(url, dest):
    size = A.size if url.endswith(A_NAME) else B.size
    dest.write_bytes(b"x" * size)


def no_sleep(_):
    pass


def run(files, hdfs, download, tmp_path, **kw):
    return ingest(files, hdfs, download, tmp_path / "tmp", sleep=no_sleep, **kw)


def test_skips_files_already_in_hdfs(tmp_path):
    hdfs = FakeHdfs([A_PATH])
    r = run([A, B], hdfs, ok_download, tmp_path)
    assert [f.key for f in r.skipped] == [A.key] and [f.key for f in r.downloaded] == [B.key]
    assert hdfs.list_names(DIR) == {A_NAME, B_NAME}


def test_retry_then_success(tmp_path):
    attempts = []

    def flaky(url, dest):
        attempts.append(url)
        if len(attempts) < 3:
            raise OSError("network down")
        ok_download(url, dest)

    r = run([A], FakeHdfs(), flaky, tmp_path, retries=3)
    assert r.downloaded == [A] and r.failed == [] and len(attempts) == 3


def test_failure_after_retries_is_reported_not_raised(tmp_path):
    def boom(url, dest):
        raise OSError("boom")

    r = run([A], FakeHdfs(), boom, tmp_path, retries=2)
    assert r.failed[0][0] == A and "boom" in r.failed[0][1] and r.downloaded == []


def test_backoff_waits_between_attempts_only(tmp_path):
    waits = []

    def boom(url, dest):
        raise OSError("boom")

    ingest([A], FakeHdfs(), boom, tmp_path / "tmp", retries=3, sleep=waits.append)
    assert waits == [1, 2]  # 2**0, 2**1; không chờ sau lần cuối


def test_size_mismatch_is_failure(tmp_path):
    def short(url, dest):
        dest.write_bytes(b"x" * (A.size - 1))

    hdfs = FakeHdfs()
    r = run([A], hdfs, short, tmp_path, retries=2)
    assert r.failed and hdfs.list_names(DIR) == set()
    assert "size" in r.failed[0][1]
    assert not any((tmp_path / "tmp").iterdir())


def test_interrupted_download_leaves_no_partial_and_resumes(tmp_path):
    hdfs = FakeHdfs()

    def broken_on_B(url, dest):
        if url.endswith(B_NAME):
            dest.write_bytes(b"x" * (B.size // 2))  # đã ghi một nửa
            raise ConnectionError("connection reset")
        ok_download(url, dest)

    r1 = run([A, B], hdfs, broken_on_B, tmp_path, retries=1)
    assert hdfs.list_names(DIR) == {A_NAME} and not any((tmp_path / "tmp").iterdir())
    assert [f.key for f in r1.downloaded] == [A.key] and [f.key for f, _ in r1.failed] == [B.key]
    r2 = run([A, B], hdfs, ok_download, tmp_path)
    assert [f.key for f in r2.skipped] == [A.key] and [f.key for f in r2.downloaded] == [B.key]


def test_lists_each_hdfs_dir_once(tmp_path):
    hdfs = FakeHdfs()
    run([A, B], hdfs, ok_download, tmp_path)
    assert hdfs.list_calls == 1


def test_lists_each_distinct_dir(tmp_path):
    psv = parse_key("hourly/access/by-year/2023/psv/GHCNh_VMM00048820_2023.psv", 10)
    hdfs = FakeHdfs()
    run([A, psv, B], hdfs, ok_download, tmp_path)
    assert hdfs.list_calls == 2


def test_put_failure_is_failed_and_tmp_cleaned(tmp_path):
    class BadPut(FakeHdfs):
        def put(self, local, hdfs_path, replication=None):
            raise RuntimeError("hdfs down")

    r = run([A], BadPut(), ok_download, tmp_path, retries=1)
    assert "hdfs down" in r.failed[0][1] and not any((tmp_path / "tmp").iterdir())


def test_cli_summary_line_and_default_manifest(tmp_path, monkeypatch, capsys):
    from bdwf.ingest import ghcnh_ingest as g

    hdfs = FakeHdfs([A_PATH])
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(g, "list_files", lambda year, fmt, country: [A, B])
    monkeypatch.setattr(g, "HdfsCli", lambda: hdfs)
    monkeypatch.setattr(g, "http_download", ok_download)
    rc = g.main(["--years", "2023", "--format", "parquet", "--country", "VM", "--node", "node-1"])
    assert rc == 0 and "downloaded=1 skipped=1 failed=0" in capsys.readouterr().out
    assert (tmp_path / "results/cluster/manifests/VM_2023_parquet.csv").exists()
    g.main(["--years", "2023", "--format", "parquet", "--country", "VM", "--node", "node-1"])
    assert "downloaded=0 skipped=2 failed=0" in capsys.readouterr().out


def test_replication_is_passed_to_put(tmp_path):
    hdfs = FakeHdfs()
    run([A, B], hdfs, ok_download, tmp_path, replication=1)
    assert hdfs.replications == [1, 1]
    hdfs = FakeHdfs()
    run([A], hdfs, ok_download, tmp_path)
    assert hdfs.replications == [None]  # mặc định: để cụm quyết định


@pytest.fixture(autouse=True)
def _isolated_env(monkeypatch, tmp_path):
    # không phụ thuộc môi trường máy dev; không chờ thật khi gặp khóa file
    from types import SimpleNamespace

    from bdwf.ingest import manifest as mf

    monkeypatch.delenv("NODE_NAME", raising=False)
    monkeypatch.setattr(mf, "time", SimpleNamespace(sleep=lambda s: None))
    # không đụng khóa thật: test chạy được cả khi container đang ingest
    monkeypatch.setattr(ghi, "LOCK_FILE", tmp_path / "ingest.lock")


def _cli_env(tmp_path, monkeypatch, hdfs):
    from bdwf.ingest import ghcnh_ingest as g

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(g, "HdfsCli", lambda: hdfs)
    monkeypatch.setattr(g, "http_download", ok_download)
    monkeypatch.setattr(g, "list_files", lambda *a, **k: pytest.fail("không được liệt kê NOAA khi có --manifest-in"))
    return g


def test_cli_manifest_in_with_replication_without_years(tmp_path, monkeypatch, capsys):
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A, B], tmp_path / "results/cluster/manifests/ladder_5_node-2.csv", "node-2")
    hdfs = FakeHdfs([A_PATH])
    g = _cli_env(tmp_path, monkeypatch, hdfs)
    rc = g.main(["--manifest-in", "results/cluster/manifests/ladder_5_node-2.csv", "--replication", "1", "--node", "node-2"])
    assert rc == 0 and "downloaded=1 skipped=1 failed=0" in capsys.readouterr().out
    assert hdfs.replications == [1]
    assert (tmp_path / "results/cluster/manifests/ingested_5_node-2.csv").exists()  # mặc định: bỏ `ladder_`, thêm `ingested_`


def test_cli_manifest_in_respects_explicit_manifest_out(tmp_path, monkeypatch):
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A], tmp_path / "in.csv", "node-1")
    g = _cli_env(tmp_path, monkeypatch, FakeHdfs())
    assert g.main(["--manifest-in", "in.csv", "--node", "node-1", "--manifest", "out/x.csv"]) == 0
    assert (tmp_path / "out/x.csv").exists()


def test_cli_without_manifest_in_still_requires_years_and_format(tmp_path, monkeypatch):
    g = _cli_env(tmp_path, monkeypatch, FakeHdfs())
    with pytest.raises(SystemExit):
        g.main(["--node", "node-1"])
    with pytest.raises(SystemExit):
        g.main(["--years", "2023", "--node", "node-1"])


def test_put_onto_existing_file_is_skipped_without_retry_or_redownload(tmp_path):
    class Raced(FakeHdfs):  # file xuất hiện sau lần liệt kê đầu (tiến trình khác vừa ghi)
        def put(self, local, hdfs_path, replication=None):
            raise HdfsFileExists(f"put: `{hdfs_path}': File exists")

    downloads = []
    seen = []

    def counting(url, dest):
        downloads.append(url)
        ok_download(url, dest)

    r = run([A, B], Raced(), counting, tmp_path, retries=3, on_result=lambda f, st, err: seen.append((f.key, st, err)))
    assert [f.key for f in r.skipped] == [A.key, B.key] and r.failed == [] and r.downloaded == []
    assert len(downloads) == 2  # mỗi file tải đúng một lần, không thử lại
    assert seen == [(A.key, "skipped", ""), (B.key, "skipped", "")]
    assert not any((tmp_path / "tmp").iterdir())


def test_other_put_errors_still_retry(tmp_path):
    calls = []

    class Flaky(FakeHdfs):
        def put(self, local, hdfs_path, replication=None):
            calls.append(hdfs_path)
            if len(calls) < 3:
                raise RuntimeError("put: transient")
            super().put(local, hdfs_path, replication)

    r = run([A], Flaky(), ok_download, tmp_path, retries=3)
    assert r.downloaded == [A] and len(calls) == 3


def test_on_result_reports_each_file_as_it_finishes(tmp_path):
    seen = []

    def boom(url, dest):
        if url.endswith(B_NAME):
            raise OSError("boom")
        ok_download(url, dest)

    run([A, B], FakeHdfs(), boom, tmp_path, retries=1, on_result=lambda f, st, err: seen.append((f.key, st, err)))
    assert seen == [(A.key, "downloaded", ""), (B.key, "failed", "OSError: boom")]


def _read_rows(path):
    import csv
    return list(csv.DictReader(open(path, encoding="utf-8")))


def test_cli_fails_fast_before_any_work_when_manifest_unwritable(tmp_path, monkeypatch, capsys):
    hdfs = FakeHdfs()
    g = _cli_env(tmp_path, monkeypatch, hdfs)
    monkeypatch.setattr(g, "http_download", lambda *a: pytest.fail("không được tải khi manifest không ghi được"))
    (tmp_path / "bad.csv").mkdir()
    with pytest.raises(SystemExit) as e:
        g.main(["--years", "2023", "--format", "psv", "--node", "node-1", "--manifest", "bad.csv"])
    assert e.value.code != 0 and "bad.csv" in capsys.readouterr().err
    assert hdfs.list_calls == 0


def test_cli_fail_fast_does_not_touch_existing_readonly_manifest(tmp_path, monkeypatch, capsys):
    import os
    import stat

    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A], tmp_path / "in.csv", "node-1")
    out = tmp_path / "out.csv"
    out.write_text("keep me", encoding="utf-8")
    os.chmod(out, stat.S_IREAD)
    try:
        if os.access(out, os.W_OK):
            pytest.skip("chmod không chặn ghi trên hệ thống này (chạy bằng root?)")
        g = _cli_env(tmp_path, monkeypatch, FakeHdfs())
        with pytest.raises(SystemExit) as e:
            g.main(["--manifest-in", "in.csv", "--node", "node-1", "--manifest", "out.csv"])
        assert e.value.code != 0 and "out.csv" in capsys.readouterr().err
    finally:
        os.chmod(out, stat.S_IWRITE | stat.S_IREAD)
    assert out.read_text(encoding="utf-8") == "keep me"


def test_cli_crash_midway_keeps_finished_rows_then_resume_completes(tmp_path, monkeypatch, capsys):
    from bdwf.ingest import manifest as mf
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A, B], tmp_path / "ladder_1_node-1.csv", "node-1")
    hdfs = FakeHdfs()
    g = _cli_env(tmp_path, monkeypatch, hdfs)
    times = iter(["T1", "T2", "T3", "T4"])
    monkeypatch.setattr(mf, "_now", lambda: next(times))
    out = tmp_path / "results/cluster/manifests/ingested_1_node-1.csv"
    seen_in_flight = []

    def dies_on_b(url, dest):
        if url.endswith(B_NAME):
            seen_in_flight.append([r["key"] for r in _read_rows(out)])  # A đã nằm trong file ngay khi B đang tải
            raise KeyboardInterrupt
        ok_download(url, dest)

    monkeypatch.setattr(g, "http_download", dies_on_b)
    with pytest.raises(KeyboardInterrupt):
        g.main(["--manifest-in", "ladder_1_node-1.csv", "--node", "node-1"])
    assert seen_in_flight == [[A.key]]
    assert [(r["key"], r["status"], r["fetched_at_utc"]) for r in _read_rows(out)] == [(A.key, "downloaded", "T1")]
    assert not any(p.name.endswith(".part") for p in tmp_path.rglob("*"))

    monkeypatch.setattr(g, "http_download", ok_download)
    capsys.readouterr()
    assert g.main(["--manifest-in", "ladder_1_node-1.csv", "--node", "node-1"]) == 0
    assert "downloaded=1 skipped=1 failed=0" in capsys.readouterr().out
    rows = _read_rows(out)
    assert [(r["key"], r["status"], r["fetched_at_utc"]) for r in rows] == [
        (A.key, "downloaded", "T1"), (B.key, "downloaded", "T2")]  # A giữ giờ cũ, không trùng key


def test_cli_node_must_match_planned_rows(tmp_path, monkeypatch, capsys):
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A, B], tmp_path / "ladder_1_node-3.csv", "node-3")
    hdfs = FakeHdfs()
    g = _cli_env(tmp_path, monkeypatch, hdfs)
    with pytest.raises(SystemExit) as e:
        g.main(["--manifest-in", "ladder_1_node-3.csv", "--node", "node-"])
    assert e.value.code == 2
    err = capsys.readouterr().err
    assert "node-3" in err and "'node-'" in err
    assert hdfs.list_calls == 0 and not (tmp_path / "results/cluster/manifests").exists()


def test_cli_non_planned_manifest_in_ignores_node_check(tmp_path, monkeypatch, capsys):
    from bdwf.ingest.ghcnh_ingest import IngestReport
    from bdwf.ingest.manifest import write_manifest

    write_manifest(IngestReport([A, B], [], []), tmp_path / "VM_2023.csv", node="node-1")  # manifest Phase 2
    g = _cli_env(tmp_path, monkeypatch, FakeHdfs())
    assert g.main(["--manifest-in", "VM_2023.csv", "--node", "node-2"]) == 0
    assert "downloaded=2" in capsys.readouterr().out


def test_cli_refuses_to_run_on_the_wrong_machine(tmp_path, monkeypatch, capsys):
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A], tmp_path / "ladder_1_node-2.csv", "node-2")
    hdfs = FakeHdfs()
    g = _cli_env(tmp_path, monkeypatch, hdfs)
    monkeypatch.setenv("NODE_NAME", "node-3")  # container của node-3 nhận NODE_NAME từ .env
    with pytest.raises(SystemExit) as e:
        g.main(["--manifest-in", "ladder_1_node-2.csv", "--node", "node-2"])
    assert e.value.code == 2
    err = capsys.readouterr().err
    assert "node-3" in err and "node-2" in err
    assert hdfs.list_calls == 0 and not (tmp_path / "results/cluster/manifests").exists()


def test_cli_node_name_env_matching_or_empty_is_fine(tmp_path, monkeypatch):
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A], tmp_path / "ladder_1_node-2.csv", "node-2")
    g = _cli_env(tmp_path, monkeypatch, FakeHdfs())
    for value in ("node-2", ""):
        monkeypatch.setenv("NODE_NAME", value)
        assert g.main(["--manifest-in", "ladder_1_node-2.csv", "--node", "node-2"]) == 0


# ---------- backoff mặc định ----------

def test_default_backoff_survives_a_one_minute_outage(tmp_path):
    waits = []

    def dns_down(url, dest):
        raise requests.ConnectionError("Failed to resolve 'www.ncei.noaa.gov'")

    r = ingest([A], FakeHdfs(), dns_down, tmp_path / "tmp", sleep=waits.append)
    assert [f.key for f, _ in r.failed] == [A.key]
    assert sum(waits) >= 60 and waits == sorted(waits)


def test_http_403_is_retried_like_throttling(tmp_path):
    waits, calls = [], []

    def throttled(url, dest):
        calls.append(url)
        if len(calls) < 3:
            raise requests.HTTPError("403", response=SimpleNamespace(status_code=403))
        ok_download(url, dest)

    assert ingest([A], FakeHdfs(), throttled, tmp_path / "tmp", sleep=waits.append).downloaded == [A]
    assert len(calls) == 3 and waits == [1, 2]


def test_permanent_http_error_is_not_retried(tmp_path):
    waits, calls = [], []

    def not_found(url, dest):
        calls.append(url)
        raise requests.HTTPError("404", response=SimpleNamespace(status_code=404))

    r = ingest([A], FakeHdfs(), not_found, tmp_path / "tmp", sleep=waits.append)
    assert len(calls) == 1 and waits == [] and "404" in r.failed[0][1]


def test_server_error_is_still_retried(tmp_path):
    calls = []

    def flaky(url, dest):
        calls.append(url)
        if len(calls) < 3:
            raise requests.HTTPError("503", response=SimpleNamespace(status_code=503))
        ok_download(url, dest)

    assert ingest([A], FakeHdfs(), flaky, tmp_path / "tmp", sleep=no_sleep).downloaded == [A]


# ---------- workers ----------

_real_wait = ghi.wait
REAL_LOCK_FILE = ghi.LOCK_FILE  # trước khi fixture thay

def many(n):
    return [parse_key(f"hourly/access/by-year/2023/psv/GHCNh_ST{i:05d}_2023.psv", 100 + i) for i in range(n)]


def sized_download(files):
    size = {f"{ghi.NOAA_BASE}/{f.key}": f.size for f in files}

    def download(url, dest):
        dest.write_bytes(b"x" * size[url])

    return download


def test_workers_validation(tmp_path):
    with pytest.raises(ValueError):
        ingest([A], FakeHdfs(), ok_download, tmp_path / "tmp", workers=0)


def test_workers_really_overlap(tmp_path):
    files = many(2)
    barrier = threading.Barrier(2, timeout=10)  # chỉ qua được nếu hai file tải CÙNG LÚC
    base = sized_download(files)

    def download(url, dest):
        barrier.wait()
        base(url, dest)

    r = run(files, FakeHdfs(), download, tmp_path, workers=2, retries=1)
    assert len(r.downloaded) == 2 and r.failed == []


def test_at_most_n_files_in_flight(tmp_path, monkeypatch):
    files = many(20)
    lock, now, peak, started, submitted = threading.Lock(), [0], [0], [0], []
    first_three = threading.Barrier(3, timeout=5)  # cận dưới: ba file đầu phải đang tải CÙNG LÚC
    main_waiting = threading.Event()               # ba file đầu giữ chỗ tới khi luồng chính ngừng nhận thêm
    base = sized_download(files)

    def download(url, dest):
        with lock:
            now[0] += 1
            peak[0] = max(peak[0], now[0])
            started[0] += 1
            first = started[0] <= 3
        if first:
            first_three.wait()
            assert main_waiting.wait(5)
        base(url, dest)
        with lock:
            now[0] -= 1

    def spy_wait(pending, **kw):
        submitted.append(len(pending))
        main_waiting.set()
        return _real_wait(pending, **kw)

    monkeypatch.setattr(ghi, "wait", spy_wait)
    r = run(files, FakeHdfs(), download, tmp_path, workers=3, retries=1)
    assert len(r.downloaded) == 20 and peak[0] == 3
    assert max(submitted) == 3  # không nhận trước file nào ngoài 3 file đang dở


def test_50_files_4_workers_no_lost_or_duplicate_rows(tmp_path):
    from bdwf.ingest.manifest import ManifestWriter

    files = many(50)
    hdfs = FakeHdfs([hdfs_path_for(files[7])])  # một file đã có sẵn -> skipped
    w = ManifestWriter(tmp_path / "o.csv", "node-1")
    r = run(files, hdfs, sized_download(files), tmp_path, workers=4, on_result=w.record, replication=1)
    w.close()
    rows = _read_rows(tmp_path / "o.csv")
    assert sorted(x["key"] for x in rows) == sorted(f.key for f in files)  # đủ, không trùng
    assert sum(x["status"] == "skipped" for x in rows) == 1 and sum(x["status"] == "downloaded" for x in rows) == 49
    assert len(r.downloaded) == 49 and len(r.skipped) == 1 and r.failed == []
    assert hdfs.list_calls == 1  # mỗi thư mục chỉ liệt kê một lần dù nhiều luồng
    assert len(hdfs.dirs[DIR.replace("parquet", "psv")]) == 50
    assert not any((tmp_path / "tmp").iterdir())  # mỗi file một .part riêng, đều đã xóa


def test_each_worker_uses_its_own_part_file(tmp_path):
    files = many(8)
    seen, lock = [], threading.Lock()
    base = sized_download(files)

    def download(url, dest):
        with lock:
            seen.append(dest.name)
        base(url, dest)

    run(files, FakeHdfs(), download, tmp_path, workers=4)
    assert len(set(seen)) == 8 and all(n.endswith(".part") for n in seen)


def test_worker_exception_surfaces_and_stops_submitting(tmp_path, monkeypatch):
    files = many(50)
    events, _ = spy_stop(monkeypatch)
    processed, base, stopped_when_logged = [], sized_download(files), []

    def download(url, dest):
        if not url.endswith(tuple(f.key for f in files[:3])):  # file sau ba file đầu: chờ tới khi có lệnh dừng
            assert threading.Event.wait(events[0], 5)
        base(url, dest)

    def boom(f, status, err):
        processed.append(f.key)
        if len(processed) == 3:
            raise RuntimeError("ghi manifest hỏng")

    monkeypatch.setattr(ghi.log, "exception", lambda *a: stopped_when_logged.append(events[0].is_set()))
    with pytest.raises(RuntimeError, match="manifest hỏng"):
        run(files, FakeHdfs(), download, tmp_path, workers=2, on_result=boom)
    assert 3 <= len(processed) <= 4
    assert stopped_when_logged == [True]  # dừng ngay trong luồng lỗi, trước cả khi luồng chính biết
    assert not any((tmp_path / "tmp").iterdir())


def test_worker_hdfs_listing_error_surfaces(tmp_path):
    class BadList(FakeHdfs):
        def list_names(self, hdfs_dir):
            raise RuntimeError("namenode down")

    with pytest.raises(RuntimeError, match="namenode down"):
        run(many(4), BadList(), ok_download, tmp_path, workers=2)


def test_keyboard_interrupt_lets_in_flight_finish_keeps_rows_and_reraises(tmp_path, monkeypatch):
    files = many(6)
    release = threading.Event()
    in_flight = threading.Barrier(3, timeout=10)  # 2 luồng + luồng chính
    base = sized_download(files)
    rows = []

    def download(url, dest):
        in_flight.wait()
        assert release.wait(10)
        base(url, dest)

    real_wait = ghi.wait

    def interrupted_wait(*a, **k):
        in_flight.wait()  # cả hai file đang tải dở
        release.set()
        raise KeyboardInterrupt

    monkeypatch.setattr(ghi, "wait", interrupted_wait)
    with pytest.raises(KeyboardInterrupt):
        run(files, FakeHdfs(), download, tmp_path, workers=2, on_result=lambda f, st, err: rows.append((f.key, st)))
    assert len(rows) == 2 and all(st == "downloaded" for _, st in rows)  # file đang tải được hoàn tất, file sau không bắt đầu
    assert not any((tmp_path / "tmp").iterdir())
    monkeypatch.setattr(ghi, "wait", real_wait)


def spy_stop(monkeypatch, on_wait=lambda: None):
    """Bắt sự kiện `stop` của ingest; `stop.wait(t)` (backoff mặc định) ghi lại t và báo `on_wait`, trần 2 s thật."""
    events, waits = [], []

    class SpyEvent(threading.Event):
        def __init__(self):
            super().__init__()
            events.append(self)

        def wait(self, timeout=None):
            waits.append(timeout)
            on_wait()
            return super().wait(2)

    fake = SimpleNamespace(**{n: getattr(threading, n) for n in ("Lock", "current_thread", "main_thread")}, Event=SpyEvent)
    monkeypatch.setattr(ghi, "threading", fake)
    return events, waits


def test_worker_in_backoff_wakes_on_stop_without_another_download(tmp_path, monkeypatch):
    files = many(2)
    in_backoff = threading.Event()
    _, waits = spy_stop(monkeypatch, in_backoff.set)  # backoff MẶC ĐỊNH (không tiêm sleep)
    base = sized_download(files)
    calls, results = [], []

    def download(url, dest):
        calls.append(url)
        if url.endswith(files[0].key):
            raise OSError("mạng rớt")
        assert in_backoff.wait(5)
        base(url, dest)

    def on_result(f, status, err):
        results.append((f.key, status))
        if f == files[1]:
            raise RuntimeError("ghi manifest hỏng")  # file CUỐI lỗi -> stop phải được đặt ngay

    with pytest.raises(RuntimeError, match="manifest hỏng"):
        ingest(files, FakeHdfs(), download, tmp_path / "tmp", workers=2, retries=2, on_result=on_result)
    assert waits == [1]
    assert [u.endswith(files[0].key) for u in calls].count(True) == 1  # tỉnh dậy là thôi, không tải lại
    assert (files[0].key, "failed") in results  # đã thử và lỗi: có dòng failed để lần sau thử lại


def test_injected_sleep_also_rechecks_stop(tmp_path, monkeypatch):
    files = many(2)
    events, _ = spy_stop(monkeypatch)
    in_backoff = threading.Event()
    calls, stopped = [], []

    def download(url, dest):
        calls.append(url)
        raise OSError("mạng rớt")

    def sleep(_):
        in_backoff.set()
        stopped.append(threading.Event.wait(events[0], 2))

    def interrupted_wait(*a, **k):
        assert in_backoff.wait(5)
        raise KeyboardInterrupt

    monkeypatch.setattr(ghi, "wait", interrupted_wait)
    with pytest.raises(KeyboardInterrupt):
        ingest(files[:1], FakeHdfs(), download, tmp_path / "tmp", workers=2, retries=3, sleep=sleep)
    assert len(calls) == 1 and stopped == [True]


def test_stop_before_a_file_starts_means_no_download_and_no_row(tmp_path, monkeypatch):
    files = many(2)
    listing, release = threading.Event(), threading.Event()
    rows = []

    class SlowList(FakeHdfs):
        def list_names(self, hdfs_dir):
            listing.set()
            assert release.wait(5)
            return super().list_names(hdfs_dir)

    def interrupted_wait(*a, **k):
        assert listing.wait(5)  # hai file đã nhận nhưng chưa file nào bắt đầu tải
        signal.raise_signal(signal.SIGINT)
        release.set()
        return _real_wait(*a, **k)

    monkeypatch.setattr(ghi, "wait", interrupted_wait)
    with pytest.raises(KeyboardInterrupt):
        run(files, SlowList(), lambda *a: pytest.fail("không được tải"), tmp_path, workers=2,
            on_result=lambda f, st, err: rows.append((f.key, st, err)))
    assert rows == []


def test_second_interrupt_cannot_close_writer_while_workers_run(tmp_path, monkeypatch, caplog):
    from bdwf.ingest.manifest import write_planned_manifest

    files = many(3) + [A]  # A ở thư mục HDFS khác
    write_planned_manifest(files, tmp_path / "ladder_1_node-1.csv", "node-1")
    hdfs = FakeHdfs()
    g = _cli_env(tmp_path, monkeypatch, hdfs)
    in_flight, release = threading.Barrier(3, timeout=5), threading.Event()  # 2 luồng + luồng chính
    base, survived = sized_download(files), []
    previous = signal.getsignal(signal.SIGINT)

    def download(url, dest):
        if survived:
            pytest.fail("đã ngắt mà vẫn bắt đầu tải file mới")
        in_flight.wait()
        assert release.wait(5)
        base(url, dest)

    def interrupted_wait(*a, **k):
        if not survived:
            in_flight.wait()
            try:
                for _ in range(3):  # Ctrl+C thật, nhiều lần: không lần nào được ném khỏi chỗ chờ
                    signal.raise_signal(signal.SIGINT)
                    survived.append(1)
            finally:
                release.set()
        return _real_wait(*a, **k)

    monkeypatch.setattr(g, "http_download", download)
    monkeypatch.setattr(g, "wait", interrupted_wait)
    with caplog.at_level(logging.WARNING, logger=ghi.__name__), pytest.raises(KeyboardInterrupt):
        g.main(["--manifest-in", "ladder_1_node-1.csv", "--node", "node-1", "--workers", "2"])
    assert len(survived) == 3
    rows = _read_rows(tmp_path / "results/cluster/manifests/ingested_1_node-1.csv")
    assert sorted((x["key"], x["status"]) for x in rows) == [(f.key, "downloaded") for f in files[:2]]
    assert len(hdfs.dirs[posixpath.dirname(hdfs_path_for(files[0]))]) == 2  # mỗi file trong HDFS đều có dòng
    assert hdfs.list_calls == 1  # sau khi ngắt không nhận file mới (không liệt kê thư mục của A)
    assert [r.getMessage() for r in caplog.records if "2 file đang dở" in r.getMessage()]
    assert signal.getsignal(signal.SIGINT) == previous


@pytest.mark.skipif(sys.platform == "win32", reason="Windows không ngắt được luồng chính đang chờ lock")
def test_real_sigints_from_outside_while_main_waits(tmp_path, monkeypatch):
    files = many(2)
    handled, both = threading.Semaphore(0), threading.Barrier(2, timeout=5)
    base, rows = sized_download(files), []
    real_signal, main_id = signal.signal, threading.main_thread().ident

    def spy_signal(sig, handler):
        def wrapped(*a):
            handler(*a)
            handled.release()
        return real_signal(sig, wrapped if handler is not previous else handler)

    previous = signal.getsignal(signal.SIGINT)
    monkeypatch.setattr(ghi.signal, "signal", spy_signal)

    def download(url, dest):
        if both.wait() == 0:
            for _ in range(3):
                signal.pthread_kill(main_id, signal.SIGINT)
                assert handled.acquire(timeout=5)
        base(url, dest)

    with pytest.raises(KeyboardInterrupt):
        run(files, FakeHdfs(), download, tmp_path, workers=2, retries=1,
            on_result=lambda f, st, err: rows.append(st))
    assert rows == ["downloaded", "downloaded"]


def test_error_is_not_masked_by_interrupt_while_draining(tmp_path, monkeypatch):
    # lỗi trước, Ctrl+C lúc đang chờ file dở: vẫn nổi lỗi gốc, file dở vẫn được ghi
    files = many(2)
    failed, rows = threading.Event(), []
    base = sized_download(files)
    Pool = ghi.ThreadPoolExecutor

    class InterruptedPool(Pool):
        def shutdown(self, *a, **k):
            signal.raise_signal(signal.SIGINT)
            signal.raise_signal(signal.SIGINT)
            failed.set()  # file thứ hai chỉ xong SAU hai lần Ctrl+C
            return super().shutdown(*a, **k)

    def download(url, dest):
        if url.endswith(files[1].key):
            assert failed.wait(5)
        base(url, dest)

    def on_result(f, status, err):
        rows.append((f.key, status))
        if f == files[0]:
            raise RuntimeError("ghi manifest hỏng")

    monkeypatch.setattr(ghi, "ThreadPoolExecutor", InterruptedPool)
    with pytest.raises(RuntimeError, match="manifest hỏng"):
        run(files, FakeHdfs(), download, tmp_path, workers=2, on_result=on_result)
    assert rows == [(f.key, "downloaded") for f in files]


def test_exception_only_in_last_file_surfaces(tmp_path):
    files = many(5)

    def boom(f, status, err):
        if f == files[-1]:
            raise RuntimeError("file cuối hỏng")

    with pytest.raises(RuntimeError, match="file cuối hỏng"):
        run(files, FakeHdfs(), sized_download(files), tmp_path, workers=2, on_result=boom)


def test_every_worker_exception_is_logged(tmp_path, caplog):
    files = many(2)
    both = threading.Barrier(2, timeout=5)
    base = sized_download(files)

    def download(url, dest):
        both.wait()
        base(url, dest)

    def boom(f, status, err):
        raise RuntimeError(f"hỏng {f.station}")

    with caplog.at_level(logging.ERROR, logger=ghi.__name__), pytest.raises(RuntimeError):
        run(files, FakeHdfs(), download, tmp_path, workers=2, retries=1, on_result=boom)
    logged = " ".join(str(r.exc_info[1]) for r in caplog.records if r.levelno == logging.ERROR)
    assert all(f"hỏng {f.station}" in logged for f in files)


@pytest.mark.parametrize("workers", [1, 2])
def test_duplicate_keys_are_processed_once(tmp_path, workers):
    downloads, lock = [], threading.Lock()

    def counting(url, dest):
        with lock:
            downloads.append(url.rsplit("/", 1)[1])
        ok_download(url, dest)

    r = run([A, B, A, A, B], FakeHdfs(), counting, tmp_path, workers=workers)
    assert sorted(downloads) == sorted([A_NAME, B_NAME])
    assert sorted(f.key for f in r.downloaded) == [A.key, B.key] and r.skipped == [] and r.failed == []


def test_slow_listing_is_done_once_for_two_workers(tmp_path, monkeypatch, spy_lock):
    second = spy_lock.contended  # luồng hai đang chờ lock (đúng) hoặc tự gọi list_names (sai)

    class SlowList(FakeHdfs):
        def list_names(self, hdfs_dir):
            names = super().list_names(hdfs_dir)
            if self.list_calls > 1:
                second.set()
            assert second.wait(5)
            return names

    fake = SimpleNamespace(**{n: getattr(threading, n) for n in ("Event", "current_thread", "main_thread")}, Lock=spy_lock)
    monkeypatch.setattr(ghi, "threading", fake)
    hdfs = SlowList([A_PATH, B_PATH])
    r = run([A, B], hdfs, lambda *a: pytest.fail("không được tải"), tmp_path, workers=2)
    assert hdfs.list_calls == 1
    assert sorted(f.key for f in r.skipped) == [A.key, B.key]


# ---------- mỗi container một tiến trình ingest ----------

class FakeFcntl:
    LOCK_EX, LOCK_NB = 2, 4

    def __init__(self, held=False):
        self.held, self.calls = held, []

    def flock(self, fh, flags):
        self.calls.append((fh, flags))
        if self.held:
            raise BlockingIOError(11, "Resource temporarily unavailable")


def test_cli_refuses_when_another_ingest_is_running(tmp_path, monkeypatch, capsys):
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A], tmp_path / "ladder_1_node-1.csv", "node-1")
    hdfs, fcntl = FakeHdfs(), FakeFcntl(held=True)
    g = _cli_env(tmp_path, monkeypatch, hdfs)
    monkeypatch.setattr(g, "fcntl", fcntl)
    with pytest.raises(SystemExit) as e:
        g.main(["--manifest-in", "ladder_1_node-1.csv", "--node", "node-1"])
    err = capsys.readouterr().err
    assert e.value.code == 2 and "ingest khác đang chạy" in err and "ps " in err
    assert hdfs.list_calls == 0 and not (tmp_path / "results/cluster/manifests").exists()


def test_cli_holds_exclusive_lock_for_the_whole_run(tmp_path, monkeypatch):
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A], tmp_path / "ladder_1_node-1.csv", "node-1")
    fcntl = FakeFcntl()
    g = _cli_env(tmp_path, monkeypatch, FakeHdfs())
    monkeypatch.setattr(g, "fcntl", fcntl)
    held = []

    class Writer(g.ManifestWriter):
        def __init__(self, *a):
            held.append([not fh.closed for fh, _ in fcntl.calls])  # đã giữ khóa trước khi mở manifest
            super().__init__(*a)

        def close(self):
            super().close()
            held.append([not fh.closed for fh, _ in fcntl.calls])  # vẫn giữ tới khi đóng manifest

    monkeypatch.setattr(g, "ManifestWriter", Writer)
    assert g.main(["--manifest-in", "ladder_1_node-1.csv", "--node", "node-1"]) == 0
    (fh, flags), = fcntl.calls
    assert flags == fcntl.LOCK_EX | fcntl.LOCK_NB and fh.name == str(tmp_path / "ingest.lock")
    assert held == [[True], [True]] and fh.closed  # nhả khi xong


def test_cli_without_fcntl_skips_the_lock(tmp_path, monkeypatch):
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A], tmp_path / "ladder_1_node-1.csv", "node-1")
    g = _cli_env(tmp_path, monkeypatch, FakeHdfs())
    monkeypatch.setattr(g, "fcntl", None)
    assert g.main(["--manifest-in", "ladder_1_node-1.csv", "--node", "node-1"]) == 0
    assert not (tmp_path / "ingest.lock").exists()


def test_cli_real_flock_refused_while_held_then_freed(tmp_path, monkeypatch, capsys):
    fcntl = pytest.importorskip("fcntl")
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A], tmp_path / "ladder_1_node-1.csv", "node-1")
    g = _cli_env(tmp_path, monkeypatch, FakeHdfs())
    argv = ["--manifest-in", "ladder_1_node-1.csv", "--node", "node-1"]
    with open(tmp_path / "ingest.lock", "a") as other:  # mô tả file khác = như tiến trình khác
        fcntl.flock(other, fcntl.LOCK_EX)
        with pytest.raises(SystemExit) as e:
            g.main(argv)
        assert e.value.code == 2
    assert g.main(argv) == 0 and g.main(argv) == 0


def test_lock_file_is_fixed_in_system_temp_dir():
    import tempfile

    assert REAL_LOCK_FILE == ghi.Path(tempfile.gettempdir()) / "bdwf_ingest.lock"


def test_cli_workers_option(tmp_path, monkeypatch, capsys):
    from bdwf.ingest.manifest import write_planned_manifest

    files = many(10)
    write_planned_manifest(files, tmp_path / "ladder_1_node-1.csv", "node-1")
    hdfs = FakeHdfs()
    g = _cli_env(tmp_path, monkeypatch, hdfs)
    monkeypatch.setattr(g, "http_download", sized_download(files))
    assert g.main(["--manifest-in", "ladder_1_node-1.csv", "--node", "node-1", "--workers", "4"]) == 0
    assert "downloaded=10 skipped=0 failed=0" in capsys.readouterr().out
    assert len(_read_rows(tmp_path / "results/cluster/manifests/ingested_1_node-1.csv")) == 10


def test_cli_workers_below_one_is_clean_error(tmp_path, monkeypatch, capsys):
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A], tmp_path / "ladder_1_node-1.csv", "node-1")
    g = _cli_env(tmp_path, monkeypatch, FakeHdfs())
    with pytest.raises(SystemExit) as e:
        g.main(["--manifest-in", "ladder_1_node-1.csv", "--node", "node-1", "--workers", "0"])
    assert e.value.code == 2 and "--workers" in capsys.readouterr().err
    assert not (tmp_path / "results/cluster/manifests").exists()
