"""Test ingest chạy lại được, không để file dở trong HDFS (FR-ING-1, FR-ING-3)."""
import posixpath

import pytest

from bdwf.ingest.ghcnh_ingest import ingest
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
    assert (tmp_path / "results/manifests/VM_2023_parquet.csv").exists()
    g.main(["--years", "2023", "--format", "parquet", "--country", "VM", "--node", "node-1"])
    assert "downloaded=0 skipped=2 failed=0" in capsys.readouterr().out


def test_replication_is_passed_to_put(tmp_path):
    hdfs = FakeHdfs()
    run([A, B], hdfs, ok_download, tmp_path, replication=1)
    assert hdfs.replications == [1, 1]
    hdfs = FakeHdfs()
    run([A], hdfs, ok_download, tmp_path)
    assert hdfs.replications == [None]  # mặc định: để cụm quyết định


def _cli_env(tmp_path, monkeypatch, hdfs):
    from bdwf.ingest import ghcnh_ingest as g

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(g, "HdfsCli", lambda: hdfs)
    monkeypatch.setattr(g, "http_download", ok_download)
    monkeypatch.setattr(g, "list_files", lambda *a, **k: pytest.fail("không được liệt kê NOAA khi có --manifest-in"))
    return g


def test_cli_manifest_in_with_replication_without_years(tmp_path, monkeypatch, capsys):
    from bdwf.ingest.manifest import write_planned_manifest

    write_planned_manifest([A, B], tmp_path / "results/manifests/ladder_5_node-2.csv", "node-2")
    hdfs = FakeHdfs([A_PATH])
    g = _cli_env(tmp_path, monkeypatch, hdfs)
    rc = g.main(["--manifest-in", "results/manifests/ladder_5_node-2.csv", "--replication", "1", "--node", "node-2"])
    assert rc == 0 and "downloaded=1 skipped=1 failed=0" in capsys.readouterr().out
    assert hdfs.replications == [1]
    assert (tmp_path / "results/manifests/ingested_5_node-2.csv").exists()  # mặc định: bỏ `ladder_`, thêm `ingested_`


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
