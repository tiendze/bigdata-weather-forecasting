"""Test dựng lệnh `hdfs dfs` của HdfsCli bằng runner giả (không cần Hadoop)."""
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

from bdwf.ingest.hdfs import HdfsCli, HdfsFileExists


def make(results):
    calls = []

    def runner(args):
        calls.append(args)
        return results.pop(0)

    return HdfsCli(runner=runner), calls


def res(rc=0, out="", err=""):
    return SimpleNamespace(returncode=rc, stdout=out, stderr=err)


def test_list_names_returns_basenames():
    cli, calls = make([res(out="/raw/ghcnh/parquet/year=2023/a.parquet\n/raw/ghcnh/parquet/year=2023/b.parquet\n")])
    assert cli.list_names("/raw/ghcnh/parquet/year=2023") == {"a.parquet", "b.parquet"}
    assert calls == [["hdfs", "dfs", "-ls", "-C", "/raw/ghcnh/parquet/year=2023"]]


def test_list_names_missing_dir_is_empty_set():
    cli, _ = make([res(rc=1, err="ls: `/raw/x': No such file or directory")])
    assert cli.list_names("/raw/x") == set()


def test_list_names_other_failure_raises():
    cli, _ = make([res(rc=1, err="Call From a to b failed on connection exception")])
    with pytest.raises(RuntimeError):
        cli.list_names("/raw/x")


def test_put_makes_parent_then_puts():
    cli, calls = make([res(), res()])
    cli.put(Path("/tmp/a.part"), "/raw/ghcnh/parquet/year=2023/a.parquet")
    assert calls == [["hdfs", "dfs", "-mkdir", "-p", "/raw/ghcnh/parquet/year=2023"],
                     ["hdfs", "dfs", "-put", str(Path("/tmp/a.part")), "/raw/ghcnh/parquet/year=2023/a.parquet"]]


def test_put_failure_raises():
    cli, _ = make([res(), res(rc=1, err="put: boom")])
    with pytest.raises(RuntimeError, match="boom"):
        cli.put(Path("/tmp/a.part"), "/raw/a/b.parquet")


def test_put_with_replication_passes_generic_option_before_subcommand():
    cli, calls = make([res(), res()])
    cli.put(Path("/tmp/a.part"), "/raw/ghcnh/psv/year=2023/a.psv", replication=1)
    assert calls == [["hdfs", "dfs", "-mkdir", "-p", "/raw/ghcnh/psv/year=2023"],
                     ["hdfs", "dfs", "-D", "dfs.replication=1", "-put", str(Path("/tmp/a.part")),
                      "/raw/ghcnh/psv/year=2023/a.psv"]]


def test_mkdir_runs_once_per_directory():
    cli, calls = make([res(), res(), res(), res(), res()])
    cli.put(Path("/tmp/a.part"), "/raw/x/year=2023/a.psv")
    cli.put(Path("/tmp/b.part"), "/raw/x/year=2023/b.psv")
    cli.put(Path("/tmp/c.part"), "/raw/x/year=2024/c.psv")
    assert [c[2:5] for c in calls if "-mkdir" in c] == [["-mkdir", "-p", "/raw/x/year=2023"],
                                                         ["-mkdir", "-p", "/raw/x/year=2024"]]
    assert sum("-put" in c for c in calls) == 3


def test_failed_mkdir_is_retried_next_time():
    cli, calls = make([res(rc=1, err="mkdir: boom"), res(), res()])
    with pytest.raises(RuntimeError, match="boom"):
        cli.put(Path("/tmp/a.part"), "/raw/x/a.psv")
    cli.put(Path("/tmp/a.part"), "/raw/x/a.psv")
    assert sum("-mkdir" in c for c in calls) == 2


def test_put_onto_existing_file_raises_dedicated_exception():
    cli, _ = make([res(), res(rc=1, err="put: `/raw/a/b.psv': File exists")])
    with pytest.raises(HdfsFileExists):
        cli.put(Path("/tmp/a.part"), "/raw/a/b.psv")
    assert issubclass(HdfsFileExists, RuntimeError)


def test_file_exists_on_mkdir_is_not_treated_as_existing_target():
    cli, _ = make([res(rc=1, err="mkdir: `/raw/a': File exists")])
    with pytest.raises(RuntimeError) as e:
        cli.put(Path("/tmp/a.part"), "/raw/a/b.psv")
    assert not isinstance(e.value, HdfsFileExists)


def test_hdfs_command_is_detached_from_terminal_ctrl_c(monkeypatch):
    # Ctrl+C ở terminal gửi SIGINT cho cả nhóm tiến trình: `hdfs dfs -put` đang chạy không được chết theo
    from bdwf.ingest import hdfs as h

    seen = {}
    monkeypatch.setattr(h.subprocess, "run", lambda args, **kw: seen.update(kw) or res())
    HdfsCli().list_names("/raw")
    assert seen["start_new_session"] is True


def test_concurrent_puts_to_one_dir_mkdir_once_and_after_mkdir_finished():
    lock, calls = threading.Lock(), []
    mkdir_started, other_started, mkdir_done = threading.Event(), threading.Event(), threading.Event()

    def runner(args):
        if "-mkdir" in args:
            mkdir_started.set()
            assert other_started.wait(5)  # luồng thứ hai đã sắp put khi mkdir còn đang chạy
            with lock:
                calls.append("mkdir")
            mkdir_done.set()
        else:
            with lock:
                calls.append("put" if mkdir_done.is_set() else "put-before-mkdir")
        return res()

    cli = HdfsCli(runner=runner)
    t1 = threading.Thread(target=cli.put, args=(Path("/tmp/a.part"), "/raw/x/year=2023/a.psv"))
    t1.start()
    assert mkdir_started.wait(5)

    def second():
        other_started.set()
        cli.put(Path("/tmp/b.part"), "/raw/x/year=2023/b.psv")

    t2 = threading.Thread(target=second)
    t2.start()
    t1.join(10)
    t2.join(10)
    assert calls == ["mkdir", "put", "put"]


def test_get_copies_hdfs_file_to_local_path():
    cli, calls = make([res()])
    cli.get("/raw/ghcnh/psv/year=2023/a.psv", Path("/e2/psv/a.psv.part"))
    assert calls == [["hdfs", "dfs", "-get", "/raw/ghcnh/psv/year=2023/a.psv", str(Path("/e2/psv/a.psv.part"))]]


def test_list_sizes_parses_ls_long_format():
    out = ("Found 4 items\n"
           "-rw-r--r--   1 root supergroup          0 2026-11-30 10:00 /e5/w/_SUCCESS\n"
           "-rw-r--r--   1 root supergroup      12345 2026-11-30 10:00 /e5/w/part-00000-a.snappy.parquet\n"
           "drwxr-xr-x   - root supergroup          0 2026-11-30 10:00 /e5/w/sub\n"
           "-rw-r--r--   1 root supergroup        678 2026-11-30 10:00 /e5/w/part-00001-a.snappy.parquet\n")
    cli, calls = make([res(out=out)])
    assert cli.list_sizes("/e5/w") == {"_SUCCESS": 0, "part-00000-a.snappy.parquet": 12345, "part-00001-a.snappy.parquet": 678}
    assert calls == [["hdfs", "dfs", "-ls", "/e5/w"]]


def test_list_sizes_missing_dir_is_empty_and_other_failure_raises():
    cli, _ = make([res(rc=1, err="ls: `/x': No such file or directory"), res(rc=1, err="ls: boom")])
    assert cli.list_sizes("/x") == {}
    with pytest.raises(RuntimeError, match="boom"):
        cli.list_sizes("/x")


def test_get_failure_raises():
    cli, _ = make([res(rc=1, err="get: boom")])
    with pytest.raises(RuntimeError, match="boom"):
        cli.get("/raw/a.psv", Path("/e2/a.psv.part"))
