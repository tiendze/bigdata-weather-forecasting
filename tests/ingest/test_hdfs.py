"""Test dựng lệnh `hdfs dfs` của HdfsCli bằng runner giả (không cần Hadoop)."""
from pathlib import Path
from types import SimpleNamespace

import pytest

from bdwf.ingest.hdfs import HdfsCli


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
