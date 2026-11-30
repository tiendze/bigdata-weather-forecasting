"""Code nhóm viết (không thuộc thuml).

Test phần chuẩn bị dữ liệu của E5 trong `bdwf.experiments.e5_predict` (FR-SRV-2, G6) không cần Spark/HDFS:
chọn trạm theo mức (lồng nhau, xếp hạng như `top_stations_by_coverage`), kiểm cấu hình model, lọc stats,
tên thư mục cửa sổ và `fetch_windows` (bỏ qua file đủ size, từ chối thư mục trên ổ Windows) với HDFS giả.
Phần `prepare` trên Spark nằm ở tests/spark/test_e5_prepare.py.
"""
import json
from pathlib import Path

import pytest

from bdwf.experiments import e5_predict as E
from tests.helpers.tiny_export import CHANNELS     # bản chép của bdwf.spark.features.CHANNELS (chạy được khi không có pyspark)

K = list(CHANNELS)


# ---------- mức, trạm, cấu hình ----------

def test_parse_levels():
    assert E.parse_levels("100, 500,all") == [100, 500, "all"]
    assert E.parse_levels("ALL") == ["all"]
    for bad in ("", "0", "-3", "x", "1,,2"):
        with pytest.raises(ValueError):
            E.parse_levels(bad)


def test_select_stations_nested_in_rank_order():
    ranked = ["B", "C", "A", "D"]
    assert E.select_stations(ranked, 1) == ["B"]
    assert E.select_stations(ranked, 3) == ["B", "C", "A"]
    assert E.select_stations(ranked, "all") == ranked
    assert E.select_stations(ranked, 4) == ranked
    for n in (1, 2, 3):                                        # lồng nhau
        assert E.select_stations(ranked, n + 1)[:n] == E.select_stations(ranked, n)


def test_select_stations_level_above_kept_is_clear_error():
    with pytest.raises(ValueError, match=r"mức 5.*4 trạm"):
        E.select_stations(["A", "B", "C", "D"], 5)


def test_common_lookback_horizon():
    assert E.common_lookback_horizon([{"lookback": 96, "horizon": 8}, {"lookback": 96, "horizon": 8, "x": 1}]) == (96, 8)
    with pytest.raises(ValueError, match="horizon"):
        E.common_lookback_horizon([{"lookback": 96, "horizon": 8}, {"lookback": 96, "horizon": 16}])
    with pytest.raises(ValueError, match="lookback"):
        E.common_lookback_horizon([{"lookback": 96, "horizon": 8}, {"lookback": 48, "horizon": 8}])
    with pytest.raises(ValueError):
        E.common_lookback_horizon([])


def full_stats(stations):
    return {f"{s}__{c}": {"mean": 1.0, "std": 2.0, "n": 5} for s in stations for c in K}


def test_filter_stats_keeps_only_level_stations():
    stats = full_stats(["A", "B", "C"])
    out = E.filter_stats(stats, ["C", "A"], K)
    assert set(out) == {f"{s}__{c}" for s in ("A", "C") for c in K}
    assert all(out[k] == stats[k] for k in out)


def test_filter_stats_missing_station_or_channel_fails_on_driver():
    stats = full_stats(["A", "B"])
    with pytest.raises(ValueError, match="Z"):
        E.filter_stats(stats, ["A", "Z"], K)
    del stats[f"B__{K[3]}"]
    with pytest.raises(ValueError, match=K[3]):
        E.filter_stats(stats, ["B"], K)


def test_windows_dir_names():
    assert E.windows_dir("hdfs:///e5/windows/", "n1", 100, 112) == "hdfs:///e5/windows/n1/n100_k112"
    assert E.windows_dir("hdfs:///e5/windows", "n3", "all", 112) == "hdfs:///e5/windows/n3/nall_k112"


def test_station_record_small_and_large():
    small = E.station_record(["B", "A"])
    assert small["stations"] == ["B", "A"] and small["n"] == 2 and len(small["sha1"]) == 40
    names = [f"ST{i:04d}" for i in range(500)]
    big = E.station_record(names)
    assert "stations" not in big and big["first"] == "ST0000" and big["last"] == "ST0499" and big["n"] == 500
    assert big["sha1"] == E.station_record(list(names))["sha1"] != E.station_record(names[::-1])["sha1"]


# ---------- fetch_windows ----------

class FakeHdfs:
    """HDFS giả: `remote` = {tên: bytes}; ghi nhật ký get; `corrupt` = tên trả file sai size."""

    def __init__(self, remote, corrupt=()):
        self.remote, self.corrupt, self.gets, self.lists = remote, set(corrupt), [], 0

    def list_sizes(self, hdfs_dir):
        self.lists += 1
        return {k: len(v) for k, v in self.remote.items()}

    def get(self, hdfs_path, local):
        name = hdfs_path.rsplit("/", 1)[-1]
        self.gets.append(name)
        data = self.remote[name]
        Path(local).write_bytes(data[:-1] if name in self.corrupt else data)


REMOTE = {"part-00000-a.snappy.parquet": b"x" * 10, "part-00001-a.snappy.parquet": b"y" * 20,
          "_SUCCESS": b"", ".part-00000-a.snappy.parquet.crc": b"c"}


def test_fetch_downloads_parquet_parts_only(tmp_path):
    h = FakeHdfs(dict(REMOTE))
    rep = E.fetch_windows("hdfs:///e5/windows/n1/n2_k4", tmp_path / "w", h, mounts=[], log=lambda s: None)
    assert sorted(p.name for p in (tmp_path / "w").iterdir()) == ["part-00000-a.snappy.parquet", "part-00001-a.snappy.parquet"]
    assert rep["n_files"] == 2 and rep["n_fetched"] == 2 and rep["n_present"] == 0 and rep["n_failed"] == 0
    assert rep["bytes"] == 30


def test_fetch_rerun_skips_files_with_same_size(tmp_path):
    h = FakeHdfs(dict(REMOTE))
    E.fetch_windows("hdfs:///d", tmp_path / "w", h, mounts=[], log=lambda s: None)
    h.gets.clear()
    rep = E.fetch_windows("hdfs:///d", tmp_path / "w", h, mounts=[], log=lambda s: None)
    assert h.gets == [] and rep["n_present"] == 2 and rep["n_fetched"] == 0


def test_fetch_refetches_wrong_size_and_removes_stale_parts(tmp_path):
    h = FakeHdfs(dict(REMOTE))
    d = tmp_path / "w"
    E.fetch_windows("hdfs:///d", d, h, mounts=[], log=lambda s: None)
    (d / "part-00001-a.snappy.parquet").write_bytes(b"short")                  # sai size
    (d / "part-00009-old.snappy.parquet").write_bytes(b"old")                  # file của lần ghi trước, không còn trên HDFS
    h.gets.clear()
    rep = E.fetch_windows("hdfs:///d", d, h, mounts=[], log=lambda s: None)
    assert h.gets == ["part-00001-a.snappy.parquet"] and rep["n_present"] == 1 and rep["n_fetched"] == 1
    assert rep["n_removed_stale"] == 1 and not (d / "part-00009-old.snappy.parquet").exists()
    assert (d / "part-00001-a.snappy.parquet").read_bytes() == b"y" * 20


def test_fetch_reports_wrong_size_download_and_leaves_no_part(tmp_path):
    h = FakeHdfs(dict(REMOTE), corrupt={"part-00001-a.snappy.parquet"})
    rep = E.fetch_windows("hdfs:///d", tmp_path / "w", h, mounts=[], log=lambda s: None)
    assert rep["n_failed"] == 1 and rep["n_fetched"] == 1 and "part-00001" in rep["failed"][0]
    assert not list((tmp_path / "w").glob("*.part*")) and not (tmp_path / "w" / "part-00001-a.snappy.parquet").exists()


def test_fetch_empty_remote_dir_raises(tmp_path):
    with pytest.raises(ValueError, match="không có file"):
        E.fetch_windows("hdfs:///d", tmp_path / "w", FakeHdfs({"_SUCCESS": b""}), mounts=[], log=lambda s: None)


@pytest.mark.parametrize("local,mounts", [("/mnt/c/e5", []), ("/workspace/e5", []), ("/e2/e5", [("/e2", "9p")]),
                                          ("/e2/e5", [("/", "ext4"), ("/e2", "fuse.drvfs")])])
def test_fetch_refuses_windows_drive_before_touching_anything(tmp_path, local, mounts):
    h = FakeHdfs(dict(REMOTE))
    with pytest.raises(ValueError, match="ổ Windows|/mnt|/workspace"):
        E.fetch_windows("hdfs:///d", local, h, mounts=mounts, log=lambda s: None)
    assert h.lists == 0 and h.gets == []


def test_local_windows_dir_layout():
    assert E.local_windows_dir("/home/u/e2", "n2", 500, 112) == Path("/home/u/e2/e5/windows/n2/n500_k112")


def test_cli_prepare_and_fetch_args():
    a = E.parse_args(["prepare", "--features", "hdfs:///features/global_3h", "--model", "hdfs:///models/A_h8_l96",
                      "--model", "hdfs:///models/B_h8_l96", "--levels", "100,all", "--last-n", "112",
                      "--nodes-label", "n1"])
    assert a.cmd == "prepare" and a.levels == [100, "all"] and a.n_files == 52 and a.last_n == 112
    assert a.model == ["hdfs:///models/A_h8_l96", "hdfs:///models/B_h8_l96"] and a.out_root == "hdfs:///e5/windows"
    f = E.parse_args(["fetch", "--level", "all", "--nodes-label", "n1", "--k", "112", "--e2-dir", "/home/u/e2"])
    assert f.cmd == "fetch" and f.level == "all" and f.k == 112
    with pytest.raises(SystemExit):
        E.parse_args(["prepare", "--features", "f", "--model", "m", "--levels", "0", "--last-n", "1", "--nodes-label", "n1"])
