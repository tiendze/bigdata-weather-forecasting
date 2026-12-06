"""Code nhóm viết (không thuộc thuml).

Test phần không cần Spark của E2 (Pandas 1 máy vs Spark cụm): tiến trình con Pandas có giới hạn RAM (oom), quyết định
skipped_after_oom, fetch bản sao cục bộ với HdfsClient giả, lặp 1 + n lần, bảng tóm tắt, so khớp hai engine, hình.
Chạy trên host: python -m pytest tests/experiments/test_e2.py -q (test parity Pandas = Spark nằm ở tests/spark/test_e2_job.py).
"""
import csv
import json
import signal
import sys
from pathlib import Path

import pytest

from bdwf.experiments import e2_job as e2

HEADER = "STATION|Station_name|Year|Month|DATE|temperature|temperature_Quality_Code|wind_speed"


# ---------- tiến trình con có giới hạn RAM ----------

ALLOC_AND_HOLD = (
    "import time\n"
    "chunks = []\n"
    "for _ in range(40):\n"
    "    chunks.append(b'\\x01' * 25_000_000)\n"     # 25 MB mỗi lần, ghi thật vào trang nhớ (không phải bytes(n))
    "    time.sleep(0.02)\n"
    "time.sleep(30)\n"                                # giữ bộ nhớ, không tự thoát -> chỉ có thể kết thúc vì bị kill
)


def test_run_child_kills_at_cap_and_records_peak():
    r = e2.run_child([sys.executable, "-c", ALLOC_AND_HOLD], mem_cap_gb=0.3, poll_s=0.05)
    assert r["killed_at_cap"] is True
    assert r["peak_footprint_gb"] >= 0.3 and 0 < r["peak_rss_gb"] <= r["peak_footprint_gb"]
    assert e2.child_status(r) == "oom"
    for k in ("returncode", "peak_swap_used_gb", "swap_used_start_gb", "stderr_tail", "peak_child_swap_gb",
              "swap_measured"):
        assert k in r


def test_run_child_cap_counts_child_swap_not_only_rss(monkeypatch):
    # tiến trình nhỏ (RSS vài chục MB) nhưng "đã ra swap" 0.4 GB: footprint chạm cap 0.3 GB -> bị kill
    monkeypatch.setattr(e2, "_proc_swap", lambda pid: 400_000_000)
    r = e2.run_child([sys.executable, "-c", "import time; time.sleep(30)"], mem_cap_gb=0.3, poll_s=0.05)
    assert r["killed_at_cap"] is True and e2.child_status(r) == "oom"
    assert r["peak_rss_gb"] < 0.3 <= r["peak_footprint_gb"]
    assert r["peak_child_swap_gb"] >= 0.4 and r["swap_measured"] is True


def test_proc_swap_reads_vmswap_or_none(tmp_path):
    import os

    v = e2._proc_swap(os.getpid())
    if Path("/proc/self/status").exists():          # Linux (container)
        assert isinstance(v, int) and v >= 0
    else:                                           # Windows: không đọc được -> None, footprint = RSS
        assert v is None


def test_e2_dir_problem_by_mount_type_and_path():
    mounts = [("/", "overlay"), ("/workspace", "9p"), ("/e2", "ext4"), ("/opt/bdwf/conf", "9p")]
    assert e2.e2_dir_problem("/e2", mounts) is None                              # bind từ ext4 của WSL
    assert e2.e2_dir_problem("/e2/psv", mounts) is None
    assert "9p" in e2.e2_dir_problem("/e2", [("/", "overlay"), ("/e2", "9p")])  # host dir dưới /mnt/c
    assert "drvfs" in e2.e2_dir_problem("/data/x", [("/", "ext4"), ("/data", "drvfs")])
    assert "fuse" in e2.e2_dir_problem("/data/x", [("/", "ext4"), ("/data", "fuse.sshfs")])
    assert e2.e2_dir_problem("/e2x", [("/", "ext4"), ("/e2", "9p")]) is None     # /e2 không phải tiền tố của /e2x
    assert e2.e2_dir_problem("/workspace/e2", []) is not None                   # chạy ngoài container
    assert e2.e2_dir_problem("/mnt/c/bdwf-e2", [("/", "ext4")]) is not None
    assert e2.e2_dir_problem("/home/u/bdwf-e2", [("/", "ext4")]) is None


def test_run_child_memory_error_is_oom():
    r = e2.run_child([sys.executable, "-c", "raise MemoryError"], mem_cap_gb=5, poll_s=0.05)
    assert not r["killed_at_cap"] and r["returncode"] != 0
    assert e2.child_status(r) == "oom"
    r = e2.run_child([sys.executable, "-c", f"import sys; sys.exit({e2.CHILD_MEMORY_ERROR_RC})"], mem_cap_gb=5,
                     poll_s=0.05)
    assert e2.child_status(r) == "oom"


@pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL chỉ có trên POSIX")
def test_run_child_sigkill_is_oom_but_other_signal_raises():
    r = e2.run_child([sys.executable, "-c", "import os, signal; os.kill(os.getpid(), signal.SIGKILL)"], 5, 0.05)
    assert r["returncode"] == -signal.SIGKILL and e2.child_status(r) == "oom"
    r = e2.run_child([sys.executable, "-c", "import os, signal; os.kill(os.getpid(), signal.SIGTERM)"], 5, 0.05)
    with pytest.raises(RuntimeError):
        e2.child_status(r)


def test_run_child_other_error_raises_not_oom():
    r = e2.run_child([sys.executable, "-c", "raise ValueError('header khác nhau')"], mem_cap_gb=5, poll_s=0.05)
    with pytest.raises(RuntimeError, match="header"):
        e2.child_status(r)


def test_run_child_ok():
    r = e2.run_child([sys.executable, "-c", "x = b'\\x01' * 1_000_000"], mem_cap_gb=5, poll_s=0.05)
    assert r["returncode"] == 0 and not r["killed_at_cap"] and e2.child_status(r) == "ok"
    assert r["peak_rss_gb"] >= 0


def _write_psv(path: Path, rows: list[str], header: str = HEADER) -> Path:
    path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")
    return path


def test_pandas_once_runs_job_in_child_process(tmp_path):
    pytest.importorskip("pandas")
    a = _write_psv(tmp_path / "a.psv", ["S1|A|2023|01|d|10.0|1|3", "S1|A|2023|01|d|20.0||3", "S1|A|2023|01|d|99|2|3"])
    b = _write_psv(tmp_path / "b.psv", ["S2|B|2023|02|d|-1.5|4|", "S2|B|2023|02|d|x|1|"])
    rules = tmp_path / "rules.yaml"
    rules.write_text("qc_pass:\n  default: ['1', '4']\nqc_empty_is_pass: true\n", encoding="utf-8")
    m = e2.e2_pandas_once([a, b], rules, mem_cap_gb=5, poll_s=0.05)
    assert m["status"] == "ok" and m["n_rows_out"] == 2 and m["seconds"] > 0 and m["peak_rss_gb"] > 0
    assert m["checksum"] == {"n_groups": 2, "sum_n_valid": 3, "sum_mean_temperature": pytest.approx(15.0 - 1.5)}


def test_pandas_once_header_mismatch_raises_in_parent(tmp_path):
    pytest.importorskip("pandas")
    a = _write_psv(tmp_path / "a.psv", ["S1|A|2023|01|d|10.0|1|3"])
    b = _write_psv(tmp_path / "b.psv", ["S2|B|2023|02|d|-1.5|4|"], header=HEADER.replace("wind_speed", "x"))
    rules = tmp_path / "rules.yaml"
    rules.write_text("qc_pass:\n  default: ['1']\nqc_empty_is_pass: true\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="b.psv"):
        e2.e2_pandas_once([a, b], rules, mem_cap_gb=5, poll_s=0.05)


# ---------- danh sách file của mức ----------

def _manifest(path: Path, rows: list[tuple[str, int]], node: str = "node-1") -> Path:
    with open(path, "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["key", "hdfs_path", "size_bytes", "status", "fetched_at_utc", "node", "error"])
        for st, size in rows:
            w.writerow([f"hourly/access/by-year/2023/psv/GHCNh_{st}_2023.psv",
                        f"/raw/ghcnh/psv/year=2023/GHCNh_{st}_2023.psv", size, "planned", "", node, ""])
    return path


def test_level_manifests_defaults_to_cluster_directory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    manifests = Path("results/cluster/manifests")
    manifests.mkdir(parents=True)
    path = _manifest(manifests / "ladder_5_node-1.csv", [("AAA", 10)])
    assert e2.level_manifests(5) == [path]


def test_level_files_union_of_node_manifests_dedupe_by_key(tmp_path):
    _manifest(tmp_path / "ladder_5_node-1.csv", [("AAA", 10), ("BBB", 20)])
    _manifest(tmp_path / "ladder_5_node-2.csv", [("BBB", 20), ("CCC", 30)], "node-2")
    _manifest(tmp_path / "ladder_50_node-1.csv", [("ZZZ", 1)])                     # mức khác, không lấy
    files = e2.level_files(5, tmp_path)
    assert [f.hdfs_path.rsplit("_", 2)[1] for f in files] == ["AAA", "BBB", "CCC"]
    assert sum(f.size_bytes for f in files) == 60                                  # status "planned" vẫn được nhận
    assert e2.local_path(tmp_path / "e2", files[0]) == tmp_path / "e2" / "psv" / "GHCNh_AAA_2023.psv"
    with pytest.raises(FileNotFoundError):
        e2.level_files(7, tmp_path)


# ---------- fetch ----------

class FakeHdfs:
    def __init__(self, sizes: dict[str, int], fail: set[str] = frozenset()):
        self.sizes, self.fail, self.calls = sizes, fail, []

    def get(self, hdfs_path: str, local: Path) -> None:
        self.calls.append((hdfs_path, local))
        if local.exists():
            raise RuntimeError("get: File exists")
        if hdfs_path in self.fail:
            raise RuntimeError("get: boom")
        local.write_bytes(b"x" * self.sizes[hdfs_path])


def _files(tmp_path, rows):
    return e2.level_files(1, _manifest(tmp_path / "ladder_1_node-1.csv", rows).parent)


def test_fetch_skips_correct_size_refetches_wrong_size_and_cleans_stale_part(tmp_path):
    files = _files(tmp_path, [("AAA", 5), ("BBB", 7), ("CCC", 3)])
    e2dir = tmp_path / "e2"
    (e2dir / "psv").mkdir(parents=True)
    e2.local_path(e2dir, files[0]).write_bytes(b"x" * 5)                     # đúng size: bỏ qua
    e2.local_path(e2dir, files[1]).write_bytes(b"x" * 2)                     # sai size: tải lại
    Path(str(e2.local_path(e2dir, files[2])) + ".part").write_bytes(b"x")    # .part dở của lần trước
    hdfs = FakeHdfs({f.hdfs_path: f.size_bytes for f in files})
    rep = e2.fetch_level(files, e2dir, hdfs, reserve_gb=0, disk_free=lambda p: 10**12, log=lambda *a: None)
    assert (rep["n_present"], rep["n_fetched"], rep["n_failed"]) == (1, 2, 0)
    assert [c[0] for c in hdfs.calls] == [files[1].hdfs_path, files[2].hdfs_path]
    for f in files:
        assert e2.local_path(e2dir, f).stat().st_size == f.size_bytes
    assert not list((e2dir / "psv").glob("*.part"))
    rep = e2.fetch_level(files, e2dir, hdfs, reserve_gb=0, disk_free=lambda p: 10**12, log=lambda *a: None)
    assert (rep["n_present"], rep["n_fetched"]) == (3, 0)                     # chạy lại: không tải gì


def test_fetch_failure_and_size_mismatch_counted_no_final_file(tmp_path):
    files = _files(tmp_path, [("AAA", 5), ("BBB", 7)])
    e2dir = tmp_path / "e2"
    hdfs = FakeHdfs({files[0].hdfs_path: 4, files[1].hdfs_path: 7}, fail={files[1].hdfs_path})  # AAA về thiếu byte
    rep = e2.fetch_level(files, e2dir, hdfs, reserve_gb=0, disk_free=lambda p: 10**12, log=lambda *a: None)
    assert rep["n_failed"] == 2 and rep["n_fetched"] == 0
    assert not any((e2dir / "psv").iterdir())                                   # không file thật, không .part


def test_fetch_refuses_when_free_space_minus_to_fetch_below_reserve(tmp_path):
    files = _files(tmp_path, [("AAA", 5 * 10**9), ("BBB", 5 * 10**9)])
    hdfs = FakeHdfs({})
    seen = []
    free = {"e2": 100 * 10**9, "host": 29 * 10**9}                            # ổ host (C:) nhỏ hơn: dùng số nhỏ nhất
    with pytest.raises(e2.InsufficientSpace, match="reserve"):
        e2.fetch_level(files, tmp_path / "e2", hdfs, reserve_gb=20, check_dirs=[tmp_path],
                       disk_free=lambda p: free["e2"] if Path(p).name == "psv" else free["host"], log=seen.append)
    assert hdfs.calls == []
    assert any("10.00 GB" in s for s in seen)                                  # in số byte còn phải tải
    free["host"] = 31 * 10**9
    hdfs.sizes = {f.hdfs_path: 1 for f in files}                              # fake ghi 1 byte -> lệch size, không sao
    e2.fetch_level(files, tmp_path / "e2", hdfs, reserve_gb=20, check_dirs=[tmp_path],
                   disk_free=lambda p: free["e2"] if Path(p).name == "psv" else free["host"], log=seen.append)
    assert len(hdfs.calls) == 2


def test_missing_local_lists_absent_or_wrong_size(tmp_path):
    files = _files(tmp_path, [("AAA", 5), ("BBB", 7)])
    e2dir = tmp_path / "e2"
    (e2dir / "psv").mkdir(parents=True)
    e2.local_path(e2dir, files[0]).write_bytes(b"x" * 5)
    e2.local_path(e2dir, files[1]).write_bytes(b"x" * 6)
    assert e2.missing_local(files, e2dir) == [files[1]]


def _fetch_record(out: Path) -> dict:
    (p,) = (out / "benchmarks/E2/fetch").glob("*.json")
    rec = json.loads(p.read_text(encoding="utf-8"))
    assert rec["experiment"] == "E2_fetch" and not list((out / "benchmarks/E2").glob("*.json"))      # không lẫn vào kết quả E2
    return rec


def _fetch_args(tmp_path, *extra):
    man = tmp_path / "man"
    man.mkdir(exist_ok=True)
    _manifest(man / "ladder_1_node-1.csv", [("AAA", 5), ("BBB", 7)])
    return ["fetch", "--level", "1", "--manifests-dir", str(man), "--out-dir", str(tmp_path / "res"), *extra]


def test_cli_fetch_refuses_e2_dir_on_windows_drive_and_records_it(tmp_path, monkeypatch):
    import bdwf.ingest.hdfs as h

    monkeypatch.setattr(h, "HdfsCli", lambda: pytest.fail("không được tải"))
    assert e2.main(_fetch_args(tmp_path, "--e2-dir", "/workspace/e2")) == 2
    rec = _fetch_record(tmp_path / "res")
    assert rec["metrics"]["decision"] == "refused_path" and "/workspace" in rec["metrics"]["reason"]
    assert rec["config"]["level"] == 1 and rec["config"]["n_files"] == 2 and rec["config"]["total_bytes"] == 12


def test_cli_fetch_refused_space_writes_record(tmp_path):
    assert e2.main(_fetch_args(tmp_path, "--e2-dir", str(tmp_path / "e2"), "--reserve-gb", "1e9",
                               "--host-fs", str(tmp_path))) == 2
    m = _fetch_record(tmp_path / "res")["metrics"]
    assert m["decision"] == "refused_space" and m["to_fetch_bytes"] == 12 and m["reserve_gb"] == 1e9
    assert set(m["free_bytes"]) == {str(tmp_path / "e2" / "psv"), str(tmp_path)}
    assert m["min_free_dir"] in m["free_bytes"]


def test_cli_fetch_ok_writes_record_with_counts_and_seconds(tmp_path, monkeypatch):
    import bdwf.ingest.hdfs as h

    hdfs = FakeHdfs({"/raw/ghcnh/psv/year=2023/GHCNh_AAA_2023.psv": 5, "/raw/ghcnh/psv/year=2023/GHCNh_BBB_2023.psv": 7})
    monkeypatch.setattr(h, "HdfsCli", lambda: hdfs)
    assert e2.main(_fetch_args(tmp_path, "--e2-dir", str(tmp_path / "e2"), "--reserve-gb", "0")) == 0
    m = _fetch_record(tmp_path / "res")["metrics"]
    assert (m["decision"], m["n_fetched"], m["n_present"], m["n_failed"]) == ("ok", 2, 0, 0)
    assert m["seconds"] >= 0 and m["to_fetch_bytes"] == 12


# ---------- lặp 1 + n lần ----------

def _seq(statuses):
    it = iter(statuses)

    def fn():
        s = next(it)
        return {"seconds": 2.0 if s == "ok" else None, "peak_rss_gb": 1.0, "status": s, "n_rows_out": 4,
                "checksum": {"n_groups": 4, "sum_n_valid": 9, "sum_mean_temperature": 1.5} if s == "ok" else None}
    return fn


def test_repeat_level_all_ok_summarises_job_seconds_and_wall_seconds():
    r = e2.repeat_level(_seq(["ok"] * 4), 3)
    assert r["status"] == "ok" and len(r["runs"]) == 3
    assert r["summary"]["seconds"]["mean"] == 2.0                    # thời gian job, không bị thời gian runner ghi đè
    assert "wall_seconds" in r["summary"] and "peak_rss_gb" in r["summary"]
    assert r["checksum"]["n_groups"] == 4 and r["runs_checksums_agree"] is True
    assert {"start_utc", "end_utc", "wall_seconds", "metrics"} <= set(r["first_run"])


def test_repeat_level_stops_after_first_run_oom():
    calls = []
    fn = _seq(["oom"] * 4)
    r = e2.repeat_level(lambda: calls.append(1) or fn(), 3)
    assert len(calls) == 1 and r["runs"] == [] and r["summary"] == {}
    assert r["status"] == "oom" and r["first_run"]["metrics"]["status"] == "oom" and r["checksum"] is None


def test_repeat_level_later_oom_is_kept_and_marks_level():
    r = e2.repeat_level(_seq(["ok", "ok", "oom", "ok"]), 3)
    assert r["status"] == "oom" and len(r["runs"]) == 3
    assert r["runs"][1]["metrics"]["status"] == "oom"
    assert "seconds" not in r["summary"] and "peak_rss_gb" in r["summary"]   # chỉ tóm tắt số có ở MỌI lần


def test_repeat_level_rejects_small_n():
    with pytest.raises(ValueError):
        e2.repeat_level(_seq(["ok"]), 2)


# ---------- so khớp hai engine ----------

def test_checksum_disagreements():
    a = {"n_groups": 4, "sum_n_valid": 9, "sum_mean_temperature": 12.5}
    assert e2.checksum_disagreements(a, dict(a)) == []
    assert e2.checksum_disagreements(a, {**a, "sum_mean_temperature": 12.5 * (1 + 1e-12)}) == []
    for k, v in (("n_groups", 5), ("sum_n_valid", 8), ("sum_mean_temperature", 12.6)):
        d = e2.checksum_disagreements(a, {**a, k: v})
        assert len(d) == 1 and k in d[0]


# ---------- skipped_after_oom và CLI ----------

def _rec(engine, level, status, packing=None, seconds=None, checksum=None, total_bytes=None, wall=3.0):
    first = None if status == "skipped_after_oom" else {
        "start_utc": "a", "end_utc": "b", "wall_seconds": wall,
        "metrics": {"seconds": seconds, "peak_rss_gb": 7.1 if status == "oom" else 2.0, "status": status,
                    "n_rows_out": 4 if checksum else None, "checksum": checksum}}
    summary = {} if status != "ok" else {
        "seconds": {"first_run": seconds, "mean": seconds, "std": 0.1, "n_measured": 3},
        "wall_seconds": {"first_run": wall, "mean": wall, "std": 0.1, "n_measured": 3}}
    return {"experiment": "E2", "timestamp_utc": "t", "git_commit": "c" * 40, "git_dirty": False,
            "config": {"engine": engine, "level": level, "spark_packing": packing,
                       "total_bytes": total_bytes or level * 10**9},
            "metrics": {"status": status, "first_run": first, "runs": [], "summary": summary, "checksum": checksum}}


def _dump(d: Path, name: str, rec) -> None:
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_text(json.dumps(rec), encoding="utf-8")


def test_oom_result_below_only_smaller_level_same_engine(tmp_path):
    d = tmp_path / "benchmarks/E2"
    _dump(d, "20261128T000000Z_a.json", _rec("pandas", 5, "oom"))
    _dump(d, "20261128T000001Z_b.json", _rec("spark", 1, "oom"))
    _dump(d, "network.json", {"x": 1})
    assert e2.oom_result_below(tmp_path, "pandas", 20) == "20261128T000000Z_a.json"
    assert e2.oom_result_below(tmp_path, "pandas", 5) is None                  # cùng mức: được đo lại
    assert e2.oom_result_below(tmp_path, "pandas", 1) is None
    assert e2.oom_result_below(tmp_path, "spark", 5) == "20261128T000001Z_b.json"
    assert e2.oom_result_below(tmp_path / "none", "pandas", 80) is None


def test_cli_pandas_after_smaller_oom_writes_skipped_without_running(tmp_path, monkeypatch):
    man = tmp_path / "man"
    man.mkdir()
    _manifest(man / "ladder_20_node-1.csv", [("AAA", 10), ("BBB", 20)])
    out = tmp_path / "res"
    _dump(out / "benchmarks/E2", "20261128T000000Z_a.json", _rec("pandas", 5, "oom"))
    monkeypatch.setattr(e2, "e2_level", lambda *a, **k: pytest.fail("không được chạy"))
    assert e2.main(["run", "--engine", "pandas", "--level", "20", "--manifests-dir", str(man),
                    "--out-dir", str(out), "--e2-dir", str(tmp_path / "e2")]) == 0
    (rec_path,) = [p for p in (out / "benchmarks/E2").glob("*.json") if p.name != "20261128T000000Z_a.json"]
    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    assert rec["metrics"]["status"] == "skipped_after_oom" and rec["metrics"]["first_run"] is None
    assert rec["metrics"]["after_oom_result"] == "20261128T000000Z_a.json"
    assert rec["config"]["level"] == 20 and rec["config"]["n_files"] == 2 and rec["config"]["total_bytes"] == 30
    assert (out / "benchmarks/E2" / "summary.csv").exists()


def test_cli_pandas_refuses_when_local_copy_incomplete(tmp_path, capsys):
    man = tmp_path / "man"
    man.mkdir()
    _manifest(man / "ladder_1_node-1.csv", [("AAA", 10)])
    with pytest.raises(SystemExit) as ex:
        e2.main(["run", "--engine", "pandas", "--level", "1", "--manifests-dir", str(man),
                 "--out-dir", str(tmp_path / "res"), "--e2-dir", str(tmp_path / "e2")])
    assert ex.value.code == 2
    assert "fetch" in capsys.readouterr().err
    assert not (tmp_path / "res").exists()


# ---------- bảng tóm tắt và hình ----------

CS = {"n_groups": 4, "sum_n_valid": 9, "sum_mean_temperature": 1.5}


def _results(tmp_path):
    d = tmp_path / "benchmarks/E2"
    _dump(d, "20261128T000001Z_a.json", _rec("pandas", 1, "ok", seconds=10.0, checksum=CS))
    _dump(d, "20261128T000002Z_b.json", _rec("spark", 1, "ok", "default", seconds=30.0, checksum=CS))
    _dump(d, "20261128T000003Z_c.json", _rec("spark", 1, "ok", "one-file", seconds=20.0,
                                             checksum={**CS, "sum_n_valid": 8}))
    _dump(d, "20261128T000004Z_d.json", _rec("pandas", 5, "oom", wall=40.0))
    _dump(d, "20261128T000005Z_e.json", _rec("spark", 5, "ok", "default", seconds=60.0, checksum=CS))
    _dump(d, "20261128T000006Z_f.json", _rec("pandas", 20, "skipped_after_oom"))
    _dump(d, "network.json", {"x": 1})
    return d


def test_write_summary_rows_for_ok_oom_and_skipped_with_engines_agree(tmp_path):
    d = _results(tmp_path)
    out = e2.write_summary_csv(tmp_path, log=lambda *a: None)
    assert out == d / "summary.csv"
    with open(out, encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert list(rows[0]) == e2.SUMMARY_COLUMNS
    by = {(r["result_file"], r["metric"]): r for r in rows}
    ok = by[("20261128T000001Z_a.json", "seconds")]
    assert (ok["engine"], ok["level"], ok["status"], ok["mean"], ok["n_measured"]) == ("pandas", "1", "ok", "10.0", "3")
    assert ok["engines_agree"] == "False"                         # spark one-file có sum_n_valid khác
    oom = by[("20261128T000004Z_d.json", "peak_rss_gb")]           # oom vẫn có dòng: first_run, không mean/std
    assert (oom["status"], oom["first_run"], oom["mean"]) == ("oom", "7.1", "")
    assert by[("20261128T000004Z_d.json", "wall_seconds")]["first_run"] == "40.0"
    skip = by[("20261128T000006Z_f.json", "")]
    assert skip["status"] == "skipped_after_oom" and skip["level"] == "20"
    assert by[("20261128T000005Z_e.json", "seconds")]["engines_agree"] == ""    # mức 5: Pandas không ok
    assert by[("20261128T000005Z_e.json", "seconds")]["spark_packing"] == "default"


def test_level_agreement_true_when_all_pairs_match(tmp_path):
    recs = [("a", _rec("pandas", 1, "ok", seconds=1.0, checksum=CS)),
            ("b", _rec("spark", 1, "ok", "default", seconds=1.0, checksum=dict(CS)))]
    agree, problems = e2.level_agreement(recs)
    assert agree == {1: True} and problems == []


def test_plot_e2_writes_png(tmp_path):
    pytest.importorskip("matplotlib")
    _results(tmp_path)
    png = tmp_path / "fig" / "e2.png"
    e2.plot_e2(tmp_path, png)
    assert png.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"


def test_plot_e2_oom_label_says_ram_cap_reached_using_record_cap(tmp_path, monkeypatch):
    """Ruling 41: oom = RSS+swap chạm giới hạn; nhãn ghi giới hạn lấy từ bản ghi (mem_cap_gb), không phải "hết RAM"."""
    pytest.importorskip("matplotlib")
    from bdwf.experiments import plots

    rec = _rec("pandas", 5, "oom", wall=40.0)
    rec["config"]["mem_cap_gb"] = 7.0
    _dump(tmp_path / "benchmarks/E2", "20261128T000004Z_d.json", rec)
    texts = []
    real_save = plots._save

    def spy(fig, png):
        ax = fig.axes[0]
        texts.extend(t.get_text() for t in ax.texts)
        texts.extend(t.get_text() for t in ax.get_legend().get_texts())
        real_save(fig, png)

    monkeypatch.setattr(plots, "_save", spy)
    e2.plot_e2(tmp_path, tmp_path / "fig" / "e2.png")
    joined = "\n".join(texts)
    assert "chạm giới hạn RAM 7 GB (oom)" in joined and "hết RAM" not in joined
