"""Code nhóm viết (không thuộc thuml).

Test phần không cần Spark của E3 (Spark trên 1 / 2 / 3 node, E3): speedup/efficiency từ bảng kết quả giả, ánh xạ tên node
<-> hostname và kiểm tập worker, e3_run với Spark giả, CLI (từ chối khi sai worker thì không ghi gì), bảng tóm tắt,
attach-monitor trên CSV giả, hình.
Chạy trên host: python -m pytest tests/experiments/test_e3.py -q
"""
import csv
import json
from pathlib import Path

import pytest

from bdwf.experiments import e3_scaling as e3

CS = {"n_groups": 4, "sum_n_valid": 100, "sum_mean_temperature": 12.5}
SUFFIX = ".tail61f4d5.ts.net"


def _execs(*shorts, driver_port=7079):
    return [{"host": e3.NODE_HOSTS[s] + SUFFIX, "port": 7080 + i, "total_on_heap_storage_memory": 1}
            for i, s in enumerate(shorts)]


def _rec(level, workers, mean, total_cores, label="tailscale-internet", cpw=None, std=1.0):
    return {"experiment": "E3", "timestamp_utc": "2026-11-29T10:00:00Z", "git_commit": "abc", "git_dirty": False,
            "config": {"level": level, "workers": workers, "n_nodes": len(workers), "cores_per_worker": cpw,
                       "total_cores": total_cores, "network_label": label},
            "metrics": {"status": "ok", "summary": {"seconds": {"first_run": mean + 5, "mean": mean, "std": std,
                                                                 "n_measured": 3}},
                        "checksum": CS, "runs_checksums_agree": True}}


def _dump(d, name, rec):
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_text(json.dumps(rec), encoding="utf-8")


# ---------- speedup / efficiency ----------

def test_speedup_rows_speedup_efficiency_per_core_vs_one_node_baseline():
    recs = [("a.json", _rec(1, ["node-3"], 100.0, 12)),
            ("b.json", _rec(1, ["node-2", "node-3"], 40.0, 20)),
            ("c.json", _rec(1, ["node-1", "node-2", "node-3"], 25.0, 26))]
    rows = {r["result_file"]: r for r in e3.speedup_rows(recs)}
    assert rows["a.json"]["speedup"] == pytest.approx(1.0) and rows["a.json"]["efficiency"] == pytest.approx(1.0)
    assert rows["b.json"]["speedup"] == pytest.approx(2.5)
    assert rows["b.json"]["efficiency"] == pytest.approx(2.5 / 2)
    assert rows["b.json"]["per_core_speedup"] == pytest.approx(2.5 / (20 / 12))
    assert rows["c.json"]["speedup"] == pytest.approx(4.0)
    assert rows["c.json"]["efficiency"] == pytest.approx(4.0 / 3)
    assert rows["c.json"]["per_core_speedup"] == pytest.approx(4.0 / (26 / 12))
    assert (rows["b.json"]["mean"], rows["b.json"]["std"], rows["b.json"]["n_measured"]) == (40.0, 1.0, 3)


def test_speedup_rows_missing_baseline_gives_none_not_error():
    rows = e3.speedup_rows([("b.json", _rec(5, ["node-2", "node-3"], 40.0, 20))])
    assert rows[0]["speedup"] is None and rows[0]["efficiency"] is None and rows[0]["per_core_speedup"] is None
    assert rows[0]["mean"] == 40.0


def test_speedup_rows_groups_by_network_level_and_cores_per_worker():
    recs = [("a.json", _rec(1, ["node-3"], 100.0, 12)),
            ("b.json", _rec(5, ["node-3"], 400.0, 12)),
            ("c.json", _rec(5, ["node-2", "node-3"], 200.0, 20)),
            ("d.json", _rec(5, ["node-2", "node-3"], 90.0, 20, label="same-wifi")),      # wifi khác: không có baseline
            ("e.json", _rec(5, ["node-2", "node-3"], 150.0, 8, cpw=4)),                    # cores/worker khác: không có baseline
            ]
    rows = {r["result_file"]: r for r in e3.speedup_rows(recs)}
    assert rows["c.json"]["speedup"] == pytest.approx(2.0)          # baseline = b (mức 5), không phải a (mức 1)
    assert rows["d.json"]["speedup"] is None
    assert rows["e.json"]["speedup"] is None


def test_speedup_rows_baseline_is_latest_one_node_record_of_group():
    recs = [("a.json", _rec(1, ["node-3"], 100.0, 12)), ("b.json", _rec(1, ["node-3"], 50.0, 12)),
            ("c.json", _rec(1, ["node-2", "node-3"], 25.0, 20))]
    rows = {r["result_file"]: r for r in e3.speedup_rows(recs)}
    assert rows["c.json"]["speedup"] == pytest.approx(2.0)


def test_speedup_rows_record_without_summary_has_none_mean():
    bad = _rec(1, ["node-3"], 1.0, 12)
    bad["metrics"]["summary"] = {}
    rows = e3.speedup_rows([("a.json", bad), ("b.json", _rec(1, ["node-2", "node-3"], 40.0, 20))])
    by = {r["result_file"]: r for r in rows}
    assert by["a.json"]["mean"] is None and by["b.json"]["speedup"] is None


# ---------- tên node <-> hostname, kiểm tập worker ----------

def test_short_node_maps_hostname_first_label_case_insensitive():
    assert e3.short_node("laptop-bottb07g.tail61f4d5.ts.net") == "node-1"
    assert e3.short_node("LAPTOP-4S5IK2D8") == "node-2"
    assert e3.short_node("teddy.tail61f4d5.ts.net") == "node-3"
    assert e3.short_node("lạ.example.com") == "lạ"                  # host lạ giữ nhãn đầu để báo trong thông báo lỗi


def test_parse_workers_validates_names_and_dedupes_order():
    assert e3.parse_workers("node-2, node-3") == ["node-2", "node-3"]
    with pytest.raises(ValueError):
        e3.parse_workers("node-2,node-9")
    with pytest.raises(ValueError):
        e3.parse_workers("node-2,node-2")
    with pytest.raises(ValueError):
        e3.parse_workers("")


def test_check_workers_ok_ignores_order_and_extra_executors_per_host():
    ex = _execs("node-3", "node-2") + [{"host": "teddy" + SUFFIX, "port": 9, "total_on_heap_storage_memory": 1}]
    assert e3.check_workers(ex, ["node-2", "node-3"]) is None


def test_check_workers_reports_missing_and_extra():
    msg = e3.check_workers(_execs("node-1", "node-3"), ["node-2", "node-3"])
    assert "node-2" in msg and "node-1" in msg
    assert "không có executor" in e3.check_workers([], ["node-3"])


def test_wait_for_workers_polls_until_match(monkeypatch):
    seen = iter([{"executors": []}, {"executors": _execs("node-3")}, {"executors": _execs("node-3")}])
    monkeypatch.setattr(e3, "spark_node_config", lambda spark: next(seen))
    t = [0.0]
    nc = e3.wait_for_workers(object(), ["node-3"], wait_s=60, poll_s=2, stable_s=0,
                             sleep=lambda s: t.__setitem__(0, t[0] + s), clock=lambda: t[0])
    assert nc["executors"] == _execs("node-3") and t[0] == 2.0


def test_wait_for_workers_times_out_with_mismatch(monkeypatch):
    monkeypatch.setattr(e3, "spark_node_config", lambda spark: {"executors": _execs("node-1", "node-3")})
    t = [0.0]
    with pytest.raises(e3.WorkerMismatch) as ei:
        e3.wait_for_workers(object(), ["node-3"], wait_s=10, poll_s=2, stable_s=0,
                            sleep=lambda s: t.__setitem__(0, t[0] + s), clock=lambda: t[0])
    assert "node-1" in str(ei.value) and t[0] >= 10


def test_wait_for_workers_requires_stable_set_late_executor_resets_the_clock(monkeypatch):
    # node-3 đăng ký trước (khớp), node-2 vào sau 4 s: chưa đủ 5 s ổn định thì phải bắt được và từ chối
    t = [0.0]
    monkeypatch.setattr(e3, "spark_node_config", lambda spark: {
        "executors": _execs("node-3") if t[0] < 4 else _execs("node-2", "node-3")})
    with pytest.raises(e3.WorkerMismatch) as ei:
        e3.wait_for_workers(object(), ["node-3"], wait_s=10, poll_s=2, stable_s=5,
                            sleep=lambda s: t.__setitem__(0, t[0] + s), clock=lambda: t[0])
    assert "node-2" in str(ei.value)


def test_wait_for_workers_returns_after_stable_period(monkeypatch):
    monkeypatch.setattr(e3, "spark_node_config", lambda spark: {"executors": _execs("node-3")})
    t = [0.0]
    e3.wait_for_workers(object(), ["node-3"], wait_s=10, poll_s=2, stable_s=5,
                        sleep=lambda s: t.__setitem__(0, t[0] + s), clock=lambda: t[0])
    assert t[0] == 6.0                                              # lần khớp đầu ở 0 s; ổn định >= 5 s thì trả ở 6 s


def test_wait_for_workers_extra_check_problem_blocks(monkeypatch):
    monkeypatch.setattr(e3, "spark_node_config", lambda spark: {"executors": _execs("node-3")})
    t = [0.0]
    with pytest.raises(e3.WorkerMismatch) as ei:
        e3.wait_for_workers(object(), ["node-3"], wait_s=4, poll_s=2, stable_s=0, extra_check=lambda nc: "master lệch",
                            sleep=lambda s: t.__setitem__(0, t[0] + s), clock=lambda: t[0])
    assert "master lệch" in str(ei.value)


# ---------- worker ALIVE theo master ----------

def _master_json(*pairs):
    return {"workers": [{"host": e3.NODE_HOSTS[n] + SUFFIX, "state": st} for n, st in pairs]}


def test_master_ui_url_from_master_or_override():
    assert e3.master_ui_url("spark://laptop-bottb07g.tail61f4d5.ts.net:7077") == \
        "http://laptop-bottb07g.tail61f4d5.ts.net:8080/json/"
    assert e3.master_ui_url("spark://h:7077", "http://localhost:8081/") == "http://localhost:8081/json/"
    with pytest.raises(ValueError):
        e3.master_ui_url("local[*]")


def test_master_workers_problem_uses_alive_workers_only():
    assert e3.master_workers_problem(_master_json(("node-3", "ALIVE"), ("node-2", "DEAD")), ["node-3"]) is None
    msg = e3.master_workers_problem(_master_json(("node-3", "ALIVE"), ("node-2", "ALIVE")), ["node-3"])
    assert "node-2" in msg and "ALIVE" in msg
    assert "ALIVE" in e3.master_workers_problem(_master_json(), ["node-3"])


# ---------- e3_run với Spark giả ----------

class FakeSpark:
    class _SC:
        applicationId = "app-123"

    sparkContext = _SC()


def _manifest(tmp_path, level=1):
    d = tmp_path / "manifests"
    d.mkdir()
    (d / f"ladder_{level}_node-3.csv").write_text(
        "key,hdfs_path,size_bytes\nk1,/raw/a.psv,100\nk2,/raw/b.psv,200\n", encoding="utf-8")
    return d


def _patch_spark(monkeypatch, executors, after=None, alive=None, packing_log=None, cores=(12, 12)):
    """Spark giả: trước khi đo `spark_node_config` trả `executors`, sau lần đo đầu (e2_spark_once) trả `after`.
    `alive` = các node master báo ALIVE (mặc định đúng host của `executors`). Trả list URL đã hỏi master."""
    packing_log = [] if packing_log is None else packing_log
    state = {"phase": 0}
    after = executors if after is None else after
    alive = sorted({e3.short_node(e["host"]) for e in executors}) if alive is None else alive
    urls = []

    def node_config(spark):
        return {"spark_master": "spark://m:7077", "spark_conf": {}, "default_parallelism": cores[state["phase"]],
                "driver": {"host": "laptop-bottb07g" + SUFFIX, "port": 7079},
                "executors": after if state["phase"] else executors}

    def once(spark, paths, rules):
        state["phase"] = 1
        return {"seconds": 2.0, "peak_rss_gb": None, "status": "ok", "n_rows_out": 4, "checksum": CS, "paths": len(paths)}

    monkeypatch.setattr(e3, "spark_node_config", node_config)
    monkeypatch.setattr(e3, "apply_packing", lambda spark, p: packing_log.append(p))
    monkeypatch.setattr("bdwf.experiments.e2_job.e2_spark_once", once)
    monkeypatch.setattr("bdwf.spark.rules.load_rules", lambda p: {"qc_pass": {"default": ["1"]}, "qc_empty_is_pass": True})
    monkeypatch.setattr(e3, "_http_json", lambda url: urls.append(url) or _master_json(*[(n, "ALIVE") for n in alive]))
    return urls


def _run(tmp_path, workers, **kw):
    return e3.e3_run(1, workers, spark=FakeSpark(), manifests_dir=_manifest(tmp_path), network_label="same-wifi",
                     wait_s=0, stable_s=0, **kw)


def test_e3_run_ok_records_config_and_one_plus_three_runs(tmp_path, monkeypatch):
    log = []
    urls = _patch_spark(monkeypatch, _execs("node-3"), packing_log=log)
    out = _run(tmp_path, ["node-3"], network={"x": 1})
    c, m = out["config"], out["metrics"]
    assert (c["level"], c["n_files"], c["total_bytes"]) == (1, 2, 300)
    assert c["workers"] == ["node-3"] and c["worker_hosts"] == ["teddy"] and c["n_nodes"] == 1
    assert c["total_cores"] == 12 and c["total_cores_before_run"] == 12
    assert c["cores_per_worker"] is None and c["spark_packing"] == "one-file"
    assert c["network_label"] == "same-wifi" and c["network"] == {"x": 1} and c["spark_app_id"] == "app-123"
    assert c["cluster"] == "1-node" and c["workers_match_after_run"] is True and c["after_run_problem"] is None
    assert "measurement" in c and urls and urls[0] == "http://m:8080/json/"
    assert log == ["one-file"]
    assert m["status"] == "ok" and len(m["runs"]) == 3 and m["summary"]["seconds"]["n_measured"] == 3
    assert m["runs_checksums_agree"] is True


def test_e3_run_total_cores_from_after_run_and_keeps_before_value(tmp_path, monkeypatch):
    _patch_spark(monkeypatch, _execs("node-3"), cores=(12, 8))
    c = _run(tmp_path, ["node-3"])["config"]
    assert c["total_cores"] == 8 and c["total_cores_before_run"] == 12


def test_e3_run_refuses_on_wrong_executors_before_measuring(tmp_path, monkeypatch):
    _patch_spark(monkeypatch, _execs("node-1", "node-2", "node-3"))
    monkeypatch.setattr("bdwf.experiments.e2_job.e2_spark_once", lambda *a: pytest.fail("không được đo khi worker sai"))
    with pytest.raises(e3.WorkerMismatch):
        _run(tmp_path, ["node-3"])


def test_e3_run_refuses_when_master_reports_extra_alive_worker(tmp_path, monkeypatch):
    # executor mới chỉ có node-3 nhưng node-2 vẫn ALIVE ở master: nó có thể nhận task ngay sau đó
    _patch_spark(monkeypatch, _execs("node-3"), alive=["node-2", "node-3"])
    monkeypatch.setattr("bdwf.experiments.e2_job.e2_spark_once", lambda *a: pytest.fail("không được đo khi master lệch"))
    with pytest.raises(e3.WorkerMismatch) as ei:
        _run(tmp_path, ["node-3"])
    assert "node-2" in str(ei.value) and "master" in str(ei.value)


def test_e3_run_master_ui_override_is_used(tmp_path, monkeypatch):
    urls = _patch_spark(monkeypatch, _execs("node-3"))
    _run(tmp_path, ["node-3"], master_ui="http://localhost:8080")
    assert urls[0] == "http://localhost:8080/json/"


def test_e3_run_after_run_executor_mismatch_is_flagged(tmp_path, monkeypatch):
    _patch_spark(monkeypatch, _execs("node-3"), after=_execs("node-2", "node-3"))
    c = _run(tmp_path, ["node-3"])["config"]
    assert c["workers_match_after_run"] is False and "node-2" in c["after_run_problem"]


# ---------- CLI ----------

def _cli_args(tmp_path, workers, extra=()):
    return ["run", "--level", "1", "--workers", workers, "--network-label", "tailscale-internet",
            "--manifests-dir", str(_manifest(tmp_path)), "--out-dir", str(tmp_path / "res"), "--wait-s", "0",
            "--stable-s", "0", *extra]


def test_cli_refuses_mismatch_exit_2_and_writes_nothing(tmp_path, monkeypatch, capsys):
    _patch_spark(monkeypatch, _execs("node-2", "node-3"))
    monkeypatch.setattr(e3, "_open_spark", lambda cpw, n: FakeSpark())
    assert e3.main(_cli_args(tmp_path, "node-3")) == 2
    assert not (tmp_path / "res").exists()
    assert "node-2" in capsys.readouterr().out


def test_cli_refuses_master_alive_mismatch_exit_2_and_writes_nothing(tmp_path, monkeypatch, capsys):
    _patch_spark(monkeypatch, _execs("node-3"), alive=["node-2", "node-3"])
    monkeypatch.setattr(e3, "_open_spark", lambda cpw, n: FakeSpark())
    assert e3.main(_cli_args(tmp_path, "node-3")) == 2
    assert not (tmp_path / "res").exists()
    assert "node-2" in capsys.readouterr().out


def test_cli_after_run_mismatch_writes_rejected_not_e3_and_exits_3(tmp_path, monkeypatch, capsys):
    _patch_spark(monkeypatch, _execs("node-3"), after=_execs("node-2", "node-3"))
    monkeypatch.setattr(e3, "_open_spark", lambda cpw, n: FakeSpark())
    assert e3.main(_cli_args(tmp_path, "node-3")) == 3
    res = tmp_path / "res"
    assert not list((res / "benchmarks/E3").glob("*.*"))                                # không file nào, kể cả summary.csv
    files = list((res / "benchmarks/E3/rejected").glob("*.json"))
    assert len(files) == 1
    rec = json.loads(files[0].read_text(encoding="utf-8"))
    assert rec["experiment"] == "E3_rejected" and "node-2" in rec["metrics"]["rejected_reason"]
    assert rec["config"]["workers"] == ["node-3"]
    assert "node-2" in capsys.readouterr().out
    assert e3.load_records(res) == []                               # summary/speedup/plot không thấy bản ghi này


def test_cli_ok_writes_result_and_summary_and_passes_cores_per_worker(tmp_path, monkeypatch, capsys):
    _patch_spark(monkeypatch, _execs("node-2", "node-3"))
    opened = []
    monkeypatch.setattr(e3, "_open_spark", lambda cpw, n: opened.append((cpw, n)) or FakeSpark())
    assert e3.main(_cli_args(tmp_path, "node-2,node-3", ["--cores-per-worker", "4"])) == 0
    assert opened == [(4, 2)]
    files = list((tmp_path / "res" / "benchmarks/E3").glob("2*.json"))
    assert len(files) == 1
    rec = json.loads(files[0].read_text(encoding="utf-8"))
    assert rec["experiment"] == "E3" and rec["config"]["workers"] == ["node-2", "node-3"]
    assert rec["config"]["cores_per_worker"] == 4
    assert (tmp_path / "res" / "benchmarks/E3" / "summary.csv").exists()
    assert "CẢNH BÁO" in capsys.readouterr().out                    # không có --network-json


def test_cli_warns_when_total_cores_differ_before_and_after(tmp_path, monkeypatch, capsys):
    _patch_spark(monkeypatch, _execs("node-3"), cores=(12, 8))
    monkeypatch.setattr(e3, "_open_spark", lambda cpw, n: FakeSpark())
    assert e3.main(_cli_args(tmp_path, "node-3")) == 0
    assert "tổng lõi" in capsys.readouterr().out


def test_cli_requires_network_label(tmp_path):
    with pytest.raises(SystemExit):
        e3.main(["run", "--level", "1", "--workers", "node-3"])


# ---------- summary ----------

def _results(tmp_path):
    d = tmp_path / "benchmarks/E3"
    _dump(d, "20261130T000001Z_a.json", _rec(1, ["node-3"], 100.0, 12))
    _dump(d, "20261130T000002Z_b.json", _rec(1, ["node-2", "node-3"], 50.0, 20))
    _dump(d, "20261130T000003Z_c.json", {**_rec(1, ["node-3"], 1.0, 12), "experiment": "E2"})   # không phải E3
    _dump(d, "network.json", {"x": 1})
    (d / "broken.json").write_text("{", encoding="utf-8")
    return d


def test_load_records_filters_experiment_and_bad_json(tmp_path):
    _results(tmp_path)
    assert [n for n, _ in e3.load_records(tmp_path)] == ["20261130T000001Z_a.json", "20261130T000002Z_b.json"]


def test_write_summary_csv_one_row_per_result_with_speedup(tmp_path):
    d = _results(tmp_path)
    out = e3.write_summary_csv(tmp_path)
    assert out == d / "summary.csv"
    with open(out, encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert list(rows[0]) == e3.SUMMARY_COLUMNS and len(rows) == 2
    b = rows[1]
    assert (b["workers"], b["n_nodes"], b["total_cores"], b["mean"], b["std"], b["first_run"]) == \
           ("node-2,node-3", "2", "20", "50.0", "1.0", "55.0")
    assert float(b["speedup"]) == pytest.approx(2.0) and float(b["efficiency"]) == pytest.approx(1.0)
    assert b["network_label"] == "tailscale-internet"


# ---------- attach-monitor ----------

MON_HEADER = "ts_utc,node,cpu_pct,cpu_per_core,mem_used_gb,mem_total_gb,net_sent_mb,net_recv_mb,disk_read_mb,disk_write_mb"


def _mon_csv(path, node, start_s, n, cpu):
    lines = [MON_HEADER]
    for i in range(n):
        t = start_s + i
        lines.append(f"2026-11-30T10:00:{t:02d}.000Z,{node},{cpu},1;1,1.0,8.0,{i},{2 * i},0,0")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _timed_rec():
    rec = _rec(1, ["node-2", "node-3"], 10.0, 20)
    run = lambda s, e: {"start_utc": f"2026-11-30T10:00:{s:02d}.000Z", "end_utc": f"2026-11-30T10:00:{e:02d}.000Z",
                        "wall_seconds": float(e - s), "metrics": {}}
    rec["metrics"]["first_run"] = run(0, 9)
    rec["metrics"]["runs"] = [run(10, 19), run(20, 29), run(30, 39)]
    return rec


def test_attach_monitor_cuts_windows_lists_missing_nodes_and_prefers_e3_csv(tmp_path):
    d = tmp_path / "res" / "benchmarks/E3"
    _dump(d, "20261130T000001Z_a.json", _timed_rec())
    mon = tmp_path / "mon"
    _mon_csv(mon / "node-2.csv", "node-2", 0, 40, 50.0)
    _mon_csv(mon / "e3_node-2.csv", "node-2", 0, 40, 80.0)         # ưu tiên file e3_
    _mon_csv(mon / "node-3.csv", "node-3", 0, 40, 30.0)
    written = e3.attach_monitor(tmp_path / "res", [mon])
    assert [p.name for p in written] == ["20261130T000001Z_a.json"]
    assert written[0].parent == d / "monitor"
    out = json.loads(written[0].read_text(encoding="utf-8"))
    assert out["missing_nodes"] == ["node-1"] and set(out["nodes"]) == {"node-2", "node-3"}
    assert out["sources"]["node-2"].endswith("e3_node-2.csv")
    n2 = out["nodes"]["node-2"]
    assert n2["first_run"]["cpu_pct_mean"] == 80.0 and n2["first_run"]["n_samples"] == 10
    assert len(n2["runs"]) == 3 and n2["runs"][0]["net_recv_mb"] == 18.0      # (mẫu 19 - mẫu 10) * 2
    assert out["level"] == 1 and out["n_nodes"] == 2 and "loopback" in out["note"]


def test_attach_monitor_window_without_samples_recorded_as_error_not_crash(tmp_path):
    _dump(tmp_path / "res" / "benchmarks/E3", "20261130T000001Z_a.json", _timed_rec())
    mon = tmp_path / "mon"
    _mon_csv(mon / "node-3.csv", "node-3", 0, 15, 30.0)             # chỉ phủ tới giây 14
    out = json.loads(e3.attach_monitor(tmp_path / "res", [mon])[0].read_text(encoding="utf-8"))
    assert "error" in out["nodes"]["node-3"]["runs"][2] and out["nodes"]["node-3"]["first_run"]["n_samples"] == 10


def test_attach_monitor_sources_are_posix_paths(tmp_path):
    _dump(tmp_path / "res" / "benchmarks/E3", "20261130T000001Z_a.json", _timed_rec())
    mon = tmp_path / "mon"
    _mon_csv(mon / "node-3.csv", "node-3", 0, 40, 30.0)
    out = json.loads(e3.attach_monitor(tmp_path / "res", [mon])[0].read_text(encoding="utf-8"))
    assert out["sources"]["node-3"] == (mon / "node-3.csv").as_posix() and "\\" not in out["sources"]["node-3"]


def test_attach_monitor_skips_existing_json_unless_force(tmp_path):
    d = tmp_path / "res" / "benchmarks/E3"
    _dump(d, "20261130T000001Z_a.json", _timed_rec())
    mon = tmp_path / "mon"
    _mon_csv(mon / "node-3.csv", "node-3", 0, 40, 30.0)
    first = e3.attach_monitor(tmp_path / "res", [mon])
    target = first[0]
    target.write_text('{"giữ nguyên": true}', encoding="utf-8")
    assert e3.attach_monitor(tmp_path / "res", [mon]) == []                      # đã có: bỏ qua
    assert json.loads(target.read_text(encoding="utf-8")) == {"giữ nguyên": True}
    assert e3.attach_monitor(tmp_path / "res", [mon], force=True) == [target]    # --force: ghi đè
    assert "nodes" in json.loads(target.read_text(encoding="utf-8"))


def _e2_rec(engine):
    rec = _timed_rec()
    rec["experiment"] = "E2"
    rec["config"] = {"engine": engine, "level": 20, "total_bytes": 1}
    return rec


def test_attach_monitor_e2_writes_under_e2_and_pandas_expects_only_node1(tmp_path):
    d = tmp_path / "res" / "benchmarks/E2"
    _dump(d, "20261130T000001Z_p.json", _e2_rec("pandas"))
    _dump(d, "20261130T000002Z_s.json", _e2_rec("spark"))
    _dump(tmp_path / "res" / "benchmarks/E3", "20261130T000003Z_e3.json", _timed_rec())   # không bị E2 đụng tới
    mon = tmp_path / "mon"
    _mon_csv(mon / "node-1.csv", "node-1", 0, 40, 60.0)
    written = e3.attach_monitor(tmp_path / "res", [mon], experiment="E2")
    assert [p.parent for p in written] == [d / "monitor"] * 2
    assert not (tmp_path / "res" / "benchmarks/E3" / "monitor").exists()
    p = json.loads((d / "monitor" / "20261130T000001Z_p.json").read_text(encoding="utf-8"))
    assert set(p["nodes"]) == {"node-1"} and p["missing_nodes"] == []
    assert p["not_applicable_nodes"] == ["node-2", "node-3"]                  # pandas chỉ chạy node-1
    assert p["experiment"] == "E2" and p["engine"] == "pandas"
    s = json.loads((d / "monitor" / "20261130T000002Z_s.json").read_text(encoding="utf-8"))
    assert s["missing_nodes"] == ["node-2", "node-3"] and s["not_applicable_nodes"] == []   # spark: cả 3 node đáng có


def test_attach_monitor_pandas_node1_csv_missing_is_missing_not_not_applicable(tmp_path):
    _dump(tmp_path / "res" / "benchmarks/E2", "20261130T000001Z_p.json", _e2_rec("pandas"))
    out = json.loads(e3.attach_monitor(tmp_path / "res", [tmp_path / "mon"], experiment="E2")[0]
                     .read_text(encoding="utf-8"))
    assert out["missing_nodes"] == ["node-1"] and out["not_applicable_nodes"] == ["node-2", "node-3"]


def test_cli_attach_monitor_experiment_and_force_flags(tmp_path):
    _dump(tmp_path / "res" / "benchmarks/E2", "20261130T000001Z_s.json", _e2_rec("spark"))
    mon = tmp_path / "mon"
    _mon_csv(mon / "node-1.csv", "node-1", 0, 40, 60.0)
    args = ["attach-monitor", "--experiment", "E2", "--monitor-dir", str(mon), "--out-dir", str(tmp_path / "res")]
    assert e3.main(args) == 0
    out = tmp_path / "res" / "benchmarks/E2" / "monitor" / "20261130T000001Z_s.json"
    assert out.exists()
    out.write_text("{}", encoding="utf-8")
    assert e3.main(args) == 0 and out.read_text(encoding="utf-8") == "{}"
    assert e3.main([*args, "--force"]) == 0 and "nodes" in json.loads(out.read_text(encoding="utf-8"))


# ---------- hình ----------

def test_plot_speedup_and_cpu_write_png(tmp_path):
    pytest.importorskip("matplotlib")
    d = tmp_path / "res" / "benchmarks/E3"
    _dump(d, "20261130T000001Z_a.json", _timed_rec() | {})
    for i, (lv, ws, mean, cores) in enumerate([(1, ["node-3"], 100.0, 12), (1, ["node-2", "node-3"], 50.0, 20),
                                               (5, ["node-3"], 500.0, 12), (5, ["node-2", "node-3"], 300.0, 20)]):
        _dump(d, f"20261130T00001{i}Z_x.json", _rec(lv, ws, mean, cores, label="same-wifi" if i == 3 else
                                                    "tailscale-internet"))
    mon = tmp_path / "mon"
    _mon_csv(mon / "node-2.csv", "node-2", 0, 40, 80.0)
    e3.attach_monitor(tmp_path / "res", [mon])
    s, c = tmp_path / "fig" / "e3_speedup.png", tmp_path / "fig" / "e3_cpu.png"
    written = e3.plot_e3(tmp_path / "res", s, c)
    assert s.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n" and c.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"
    assert written == [s, c]


def test_plot_speedup_has_data_locality_caveat(tmp_path, monkeypatch):
    """Đường lý tưởng y = x kèm chú thích: r=1, 1-2 node đọc block của node-1 qua Tailscale -> speedup phản ánh vị trí dữ liệu."""
    pytest.importorskip("matplotlib")
    from bdwf.experiments import plots

    d = tmp_path / "res" / "benchmarks/E3"
    _dump(d, "20261130T000010Z_x.json", _rec(1, ["node-3"], 100.0, 12))
    _dump(d, "20261130T000011Z_x.json", _rec(1, ["node-2", "node-3"], 50.0, 20))
    seen = []
    real_save = plots._save

    def spy(fig, png):
        ax = fig.axes[0]
        seen.append(" ".join([ax.get_xlabel(), ax.get_title(), *[t.get_text() for t in ax.texts],
                              *[t.get_text() for t in fig.texts]]).replace("\n", " "))
        real_save(fig, png)

    monkeypatch.setattr(plots, "_save", spy)
    e3.plot_e3(tmp_path / "res", tmp_path / "fig" / "s.png", tmp_path / "fig" / "c.png")
    assert "r=1" in seen[0] and "Tailscale" in seen[0] and "vị trí dữ liệu" in seen[0] and "sức tính" in seen[0]


def test_plot_cpu_keeps_cores_per_worker_variants_apart(tmp_path):
    d = tmp_path / "res" / "benchmarks/E3"
    for i, cpw in enumerate([None, 4]):
        rec = _timed_rec()
        rec["config"]["cores_per_worker"] = cpw
        _dump(d, f"20261130T00000{i}Z_a.json", rec)
    mon = tmp_path / "mon"
    _mon_csv(mon / "node-2.csv", "node-2", 0, 40, 80.0)
    e3.attach_monitor(tmp_path / "res", [mon])
    labels = list(e3.cpu_config_data(tmp_path / "res"))
    assert len(labels) == 2 and any("4 lõi/worker" in lb for lb in labels)


def test_plot_cpu_skipped_when_no_monitor_json(tmp_path):
    pytest.importorskip("matplotlib")
    _dump(tmp_path / "res" / "benchmarks/E3", "20261130T000001Z_a.json", _rec(1, ["node-3"], 100.0, 12))
    s, c = tmp_path / "fig" / "e3_speedup.png", tmp_path / "fig" / "e3_cpu.png"
    assert e3.plot_e3(tmp_path / "res", s, c) == [s]
    assert s.exists() and not c.exists()
