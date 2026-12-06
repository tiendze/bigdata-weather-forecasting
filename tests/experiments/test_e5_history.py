"""Code nhóm viết (không thuộc thuml).

Test lệnh `history` của e5_predict: lưu số đo từ Spark history server (REST) thành results/benchmarks/E5/history/<app>.json (bằng chứng cho
mục "node nào chậm" của E5). Fetch giả được truyền vào, không cần mạng/Spark.
"""
import json

import pytest

from bdwf.experiments import e5_predict as E
from tests.experiments.test_e5 import A, dump, fake_record

DRIVER = {"id": "driver", "hostPort": "laptop-bottb07g.ts.net:41000", "totalCores": 0, "totalTasks": 0, "failedTasks": 0,
          "totalDuration": 0, "totalGCTime": 0, "totalInputBytes": 0, "totalShuffleRead": 0}


def ex(i, host, tasks, dur_ms, gc_ms=2000, failed=0, cores=6):
    return {"id": str(i), "hostPort": f"{host}:3{i}000", "totalCores": cores, "totalTasks": tasks, "failedTasks": failed,
            "totalDuration": dur_ms, "totalGCTime": gc_ms, "totalInputBytes": 1000 * tasks, "totalShuffleRead": 7}


def seed(tmp_path):
    res = tmp_path / "res"
    r1 = fake_record("spark", A, 2, 100, 50.0)
    r1["config"]["spark_app_id"] = "app-1"
    r2 = fake_record("spark", A, 2, 1000, 90.0)
    r2["config"]["spark_app_id"] = "app-1"                                       # cùng app (một phiên nhiều mức)
    r3 = fake_record("spark", A, 3, 100, 40.0)
    r3["config"]["spark_app_id"] = "app-2"
    for n, r in [("20261130T000001Z_a.json", r1), ("20261130T000002Z_a.json", r2), ("20261130T000003Z_a.json", r3),
                 ("20261130T000004Z_a.json", fake_record("single", A, None, 100, 100.0))]:   # single: không có app
        dump(res, n, r)
    return res


def test_parse_executors_fields_and_s_per_task():
    rows = E.parse_executors([DRIVER, ex(1, "node-2.ts.net", 100, 1_500_000, gc_ms=30_000, failed=2)])
    d, e = rows
    assert d["id"] == "driver" and d["s_per_task"] is None and d["totalTasks"] == 0
    assert e == {"id": "1", "host": "node-2.ts.net", "totalCores": 6, "totalTasks": 100, "totalDuration_s": 1500.0,
                 "s_per_task": 15.0, "totalGCTime_s": 30.0, "totalInputBytes": 100000, "totalShuffleRead": 7,
                 "failedTasks": 2}


def test_spark_apps_maps_app_to_source_record_files(tmp_path):
    assert E.spark_apps(E.load_records(seed(tmp_path))) == {"app-1": ["20261130T000001Z_a.json", "20261130T000002Z_a.json"],
                                                            "app-2": ["20261130T000003Z_a.json"]}


def test_write_history_one_file_per_app_with_hosts_sources_and_time(tmp_path):
    res = seed(tmp_path)
    urls = []

    def fake(url):
        urls.append(url)
        return [DRIVER, ex(1, "node-1.ts.net", 10, 20_000), ex(2, "node-3.ts.net", 30, 30_000, failed=1)]

    paths = E.write_history(res, "http://h:18080/", fetch=fake)
    assert sorted(p.name for p in paths) == ["app-1.json", "app-2.json"]
    assert urls == ["http://h:18080/api/v1/applications/app-1/executors", "http://h:18080/api/v1/applications/app-2/executors"]
    got = json.loads((res / "benchmarks/E5" / "history" / "app-1.json").read_text(encoding="utf-8"))
    assert got["app_id"] == "app-1" and got["source_records"] == ["20261130T000001Z_a.json", "20261130T000002Z_a.json"]
    assert got["fetched_utc"].endswith("Z") and got["history_url"] == "http://h:18080" and got["endpoint"] == "executors"
    assert [e["host"] for e in got["executors"]] == ["laptop-bottb07g.ts.net", "node-1.ts.net", "node-3.ts.net"]
    assert got["failed_tasks_total"] == 1
    by = {h["host"]: h for h in got["by_host"]}
    assert by["node-3.ts.net"]["s_per_task"] == 1.0 and by["node-1.ts.net"]["s_per_task"] == 2.0 and "laptop-bottb07g.ts.net" not in by


def test_write_history_explicit_app_ids_and_failed_fetch_is_reported_not_written(tmp_path, capsys):
    res = seed(tmp_path)

    def fake(url):
        if "app-2" in url:
            raise OSError("404")
        return [ex(1, "node-1.ts.net", 10, 20_000)]

    paths = E.write_history(res, "http://h:18080", app_ids=["app-2", "app-1"], fetch=fake)
    assert [p.name for p in paths] == ["app-1.json"] and not (res / "benchmarks/E5" / "history" / "app-2.json").exists()
    assert "app-2" in capsys.readouterr().err


def test_write_history_falls_back_to_allexecutors_when_only_driver_is_listed(tmp_path):
    res = seed(tmp_path)
    calls = []

    def fake(url):
        calls.append(url.rsplit("/", 1)[1])
        return [DRIVER] if url.endswith("/executors") else [DRIVER, ex(1, "node-1.ts.net", 10, 20_000)]

    E.write_history(res, "http://h:18080", app_ids=["app-1"], fetch=fake)
    got = json.loads((res / "benchmarks/E5" / "history" / "app-1.json").read_text(encoding="utf-8"))
    assert calls == ["executors", "allexecutors"] and got["endpoint"] == "allexecutors"
    assert any(e["host"] == "node-1.ts.net" for e in got["executors"])


def test_cli_history_parse_args_and_main(tmp_path, monkeypatch, capsys):
    a = E.parse_args(["history", "--out-dir", str(tmp_path), "--history-url", "http://x:1", "--app-id", "a", "--app-id", "b"])
    assert a.cmd == "history" and a.history_url == "http://x:1" and a.app_id == ["a", "b"]
    assert E.parse_args(["history"]).history_url == "http://localhost:18080"
    res = seed(tmp_path)
    monkeypatch.setattr(E, "_http_json", lambda url: [ex(1, "node-1.ts.net", 4, 8000)])
    assert E.main(["history", "--out-dir", str(res)]) == 0
    assert (res / "benchmarks/E5" / "history" / "app-1.json").exists() and "2 app" in capsys.readouterr().out
    monkeypatch.setattr(E, "_http_json", lambda url: (_ for _ in ()).throw(OSError("refused")))
    assert E.main(["history", "--out-dir", str(res)]) == 1                       # không lấy được app nào -> mã lỗi
