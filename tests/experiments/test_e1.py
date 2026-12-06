"""Test phần không cần Spark của E1 (PSV vs Parquet): gom đường dẫn từ manifest, bảng tóm tắt, kiểm tra tập trạm."""
import csv
import json

import pytest

from bdwf.experiments import e1_formats as e1
from bdwf.ingest.manifest import write_planned_manifest
from bdwf.ingest.noaa import parse_key


def rf(station, size, fmt="psv", year=2023):
    return parse_key(f"hourly/access/by-year/{year}/{fmt}/GHCNh_{station}_{year}.{fmt}", size)


# ---------- paths_from_manifests ----------

def test_paths_from_manifests_full_paths_sum_and_dedupe(tmp_path):
    a, b = tmp_path / "a.csv", tmp_path / "b.csv"
    write_planned_manifest([rf("AAA", 100), rf("BBB", 200)], a, "node-1")
    write_planned_manifest([rf("BBB", 200), rf("CCC", 300)], b, "node-2")     # BBB trùng key
    paths, size = e1.paths_from_manifests([a, b])
    assert paths == ["hdfs:///raw/ghcnh/psv/year=2023/GHCNh_AAA_2023.psv",
                     "hdfs:///raw/ghcnh/psv/year=2023/GHCNh_BBB_2023.psv",
                     "hdfs:///raw/ghcnh/psv/year=2023/GHCNh_CCC_2023.psv"]
    assert size == 600                                                        # BBB chỉ tính một lần


def test_paths_from_manifests_custom_root(tmp_path):
    a = tmp_path / "a.csv"
    write_planned_manifest([rf("AAA", 100, "parquet")], a, "node-1")
    paths, _ = e1.paths_from_manifests([a], root="file://")
    assert paths == ["file:///raw/ghcnh/parquet/year=2023/GHCNh_AAA_2023.parquet"]


def test_stations_from_manifests(tmp_path):
    a = tmp_path / "a.csv"
    write_planned_manifest([rf("AAA", 1), rf("BBB", 2)], a, "node-1")
    assert e1.stations_from_manifests([a]) == {"AAA", "BBB"}


# ---------- bảng tóm tắt ----------

def _record(ts, commit, summary):
    return {"experiment": "E1", "timestamp_utc": ts, "git_commit": commit, "git_dirty": False,
            "metrics": {"summary": summary}}


def test_summary_rows_one_row_per_file_and_metric():
    summ = {"full_read_s_psv": {"first_run": 9.0, "mean": 8.0, "std": 0.5, "n_measured": 3},
            "bytes_psv": {"first_run": 1e9, "mean": 1e9, "std": 0.0, "n_measured": 3}}
    rows = e1.summary_rows([("20261128T010101Z_abc1234.json", _record("2026-11-28T01:01:01Z", "abc1234" + "0" * 33, summ))])
    assert [r["metric"] for r in rows] == ["full_read_s_psv", "bytes_psv"]
    r = rows[0]
    assert r["result_file"] == "20261128T010101Z_abc1234.json"
    assert (r["first_run"], r["mean"], r["std"], r["n_measured"]) == (9.0, 8.0, 0.5, 3)
    assert r["timestamp_utc"] == "2026-11-28T01:01:01Z" and r["git_commit"].startswith("abc1234")


def test_write_summary_csv_reads_all_json_and_ignores_others(tmp_path):
    d = tmp_path / "E1"
    d.mkdir()
    s1 = {"seconds": {"first_run": 1.0, "mean": 2.0, "std": 0.1, "n_measured": 3}}
    s2 = {"seconds": {"first_run": 3.0, "mean": 4.0, "std": 0.2, "n_measured": 3},
          "n_rows_psv": {"first_run": 5, "mean": 5, "std": 0.0, "n_measured": 3}}
    (d / "20261128T000000Z_a.json").write_text(json.dumps(_record("t1", "a" * 40, s1)), encoding="utf-8")
    (d / "20261129T000000Z_b.json").write_text(json.dumps(_record("t2", "b" * 40, s2)), encoding="utf-8")
    (d / "notes.txt").write_text("không phải json", encoding="utf-8")
    out = e1.write_summary_csv(tmp_path)
    assert out == tmp_path / "benchmarks" / "E1" / "summary.csv"
    with open(out, encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert [(r["result_file"], r["metric"]) for r in rows] == [
        ("20261128T000000Z_a.json", "seconds"), ("20261129T000000Z_b.json", "seconds"),
        ("20261129T000000Z_b.json", "n_rows_psv")]
    assert list(rows[0]) == e1.SUMMARY_COLUMNS
    e1.write_summary_csv(tmp_path)                    # chạy lại không tính summary.csv cũ vào, kết quả giống hệt
    with open(out, encoding="utf-8", newline="") as fh:
        assert len(list(csv.DictReader(fh))) == 3


# ---------- CLI: tập trạm hai định dạng phải bằng nhau ----------

def test_main_rejects_unequal_station_sets_before_spark(tmp_path, capsys):
    p, q = tmp_path / "psv.csv", tmp_path / "pq.csv"
    write_planned_manifest([rf("AAA", 1), rf("BBB", 2)], p, "node-1")
    write_planned_manifest([rf("AAA", 1, "parquet"), rf("CCC", 2, "parquet")], q, "node-1")
    with pytest.raises(SystemExit) as ex:
        e1.main(["--psv-manifest", str(p), "--parquet-manifest", str(q), "--out-dir", str(tmp_path / "res")])
    assert ex.value.code == 2
    cap = capsys.readouterr()
    assert "BBB" in cap.err and "CCC" in cap.err
    assert "thiếu điều kiện mạng" in cap.out          # không có --network-json: cảnh báo rõ ràng
    assert not (tmp_path / "res").exists()            # chưa đo, chưa ghi gì


# ---------- nhãn cụm, kiểm tra hai định dạng khớp nhau ----------

def test_cluster_label_never_claims_three_nodes_without_three_hosts():
    ex = lambda *hosts: [{"host": h, "port": 1} for h in hosts]  # noqa: E731
    assert e1.cluster_label("local[2]", []) == "local"
    assert e1.cluster_label("local[2]", ex("a", "b", "c")) == "local"
    assert e1.cluster_label("spark://m:7077", ex("a", "b", "c")) == "3-node-tailscale"
    assert e1.cluster_label("spark://m:7077", ex("a", "a", "b", "b", "c")) == "3-node-tailscale"   # nhiều executor / host
    assert e1.cluster_label("spark://m:7077", ex("a", "b")) == "2-node"
    assert e1.cluster_label("spark://m:7077", ex("a", "a", "a")) == "1-node"
    assert e1.cluster_label("spark://m:7077", []) == "no-executors"


def _agree():
    return {"n_rows_psv": 10, "n_rows_parquet": 10, "filter_n_rows_psv": 4, "filter_n_rows_parquet": 4,
            "filter_n_temp_psv": 3, "filter_n_temp_parquet": 3, "filter_n_date_psv": 4, "filter_n_date_parquet": 4,
            "filter_temp_sum_psv": 12.5, "filter_temp_sum_parquet": 12.5}


def test_formats_disagreements_empty_when_equal():
    assert e1.formats_disagreements(_agree()) == []
    m = _agree()
    m["filter_temp_sum_parquet"] = 12.5 * (1 + 1e-12)                  # lệch do thứ tự cộng: trong dung sai
    assert e1.formats_disagreements(m) == []


@pytest.mark.parametrize("key,val", [("n_rows_parquet", 9), ("filter_n_rows_parquet", 5),
                                     ("filter_n_temp_parquet", 2), ("filter_n_date_parquet", 3),
                                     ("filter_temp_sum_parquet", 13.0)])
def test_formats_disagreements_reports_each_difference(key, val):
    m = _agree()
    m[key] = val
    d = e1.formats_disagreements(m)
    assert len(d) == 1 and key.replace("_parquet", "") in d[0]


def test_write_summary_csv_ignores_non_result_json(tmp_path):
    d = tmp_path / "E1"
    d.mkdir()
    s = {"seconds": {"first_run": 1.0, "mean": 2.0, "std": 0.1, "n_measured": 3}}
    (d / "20261128T000000Z_a.json").write_text(json.dumps(_record("t1", "a" * 40, s)), encoding="utf-8")
    (d / "network.json").write_text(json.dumps({"hosts": ["a", "b"], "rtt_ms": 12}), encoding="utf-8")
    (d / "list.json").write_text(json.dumps([1, 2, 3]), encoding="utf-8")
    (d / "broken.json").write_text("{không phải json", encoding="utf-8")
    (d / "other.json").write_text(json.dumps({"experiment": "E2", "metrics": {"summary": s}}), encoding="utf-8")
    out = e1.write_summary_csv(tmp_path)
    with open(out, encoding="utf-8", newline="") as fh:
        assert [r["result_file"] for r in csv.DictReader(fh)] == ["20261128T000000Z_a.json"]

