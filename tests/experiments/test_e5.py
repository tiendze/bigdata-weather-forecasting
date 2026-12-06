"""Code nhóm viết (không thuộc thuml).

Test phần không cần Spark của runner E5 (G6, FR-SRV-2, FR-EXP-3/4) trong `bdwf.experiments.e5_predict`:
- `break_even`: có giao điểm (nội suy giữa hai mức đo liền kề), đúng tại một mức đo, Spark đã hơn ở mức nhỏ nhất,
  không bao giờ hơn, không đơn điệu, hai model x hai số node không trộn nhau, chỉ mức đo chung, bỏ skipped_after_cap,
  bản ghi mới nhất mỗi khóa, thiếu đo một tiến trình;
- bảng tóm tắt từ bản ghi giả (summary.csv + break_even.json), `e5_run` engine single trên DLinear nhỏ + cửa sổ nhỏ
  (1 lần đầu + 3 lần đo, trần --max-first-run-s, kiểm tham số), CLI `run` single, attach-monitor, hình.
Chạy trên host: python -m pytest tests/experiments/test_e5.py -q
"""
import csv
import itertools
import json

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from bdwf.experiments import e3_scaling as e3
from bdwf.experiments import e5_predict as E
from tests.helpers.tiny_model import make_model_dir, windows_pdf

L, H = 8, 4
_ids = itertools.count()


@pytest.fixture(autouse=True)
def restore_torch_threads():
    """--threads đặt torch.set_num_threads cho cả tiến trình: trả lại sau mỗi test."""
    import torch

    n = torch.get_num_threads()
    yield
    torch.set_num_threads(n)


# ---------------------------------------------------------------- break_even

def table(*rows):
    """rows = (model, engine, n_nodes|None, n_stations, mean[, status])  ->  DataFrame đúng cột summary (result_file tăng dần)."""
    out = []
    for r in rows:
        model, engine, nn, n, mean = r[:5]
        out.append({"model": model, "engine": engine, "n_nodes": nn, "n_stations": n, "windows_per_s_mean": mean,
                    "windows_per_s_std": 0.0, "status": r[5] if len(r) > 5 else "ok",
                    "result_file": f"{next(_ids):06d}.json"})
    return pd.DataFrame(out)


def singles(model, levels, value):
    return [(model, "single", None, n, value) for n in levels]


A = "A_h8_l96"
B = "B_h8_l96"


def test_break_even_interpolates_between_adjacent_measured_levels():
    df = table(*singles(A, [100, 500, 1000], 100.0),
               (A, "spark", 1, 100, 50.0), (A, "spark", 1, 500, 80.0), (A, "spark", 1, 1000, 140.0))
    r = E.break_even(df)[(A, 1)]
    assert r["method"] == "interpolated" and r["non_monotonic"] is False
    assert r["n_stations"] == pytest.approx(500 + 20 * 500 / 60)            # diff -20 -> +40
    assert r["between"] == [500.0, 1000.0] and r["windows_per_s"] == pytest.approx(100.0)
    assert "nội suy" in r["reason"] and "điểm đo" in r["reason"]


def test_break_even_exact_hit_at_measured_level_is_measured():
    df = table(*singles(A, [100, 500, 1000], 100.0),
               (A, "spark", 2, 100, 40.0), (A, "spark", 2, 500, 100.0), (A, "spark", 2, 1000, 300.0))
    r = E.break_even(df)[(A, 2)]
    assert (r["n_stations"], r["method"], r["non_monotonic"]) == (500.0, "measured", False)


def test_break_even_already_ahead_at_smallest_level_no_extrapolation():
    df = table(*singles(A, [100, 500], 100.0), (A, "spark", 3, 100, 150.0), (A, "spark", 3, 500, 400.0))
    r = E.break_even(df)[(A, 3)]
    assert (r["n_stations"], r["method"]) == (100.0, "measured")
    assert "đã hòa vốn ở mức nhỏ nhất đo được" in r["reason"]


def test_break_even_never_returns_none_with_reason():
    df = table(*singles(A, [100, 500, 1000], 100.0),
               (A, "spark", 1, 100, 10.0), (A, "spark", 1, 500, 40.0), (A, "spark", 1, 1000, 90.0))
    r = E.break_even(df)[(A, 1)]
    assert r["n_stations"] is None and r["method"] == "none" and r["non_monotonic"] is False
    assert "chưa vượt" in r["reason"] and "100" in r["reason"] and "1000" in r["reason"]


def test_break_even_non_monotonic_takes_first_crossing_and_flags_it():
    df = table(*singles(A, [100, 200, 300, 400], 100.0),
               (A, "spark", 1, 100, 90.0), (A, "spark", 1, 200, 105.0),      # cắt lần 1 giữa 100 và 200
               (A, "spark", 1, 300, 97.0), (A, "spark", 1, 400, 120.0))      # tụt xuống rồi lên lại
    r = E.break_even(df)[(A, 1)]
    assert r["method"] == "interpolated" and r["non_monotonic"] is True
    assert r["n_stations"] == pytest.approx(100 + 10 * 100 / 15) and r["between"] == [100.0, 200.0]


def test_break_even_ahead_then_behind_is_non_monotonic_too():
    df = table(*singles(A, [100, 500], 100.0), (A, "spark", 1, 100, 120.0), (A, "spark", 1, 500, 80.0))
    r = E.break_even(df)[(A, 1)]
    assert r["n_stations"] == 100.0 and r["non_monotonic"] is True


def test_break_even_groups_by_model_and_node_count_never_mixing():
    df = table(*singles(A, [100, 1000], 100.0), *singles(B, [100, 1000], 1000.0),
               (A, "spark", 1, 100, 50.0), (A, "spark", 1, 1000, 150.0),          # A 1 node: cắt
               (A, "spark", 2, 100, 120.0), (A, "spark", 2, 1000, 300.0),         # A 2 node: hơn từ đầu
               (B, "spark", 1, 100, 500.0), (B, "spark", 1, 1000, 900.0),         # B 1 node: không bao giờ (B single = 1000)
               (B, "spark", 2, 100, 500.0), (B, "spark", 2, 1000, 1500.0))        # B 2 node: cắt
    be = E.break_even(df)
    assert set(be) == {(A, 1), (A, 2), (B, 1), (B, 2)}
    assert be[(A, 1)]["method"] == "interpolated" and be[(A, 1)]["n_stations"] == pytest.approx(100 + 50 * 900 / 100)
    assert be[(A, 2)]["n_stations"] == 100.0
    assert be[(B, 1)]["n_stations"] is None
    assert be[(B, 2)]["n_stations"] == pytest.approx(100 + 500 * 900 / 1000)
    assert all(isinstance(k[1], int) for k in be)                                # n_nodes cột float (NaN của single) vẫn ra int


def test_break_even_uses_only_levels_measured_by_both_engines():
    df = table((A, "single", None, 100, 100.0), (A, "single", None, 300, 100.0), (A, "single", None, 1000, 100.0),
               (A, "spark", 1, 100, 50.0), (A, "spark", 1, 200, 500.0), (A, "spark", 1, 1000, 150.0))
    r = E.break_even(df)[(A, 1)]          # mức 200 (chỉ Spark) và 300 (chỉ single) bị bỏ -> cắt giữa 100 và 1000
    assert r["between"] == [100.0, 1000.0] and r["n_stations"] == pytest.approx(100 + 50 * 900 / 100)
    assert r["levels_compared"] == [100.0, 1000.0]


def test_break_even_without_single_counterpart_is_none_with_reason():
    r = E.break_even(table((A, "spark", 1, 100, 50.0), *singles(B, [100], 10.0)))[(A, 1)]
    assert r["n_stations"] is None and r["method"] == "none" and "một tiến trình" in r["reason"]
    r = E.break_even(table((A, "spark", 1, 100, 50.0), (A, "single", None, 500, 10.0)))[(A, 1)]
    assert r["n_stations"] is None and "mức đo chung" in r["reason"]


def test_break_even_ignores_skipped_and_uses_latest_record_per_key():
    df = table(*singles(A, [100, 500], 100.0),
               (A, "spark", 1, 100, 10.0), (A, "spark", 1, 500, 20.0),           # cũ: không bao giờ
               (A, "spark", 1, 100, 60.0), (A, "spark", 1, 500, 160.0),          # mới nhất thắng: cắt giữa 100 và 500
               (A, "spark", 1, 1000, None, "skipped_after_cap"), (A, "single", None, 1000, None, "skipped_after_cap"))
    r = E.break_even(df)[(A, 1)]
    assert r["method"] == "interpolated" and r["levels_compared"] == [100.0, 500.0]
    assert r["n_stations"] == pytest.approx(100 + 40 * 400 / 100)


def mixed_table():
    """Hai mức (100, 1000), mọi dòng cùng batch_size/last_n; single threads = 8; Spark network_label = tailscale-internet.
    Hàng 0-1 là single, 2-3 là Spark 1 node."""
    return table(*singles(A, [100, 1000], 100.0), (A, "spark", 1, 100, 50.0), (A, "spark", 1, 1000, 150.0)).assign(
        batch_size=256, last_n=112, threads=[8, 8, None, None],
        network_label=[None, None, "tailscale-internet", "tailscale-internet"],
        spark_executor_memory=[None, None, "3g", "3g"])


def test_break_even_same_config_columns_still_computes():
    r = E.break_even(mixed_table())[(A, 1)]
    assert r["method"] == "interpolated" and r["n_stations"] == pytest.approx(100 + 50 * 900 / 100)


@pytest.mark.parametrize("col,row,value,field", [("batch_size", 3, 128, "batch_size"), ("last_n", 1, 56, "last_n"),
                                                ("threads", 1, 26, "threads"),
                                                ("network_label", 3, "same-wifi", "network_label"),
                                                ("spark_executor_memory", 3, "1g (mặc định)", "spark_executor_memory")])
def test_break_even_refuses_to_stitch_runs_of_different_config(col, row, value, field):
    df = mixed_table()
    df.loc[df.index[row], col] = value                                         # một mức đo lại với cấu hình khác
    r = E.break_even(df)[(A, 1)]
    assert r["n_stations"] is None and r["method"] == "none" and r["reason"].startswith("không so được")
    assert field in r["reason"] and r["non_monotonic"] is False


def test_break_even_latest_record_per_level_supersedes_old_config():
    old = mixed_table()
    old.loc[old.index[1], "threads"] = 26                                     # single mức 1000 đo cũ với threads khác...
    new = mixed_table().iloc[[1]].assign(result_file="999999.json")           # ...được đo lại cùng cấu hình: bản mới thay bản cũ
    r = E.break_even(pd.concat([old, new], ignore_index=True))[(A, 1)]
    assert r["method"] == "interpolated"


def test_break_even_empty_or_single_only_is_empty():
    assert E.break_even(pd.DataFrame(columns=["model", "engine", "n_nodes", "n_stations", "windows_per_s_mean",
                                              "status", "result_file"])) == {}
    assert E.break_even(table(*singles(A, [100], 1.0))) == {}


# ---------------------------------------------------------------- bản ghi giả -> summary

def fake_record(engine, model, n_nodes, n_stations, mean, *, status="ok", first=None, std=1.0, level=None, rss=1.5,
                cold=False, name=None, workers=None, executor_memory=None):
    first = mean * 0.5 if first is None else first
    run = lambda v: {"start_utc": "2026-11-30T10:00:00.000Z", "end_utc": "2026-11-30T10:00:09.000Z", "seconds": 9.0,
                     "metrics": {"windows_per_s": v, "job_seconds": 100.0 / v, "latency_ms_per_batch": 2.0,
                                 "peak_rss_gb": rss}}
    metrics = {"status": status, "first_run": run(first), "runs": [], "summary": {}}
    if status == "ok":
        metrics["runs"] = [run(mean), run(mean), run(mean)]
        metrics["summary"] = {"windows_per_s": {"first_run": first, "mean": mean, "std": std, "n_measured": 3},
                              "job_seconds": {"first_run": 100 / first, "mean": 100 / mean, "std": 0.5, "n_measured": 3},
                              "latency_ms_per_batch": {"first_run": 3.0, "mean": 2.0, "std": 0.1, "n_measured": 3},
                              "seconds": {"first_run": 9.0, "mean": 9.0, "std": 0.0, "n_measured": 3}}
    rec = {"experiment": "E5", "timestamp_utc": "2026-11-30T10:00:00Z", "git_commit": "abc1234", "git_dirty": False,
           "config": {"engine": engine, "model": model, "n_nodes": n_nodes, "n_stations": n_stations,
                      "level": level or n_stations, "nodes_label": f"n{n_nodes or 1}", "n_windows": n_stations * 100,
                      "batch_size": 256, "threads": 4 if engine == "single" else None, "cold_start": cold,
                      "network_label": "tailscale-internet", "workers": workers},
           "metrics": metrics}
    if executor_memory:                                                       # như spark_node_config: conf hiệu lực + nguồn
        rec["config"]["node_config"] = {"spark_effective_conf": {"spark.executor.memory": {"value": executor_memory,
                                                                                          "source": "set"}}}
    return rec


def dump(results, name, rec):
    d = results / "benchmarks/E5"
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_text(json.dumps(rec), encoding="utf-8")


def seed_results(tmp_path):
    res = tmp_path / "res"
    recs = [("20261130T000001Z_a.json", fake_record("single", A, None, 100, 100.0, cold=True)),
            ("20261130T000002Z_a.json", fake_record("single", A, None, 1000, 100.0)),
            ("20261130T000003Z_a.json", fake_record("spark", A, 1, 100, 50.0, cold=True)),
            ("20261130T000004Z_a.json", fake_record("spark", A, 1, 1000, 150.0)),
            ("20261130T000005Z_a.json", fake_record("spark", A, 1, 5000, None, status="skipped_after_cap", first=7.0))]
    for n, r in recs:
        dump(res, n, r)
    return res


def test_load_records_keeps_only_e5_records(tmp_path):
    res = seed_results(tmp_path)
    (res / "benchmarks/E5" / "bad.json").write_text("{khong phai json", encoding="utf-8")
    (res / "benchmarks/E5" / "break_even.json").write_text(json.dumps({"results": {}}), encoding="utf-8")
    dump(res, "other.json", {"experiment": "E3", "config": {}, "metrics": {}})
    (res / "benchmarks/E5" / "monitor").mkdir()
    assert [n for n, _ in E.load_records(res)] == [f"20261130T00000{i}Z_a.json" for i in range(1, 6)]


def test_summary_rows_columns_and_values(tmp_path):
    rows = E.summary_rows(E.load_records(seed_results(tmp_path)))
    assert list(rows[0]) == E.SUMMARY_COLUMNS and len(rows) == 5
    single, spark = rows[0], rows[3]
    assert (single["engine"], single["model"], single["n_nodes"], single["n_stations"]) == ("single", A, None, 100)
    assert single["first_run_windows_per_s"] == 50.0 and single["windows_per_s_mean"] == 100.0
    assert single["windows_per_s_std"] == 1.0 and single["latency_ms_per_batch_mean"] == 2.0
    assert single["seconds_mean"] == 1.0 and single["peak_rss_gb"] == 1.5 and single["cold_start"] is True
    assert single["status"] == "ok" and single["result_file"] == "20261130T000001Z_a.json" and single["git_commit"] == "abc1234"
    assert spark["n_nodes"] == 1 and spark["peak_rss_gb"] is None             # peak_rss chỉ cho single
    skipped = rows[4]                                                         # bị bỏ qua: chỉ có lần đầu
    assert skipped["status"] == "skipped_after_cap" and skipped["first_run_windows_per_s"] == 7.0
    assert skipped["windows_per_s_mean"] is None and skipped["seconds_mean"] is None


def test_summary_rows_executor_memory_and_used_in_break_even(tmp_path):
    res = tmp_path / "res"
    recs = [("20261130T000001Z_a.json", fake_record("single", A, None, 100, 100.0)),
            ("20261130T000002Z_a.json", fake_record("spark", A, 1, 100, 50.0)),                       # cũ: không ghi conf -> 1g mặc định
            ("20261130T000003Z_a.json", fake_record("spark", A, 1, 100, 60.0, executor_memory="3g")),  # mới thay bản cũ cùng mức
            ("20261130T000004Z_a.json", fake_record("spark", A, 1, 1000, None, status="skipped_after_cap", first=7.0,
                                                    executor_memory="3g"))]
    for n, r in recs:
        dump(res, n, r)
    rows = E.summary_rows(E.load_records(res))
    assert {"spark_executor_memory", "used_in_break_even"} <= set(E.SUMMARY_COLUMNS) and list(rows[0]) == E.SUMMARY_COLUMNS
    assert [r["spark_executor_memory"] for r in rows] == [None, "1g (mặc định)", "3g", "3g"]
    assert [r["used_in_break_even"] for r in rows] == [True, False, True, False]   # bị thay / skipped thì False
    E.write_summary_csv(res)
    back = pd.read_csv(res / "benchmarks/E5" / "summary.csv")
    assert back["used_in_break_even"].tolist() == [True, False, True, False]


def test_write_summary_csv_and_break_even_json(tmp_path):
    res = seed_results(tmp_path)
    out = E.write_summary_csv(res)
    assert out == res / "benchmarks/E5" / "summary.csv"
    with open(out, encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert list(rows[0]) == E.SUMMARY_COLUMNS and len(rows) == 5 and rows[4]["status"] == "skipped_after_cap"
    be = json.loads((res / "benchmarks/E5" / "break_even.json").read_text(encoding="utf-8"))
    r = be["results"][f"{A}|n1"]
    assert r["model"] == A and r["n_nodes"] == 1 and r["method"] == "interpolated"
    assert r["n_stations"] == pytest.approx(100 + 50 * 900 / 100)
    assert be["git_commit"] and be["generated_utc"] and be["source_summary"] == "summary.csv"
    assert len(E.load_records(res)) == 5                                      # break_even.json không bị đọc như bản ghi


def test_break_even_from_csv_roundtrip_has_same_result(tmp_path):
    res = seed_results(tmp_path)
    E.write_summary_csv(res)
    df = pd.read_csv(res / "benchmarks/E5" / "summary.csv")                              # n_nodes thành float/NaN, ô rỗng thành NaN
    r = E.break_even(df)[(A, 1)]
    assert r["method"] == "interpolated" and r["n_stations"] == pytest.approx(100 + 50 * 900 / 100)


# ---------------------------------------------------------------- bộ đếm forward của predict_partition (R23)

def test_predict_partition_on_forward_counts_calls_and_time_without_changing_output(tmp_path):
    from bdwf.spark import predict as P

    d = make_model_dir(tmp_path / "m_e5_onfwd", L, H)

    def batches():
        yield from (windows_pdf(50, L, seed=1), windows_pdf(0, L), windows_pdf(30, L, seed=2, offset=50),
                    windows_pdf(70, L, seed=3, offset=80))

    calls = []
    with_cb = pd.concat(P.predict_partition(batches(), str(d), 16, "m_e5_onfwd", on_forward=lambda s, n: calls.append((s, n))))
    plain = pd.concat(P.predict_partition(batches(), str(d), 16, "m_e5_onfwd"))
    assert [n for _, n in calls] == [4, 2, 5]                                  # ceil(50/16), ceil(30/16), ceil(70/16); batch rỗng bỏ qua
    assert all(s > 0 for s, _ in calls)
    np.testing.assert_array_equal(np.stack(with_cb["y"].to_numpy()), np.stack(plain["y"].to_numpy()))


# ---------------------------------------------------------------- e5_run (single)

def write_windows(directory, n, lookback, files=2):
    pdf = windows_pdf(n, lookback, seed=3)
    directory.mkdir(parents=True)
    for i, idx in enumerate(np.array_split(np.arange(n), files)):
        sub = pdf.iloc[idx]
        pq.write_table(pa.table({"station": pa.array(sub["station"].tolist(), pa.string()),
                                 "t_start": pa.array(sub["t_start"].to_numpy().astype("datetime64[us]"), pa.timestamp("us")),
                                 "x": pa.array([x.tolist() for x in sub["x"]], pa.list_(pa.float32()))}),
                       directory / f"part-{i:05d}.snappy.parquet")
    return directory


def single_kwargs(tmp_path, name, n=100, **kw):
    d = make_model_dir(tmp_path / name, L, H)
    w = write_windows(tmp_path / f"w_{name}", n, L)
    return dict(k=50, nodes_label="n1", batch_size=16, windows_path=w, pred_path=tmp_path / f"p_{name}.parquet",
                model_dir_local=str(d), **kw)


def test_e5_run_single_one_first_plus_three_measured_and_record_fields(tmp_path):
    out = E.e5_run(3, "single", None, "tiny_e5_a", threads=2, **single_kwargs(tmp_path, "tiny_e5_a", 100))
    c, m = out["config"], out["metrics"]
    assert (c["engine"], c["model"], c["n_nodes"], c["nodes_label"], c["level"], c["n_stations"]) == \
           ("single", "tiny_e5_a", None, "n1", 3, 3)
    assert c["n_windows"] == 100 and c["batch_size"] == 16 and c["threads"] == 2 and c["last_n"] == 50
    assert c["n_files"] == 2 and c["cold_start"] is True and c["cpu_count"] >= 1 and c["workers"] is None
    assert c["model_dir"].endswith("tiny_e5_a") and c["model_dir_hdfs"] == "hdfs:///models/tiny_e5_a"
    assert "job_seconds" in c["measurement"] and "wall" in c["measurement"]
    assert m["status"] == "ok" and len(m["runs"]) == 3 and m["first_run"]["metrics"]["n_windows"] == 100
    for r in [m["first_run"], *m["runs"]]:
        x = r["metrics"]
        assert x["n_batches"] == 7 and x["windows_per_s"] == pytest.approx(100 / x["job_seconds"])   # ceil(100/16)
        assert x["latency_ms_per_batch"] > 0 and x["peak_rss_gb"] > 0
    assert m["first_run"]["metrics"]["load_seconds"] > m["runs"][0]["metrics"]["load_seconds"]        # model cache: chỉ lần đầu nạp
    for key in ("windows_per_s", "job_seconds", "latency_ms_per_batch", "seconds"):
        assert m["summary"][key]["n_measured"] == 3
    assert pq.read_table(tmp_path / "p_tiny_e5_a.parquet").num_rows == 100


def test_e5_run_single_level_all_counts_real_stations(tmp_path):
    out = E.e5_run("all", "single", None, "tiny_e5_b", cold_start=False, **single_kwargs(tmp_path, "tiny_e5_b", 40))
    assert out["config"]["level"] == "all" and out["config"]["n_stations"] == 3 and out["config"]["cold_start"] is False


def test_e5_run_single_cap_skips_measured_runs_and_marks_status(tmp_path):
    out = E.e5_run(3, "single", None, "tiny_e5_c", max_first_run_s=1e-9, **single_kwargs(tmp_path, "tiny_e5_c", 60))
    m = out["metrics"]
    assert m["status"] == "skipped_after_cap" and m["runs"] == [] and m["summary"] == {}
    assert m["max_first_run_s"] == 1e-9 and m["first_run"]["metrics"]["n_windows"] == 60
    assert "job_seconds" in m["cap_compared"]
    out = E.e5_run(3, "single", None, "tiny_e5_c", max_first_run_s=1e6, **single_kwargs(tmp_path, "tiny_e5_c2", 60))
    assert out["metrics"]["status"] == "ok" and len(out["metrics"]["runs"]) == 3


def test_e5_run_validates_arguments_before_touching_anything(tmp_path):
    kw = dict(k=50, nodes_label="n1", windows_path=tmp_path / "khong_co")
    with pytest.raises(ValueError, match="engine"):
        E.e5_run(3, "dask", None, "m", **kw)
    with pytest.raises(ValueError, match="n_nodes"):
        E.e5_run(3, "single", 2, "m", **kw)
    with pytest.raises(ValueError, match="workers"):
        E.e5_run(3, "spark", 1, "m", **kw)
    with pytest.raises(ValueError, match="n_nodes"):
        E.e5_run(3, "spark", 2, "m", workers=["node-1"], **kw)
    with pytest.raises(ValueError, match="nodes_label"):                       # n2 nhưng chỉ node-1
        E.e5_run(3, "spark", 1, "m", workers=["node-1"], k=50, nodes_label="n2", windows_path=tmp_path / "x")
    with pytest.raises(ValueError, match="mức"):
        E.e5_run(0, "single", None, "m", **kw)
    with pytest.raises(FileNotFoundError):
        E.e5_run(3, "single", None, "m", model_dir_local=str(tmp_path), **kw)


def test_e5_run_spark_refuses_when_prepare_hosts_differ_from_workers(tmp_path):
    prep = tmp_path / "res" / "benchmarks/E5/prepare"
    prep.mkdir(parents=True)
    (prep / "20261130T000000Z_x.json").write_text(json.dumps({"experiment": "E5_prepare", "config": {
        "out": E.windows_dir(E.DEFAULT_OUT_ROOT, "n1", 3, 50), "nodes_label": "n1",
        "executor_hosts": ["teddy.tail61f4d5.ts.net"]}, "metrics": {"n_windows": 100}}), encoding="utf-8")
    pred = tmp_path / "pred"
    with pytest.raises(ValueError, match=r"prepare.*node-3.*node-1"):          # n1 nhưng cửa sổ nằm ở node-3
        E.e5_run(3, "spark", 1, "m", k=50, nodes_label="n1", workers=["node-1"], results_dir=tmp_path / "res",
                 windows_path=tmp_path / "x", pred_path=pred, verify_workers=lambda s, w: {})
    assert not pred.exists()


def test_e5_run_records_matching_prepare_record(tmp_path):
    kw = single_kwargs(tmp_path, "tiny_e5_p", 100)
    prep = tmp_path / "res" / "benchmarks/E5/prepare"
    prep.mkdir(parents=True)
    (prep / "20261130T000000Z_x.json").write_text(json.dumps({"experiment": "E5_prepare", "config": {
        "out": E.windows_dir(E.DEFAULT_OUT_ROOT, "n1", 3, 50), "nodes_label": "n1", "executor_hosts": ["laptop-bottb07g.x"],
        "station_list": {"sha1": "ab"}}, "metrics": {"n_windows": 100}}), encoding="utf-8")
    c = E.e5_run(3, "single", None, "tiny_e5_p", results_dir=tmp_path / "res", **kw)["config"]
    assert c["prepare_file"] == "20261130T000000Z_x.json" and c["prepare_n_windows"] == 100
    assert c["prepare_executor_hosts"] == ["laptop-bottb07g.x"] and c["prepare_station_sha1"] == "ab"
    kw2 = single_kwargs(tmp_path, "tiny_e5_p2", 80)
    (prep / "20261130T000001Z_y.json").write_text(json.dumps({"experiment": "E5_prepare", "config": {
        "out": E.windows_dir(E.DEFAULT_OUT_ROOT, "n1", 3, 50), "nodes_label": "n1"}, "metrics": {"n_windows": 999}}),
                                                  encoding="utf-8")
    with pytest.raises(ValueError, match="999"):                                # dữ liệu không còn khớp bản ghi prepare
        E.e5_run(3, "single", None, "tiny_e5_p2", results_dir=tmp_path / "res", **kw2)


# ---------------------------------------------------------------- CLI

def test_cli_attach_monitor_subcommand_runs_e5(tmp_path, capsys):
    res = tmp_path / "res"
    rec = fake_record("single", A, None, 100, 100.0)
    for r in [rec["metrics"]["first_run"], *rec["metrics"]["runs"]]:
        r["start_utc"], r["end_utc"] = "2026-11-30T10:00:00.000Z", "2026-11-30T10:00:09.000Z"
    dump(res, "20261130T000001Z_s.json", rec)
    mon_csv(tmp_path / "mon" / "node-1.csv", "node-1")
    assert E.main(["attach-monitor", "--out-dir", str(res), "--monitor-dir", str(tmp_path / "mon")]) == 0
    assert (res / "benchmarks/E5" / "monitor" / "20261130T000001Z_s.json").exists() and "1 kết quả E5" in capsys.readouterr().out


def test_parse_args_run_defaults_and_validation():
    a = E.parse_args(["run", "--engine", "spark", "--model", A, "--levels", "100,all", "--k", "112",
                      "--nodes-label", "n2", "--workers", "node-1,node-3", "--network-label", "tailscale-internet"])
    assert (a.cmd, a.engine, a.levels, a.k, a.batch_size, a.n_measured, a.threads, a.max_first_run_s) == \
           ("run", "spark", [100, "all"], 112, 256, 3, None, None)
    with pytest.raises(SystemExit):
        E.parse_args(["run", "--engine", "dask", "--model", A, "--levels", "1", "--k", "1", "--nodes-label", "n1"])
    for cmd in ("summary", "plot", "attach-monitor"):
        assert E.parse_args([cmd]).cmd == cmd


def test_cli_run_single_writes_record_summary_and_break_even(tmp_path, capsys):
    e2 = tmp_path / "e2"
    d = make_model_dir(tmp_path / "tiny_e5_cli", L, H)
    write_windows(E.local_windows_dir(e2, "n1", 3, 50), 60, L)
    write_windows(E.local_windows_dir(e2, "n1", "all", 50), 60, L)
    res = tmp_path / "res"
    code = E.main(["run", "--engine", "single", "--model", "tiny_e5_cli", "--levels", "3,all", "--k", "50",
                   "--nodes-label", "n1", "--batch-size", "16", "--threads", "2", "--e2-dir", str(e2),
                   "--model-dir-local", str(d), "--out-dir", str(res)])
    assert code == 0
    recs = E.load_records(res)
    assert len(recs) == 2
    cold = [r["config"]["cold_start"] for _, r in recs]
    assert cold == [True, False]                                              # chỉ mức đầu của lần gọi là lạnh
    assert (e2 / "e5" / "predictions" / "n1" / "tiny_e5_cli_n3.parquet").exists()
    assert (res / "benchmarks/E5" / "summary.csv").exists() and (res / "benchmarks/E5" / "break_even.json").exists()
    assert "đã ghi" in capsys.readouterr().out


def test_cli_run_single_without_e2_dir_exits_2(tmp_path, monkeypatch):
    monkeypatch.delenv("BDWF_E2_DIR", raising=False)
    assert E.main(["run", "--engine", "single", "--model", "m", "--levels", "3", "--k", "5", "--nodes-label", "n1",
                   "--out-dir", str(tmp_path)]) == 2
    assert not (tmp_path / "benchmarks/E5").exists()


def test_cli_run_spark_requires_workers_and_network_label(tmp_path):
    with pytest.raises(SystemExit):
        E.main(["run", "--engine", "spark", "--model", "m", "--levels", "3", "--k", "5", "--nodes-label", "n1",
                "--network-label", "same-wifi", "--out-dir", str(tmp_path)])
    with pytest.raises(SystemExit):
        E.main(["run", "--engine", "spark", "--model", "m", "--levels", "3", "--k", "5", "--nodes-label", "n1",
                "--workers", "node-1", "--out-dir", str(tmp_path)])
    with pytest.raises(SystemExit):                                           # n1 nhưng 2 worker
        E.main(["run", "--engine", "spark", "--model", "m", "--levels", "3", "--k", "5", "--nodes-label", "n1",
                "--workers", "node-1,node-2", "--network-label", "same-wifi", "--out-dir", str(tmp_path)])
    assert not (tmp_path / "benchmarks/E5").exists()


# ---------------------------------------------------------------- attach-monitor, hình

MON_HEADER = "ts_utc,node,cpu_pct,cpu_per_core,mem_used_gb,mem_total_gb,net_sent_mb,net_recv_mb,disk_read_mb,disk_write_mb"


def mon_csv(path, node, n=40, cpu=60.0):
    lines = [MON_HEADER] + [f"2026-11-30T10:00:{i:02d}.000Z,{node},{cpu},1;1,1.0,8.0,{i},{2 * i},0,0" for i in range(n)]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_attach_monitor_e5_single_only_node1_applicable_spark_needs_all(tmp_path):
    res = tmp_path / "res"
    for name, rec in (("20261130T000001Z_s.json", fake_record("single", A, None, 100, 100.0)),
                      ("20261130T000002Z_p.json", fake_record("spark", A, 3, 100, 300.0))):
        rec["metrics"]["first_run"]["start_utc"], rec["metrics"]["first_run"]["end_utc"] = \
            "2026-11-30T10:00:00.000Z", "2026-11-30T10:00:09.000Z"
        rec["config"]["workers"] = ["node-1", "node-2", "node-3"] if rec["config"]["engine"] == "spark" else None
        for r in rec["metrics"]["runs"]:
            r["start_utc"], r["end_utc"] = "2026-11-30T10:00:10.000Z", "2026-11-30T10:00:19.000Z"
        dump(res, name, rec)
    mon = tmp_path / "mon"
    mon_csv(mon / "node-1.csv", "node-1")
    written = e3.attach_monitor(res, [mon], experiment="E5")
    assert [p.parent for p in written] == [res / "benchmarks/E5" / "monitor"] * 2
    s = json.loads((res / "benchmarks/E5" / "monitor" / "20261130T000001Z_s.json").read_text(encoding="utf-8"))
    assert s["experiment"] == "E5" and s["engine"] == "single" and set(s["nodes"]) == {"node-1"}
    assert s["missing_nodes"] == [] and s["not_applicable_nodes"] == ["node-2", "node-3"]
    assert s["nodes"]["node-1"]["first_run"]["cpu_pct_mean"] == 60.0
    p = json.loads((res / "benchmarks/E5" / "monitor" / "20261130T000002Z_p.json").read_text(encoding="utf-8"))
    assert p["missing_nodes"] == ["node-2", "node-3"] and p["not_applicable_nodes"] == [] and p["n_nodes"] == 3
    assert e3.attach_monitor(res, [mon], experiment="E5") == []                                  # đã có: bỏ qua
    assert len(E.load_records(res)) == 2                                       # monitor/ không bị đọc như bản ghi


def test_attach_monitor_e5_ignores_stale_e3_csv_but_e3_still_prefers_it(tmp_path):
    # e3_<node>.csv là monitor cũ của phiên E3: chỉ E3 được ưu tiên nó; E5 đọc <node>.csv (service chạy liên tục)
    res = tmp_path / "res"
    rec = fake_record("spark", A, 3, 100, 300.0)
    rec["config"]["workers"] = ["node-2"]
    rec["metrics"]["first_run"]["start_utc"], rec["metrics"]["first_run"]["end_utc"] = \
        "2026-11-30T10:00:00.000Z", "2026-11-30T10:00:09.000Z"
    for r in rec["metrics"]["runs"]:
        r["start_utc"], r["end_utc"] = "2026-11-30T10:00:10.000Z", "2026-11-30T10:00:19.000Z"
    dump(res, "20261130T000001Z_p.json", rec)
    mon = tmp_path / "mon"
    mon_csv(mon / "node-2.csv", "node-2", cpu=50.0)
    mon_csv(mon / "e3_node-2.csv", "node-2", cpu=80.0)
    e5 = e3.attach_monitor(res, [mon], experiment="E5")
    out = json.loads(e5[0].read_text(encoding="utf-8"))
    assert out["sources"]["node-2"].endswith("/node-2.csv") and not out["sources"]["node-2"].endswith("e3_node-2.csv")
    assert out["nodes"]["node-2"]["first_run"]["cpu_pct_mean"] == 50.0
    mon_csv(mon / "e5_node-2.csv", "node-2", cpu=70.0)                          # file riêng của E5 (nếu có) thì ưu tiên
    out = json.loads(e3.attach_monitor(res, [mon], experiment="E5", force=True)[0].read_text(encoding="utf-8"))
    assert out["sources"]["node-2"].endswith("e5_node-2.csv")
    assert e3._node_csv("node-2", [mon], "E3").name == "e3_node-2.csv"          # E3 giữ nguyên hành vi
    assert e3._node_csv("node-2", [mon], "E2").name == "e3_node-2.csv"          # E2 giữ nguyên hành vi hiện tại
    assert e3._node_csv("node-2", [mon]).name == "e3_node-2.csv"                # chữ ký cũ vẫn chạy


def test_plot_e5_writes_one_png_per_model_with_caveat_and_break_even_label(tmp_path, monkeypatch):
    pytest.importorskip("matplotlib")
    from bdwf.experiments import plots

    res = seed_results(tmp_path)
    for i, (n, mean) in enumerate([(100, 150.0), (1000, 400.0)]):              # 2 node: hơn từ đầu (đo, không nội suy)
        dump(res, f"20261130T00001{i}Z_b.json", fake_record("spark", A, 2, n, mean))
    dump(res, "20261130T000020Z_b.json", fake_record("single", B, None, 100, 1000.0))
    dump(res, "20261130T000021Z_b.json", fake_record("spark", B, 1, 100, 500.0))
    seen = []
    real_save = plots._save

    def spy(fig, png):
        ax = fig.axes[0]
        seen.append((str(png), " ".join([ax.get_xlabel(), ax.get_title(), *[t.get_text() for t in ax.texts],
                                         *[t.get_text() for t in fig.texts]]).replace("\n", " ")))
        real_save(fig, png)

    monkeypatch.setattr(plots, "_save", spy)
    written = E.plot_e5(res, tmp_path / "fig")
    assert sorted(p.name for p in written) == [f"e5_throughput_{A}.png", f"e5_throughput_{B}.png"]
    for p in written:
        assert p.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"
    a_text = next(t for p, t in seen if A in p)
    assert "nội suy giữa các điểm đo" in a_text                                # Spark 1 node cắt bằng nội suy
    assert "Tailscale" in a_text and "vị trí dữ liệu" in a_text and "network_e5_" in a_text
    assert "DERP" not in a_text                                                # không khẳng định relay khi chưa có số đo
    b_text = next(t for p, t in seen if B in p)
    assert "nội suy giữa các điểm đo" not in b_text and "không hòa vốn" in b_text  # B: Spark 1 node 500 < single 1000


def test_plot_e5_mixed_config_draws_separate_lines_and_says_not_comparable(tmp_path, monkeypatch):
    pytest.importorskip("matplotlib")
    from bdwf.experiments import plots

    res = seed_results(tmp_path)
    other = fake_record("single", A, None, 1000, 100.0)
    other["config"]["batch_size"] = 128                                        # đo lại một mức với batch_size khác
    dump(res, "20261130T000030Z_o.json", other)
    seen = []
    real_save = plots._save
    monkeypatch.setattr(plots, "_save", lambda fig, png: (seen.append(" ".join(
        [fig.axes[0].get_xlabel(), *[t.get_text() for t in fig.axes[0].texts],
         *[l.get_text() for l in fig.axes[0].get_legend().get_texts()]])), real_save(fig, png)))
    assert len(E.plot_e5(res, tmp_path / "fig")) == 1
    assert "không so được" in seen[0] and "bs=128" in seen[0] and "bs=256" in seen[0]


def test_plot_e5_without_results_returns_empty_and_writes_nothing(tmp_path):
    pytest.importorskip("matplotlib")
    assert E.plot_e5(tmp_path / "res", tmp_path / "fig") == []
    assert not (tmp_path / "fig").exists() and not (tmp_path / "res").exists()


def test_plot_e5_non_monotonic_break_even_is_stated_on_the_figure(tmp_path, monkeypatch):
    pytest.importorskip("matplotlib")
    from bdwf.experiments import plots

    res = tmp_path / "res"
    for i, n in enumerate([100, 1000, 5000]):
        dump(res, f"20261130T00000{i}Z_s.json", fake_record("single", A, None, n, 100.0))
    for i, (n, mean) in enumerate([(100, 50.0), (1000, 150.0), (5000, 60.0)]):      # hơn ở 1000 rồi lại chậm hơn ở 5000
        dump(res, f"20261130T00001{i}Z_p.json", fake_record("spark", A, 1, n, mean))
    assert E.break_even(pd.DataFrame(E.summary_rows(E.load_records(res)), columns=E.SUMMARY_COLUMNS))[(A, 1)]["non_monotonic"]
    seen = []
    real_save = plots._save
    monkeypatch.setattr(plots, "_save", lambda fig, png: (seen.append(" ".join(
        t.get_text() for t in fig.axes[0].texts).replace("\n", " ")), real_save(fig, png)))
    assert len(E.plot_e5(res, tmp_path / "fig")) == 1
    assert "nội suy giữa các điểm đo" in seen[0] and "không đơn điệu" in seen[0] and "chậm hơn ở mức lớn hơn" in seen[0]


def test_plot_e5_monotonic_break_even_has_no_non_monotonic_note(tmp_path, monkeypatch):
    pytest.importorskip("matplotlib")
    from bdwf.experiments import plots

    seen = []
    real_save = plots._save
    monkeypatch.setattr(plots, "_save", lambda fig, png: (seen.append(" ".join(
        t.get_text() for t in fig.axes[0].texts)), real_save(fig, png)))
    E.plot_e5(seed_results(tmp_path), tmp_path / "fig")
    assert seen and "không đơn điệu" not in seen[0]


def test_plot_e5_legend_names_the_workers_recorded_in_the_records(tmp_path, monkeypatch):
    pytest.importorskip("matplotlib")
    from bdwf.experiments import plots

    res = seed_results(tmp_path)
    for i, n in enumerate([100, 1000]):
        dump(res, f"20261130T00001{i}Z_b.json", fake_record("spark", A, 2, n, 120.0, workers=["node-1", "node-3"]))
    seen = []
    real_save = plots._save
    monkeypatch.setattr(plots, "_save", lambda fig, png: (seen.append([x.get_text() for x in fig.axes[0].get_legend().get_texts()]),
                                                          real_save(fig, png)))
    E.plot_e5(res, tmp_path / "fig")
    assert "Spark 2 node (node-1 + node-3)" in seen[0]
    assert "Spark 1 node" in seen[0]                                           # bản ghi không có workers: giữ nhãn cũ
