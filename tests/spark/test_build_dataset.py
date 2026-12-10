"""Code nhóm viết (không thuộc thuml).

Test `build_dataset` (curated -> tập 3 giờ VN / toàn cầu) và `build_job.parse_args` (FR-PRO-2, FR-PRO-3,
Phase 3 Task 6).

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_build_dataset.py -q
(máy host không có Java/pyspark nên module này tự bỏ qua).

Curated tổng hợp ghi bằng `partitionBy("country", "year")` như clean_job. Thời gian dựng từ epoch UTC.
Khoảng test nằm trong năm 2015 (split train) trừ test dự phòng thống kê, nằm sát mốc cuối train.
"""
import json
from datetime import datetime, timezone

import numpy as np
import pytest

pytest.importorskip("pyspark")
pd = pytest.importorskip("pandas")

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType  # noqa: E402

from bdwf.spark.build_dataset import build_dataset  # noqa: E402
from bdwf.spark.clean import CURATED_COLUMNS  # noqa: E402
from bdwf.spark.features import CHANNELS  # noqa: E402
from bdwf.spark.jobs import build_job  # noqa: E402

STEP = 3 * 3600
S, E = "2015-03-01 00:00", "2015-03-06 21:00"          # 6 ngày = 48 mốc
RULES = {"version": 7}


def epoch(text):
    return int(datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp())


def obs(station, country, t, **v):
    """Một bản ghi curated tại epoch `t`; biến không nêu là null."""
    base = dict.fromkeys(("temperature", "dew_point_temperature", "relative_humidity", "sea_level_pressure",
                          "altimeter", "wind_speed", "wind_direction", "visibility"))
    base.update(v)
    year = datetime.fromtimestamp(t, tz=timezone.utc).year
    return {"station": station, "country": country, "year": year, "ts": float(t),
            "latitude": 10.0, "longitude": 106.0, "elevation": 5.0, **base}


def write_curated(spark, rows, path):
    """Ghi curated như clean_job: cột `CURATED_COLUMNS`, phân vùng country/year."""
    num = [c for c in CURATED_COLUMNS if c not in ("station", "country", "year", "ts_utc")]
    schema = StructType([StructField("station", StringType()), StructField("country", StringType()),
                         StructField("year", IntegerType()), StructField("ts", DoubleType()),
                         *[StructField(c, DoubleType()) for c in num]])
    df = spark.createDataFrame([tuple(r[f.name] for f in schema.fields) for r in rows], schema)
    (df.select(*[F.timestamp_seconds("ts").alias("ts_utc") if c == "ts_utc" else F.col(c) for c in CURATED_COLUMNS])
       .write.mode("overwrite").partitionBy("country", "year").parquet(str(path)))
    return str(path)


def synthetic_rows():
    """3 trạm VM + 1 trạm TH, 48 mốc 3 giờ từ S. temperature VMS1 = 20 + 0.1*i, VMS2 = 15 + 0.2*i."""
    t0, rows = epoch(S), []
    for i in range(48):
        t = t0 + i * STEP
        # VMS1: synop (áp suất mực biển), đúng giờ; i = 5 lặng gió (hướng 999).
        rows.append(obs("VMS1", "VM", t, temperature=20 + 0.1 * i, dew_point_temperature=18.0,
                        relative_humidity=80.0, sea_level_pressure=1010.0, wind_speed=3.0,
                        wind_direction=999.0 if i == 5 else 90.0, visibility=10.0))
        # VMS2: sân bay (altimeter), lệch 10 phút; thiếu hẳn bản ghi ở i = 10, 11 (khoảng thiếu 2 mốc).
        if i not in (10, 11):
            rows.append(obs("VMS2", "VM", t + 600, temperature=15 + 0.2 * i, dew_point_temperature=12.0,
                            relative_humidity=70.0, altimeter=1012.0, wind_speed=2.0,
                            wind_direction=350.0, visibility=8.0))
        # VMS3: chỉ 8/48 mốc đầu -> độ phủ 16.7% < 80%.
        if i < 8:
            rows.append(obs("VMS3", "VM", t, temperature=25.0, sea_level_pressure=1008.0))
        # THS1: nước khác.
        rows.append(obs("THS1", "TH", t, temperature=30.0 - 0.05 * i, sea_level_pressure=1005.0, wind_speed=1.0,
                        wind_direction=180.0))
    return rows


@pytest.fixture(scope="module")
def cur(spark, tmp_path_factory):
    return write_curated(spark, synthetic_rows(), tmp_path_factory.mktemp("cur") / "curated")


@pytest.fixture(scope="module")
def vn_report():
    return {}


@pytest.fixture(scope="module")
def vn(spark, cur, tmp_path_factory, vn_report):
    out = tmp_path_factory.mktemp("vn_out") / "vn"
    meta = build_dataset(spark, cur, str(out), "vn", RULES, start=S, end=E, report=vn_report)
    return out, meta


def read_wide(out):
    v = pd.read_parquet(out / "wide_values").set_index("ts")
    m = pd.read_parquet(out / "wide_mask").set_index("ts")
    return v, m


def test_vn_scope_outputs(vn):
    out, meta = vn
    assert meta["stations"] == ["VMS1", "VMS2"]            # VMS3 bị lọc, TH không thuộc VN
    assert meta["columns"] == [f"{s}__{c}" for s in meta["stations"] for c in CHANNELS]
    for name in ("grid", "wide_values", "wide_mask", "stats.json", "meta.json", "coverage.json"):
        assert (out / name).exists()


def test_hourly_build_uses_custom_splits_for_stats_and_interpolation(spark, tmp_path):
    start, end = "2011-06-30 20:00", "2011-07-01 05:00"
    rows = [obs("US1", "US", epoch(start) + hour * 3600, temperature=float(value))
            for hour, value in enumerate([2, 4, 6, None, 100, 110, 120, 200, 210, 220]) if value is not None]
    curated = write_curated(spark, rows, tmp_path / "curated_hourly")
    out = tmp_path / "hourly"
    args = build_job.parse_args(["--scope", "region", "--countries", "US", "--curated", curated,
                                 "--out", str(out), "--step-hours", "1", "--start", start, "--end", end,
                                 "--train-end", "2011-06-30 23:00", "--val-end", "2011-07-01 02:00"])
    meta = build_dataset(spark, curated, str(out), "region", RULES, countries=args.countries,
                         start=args.start, end=args.end, step_hours=args.step_hours, splits=args.splits)
    assert meta["splits"]["test"] == ["2011-07-01 03:00", end]
    assert meta["stats_fallback_stations"] == []
    stats = json.loads((out / "stats.json").read_text(encoding="utf-8"))["US1__temperature"]
    assert stats["n"] == 3 and stats["mean"] == 4.0
    values, mask = read_wide(out)
    assert pd.isna(values["US1__temperature"].iloc[3]) and mask["US1__temperature"].iloc[3] == 0


def test_json_files_sit_beside_parquet_dirs(vn):
    out, _ = vn                                                    # JSON ghi bằng Hadoop FS: cùng thư mục với grid/
    for name in ("grid", "wide_values", "wide_mask"):
        assert (out / name).is_dir()
    for name in ("stats.json", "coverage.json", "meta.json"):
        assert (out / name).is_file()
        json.loads((out / name).read_text(encoding="utf-8"))
    assert sorted(p.name for p in out.iterdir() if not p.name.startswith(".")) == [
        "coverage.json", "grid", "meta.json", "stats.json", "wide_mask", "wide_values"]


def test_spark_output_passes_export_cli(vn, tmp_path):
    """Parquet do Spark ghi thật (ts, mask sau pivot, part-file kèm .crc/_SUCCESS) đi qua export CLI như export_vn.ps1."""
    from bdwf.spark.export import check_export, main
    out, meta = vn
    local = tmp_path / "vn_3h"
    assert (out / "wide_values" / "_SUCCESS").exists()           # đúng bố cục part-file của Spark mà CLI phải bỏ qua
    assert main(["--local-dir", str(local), "--merge-from", str(out)]) == 0
    for name in ("wide_values.parquet", "wide_mask.parquet", "stats.json", "meta.json", "coverage.json"):
        assert (local / name).is_file()
    import pyarrow as pa
    import pyarrow.parquet as pq
    for name in ("wide_values", "wide_mask"):
        assert pa.types.is_timestamp(pq.read_schema(local / f"{name}.parquet").field("ts").type)
    r = check_export(local)
    assert r["ok"] is True
    assert r["n_steps"] == meta["n_steps"] and r["n_columns"] == len(meta["columns"])


def test_report_filled(vn, vn_report):
    _, meta = vn
    # rows_in: curated sau lọc nước VM = VMS1 (48) + VMS2 (46) + VMS3 (8) bản ghi.
    assert vn_report["rows_in"] == 48 + 46 + 8
    assert vn_report["rows_out"] == len(meta["stations"]) * meta["n_steps"] == 2 * 48
    assert vn_report["coverage"] == [
        {"station": "VMS1", "coverage": 1.0, "kept": True},
        {"station": "VMS2", "coverage": pytest.approx(46 / 48), "kept": True},
        {"station": "VMS3", "coverage": pytest.approx(8 / 48), "kept": False}]


def test_report_optional(spark, cur, tmp_path):
    build_dataset(spark, cur, str(tmp_path / "nr"), "vn", RULES, start=S, end=E)    # không truyền report: vẫn chạy


def test_meta_json_equals_returned(vn):
    out, meta = vn
    on_disk = json.loads((out / "meta.json").read_text(encoding="utf-8"))
    assert on_disk == meta
    assert meta["scope"] == "vn" and meta["countries"] == ["VM"] and meta["channels"] == CHANNELS
    assert meta["start"] == S and meta["end"] == E and meta["step_hours"] == 3 and meta["n_steps"] == 48
    assert meta["min_coverage"] == 0.8 and meta["max_gap"] == 2 and meta["rules_version"] == 7
    assert meta["splits"]["train"] == ["2010-01-01 00:00", "2021-12-31 21:00"]
    assert isinstance(meta["git_commit"], str) and len(meta["git_commit"]) >= 7
    assert meta["stats_fallback_stations"] == []


def test_wide_time_axis_continuous(vn):
    out, meta = vn
    ts = pd.read_parquet(out / "wide_values")["ts"]
    assert ts.is_monotonic_increasing and (ts.diff().dropna() == pd.Timedelta(hours=3)).all()
    assert len(ts) == meta["n_steps"]


def test_wide_columns_match_meta(vn):
    out, meta = vn
    v, m = read_wide(out)
    assert list(v.columns) == meta["columns"] and list(m.columns) == meta["columns"]
    assert len(v) == len(m) == meta["n_steps"]
    assert (v.index == m.index).all()


def test_mask_matches_values(vn):
    out, _ = vn
    v, m = read_wide(out)
    assert ((m == 1) <= v.notna()).all().all()            # mask 1 thì luôn có giá trị
    assert set(np.unique(m.values)) <= {0, 1}


def test_interpolated_points_mask0_but_value(vn):
    out, _ = vn
    v, m = read_wide(out)
    col = "VMS2__temperature"
    for i in (10, 11):                                      # khoảng thiếu 2 mốc -> được nội suy
        assert m[col].iloc[i] == 0
        assert v[col].iloc[i] == pytest.approx(15 + 0.2 * i)
    assert m[col].iloc[9] == 1 and m[col].iloc[12] == 1
    assert m["VMS1__temperature"].sum() == 48 and m[col].sum() == 46


def test_calm_wind_is_zero_with_mask_one(vn):
    out, _ = vn
    g = pd.read_parquet(out / "grid")
    row = g[g["station"] == "VMS1"].sort_values("ts").iloc[5]
    assert row["wind_dir_sin"] == 0.0 and row["wind_dir_cos"] == 0.0
    assert row["mask_wind_dir_sin"] == 1 and row["mask_wind_dir_cos"] == 1
    assert list(g.columns) == ["station", "country", "ts", *CHANNELS, *[f"mask_{c}" for c in CHANNELS]]
    assert len(g) == 2 * 48


def test_pressure_fallback_to_altimeter(vn):
    out, _ = vn
    v, _ = read_wide(out)
    assert (v["VMS1__pressure"] == 1010.0).all()            # sea_level_pressure
    assert (v["VMS2__pressure"].dropna() == 1012.0).all()   # altimeter


def test_coverage_json_includes_dropped_station(vn):
    out, _ = vn
    cov = json.loads((out / "coverage.json").read_text(encoding="utf-8"))
    assert set(cov) == {"VMS1", "VMS2", "VMS3"}             # chỉ nước VM, gồm cả trạm bị loại
    assert cov["VMS3"]["kept"] is False and cov["VMS3"]["coverage"] == pytest.approx(8 / 48)
    assert cov["VMS1"] == {"coverage": 1.0, "kept": True}
    assert cov["VMS2"]["coverage"] == pytest.approx(46 / 48) and cov["VMS2"]["kept"] is True


def test_stats_json_covers_columns_and_uses_real_points_only(vn):
    out, meta = vn
    stats = json.loads((out / "stats.json").read_text(encoding="utf-8"))
    assert set(stats) == set(meta["columns"])
    t1 = [20 + 0.1 * i for i in range(48)]
    assert stats["VMS1__temperature"]["n"] == 48
    assert stats["VMS1__temperature"]["mean"] == pytest.approx(np.mean(t1))
    assert stats["VMS1__temperature"]["std"] == pytest.approx(np.std(t1))
    t2 = [15 + 0.2 * i for i in range(48) if i not in (10, 11)]   # điểm nội suy không được đếm
    assert stats["VMS2__temperature"]["n"] == 46
    assert stats["VMS2__temperature"]["mean"] == pytest.approx(np.mean(t2))


def test_global_scope_keeps_other_countries_and_no_wide(spark, cur, tmp_path):
    meta = build_dataset(spark, cur, str(tmp_path / "gl"), "global", RULES, start=S, end=E)
    assert "THS1" in meta["stations"] and not (tmp_path / "gl" / "wide_values").exists()
    assert meta["stations"] == ["THS1", "VMS1", "VMS2"] and meta["countries"] is None
    assert (tmp_path / "gl" / "grid" / "country=TH").exists()      # global: partitionBy("country")
    assert (tmp_path / "gl" / "grid" / "country=VM").exists()


def test_global_write_wide_override(spark, cur, tmp_path):
    meta = build_dataset(spark, cur, str(tmp_path / "gw"), "global", RULES, start=S, end=E, write_wide=True)
    v, _ = read_wide(tmp_path / "gw")
    assert list(v.columns) == meta["columns"] and "THS1__temperature" in v.columns


def test_region_scope_filters_countries(spark, cur, tmp_path):
    meta = build_dataset(spark, cur, str(tmp_path / "rg"), "region", RULES, countries=["TH"], start=S, end=E)
    assert meta["stations"] == ["THS1"] and meta["countries"] == ["TH"]
    assert (tmp_path / "rg" / "wide_values").exists()              # region: mặc định ghi wide


def test_region_requires_countries(spark, tmp_path):
    with pytest.raises(ValueError):
        build_dataset(spark, "unused", str(tmp_path / "r"), "region", RULES)


def test_unknown_scope_raises(spark, tmp_path):
    with pytest.raises(ValueError):
        build_dataset(spark, "unused", str(tmp_path / "x"), "asia", RULES)
    assert not (tmp_path / "x").exists()                           # lỗi trước mọi hành động Spark


def test_no_station_kept_raises(spark, cur, tmp_path):
    with pytest.raises(ValueError):
        build_dataset(spark, cur, str(tmp_path / "none"), "vn", RULES, start=S, end=E, min_coverage=1.5)
    cov = json.loads((tmp_path / "none" / "coverage.json").read_text(encoding="utf-8"))   # ghi trước khi raise
    assert set(cov) == {"VMS1", "VMS2", "VMS3"} and all(v["kept"] is False for v in cov.values())
    assert not (tmp_path / "none" / "meta.json").exists()


def test_default_range_has_46752_steps(spark, cur, tmp_path):
    # min_coverage=0: dữ liệu mẫu chỉ 6 ngày nên mọi trạm VM đều bị coi là đạt; chỉ kiểm tra số mốc.
    meta = build_dataset(spark, cur, str(tmp_path / "def"), "vn", RULES, min_coverage=0.0)
    assert meta["start"] == "2010-01-01 00:00" and meta["end"] == "2025-12-31 21:00"
    assert meta["n_steps"] == 46752
    assert len(pd.read_parquet(tmp_path / "def" / "wide_values")) == 46752


def test_stats_fallback_for_station_without_train_points(spark, tmp_path):
    # Khoảng 2021-12-31 21:00 .. 2022-01-06 18:00 (48 mốc): mốc đầu là mốc cuối của train, còn lại là val.
    start = "2021-12-31 21:00"
    t0 = epoch(start)
    rows = []
    for i in range(48):
        t = t0 + i * STEP
        rows.append(obs("VMA1", "VM", t, temperature=10.0 + i, sea_level_pressure=1010.0))
        if i >= 1:                                                  # VMB1 chỉ có từ 2022-01-01: không có điểm train
            rows.append(obs("VMB1", "VM", t, temperature=20.0 + i, sea_level_pressure=1000.0))
    cur2 = write_curated(spark, rows, tmp_path / "cur2")
    end = "2022-01-06 18:00"
    meta = build_dataset(spark, cur2, str(tmp_path / "fb"), "vn", RULES, start=start, end=end)
    assert meta["n_steps"] == 48 and meta["stations"] == ["VMA1", "VMB1"]
    assert meta["stats_fallback_stations"] == ["VMB1"]
    stats = json.loads((tmp_path / "fb" / "stats.json").read_text(encoding="utf-8"))
    assert stats["VMB1__temperature"]["n"] == 47                    # tính trên mọi năm có dữ liệu
    assert stats["VMB1__temperature"]["mean"] == pytest.approx(np.mean([20.0 + i for i in range(1, 48)]))
    assert stats["VMA1__temperature"]["n"] == 1                     # VMA1 có 1 điểm train: không dự phòng
    # Kênh không bao giờ quan sát (độ ẩm) vẫn có dòng giữ chỗ n = 0.
    assert stats["VMB1__relative_humidity"]["n"] == 0 and stats["VMB1__relative_humidity"]["std"] == 1.0
    assert set(stats) == set(meta["columns"])


def test_global_requires_explicit_range():
    with pytest.raises(SystemExit):
        build_job.parse_args(["--scope", "global", "--curated", "c", "--out", "o"])   # thiếu --start/--end


def test_job_region_requires_countries_and_range():
    with pytest.raises(SystemExit):
        build_job.parse_args(["--scope", "region", "--curated", "c", "--out", "o",
                              "--start", "2023-01-01 00:00", "--end", "2023-12-31 21:00"])


def test_job_parse_args_defaults_and_region():
    a = build_job.parse_args(["--scope", "vn", "--curated", "c", "--out", "o"])
    assert (a.start, a.end) == ("2010-01-01 00:00", "2025-12-31 21:00")
    assert a.min_coverage == 0.8 and a.max_gap == 2 and a.rules == "config/ghcnh_rules.yaml"
    b = build_job.parse_args(["--scope", "region", "--curated", "c", "--out", "o", "--countries", "TH, LA",
                              "--start", "2023-01-01 00:00", "--end", "2023-12-31 21:00"])
    assert b.countries == ["TH", "LA"]
    with pytest.raises(SystemExit):
        build_job.parse_args(["--curated", "c", "--out", "o"])    # thiếu --scope


def _run_main(monkeypatch, master, node_config=None):
    """Chạy build_job.main với Spark/build giả; trả config ghi vào bản ghi p3_build."""
    from types import SimpleNamespace

    from bdwf.experiments import e1_formats

    rec = {}
    report_rows = [{"station": "S1", "kept": True, "coverage": 0.9}]

    def fake_build(spark, curated, out, scope, rules, report=None, **kw):
        report.update(coverage=report_rows, rows_in=10, rows_out=8)
        return {"countries": ["VM"], "stations": ["S1"], "n_steps": 5, "columns": ["a"],
                "stats_fallback_stations": [],
                "splits": {"train": ["2010-01-01 00:00", "2021-12-31 21:00"]}}

    spark = SimpleNamespace(sparkContext=SimpleNamespace(master=master))
    monkeypatch.setattr(build_job, "get_spark", lambda name: spark)
    monkeypatch.setattr(build_job, "load_rules", lambda path: {"version": 1})
    monkeypatch.setattr(build_job, "build_dataset", fake_build)
    monkeypatch.setattr(build_job, "write_result", lambda exp, config, metrics, **kw: rec.update(config=config) or "x.json")
    monkeypatch.setattr(e1_formats, "spark_node_config", lambda s: node_config)
    build_job.main(["--scope", "vn", "--curated", "c", "--out", "o"])
    return rec["config"]


def test_job_records_cluster_label_from_real_executors_when_master_is_not_local(monkeypatch):
    """Không ghi cứng "single-node" cho build chạy trên cụm: nhãn, host executor và node_config suy từ executor thật."""
    nc = {"spark_master": "spark://laptop-bottb07g:7077",
          "executors": [{"host": h, "port": 1, "total_on_heap_storage_memory": 1} for h in ("n1.ts.net", "n2.ts.net", "n3.ts.net")]}
    c = _run_main(monkeypatch, "spark://laptop-bottb07g:7077", nc)
    assert c["cluster"] == "3-node-tailscale" and c["executor_hosts"] == ["n1.ts.net", "n2.ts.net", "n3.ts.net"]
    assert c["node_config"] == nc and c["spark_master"] == "spark://laptop-bottb07g:7077"


def test_job_local_master_keeps_single_node_record_shape(monkeypatch):
    c = _run_main(monkeypatch, "local[2]")
    assert c["cluster"] == "single-node" and not ({"executor_hosts", "node_config"} & set(c))
