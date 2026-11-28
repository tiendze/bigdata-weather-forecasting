"""Code nhóm viết (không thuộc thuml).

Test E2: `pandas_job` và `spark_job` cho cùng kết quả trên fixture PSV tự dựng (E2), header lệch thì Pandas báo lỗi,
cờ `--spark-packing one-file` cho mỗi file một partition.

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_e2_job.py -q
(máy host không có Java/pyspark nên module này tự bỏ qua).
"""
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from bdwf.experiments import e2_job as e2  # noqa: E402
from bdwf.experiments.e1_formats import spark_node_config  # noqa: E402
from bdwf.spark.rules import load_rules  # noqa: E402
from bdwf.spark.schema import read_raw  # noqa: E402

RULES = {"qc_pass": {"default": ["1", "4"]}, "qc_empty_is_pass": True}
HEADER = "STATION|Station_name|Year|Month|DATE|temperature|temperature_Quality_Code|wind_speed"
FILE_A = [  # trạm S1
    "S1|Alpha|2023|01|2023-01-01T00:00:00|10.0|1|3",    # giữ (QC 1)
    "S1|Alpha|2023|01|2023-01-01T03:00:00|20.0|4|3",    # giữ (QC 4)
    "S1|Alpha|2023|01|2023-01-01T06:00:00|30.0|2|3",    # bỏ (QC 2 = nghi ngờ)
    "S1|Alpha|2023|01|2023-01-01T09:00:00|40.0||",      # giữ (QC trống, qc_empty_is_pass)
    "S1|Alpha|2023|02|2023-02-01T00:00:00|5.5|f|",      # bỏ (mã chữ)
    "S1|Alpha|2023|02|2023-02-01T03:00:00|-1.5|1|",     # giữ
    "S1|Alpha|2023|02|2023-02-01T06:00:00||1|",         # bỏ (temperature trống)
    "S1|Alpha|2023|02|2023-02-01T09:00:00|abc|1|",      # bỏ (không phải số)
]
FILE_B = [  # trạm S2
    "S2|Beta|2023|01|2023-01-01T00:00:00|0.25|1|",
    "S2|Beta|2023|01|2023-01-01T03:00:00|0.75|4|",
    "S2|Beta|2023|03|2023-03-01T00:00:00|-7.0||",
    "S2|Beta|2023|03|2023-03-01T03:00:00|9.9|3|",       # bỏ (QC 3 = lỗi)
]
EXPECTED = [("S1", "2023", "01", 3, 70.0 / 3), ("S1", "2023", "02", 1, -1.5),
            ("S2", "2023", "01", 2, 0.5), ("S2", "2023", "03", 1, -7.0)]


def _write(path, rows, header=HEADER):
    path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")
    return path


@pytest.fixture
def psv_files(tmp_path):
    return [_write(tmp_path / "GHCNh_S1_2023.psv", FILE_A), _write(tmp_path / "GHCNh_S2_2023.psv", FILE_B)]


def _rows(records):
    return sorted((r[0], r[1], r[2], int(r[3]), float(r[4])) for r in records)


def _assert_rows(got, expected):
    assert len(got) == len(expected)
    for g, e in zip(got, expected):
        assert g[:4] == e[:4]
        assert g[4] == pytest.approx(e[4], rel=0, abs=1e-9)


def test_pandas_and_spark_agree_with_hand_computed_groups(spark, psv_files):
    pdf = e2.pandas_job(psv_files, RULES)
    assert list(pdf.columns) == e2.OUT_COLUMNS
    sdf = e2.spark_job(spark, [str(p) for p in psv_files], RULES)
    assert sdf.columns == e2.OUT_COLUMNS
    p_rows = _rows(pdf.itertuples(index=False))
    s_rows = _rows(sdf.collect())                       # kết quả tổng hợp, chỉ 4 dòng
    _assert_rows(p_rows, EXPECTED)
    _assert_rows(s_rows, p_rows)
    assert e2.checksum_disagreements(e2.pandas_checksum(pdf), e2.spark_checksum(sdf)) == []


def test_jobs_follow_rules_file(spark, psv_files):
    rules = load_rules("config/ghcnh_rules.yaml")
    assert e2.qc_rule(rules) == (["1", "4"], True)
    no_empty = {**RULES, "qc_empty_is_pass": False}     # QC trống bị loại: S1-01 còn 2 dòng, S2-03 mất hẳn
    expected = [("S1", "2023", "01", 2, 15.0), ("S1", "2023", "02", 1, -1.5), ("S2", "2023", "01", 2, 0.5)]
    _assert_rows(_rows(e2.pandas_job(psv_files, no_empty).itertuples(index=False)), expected)
    _assert_rows(_rows(e2.spark_job(spark, [str(p) for p in psv_files], no_empty).collect()), expected)


def test_pandas_header_mismatch_raises_naming_file(tmp_path, psv_files):
    bad = _write(tmp_path / "GHCNh_S3_2023.psv", FILE_B, header=HEADER.replace("|DATE|", "|DATE2|"))
    with pytest.raises(ValueError, match="GHCNh_S3_2023.psv"):
        e2.pandas_job([*psv_files, bad], RULES)


def test_spark_once_metrics(spark, psv_files):
    m = e2.e2_spark_once(spark, [str(p) for p in psv_files], RULES)
    assert m["status"] == "ok" and m["seconds"] > 0 and m["peak_rss_gb"] is None
    assert m["n_rows_out"] == 4
    assert m["checksum"]["n_groups"] == 4 and m["checksum"]["sum_n_valid"] == 7


def test_one_file_packing_gives_one_partition_per_file_and_is_recorded(spark, tmp_path):
    paths = [str(_write(tmp_path / f"GHCNh_S{i}_2023.psv", FILE_B)) for i in range(3)]
    key = "spark.sql.files.openCostInBytes"
    try:
        e2.apply_packing(spark, "default")
        assert read_raw(spark, paths, "psv").rdd.getNumPartitions() < 3         # file nhỏ bị gộp chung
        e2.apply_packing(spark, "one-file")
        assert spark.conf.get(key) == spark.conf.get("spark.sql.files.maxPartitionBytes")
        assert read_raw(spark, paths, "psv").rdd.getNumPartitions() == 3
        conf = spark_node_config(spark)["spark_conf"]
        assert conf[key] == conf["spark.sql.files.maxPartitionBytes"]
    finally:
        spark.conf.unset(key)
    with pytest.raises(ValueError):
        e2.apply_packing(spark, "bogus")


def test_engines_agree_on_real_ghcnh_sample_with_real_rules(spark):
    # file NOAA thật (100 dòng, ~230 cột, mã QC thật): hai bộ đọc CSV phải cho cùng kết quả
    fix = Path(__file__).resolve().parents[1] / "fixtures" / "ghcnh" / "GHCNh_SAMPLE_2023.psv"
    rules = load_rules("config/ghcnh_rules.yaml")
    pc = e2.pandas_checksum(e2.pandas_job([fix], rules))
    sc = e2.spark_checksum(e2.spark_job(spark, [str(fix)], rules))
    assert pc["n_groups"] > 0 and pc["sum_n_valid"] > 0
    assert e2.checksum_disagreements(pc, sc) == []
