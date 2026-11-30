"""Code nhóm viết (không thuộc thuml).

Test `clean_job` cho tập con toàn cầu của E5 (R18; FR-PRO-1, E5): `--level N` đọc đúng các file trong manifest thang E2,
`--countries ALL` không lọc nước, và chốt an toàn: --out của đường toàn cầu/--level không được là `/curated/ghcnh`
(ghi đè động sẽ thay country=VM/year=2023 đang nuôi /features/vn_3h). Đường Việt Nam giữ nguyên.

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_clean_job_level.py -q
(máy host không có Java/pyspark nên module này tự bỏ qua).
"""
import csv
import shutil
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from bdwf.spark.jobs import clean_job  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
FIX_PSV = ROOT / "tests" / "fixtures" / "ghcnh" / "GHCNh_SAMPLE_2023.psv"
RULES_PATH = str(ROOT / "config" / "ghcnh_rules.yaml")


def stage_raw(tmp_path):
    """Thư mục thô year=2023 với 3 file: VM (trong manifest), TH (trong manifest), VM thứ hai (NGOÀI manifest)."""
    d = tmp_path / "raw" / "psv" / "year=2023"
    d.mkdir(parents=True)
    text = FIX_PSV.read_text(encoding="utf-8")
    paths = {"vm": d / "GHCNh_VMM00048802_2023.psv",
             "th": d / "GHCNh_THM00048802_2023.psv",
             "extra": d / "GHCNh_VMM00048820_2023.psv"}
    paths["vm"].write_text(text, encoding="utf-8")
    paths["th"].write_text(text.replace("VMM00048802", "THM00048802"), encoding="utf-8")
    paths["extra"].write_text(text.replace("VMM00048802", "VMM00048820"), encoding="utf-8")
    return paths


def write_manifest(tmp_path, files, level=1):
    man = tmp_path / "manifests"
    man.mkdir()
    with open(man / f"ladder_{level}_node-1.csv", "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["key", "hdfs_path", "size_bytes", "status", "fetched_at_utc", "node", "error"])
        for f in files:
            w.writerow([f.name, str(f), f.stat().st_size, "planned", "", "node-1", ""])
    return man


@pytest.fixture
def job(monkeypatch, spark):
    """Thay get_spark bằng phiên test và write_result bằng bộ ghi lại (không ghi vào results/ của repo);
    trả lại cấu hình packing của phiên chung khi xong."""
    saved = spark.conf.get("spark.sql.files.openCostInBytes")
    rec = {}
    monkeypatch.setattr(clean_job, "get_spark", lambda name: spark)
    monkeypatch.setattr(clean_job, "write_result", lambda exp, config, metrics, **kw: rec.update(
        experiment=exp, config=config, metrics=metrics, open_cost=spark.conf.get("spark.sql.files.openCostInBytes")))
    try:
        yield rec
    finally:
        spark.conf.set("spark.sql.files.openCostInBytes", saved)


def argv(tmp_path, **kw):
    a = {"years": "2023", "rules": RULES_PATH}
    a.update(kw)
    return [x for k, v in a.items() for x in (f"--{k.replace('_', '-')}", str(v))]


def test_level_reads_manifest_files_only_and_all_countries(spark, tmp_path, job):
    paths = stage_raw(tmp_path)
    man = write_manifest(tmp_path, [paths["vm"], paths["th"]])
    out = str(tmp_path / "global2023")
    m = clean_job.main(argv(tmp_path, level=1, countries="ALL", manifests_dir=man, out=out))
    back = spark.read.parquet(out)
    assert sorted(r[0] for r in back.select("country").distinct().collect()) == ["TH", "VM"]
    assert sorted(r[0] for r in back.select("station").distinct().collect()) == ["THM00048802", "VMM00048802"]
    y = m["per_year"][2023]
    assert y["n_stations_raw"] == 2 and y["rows_out"] == back.count() > 0     # file VMM00048820 ngoài manifest không được đọc
    assert (tmp_path / "global2023" / "country=TH" / "year=2023").is_dir()


def test_level_config_records_level_files_bytes_packing(spark, tmp_path, job):
    paths = stage_raw(tmp_path)
    man = write_manifest(tmp_path, [paths["vm"], paths["th"]])
    clean_job.main(argv(tmp_path, level=1, countries="ALL", manifests_dir=man, out=str(tmp_path / "g")))
    c = job["config"]
    assert job["experiment"] == "p3_clean"
    assert c["level"] == 1 and c["n_files"] == 2 and c["packing"] == "one-file"
    assert c["total_bytes"] == paths["vm"].stat().st_size + paths["th"].stat().st_size
    assert c["countries"] == "ALL" and c["format"] == "psv"
    assert str(job["open_cost"]) == str(spark.conf.get("spark.sql.files.maxPartitionBytes"))   # one-file: openCost = maxPartitionBytes


def test_level_path_records_cluster_label_and_executor_hosts(spark, tmp_path, job):
    """Đường --level/ALL không được ghi cứng "single-node": nhãn suy từ spark_node_config (phiên test = local)."""
    paths = stage_raw(tmp_path)
    man = write_manifest(tmp_path, [paths["vm"], paths["th"]])
    clean_job.main(argv(tmp_path, level=1, countries="VM", manifests_dir=man, out=str(tmp_path / "g")))
    c = job["config"]
    assert c["cluster"] == "local" and c["executor_hosts"] == [] and c["node_config"]["spark_master"].startswith("local")
    clean_job.main(argv(tmp_path, raw=tmp_path / "raw" / "psv", countries="ALL", out=str(tmp_path / "g2")))
    assert job["config"]["cluster"] == "local" and "executor_hosts" in job["config"]


def test_level_with_country_filter_still_filters(spark, tmp_path, job):
    paths = stage_raw(tmp_path)
    man = write_manifest(tmp_path, [paths["vm"], paths["th"]])
    out = str(tmp_path / "g")
    clean_job.main(argv(tmp_path, level=1, countries="TH", manifests_dir=man, out=out))
    assert [r[0] for r in spark.read.parquet(out).select("country").distinct().collect()] == ["TH"]


def test_all_without_level_reads_year_dir_unfiltered(spark, tmp_path, job):
    stage_raw(tmp_path)
    out = str(tmp_path / "g")
    m = clean_job.main(argv(tmp_path, raw=tmp_path / "raw" / "psv", countries="ALL", out=out))
    assert m["per_year"][2023]["n_stations_raw"] == 3
    assert job["config"]["countries"] == "ALL" and "level" not in job["config"]


@pytest.mark.parametrize("out", ["hdfs:///curated/ghcnh", "hdfs:///curated/ghcnh/", "/curated/ghcnh",
                                 "hdfs://namenode:9000/curated/ghcnh/", "hdfs:///curated//ghcnh"])
@pytest.mark.parametrize("extra", [{"countries": "ALL", "raw": "hdfs:///raw/ghcnh/psv"},
                                   {"countries": "VM", "level": 1}])
def test_guard_rejects_shared_curated_root(tmp_path, monkeypatch, out, extra):
    def boom(name):
        raise AssertionError("get_spark không được gọi khi --out bị từ chối")
    monkeypatch.setattr(clean_job, "get_spark", boom)
    with pytest.raises(SystemExit) as e:
        clean_job.main(argv(tmp_path, out=out, **extra))
    assert e.value.code == 2


def test_guard_nothing_written_on_local_path(tmp_path):
    out = tmp_path / "curated" / "ghcnh"
    with pytest.raises(SystemExit):
        clean_job.parse_args(argv(tmp_path, out=out, countries="ALL", raw="x/psv"))
    assert not (tmp_path / "curated").exists()


def test_guard_allows_separate_root_and_vn_path_keeps_curated_root():
    a = clean_job.parse_args(argv(None, out="hdfs:///curated/ghcnh_global2023", countries="ALL", level=20))
    assert a.countries is None and a.level == 20 and a.raw is None
    vn = clean_job.parse_args(argv(None, raw="hdfs:///raw/ghcnh/psv", countries="VM", out="hdfs:///curated/ghcnh"))
    assert vn.countries == ["VM"] and vn.level is None and vn.raw == "hdfs:///raw/ghcnh/psv"


@pytest.mark.parametrize("bad", [{"level": 1, "years": "2022-2023"}, {"countries": "ALL,VM", "raw": "x/psv"},
                                 {"level": 1, "format": "parquet"}, {"countries": "VM"}])   # cuối: thiếu --raw và --level
def test_parse_errors(bad):
    base = {"countries": "VM", "out": "hdfs:///curated/x"}
    base.update(bad)
    with pytest.raises(SystemExit) as e:
        clean_job.parse_args(argv(None, **base))
    assert e.value.code == 2


def test_vn_path_unchanged(spark, tmp_path, job):
    """Không --level: đọc thư mục năm, lọc VM, config không có khóa level/packing (hành vi cũ)."""
    stage_raw(tmp_path)
    out = str(tmp_path / "vn")
    m = clean_job.main(argv(tmp_path, raw=tmp_path / "raw" / "psv", countries="VM", out=out))
    assert m["per_year"][2023]["n_stations_raw"] == 2                          # VMM00048802 + VMM00048820, không có TH
    c = job["config"]
    assert c["countries"] == ["VM"] and not ({"level", "n_files", "total_bytes", "packing"} & set(c))
    assert c["cluster"] == "single-node" and not ({"executor_hosts", "node_config"} & set(c))   # hình dạng bản ghi VN không đổi
