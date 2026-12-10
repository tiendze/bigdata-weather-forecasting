"""Unit tests for the X3 CLI wiring. No Spark session is started."""
import csv
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytest.importorskip("pyspark")

from bdwf.spark.jobs import build_job, clean_job


def _manifest(tmp_path, entries):
    path = tmp_path / "ingested_x3.csv"
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["key", "hdfs_path", "size_bytes", "status"])
        for year, status in entries:
            key = f"GHCNh_USC00040546_{year}.parquet"
            writer.writerow([key, f"/raw/ghcnh/parquet/year={year}/{key}", 1, status])
    return path


def _clean_args(path, out="hdfs:///curated/x3_us_ca"):
    return ["--manifest-in", str(path), "--years", "2010-2011", "--countries", "US", "--out", out]


def test_clean_job_reads_exact_ingested_paths_grouped_by_year(tmp_path, monkeypatch):
    path = _manifest(tmp_path, [(2012, "failed"), (2011, "skipped"), (2010, "downloaded"), (2010, "downloaded")])
    clean_year = Mock(return_value={"rows_in": 2, "rows_out": 1})
    spark = SimpleNamespace(conf=Mock(), sparkContext=SimpleNamespace(master="local[2]"))
    result = Mock()
    monkeypatch.setattr(clean_job, "get_spark", Mock(return_value=spark))
    monkeypatch.setattr(clean_job, "clean_year", clean_year)
    monkeypatch.setattr(clean_job, "_exists", Mock(side_effect=AssertionError("must read only manifest files")))
    monkeypatch.setattr(clean_job, "write_result", result)

    metrics = clean_job.main(_clean_args(path))

    assert list(metrics["per_year"]) == [2010, 2011]
    assert metrics["totals"] == {"rows_in": 4, "rows_out": 2}
    for call, year in zip(clean_year.call_args_list, (2010, 2011), strict=True):
        assert call.args[1:5] == ([f"/raw/ghcnh/parquet/year={year}/GHCNh_USC00040546_{year}.parquet"],
                                 "parquet", year, ["US"])
    config = result.call_args.args[1]
    assert config["manifest_in"] == str(path) and config["n_files"] == 2


@pytest.mark.parametrize(("entries", "out", "message"), [
    ([(2010, "downloaded"), (2011, "failed")], "hdfs:///curated/x3_us_ca", "failed"),
    ([(2010, "downloaded")], "hdfs:///curated/x3_us_ca", "2011"),
    ([(2010, "downloaded"), (2011, "downloaded")], "hdfs:///curated/ghcnh/", "dùng chung"),
])
def test_clean_job_rejects_incomplete_input_before_spark(tmp_path, monkeypatch, capsys, entries, out, message):
    start_spark = Mock()
    monkeypatch.setattr(clean_job, "get_spark", start_spark)
    with pytest.raises(SystemExit) as exc:
        clean_job.main(_clean_args(_manifest(tmp_path, entries), out=out))
    assert message in str(exc.value) + capsys.readouterr().err
    start_spark.assert_not_called()


def test_build_job_passes_hourly_step_and_records_it(monkeypatch):
    def fake_build(*args, report, **kwargs):
        report.update(coverage=[{"station": "USC00040546", "kept": True, "coverage": 0.9}], rows_in=10, rows_out=8)
        return {"countries": ["US"], "stations": ["USC00040546"], "n_steps": 24,
                "columns": ["temperature"], "stats_fallback_stations": [], "splits": kwargs["splits"]}

    builder = Mock(side_effect=fake_build)
    result = Mock()
    monkeypatch.setattr(build_job, "build_dataset", builder)
    monkeypatch.setattr(build_job, "get_spark", lambda name: SimpleNamespace(sparkContext=SimpleNamespace(master="local[2]")))
    monkeypatch.setattr(build_job, "write_result", result)

    build_job.main(["--scope", "region", "--countries", "US", "--curated", "curated", "--out", "features",
                    "--start", "2010-01-01 00:00", "--end", "2010-01-01 23:00", "--step-hours", "1",
                    "--train-end", "2010-01-01 11:00", "--val-end", "2010-01-01 17:00"])

    assert builder.call_args.kwargs["step_hours"] == 1
    assert result.call_args.args[1]["step_hours"] == 1
    expected = {"train": ("2010-01-01 00:00", "2010-01-01 11:00"),
                "val": ("2010-01-01 12:00", "2010-01-01 17:00"),
                "test": ("2010-01-01 18:00", "2010-01-01 23:00")}
    assert builder.call_args.kwargs["splits"] == expected
    assert result.call_args.args[1]["splits"] == expected
    assert build_job.parse_args(["--scope", "vn", "--curated", "curated", "--out", "features"]).step_hours == 3
