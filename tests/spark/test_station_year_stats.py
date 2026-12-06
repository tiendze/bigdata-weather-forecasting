"""Kiểm tra Spark cho cùng kết quả MapReduce trên fixture E8."""

from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from bdwf.mapreduce.mapper import map_rows
from bdwf.mapreduce.reducer import reduce_rows
from bdwf.spark.jobs.station_year_stats import spark_station_year_stats, write_station_year_tsv
from bdwf.spark.rules import load_rules

REPO = Path(__file__).resolve().parents[2]
FIXTURES = REPO / "tests/fixtures/ghcnh"


@pytest.mark.parametrize("filename", ["station_year_stats.psv", "GHCNh_SAMPLE_2023.psv"])
def test_spark_tsv_matches_mapreduce_on_same_psv(spark, tmp_path, filename):
    source = FIXTURES / filename
    rules = load_rules(REPO / "config/ghcnh_rules.yaml")
    with source.open(encoding="utf-8") as lines:
        mapped = sorted(map_rows(lines, rules), key=lambda line: line.split("\t", 1)[0].split("|", 1))
    expected = [row.split("\t") for row in reduce_rows(mapped)]

    output = tmp_path / "spark_stats"
    write_station_year_tsv(spark_station_year_stats(spark, [str(source)], rules), str(output))
    (part,) = output.glob("part-*")
    actual = [row.split("\t") for row in part.read_text(encoding="utf-8").splitlines()]

    assert len(actual) == len(expected)
    for row, reference in zip(actual, expected):
        assert row[:4] == reference[:4]
        assert float(row[4]) == pytest.approx(float(reference[4]), rel=0, abs=1e-9)
        if reference[5]:
            assert float(row[5]) == pytest.approx(float(reference[5]), rel=0, abs=1e-9)
        else:
            assert row[5] == ""
