"""Test manifest CSV (FR-ING-4)."""
import csv

from bdwf.ingest.ghcnh_ingest import IngestReport
from bdwf.ingest.manifest import read_manifest, write_manifest
from bdwf.ingest.noaa import parse_key

A = parse_key("hourly/access/by-year/2023/parquet/GHCNh_VMM00048820_2023.parquet", 10)
B = parse_key("hourly/access/by-year/2023/parquet/GHCNh_VMM00048825_2023.parquet", 20)
C = parse_key("hourly/access/by-year/2023/parquet/GHCNh_VMM00048830_2023.parquet", 30)


def test_manifest_roundtrip(tmp_path):
    report = IngestReport(downloaded=[A], skipped=[B], failed=[(C, "OSError: boom")])
    write_manifest(report, tmp_path / "m.csv", node="node-1")
    rows = list(csv.DictReader(open(tmp_path / "m.csv", encoding="utf-8")))
    assert rows[0].keys() >= {"key", "hdfs_path", "size_bytes", "status", "fetched_at_utc", "node", "error"}
    assert [r["status"] for r in rows] == ["downloaded", "skipped", "failed"]
    assert rows[0]["hdfs_path"] == "/raw/ghcnh/parquet/year=2023/GHCNh_VMM00048820_2023.parquet"
    assert rows[0]["node"] == "node-1" and rows[0]["fetched_at_utc"] and rows[2]["error"] == "OSError: boom"
    assert read_manifest(tmp_path / "m.csv") == report.downloaded + report.skipped + [f for f, _ in report.failed]


def test_manifest_creates_parent_dir(tmp_path):
    write_manifest(IngestReport([A], [], []), tmp_path / "a" / "b" / "m.csv", node="node-1")
    assert (tmp_path / "a" / "b" / "m.csv").exists()
