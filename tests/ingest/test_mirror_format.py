"""Test tạo manifest "song sinh" Parquet từ manifest PSV cho E1 (E1). Không dùng mạng."""
import csv
import json

import pytest

from bdwf.ingest import mirror_format as mf
from bdwf.ingest.manifest import COLUMNS, write_planned_manifest
from bdwf.ingest.noaa import parse_key


def rf(station, size, fmt="psv", year=2023):
    return parse_key(f"hourly/access/by-year/{year}/{fmt}/GHCNh_{station}_{year}.{fmt}", size)


def rows_of(path):
    with open(path, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


# ---------- mirror_files ----------

def test_mirror_matches_station_and_year_and_takes_real_size():
    src = [rf("AAA", 1000), rf("BBB", 2000)]
    listing = [rf("BBB", 77, "parquet"), rf("AAA", 55, "parquet"), rf("CCC", 9, "parquet")]
    twins, missing = mf.mirror_files(src, listing)
    assert missing == []
    assert [t.station for t in twins] == ["AAA", "BBB"]           # giữ thứ tự của nguồn
    assert [t.size for t in twins] == [55, 77]                    # size thật của Parquet, không phải của PSV
    assert all(t.fmt == "parquet" and t.key.endswith(".parquet") for t in twins)


def test_mirror_reports_missing_twin():
    src = [rf("AAA", 1), rf("BBB", 2), rf("DDD", 3)]
    listing = [rf("AAA", 5, "parquet")]
    twins, missing = mf.mirror_files(src, listing)
    assert [t.station for t in twins] == ["AAA"]
    assert missing == ["BBB", "DDD"]


def test_mirror_does_not_match_other_year():
    twins, missing = mf.mirror_files([rf("AAA", 1, year=2023)], [rf("AAA", 5, "parquet", year=2022)])
    assert twins == [] and missing == ["AAA"]


def test_mirror_duplicate_station_in_listing_raises():
    listing = [rf("AAA", 5, "parquet"), rf("AAA", 6, "parquet")]
    with pytest.raises(ValueError, match="AAA"):
        mf.mirror_files([rf("AAA", 1)], listing)


# ---------- CLI ----------

def _setup(tmp_path):
    m1, m2 = tmp_path / "src_node-1.csv", tmp_path / "src_node-2.csv"
    write_planned_manifest([rf("AAA", 1000), rf("BBB", 2000)], m1, "node-1")
    write_planned_manifest([rf("CCC", 3000), rf("ZZZ", 4000)], m2, "node-2")
    listing = [rf("AAA", 10, "parquet"), rf("BBB", 20, "parquet"), rf("CCC", 30, "parquet"), rf("EEE", 99, "parquet")]
    return m1, m2, listing


def test_cli_end_to_end_keeps_node_and_writes_summary(tmp_path, monkeypatch, capsys):
    m1, m2, listing = _setup(tmp_path)
    calls = []
    monkeypatch.setattr(mf, "list_files", lambda year, fmt, country=None: calls.append((year, fmt)) or listing)
    out = tmp_path / "out"
    rc = mf.main(["--format", "parquet", "--year", "2023", "--from", str(m1), "--from", str(m2),
                  "--out-prefix", "e1_parquet_1", "--out-dir", str(out)])
    assert rc == 0
    assert calls == [(2023, "parquet")]                           # chỉ liệt kê một lần
    r1, r2 = rows_of(out / "e1_parquet_1_node-1.csv"), rows_of(out / "e1_parquet_1_node-2.csv")
    assert list(r1[0]) == COLUMNS
    assert [(r["node"], r["size_bytes"], r["status"]) for r in r1] == [("node-1", "10", "planned"), ("node-1", "20", "planned")]
    assert [(r["node"], r["size_bytes"]) for r in r2] == [("node-2", "30")]
    assert r1[0]["hdfs_path"] == "/raw/ghcnh/parquet/year=2023/GHCNh_AAA_2023.parquet"
    s = json.loads((out / "e1_parquet_1_summary.json").read_text(encoding="utf-8"))
    assert s["missing_stations"] == ["ZZZ"]
    assert s["nodes"] == {"node-1": {"n_files": 2, "bytes": 30}, "node-2": {"n_files": 1, "bytes": 30}}
    assert s["total_bytes"] == 60 and s["n_files"] == 3
    assert s["source_manifests"] == [str(m1), str(m2)]
    assert {"created_at_utc", "git_commit", "git_dirty"} <= set(s)
    text = capsys.readouterr().out
    assert "ZZZ" in text and "node-1" in text


def test_cli_mixed_nodes_in_one_manifest_and_dedupe_across_manifests(tmp_path, monkeypatch):
    # manifest nguồn có node khác nhau theo dòng; cùng key ở hai manifest chỉ tính một lần
    src = tmp_path / "mixed.csv"
    write_planned_manifest([rf("AAA", 1)], src, "node-1")
    other = tmp_path / "other.csv"
    write_planned_manifest([rf("AAA", 1)], other, "node-3")
    with open(src, "a", encoding="utf-8", newline="") as fh:     # thêm dòng node-2 vào manifest node-1
        csv.writer(fh).writerow([rf("BBB", 2).key, "/x", 2, "planned", "", "node-2", ""])
    listing = [rf("AAA", 10, "parquet"), rf("BBB", 20, "parquet")]
    monkeypatch.setattr(mf, "list_files", lambda year, fmt, country=None: listing)
    out = tmp_path / "out"
    mf.main(["--format", "parquet", "--year", "2023", "--from", str(src), "--from", str(other),
             "--out-prefix", "p", "--out-dir", str(out)])
    assert [r["node"] for r in rows_of(out / "p_node-1.csv")] == ["node-1"]
    assert [r["node"] for r in rows_of(out / "p_node-2.csv")] == ["node-2"]
    assert not (out / "p_node-3.csv").exists()                    # AAA đã thuộc node-1 (manifest đứng trước thắng)


def test_cli_duplicate_listing_is_arg_error(tmp_path, monkeypatch):
    m1, _, _ = _setup(tmp_path)
    monkeypatch.setattr(mf, "list_files", lambda year, fmt, country=None: [rf("AAA", 1, "parquet"), rf("AAA", 2, "parquet")])
    with pytest.raises(SystemExit):
        mf.main(["--format", "parquet", "--year", "2023", "--from", str(m1),
                 "--out-prefix", "p", "--out-dir", str(tmp_path / "out")])
