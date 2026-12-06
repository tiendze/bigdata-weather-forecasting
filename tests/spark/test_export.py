"""Code nhóm viết (không thuộc thuml).

Test `bdwf.spark.export` (FR-PRO-5): chỉ cần pyarrow + pandas, không dùng Spark; fixture nhỏ từ
`tests/helpers/tiny_export.py` (2 trạm x 8 kênh x 10 mốc 3 giờ).
"""
import json

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from bdwf.spark.export import check_export, main, merge_parquet_parts, write_kaggle_metadata
from tests.helpers.tiny_export import CHANNELS as TINY_CHANNELS, make_tiny_export


def _edit_json(path, fn):
    obj = json.loads(path.read_text(encoding="utf-8"))
    fn(obj)
    path.write_text(json.dumps(obj), encoding="utf-8")


def _edit_parquet(path, fn):
    df = pd.read_parquet(path)
    fn(df)
    df.to_parquet(path, index=False)


def test_tiny_export_channels_match_features():
    from bdwf.spark.features import CHANNELS
    assert TINY_CHANNELS == CHANNELS


# Chép từ dict `meta` trong build_dataset.build_dataset: đổi một bên mà quên bên kia thì test này đỏ.
BUILD_DATASET_META_KEYS = ["scope", "countries", "stations", "channels", "columns", "start", "end", "step_hours",
                           "n_steps", "splits", "min_coverage", "max_gap", "rules_version", "git_commit",
                           "stats_fallback_stations"]


def test_tiny_export_meta_has_build_dataset_keys(tmp_path):
    from bdwf.common.splits import SPLITS
    make_tiny_export(tmp_path)
    meta = json.loads((tmp_path / "meta.json").read_text(encoding="utf-8"))
    assert set(BUILD_DATASET_META_KEYS) <= set(meta)
    assert meta["splits"] == {k: list(v) for k, v in SPLITS.items()}     # đúng dạng JSON build_dataset ghi


def test_check_export_ok(tmp_path):
    make_tiny_export(tmp_path)                       # 2 trạm × 8 kênh, 10 mốc
    r = check_export(tmp_path)
    assert r["ok"] and r["n_columns"] == 16 and r["n_steps"] == 10
    assert r["mask_ratio"] == 1.0


def test_check_export_detects_gap(tmp_path):
    make_tiny_export(tmp_path, drop_row=4)
    with pytest.raises(AssertionError, match="3h"):
        check_export(tmp_path)


def test_check_export_detects_column_mismatch(tmp_path):
    make_tiny_export(tmp_path, mask_drop_col=True)
    with pytest.raises(AssertionError, match="columns"):
        check_export(tmp_path)


def test_check_export_detects_values_column_order(tmp_path):
    make_tiny_export(tmp_path)
    df = pd.read_parquet(tmp_path / "wide_values.parquet")
    df[["ts"] + list(reversed(df.columns[1:]))].to_parquet(tmp_path / "wide_values.parquet", index=False)
    with pytest.raises(AssertionError, match="columns"):
        check_export(tmp_path)


def test_check_export_detects_row_count(tmp_path):
    make_tiny_export(tmp_path)
    _edit_json(tmp_path / "meta.json", lambda m: m.update(n_steps=11, end="2010-01-04 06:00"))
    with pytest.raises(AssertionError, match="n_steps"):
        check_export(tmp_path)


def test_check_export_detects_mask_not_binary(tmp_path):
    make_tiny_export(tmp_path)
    _edit_parquet(tmp_path / "wide_mask.parquet", lambda d: d.__setitem__("VMS1__pressure", 2))
    with pytest.raises(AssertionError, match=r"mask.*\{0, 1\}"):
        check_export(tmp_path)


def test_check_export_detects_mask1_with_null_value(tmp_path):
    make_tiny_export(tmp_path)
    _edit_parquet(tmp_path / "wide_values.parquet", lambda d: d.__setitem__("VMS2__visibility", float("nan")))
    with pytest.raises(AssertionError, match="mask = 1"):
        check_export(tmp_path)


def test_check_export_detects_stats_missing_column(tmp_path):
    make_tiny_export(tmp_path)
    _edit_json(tmp_path / "stats.json", lambda s: s.pop("VMS2__visibility"))
    with pytest.raises(AssertionError, match="stats.json.*VMS2__visibility"):
        check_export(tmp_path)


def test_check_export_detects_stats_missing_key(tmp_path):
    make_tiny_export(tmp_path)
    _edit_json(tmp_path / "stats.json", lambda s: s["VMS1__pressure"].pop("n"))
    with pytest.raises(AssertionError, match="stats.json.*VMS1__pressure"):
        check_export(tmp_path)


def test_check_export_detects_zero_std(tmp_path):
    make_tiny_export(tmp_path)
    _edit_json(tmp_path / "stats.json", lambda s: s["VMS1__pressure"].update(std=0.0))
    with pytest.raises(AssertionError, match="std"):
        check_export(tmp_path)


def test_check_export_detects_start_mismatch(tmp_path):
    make_tiny_export(tmp_path)
    _edit_json(tmp_path / "meta.json", lambda m: m.update(start="2009-12-31 21:00"))
    with pytest.raises(AssertionError, match="start"):
        check_export(tmp_path)


def test_check_export_detects_end_mismatch(tmp_path):
    make_tiny_export(tmp_path)
    _edit_json(tmp_path / "meta.json", lambda m: m.update(end="2010-01-04 03:00"))
    with pytest.raises(AssertionError, match="end"):
        check_export(tmp_path)


def test_check_export_accepts_long_gap_and_interpolated(tmp_path):
    make_tiny_export(tmp_path, long_gap_row=3, interp_row=7)
    r = check_export(tmp_path)
    assert r["ok"]
    assert r["mask_ratio"] == pytest.approx(1 - 4 / (10 * 16))      # 3 ô thiếu + 1 ô nội suy


def test_merge_parquet_parts_sorts_by_ts(tmp_path):
    src = tmp_path / "wide_values"
    src.mkdir()
    ts = pd.date_range("2010-01-01", periods=4, freq="3h")
    pq.write_table(pa.table({"ts": ts[2:], "b": [3.0, 4.0], "a": [30.0, 40.0]}), src / "part-00001.parquet")
    pq.write_table(pa.table({"ts": ts[:2], "b": [1.0, 2.0], "a": [10.0, 20.0]}), src / "part-00000.parquet")
    (src / "_SUCCESS").write_text("")
    dst = tmp_path / "out" / "wide_values.parquet"
    merge_parquet_parts(src, dst)
    df = pd.read_parquet(dst)
    assert list(df.columns) == ["ts", "b", "a"]                       # giữ thứ tự cột
    assert df["ts"].is_monotonic_increasing and df["b"].tolist() == [1.0, 2.0, 3.0, 4.0]


def test_merge_parquet_parts_empty_dir_raises(tmp_path):
    (tmp_path / "x").mkdir()
    with pytest.raises(FileNotFoundError):
        merge_parquet_parts(tmp_path / "x", tmp_path / "x.parquet")


def test_write_kaggle_metadata(tmp_path):
    make_tiny_export(tmp_path)
    p = write_kaggle_metadata(tmp_path, "someone/vn-weather-3h")
    assert p == tmp_path / "dataset-metadata.json"
    m = json.loads(p.read_text(encoding="utf-8"))
    assert m["id"] == "someone/vn-weather-3h"
    assert m["licenses"] == [{"name": "CC0-1.0"}]
    assert 6 <= len(m["title"]) <= 50 and 20 <= len(m["subtitle"]) <= 80
    assert "NOAA GHCNh" in m["description"] and "mask" in m["description"]


@pytest.mark.parametrize("slug", ["novendor", "a/b/c", "/name", "owner/", "own er/name", ""])
def test_write_kaggle_metadata_bad_slug(tmp_path, slug):
    make_tiny_export(tmp_path)
    with pytest.raises(ValueError, match="owner"):
        write_kaggle_metadata(tmp_path, slug)
    assert not (tmp_path / "dataset-metadata.json").exists()


def test_cli_merge_check_and_write_result(tmp_path, capsys):
    src = tmp_path / "hdfs"
    make_tiny_export(src / "full")
    for name in ("wide_values", "wide_mask"):                         # giả thư mục part như đầu ra Spark
        (src / name).mkdir(parents=True)
        df = pd.read_parquet(src / "full" / f"{name}.parquet")
        pq.write_table(pa.Table.from_pandas(df.iloc[5:], preserve_index=False), src / name / "part-1.parquet")
        pq.write_table(pa.Table.from_pandas(df.iloc[:5], preserve_index=False), src / name / "part-0.parquet")
    for name in ("meta.json", "stats.json", "coverage.json"):
        (src / name).write_bytes((src / "full" / name).read_bytes())
    local = tmp_path / "local"
    res = tmp_path / "results"
    rc = main(["--local-dir", str(local), "--merge-from", str(src), "--slug", "someone/vn-weather-3h",
               "--write-result", "--hdfs-path", "/features/vn_3h", "--results-dir", str(res)])
    out = capsys.readouterr().out
    assert rc == 0 and '"ok": true' in out
    assert (local / "dataset-metadata.json").exists() and (local / "coverage.json").exists()
    rec = json.loads(next((res / "pipeline" / "export").glob("*.json")).read_text(encoding="utf-8"))
    assert rec["config"] == {"slug": "someone/vn-weather-3h", "hdfs_path": "/features/vn_3h"}
    assert rec["metrics"]["n_columns"] == 16 and rec["metrics"]["ok"] is True


def test_cli_check_failure_returns_nonzero(tmp_path, capsys):
    make_tiny_export(tmp_path, drop_row=4)
    assert main(["--local-dir", str(tmp_path)]) == 1
    assert "3h" in capsys.readouterr().err
