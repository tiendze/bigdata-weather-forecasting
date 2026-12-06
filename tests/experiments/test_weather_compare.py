"""Test so sánh tái hiện Weather với paper (G1, FR-ML-1, FR-EXP-1). Dữ liệu giả, dựng bằng write_result."""
import os
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

from bdwf.common.results import write_result
from bdwf.experiments.weather_compare import (MARKER_END, MARKER_START, build_table, load_repro, main,
                                              max_abs_rel, official_vs_tslib, write_markdown)

HORIZONS = [96, 192, 336, 720]


def _repro_row(model="DLinear", repo="TSLib", horizon=96, mse=0.200, mae=0.250, result_file="x.json"):
    return {"model": model, "repo": repo, "horizon": horizon, "mse": mse, "mae": mae, "result_file": result_file}


def _paper_row(model="DLinear", horizon=96, mse=0.196, mae=0.255):
    return {"model": model, "horizon": horizon, "mse": mse, "mae": mae, "source": "T"}


def _write_run(root, repo, model, pred_len, mse, mae):
    return write_result(
        "weather_repro",
        {"repo": repo, "repo_commit": "abc", "model": model, "seq_len": 96, "pred_len": pred_len, "seed": 2023},
        {"mse": mse, "mae": mae, "sec_per_epoch_mean": 18.5, "n_epochs": 6, "peak_gpu_mem_mb": 475},
        out_dir=root, env={"gpu": "Tesla T4"})


def _write_all_runs(root):
    """12 file JSON: official iTransformer, TSLib iTransformer, TSLib DLinear x 4 horizon."""
    for i, h in enumerate(HORIZONS):
        _write_run(root, "iTransformer", "iTransformer", h, 0.170 + i / 100, 0.210 + i / 100)
        _write_run(root, "TSLib", "iTransformer", h, 0.171 + i / 100, 0.212 + i / 100)
        _write_run(root, "TSLib", "DLinear", h, 0.195 + i / 100, 0.255 + i / 100)


def _write_paper(path):
    rows = [_paper_row(m, h, 0.2, 0.25) for m in ("iTransformer", "DLinear") for h in HORIZONS]
    pd.DataFrame(rows).to_csv(path, index=False)


def test_build_table_diff_and_relative():
    t = build_table(pd.DataFrame([_repro_row()]), pd.DataFrame([_paper_row()]))
    assert t.loc[0, "paper_mse"] == pytest.approx(0.196)
    assert t.loc[0, "d_mse"] == pytest.approx(0.004)
    assert t.loc[0, "d_mae"] == pytest.approx(-0.005)
    assert t.loc[0, "rel_mse"] == pytest.approx(0.004 / 0.196)
    assert t.loc[0, "rel_mae"] == pytest.approx(-0.005 / 0.255)
    assert t.loc[0, "source"] == "T" and t.loc[0, "result_file"] == "x.json"


def test_build_table_keeps_both_itransformer_repos():
    repro = pd.DataFrame([_repro_row("iTransformer", "iTransformer", 96, 0.1755, 0.2154, "a.json"),
                          _repro_row("iTransformer", "TSLib", 96, 0.1760, 0.2160, "b.json")])
    paper = pd.DataFrame([_paper_row("iTransformer", 96, 0.174, 0.214)])
    t = build_table(repro, paper)
    assert len(t) == 2
    assert set(t["repo"]) == {"iTransformer", "TSLib"}
    assert (t["paper_mse"] == 0.174).all()  # cùng một số paper cho cả hai repo


def test_build_table_missing_paper_row_raises():
    with pytest.raises(KeyError, match="999"):
        build_table(pd.DataFrame([_repro_row(horizon=999)]), pd.DataFrame([_paper_row()]))


def test_build_table_does_not_mutate_inputs():
    repro, paper = pd.DataFrame([_repro_row()]), pd.DataFrame([_paper_row()])
    build_table(repro, paper)
    assert list(repro.columns) == ["model", "repo", "horizon", "mse", "mae", "result_file"]
    assert list(paper.columns) == ["model", "horizon", "mse", "mae", "source"]


def test_load_repro_reads_result_files(tmp_path):
    _write_all_runs(tmp_path)
    df = load_repro(tmp_path)
    assert len(df) == 12
    for col in ["model", "repo", "horizon", "mse", "mae", "result_file",
                "sec_per_epoch_mean", "n_epochs", "peak_gpu_mem_mb"]:
        assert col in df.columns
    row = df[(df.repo == "TSLib") & (df.model == "DLinear") & (df.horizon == 192)].iloc[0]
    assert row.mse == pytest.approx(0.205)
    assert row.peak_gpu_mem_mb == 475
    assert (tmp_path / "models" / "weather" / "runs" / row.result_file.split("/")[-1]).exists()
    assert row.result_file.endswith(".json") and "models/weather/runs" in row.result_file


def test_load_repro_ignores_other_experiments(tmp_path):
    _write_run(tmp_path, "TSLib", "DLinear", 96, 0.2, 0.25)
    write_result("other", {"model": "x"}, {"mse": 1.0}, out_dir=tmp_path, env={})
    assert len(load_repro(tmp_path)) == 1


def test_load_repro_duplicate_cell_raises(tmp_path):
    _write_run(tmp_path, "TSLib", "DLinear", 96, 0.2, 0.25)
    _write_run(tmp_path, "TSLib", "DLinear", 96, 0.3, 0.35)
    with pytest.raises(ValueError, match="DLinear"):
        load_repro(tmp_path)


def test_max_abs_rel_per_config():
    repro = pd.DataFrame([_repro_row("DLinear", "TSLib", 96, 0.206, 0.255, "a"),
                          _repro_row("DLinear", "TSLib", 192, 0.2, 0.30, "b")])
    paper = pd.DataFrame([_paper_row("DLinear", 96, 0.2, 0.25), _paper_row("DLinear", 192, 0.25, 0.25)])
    s = max_abs_rel(build_table(repro, paper)).set_index(["repo", "model"])
    assert s.loc[("TSLib", "DLinear"), "max_abs_rel_mse"] == pytest.approx(0.2)   # |0.2-0.25|/0.25 tại 192
    assert s.loc[("TSLib", "DLinear"), "horizon_mse"] == 192
    assert s.loc[("TSLib", "DLinear"), "max_abs_rel_mae"] == pytest.approx(0.2)   # 0.30 vs 0.25 tại 192
    assert s.loc[("TSLib", "DLinear"), "horizon_mae"] == 192


def test_official_vs_tslib_diff_is_tslib_minus_official():
    repro = pd.DataFrame([_repro_row("iTransformer", "iTransformer", 96, 0.100, 0.200, "a"),
                          _repro_row("iTransformer", "TSLib", 96, 0.101, 0.198, "b"),
                          _repro_row("DLinear", "TSLib", 96, 0.3, 0.3, "c")])
    paper = pd.DataFrame([_paper_row("iTransformer", 96, 0.1, 0.2), _paper_row("DLinear", 96, 0.3, 0.3)])
    c = official_vs_tslib(build_table(repro, paper))
    assert len(c) == 1  # DLinear không tham gia
    assert c.loc[0, "horizon"] == 96
    assert c.loc[0, "d_mse"] == pytest.approx(0.001)
    assert c.loc[0, "d_mae"] == pytest.approx(-0.002)
    assert c.loc[0, "rel_mse"] == pytest.approx(0.01)
    assert c.loc[0, "rel_mae"] == pytest.approx(-0.01)


def test_write_markdown_creates_then_preserves_text_outside_markers(tmp_path):
    md = tmp_path / "comparison.md"
    write_markdown(md, "BẢNG 1")
    first = md.read_text(encoding="utf-8")
    assert MARKER_START in first and MARKER_END in first and "BẢNG 1" in first
    md.write_text(first + "\n## Giải thích viết tay\nGIỮ LẠI\n", encoding="utf-8")
    write_markdown(md, "BẢNG 2")
    second = md.read_text(encoding="utf-8")
    assert "BẢNG 2" in second and "BẢNG 1" not in second
    assert "GIỮ LẠI" in second


def test_write_markdown_without_end_marker_raises(tmp_path):
    md = tmp_path / "comparison.md"
    md.write_text(f"{MARKER_START}\nx\n", encoding="utf-8")
    with pytest.raises(ValueError):
        write_markdown(md, "T")


def test_main_writes_csv_and_md(tmp_path):
    results = tmp_path / "results"
    _write_all_runs(results)
    _write_paper(tmp_path / "paper.csv")
    out = tmp_path / "out"
    t = main(["--results", str(results), "--paper", str(tmp_path / "paper.csv"), "--out", str(out)])
    csv = pd.read_csv(out / "comparison.csv")
    assert len(csv) == len(t) == 12
    for col in ["model", "repo", "horizon", "mse", "mae", "paper_mse", "paper_mae", "d_mse", "d_mae",
                "rel_mse", "rel_mae", "result_file", "source"]:
        assert col in csv.columns
    text = (out / "comparison.md").read_text(encoding="utf-8")
    assert MARKER_START in text and "DLinear" in text
    assert "96.0" not in text  # horizon phải hiện là số nguyên ở mọi bảng


def test_main_exits_when_no_results(tmp_path):
    _write_paper(tmp_path / "paper.csv")
    with pytest.raises(SystemExit):
        main(["--results", str(tmp_path / "empty"), "--paper", str(tmp_path / "paper.csv"),
              "--out", str(tmp_path / "out")])


def test_cli_output_survives_cp1252_pipe_and_runs_row_check(tmp_path):
    """Chạy CLI như `| Tee-Object` trên Windows: stdout/stderr là pipe cp1252. Phải thoát 0, in tiếng Việt,
    và cảnh báo thiếu dòng (kiểm tra 12 dòng) vẫn chạy."""
    results = tmp_path / "results"
    _write_run(results, "TSLib", "DLinear", 96, 0.2, 0.25)  # chỉ 1 dòng -> phải có cảnh báo
    _write_paper(tmp_path / "paper.csv")
    env = {k: v for k, v in os.environ.items() if k not in ("PYTHONUTF8", "PYTHONIOENCODING")}
    env["PYTHONIOENCODING"] = "cp1252"
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    r = subprocess.run([sys.executable, "-m", "bdwf.experiments.weather_compare", "--results", str(results),
                        "--paper", str(tmp_path / "paper.csv"), "--out", str(tmp_path / "out")],
                       capture_output=True, env=env)
    assert r.returncode == 0, r.stderr.decode("utf-8", "replace")
    assert "Đã ghi 1 dòng" in r.stdout.decode("utf-8")
    assert "CẢNH BÁO" in r.stderr.decode("utf-8")
