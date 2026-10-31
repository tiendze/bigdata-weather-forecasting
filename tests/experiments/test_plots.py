"""Code nhóm viết (không thuộc thuml).

Test hình thống kê mô tả (FR-PRO-4, Phase 3 Task 7). Chạy trên host (cần matplotlib, không cần Spark):
python -m pytest tests/experiments/test_plots.py -q
"""
import json
import sys

import pytest

pytest.importorskip("matplotlib")

from bdwf.experiments import plots  # noqa: E402

PNG = b"\x89PNG\r\n\x1a\n"
HIST0 = {"[0,30)": 0, "[30,60)": 8, "[60,180)": 0, "180": 0, "(180,inf)": 0}
HIST1 = {"[0,30)": 0, "[30,60)": 0, "[60,180)": 0, "180": 7, "(180,inf)": 1}


def assert_png(path):
    assert path.exists() and path.stat().st_size > 0
    assert path.read_bytes()[:8] == PNG


def test_plot_coverage_heatmap(tmp_path):
    csv_path = tmp_path / "feature_profile.csv"
    lines = ["station,channel,n_steps,share_observed,share_interpolated,share_missing_long"]
    for s, base in (("S1", 0.9), ("S2", 0.4)):
        for c in ("temperature", "pressure", "visibility"):
            lines.append(f"{s},{c},100,{base},0.05,{round(1 - base - 0.05, 2)}")
    csv_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    png = tmp_path / "out" / "cov.png"                     # thư mục cha chưa tồn tại
    plots.plot_coverage_heatmap(csv_path, png)
    assert_png(png)


def test_plot_interval_hist(tmp_path):
    prof = {"by_station": {"SYN": {"n_obs": 9, "hist": HIST1, "share_on_3h_grid": 1.0},
                           "AIR": {"n_obs": 9, "hist": HIST0, "share_on_3h_grid": 0.2},
                           "ZZZ": {"n_obs": 2, "hist": HIST0, "share_on_3h_grid": 0.5}},
            "overall": {"n_obs": 20, "hist": {k: HIST0[k] + HIST1[k] for k in HIST0}, "share_on_3h_grid": 0.6}}
    js = tmp_path / "interval_profile.json"
    js.write_text(json.dumps(prof), encoding="utf-8")
    png = tmp_path / "interval.png"
    plots.plot_interval_hist(js, png, n_stations=2)
    assert_png(png)


def test_cli_describe(tmp_path, monkeypatch):
    src = tmp_path / "in"
    src.mkdir()
    (src / "feature_profile.csv").write_text(
        "station,channel,n_steps,share_observed,share_interpolated,share_missing_long\n"
        "S1,temperature,10,0.5,0.25,0.25\n", encoding="utf-8")
    (src / "interval_profile.json").write_text(json.dumps(
        {"by_station": {"S1": {"n_obs": 5, "hist": HIST1, "share_on_3h_grid": 1.0}},
         "overall": {"n_obs": 5, "hist": HIST1, "share_on_3h_grid": 1.0}}), encoding="utf-8")
    out = tmp_path / "figs"
    monkeypatch.setattr(sys, "argv", ["plots", "describe", "--in", str(src), "--out", str(out)])
    plots.main()
    assert_png(out / "describe_coverage.png")
    assert_png(out / "describe_interval.png")


def test_import_does_not_load_matplotlib():
    import os
    import subprocess
    from pathlib import Path
    env = {**os.environ, "PYTHONPATH": str(Path(plots.__file__).resolve().parents[2])}      # thư mục src
    code = "import sys; import bdwf.experiments.plots; print('matplotlib' in sys.modules)"
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env)
    assert r.stdout.strip() == "False", r.stderr
