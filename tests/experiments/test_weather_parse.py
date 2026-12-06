"""Test parser kết quả thuml (FR-ML-1, FR-ML-2, FR-EXP-1). Fixture giả, định dạng theo third_party/README.md mục 3-4."""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from bdwf.experiments.weather_parse import (collect_weather_run, main, parse_epoch_times,
                                            parse_thuml_result)

FIX = Path(__file__).parent.parent / "fixtures" / "thuml"
FIXTURE = FIX / "result_long_term_forecast.txt"          # bản chính thức: 2 horizon
TSLIB_FIXTURE = FIX / "result_long_term_forecast_tslib.txt"  # TSLib: iTransformer + DLinear, có dtw
LOG_FIXTURE = FIX / "train_log_excerpt.txt"
GPU_FIXTURES = [FIX / "gpu_mem_a.csv", FIX / "gpu_mem_b.csv"]  # đỉnh 2048 và 4096 MiB
EXPECTED_EPOCH_SECONDS = [30.5, 28.25, 29.125]


def _make_repo_logs(root: Path, repo: str, result: Path, runs: list[tuple[str, int]]) -> Path:
    """Dựng thư mục logs/weather/<repo>/ giống output của notebook."""
    d = root / repo
    d.mkdir(parents=True)
    shutil.copy(result, d / "result_long_term_forecast.txt")
    for i, (model, pl) in enumerate(runs):
        shutil.copy(LOG_FIXTURE, d / f"{model}_{pl}.log")
        shutil.copy(GPU_FIXTURES[i % 2], d / f"gpu_mem_{model}_{pl}.csv")  # run 1: 2048, run 2: 4096, ...
    (root / "env.json").write_text(json.dumps({"gpu": "Tesla T4", "torch": "2.x"}), encoding="utf-8")
    return d


def test_parse_result_reads_setting_and_metrics():
    rows = parse_thuml_result(FIXTURE.read_text())
    assert len(rows) == 2
    assert rows[0]["model"] == "iTransformer" and rows[0]["seq_len"] == 96
    assert rows[0]["pred_len"] in (96, 192, 336, 720)
    assert isinstance(rows[0]["mse"], float) and isinstance(rows[0]["mae"], float)


def test_parse_result_ignores_blank_lines_and_trailing_spaces():
    text = FIXTURE.read_text().replace("\n", "  \n\n")
    assert len(parse_thuml_result(text)) == 2


def test_official_misaligned_setting_is_read_by_position():
    # Nhãn lệch: "ll192" thực ra là pred_len, "pl512" là d_model, "sl48" là label_len, "ft96" là seq_len.
    rows = parse_thuml_result(FIXTURE.read_text())
    assert [(r["model"], r["seq_len"], r["pred_len"]) for r in rows] == [
        ("iTransformer", 96, 96), ("iTransformer", 96, 192)]
    assert rows[1]["setting"].startswith("weather_96_192_iTransformer_custom_M_ft96_sl48_ll192_pl512_")
    assert rows[1]["mse"] == pytest.approx(0.2205678) and rows[1]["mae"] == pytest.approx(0.2587654)


def test_tslib_setting_and_dtw_line():
    rows = parse_thuml_result(TSLIB_FIXTURE.read_text())
    assert [(r["model"], r["seq_len"], r["pred_len"]) for r in rows] == [
        ("iTransformer", 96, 96), ("DLinear", 96, 96)]
    assert rows[1]["mse"] == pytest.approx(0.1999999) and rows[1]["mae"] == pytest.approx(0.2555555)


def test_parse_result_rejects_unknown_setting():
    with pytest.raises(ValueError):
        parse_thuml_result("not_a_setting  \nmse:0.1, mae:0.2\n")


def test_parse_epoch_times():
    assert parse_epoch_times(LOG_FIXTURE.read_text()) == EXPECTED_EPOCH_SECONDS


def test_collect_weather_run_writes_one_file_per_horizon(tmp_path):
    d = _make_repo_logs(tmp_path / "logs", "iTransformer", FIXTURE,
                        [("iTransformer", 96), ("iTransformer", 192)])
    paths = collect_weather_run(d / "result_long_term_forecast.txt", d, tmp_path / "logs" / "env.json",
                                "iTransformer", "abc1234", out_dir=tmp_path / "res")
    assert len(paths) == 2
    r = json.loads(paths[0].read_text())
    assert r["experiment"] == "weather_repro" and r["env"]["gpu"] == "Tesla T4"
    assert r["config"]["repo_commit"] == "abc1234" and "mse" in r["metrics"]
    assert r["config"]["repo"] == "iTransformer" and r["config"]["seed"] == 2023
    assert r["config"]["pred_len"] == 96 and r["config"]["seq_len"] == 96
    m = r["metrics"]
    assert m["n_epochs"] == 3 and m["sec_per_epoch_mean"] == pytest.approx(sum(EXPECTED_EPOCH_SECONDS) / 3)


def test_collect_peak_gpu_mem_is_per_run(tmp_path):
    d = _make_repo_logs(tmp_path / "logs", "iTransformer", FIXTURE,
                        [("iTransformer", 96), ("iTransformer", 192)])
    paths = collect_weather_run(d / "result_long_term_forecast.txt", d, tmp_path / "logs" / "env.json",
                                "iTransformer", "abc1234", out_dir=tmp_path / "res")
    recs = [json.loads(p.read_text(encoding="utf-8")) for p in paths]
    peaks = {r["config"]["pred_len"]: r["metrics"]["peak_gpu_mem_mb"] for r in recs}
    assert peaks == {96: 2048, 192: 4096}


def test_collect_tslib_has_both_models_and_seed_2021(tmp_path):
    d = _make_repo_logs(tmp_path / "logs", "TSLib", TSLIB_FIXTURE, [("iTransformer", 96), ("DLinear", 96)])
    paths = collect_weather_run(d / "result_long_term_forecast.txt", d, tmp_path / "logs" / "env.json",
                                "TSLib", "def5678", out_dir=tmp_path / "res")
    cfgs = [json.loads(p.read_text())["config"] for p in paths]
    assert sorted(c["model"] for c in cfgs) == ["DLinear", "iTransformer"]
    assert all(c["repo"] == "TSLib" and c["seed"] == 2021 for c in cfgs)


def test_collect_without_gpu_csv_or_log_gives_none(tmp_path):
    d = _make_repo_logs(tmp_path / "logs", "iTransformer", FIXTURE, [("iTransformer", 96)])  # thiếu log 192
    (d / "gpu_mem_iTransformer_96.csv").unlink()
    shutil.copy(GPU_FIXTURES[1], d / "gpu_mem_iTransformer_192.csv")  # có gpu csv nhưng thiếu log epoch
    paths = collect_weather_run(d / "result_long_term_forecast.txt", d, tmp_path / "logs" / "env.json",
                                "iTransformer", "abc1234", out_dir=tmp_path / "res")
    recs = [json.loads(p.read_text(encoding="utf-8")) for p in paths]
    by_pl = {r["config"]["pred_len"]: r["metrics"] for r in recs}
    assert by_pl[96]["peak_gpu_mem_mb"] is None and by_pl[96]["n_epochs"] == 3
    assert by_pl[192]["sec_per_epoch_mean"] is None and by_pl[192]["n_epochs"] is None
    assert by_pl[192]["peak_gpu_mem_mb"] == 4096  # csv riêng của run 192 vẫn được đọc


def test_main_collects_all_repos(tmp_path, capsys):
    logs = tmp_path / "logs"
    _make_repo_logs(logs, "iTransformer", FIXTURE, [("iTransformer", 96), ("iTransformer", 192)])
    _make_repo_logs(logs, "TSLib", TSLIB_FIXTURE, [("iTransformer", 96), ("DLinear", 96)])
    main(["--logs", str(logs), "--out", str(tmp_path / "res"), "--commits", "iTransformer=aaa,TSLib=bbb"])
    files = list((tmp_path / "res" / "models" / "weather" / "runs").glob("*.json"))
    assert len(files) == 4
    cap = capsys.readouterr()
    assert "Đã ghi 4 file JSON" in cap.out and "CẢNH BÁO" in cap.err  # 4 != 12
    commits = {json.loads(f.read_text())["config"]["repo"]: json.loads(f.read_text())["config"]["repo_commit"]
               for f in files}
    assert commits == {"iTransformer": "aaa", "TSLib": "bbb"}


def test_main_exits_nonzero_when_no_repo_found(tmp_path):
    (tmp_path / "logs").mkdir()
    with pytest.raises(SystemExit) as e:
        main(["--logs", str(tmp_path / "logs"), "--out", str(tmp_path / "res"), "--commits", "iTransformer=a,TSLib=b"])
    assert e.value.code not in (0, None) and "result_long_term_forecast.txt" in str(e.value.code)
    assert not (tmp_path / "res").exists()


def test_cli_output_survives_cp1252_pipe_and_runs_row_check(tmp_path):
    """Chạy CLI như `| Tee-Object` trên Windows: stdout/stderr là pipe cp1252. Phải thoát 0, in tiếng Việt,
    và cảnh báo thiếu file (kiểm tra 12 file) vẫn chạy."""
    logs = tmp_path / "logs"
    _make_repo_logs(logs, "iTransformer", FIXTURE, [("iTransformer", 96), ("iTransformer", 192)])  # 2 != 12 -> cảnh báo
    env = {k: v for k, v in os.environ.items() if k not in ("PYTHONUTF8", "PYTHONIOENCODING")}
    env["PYTHONIOENCODING"] = "cp1252"
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    r = subprocess.run([sys.executable, "-m", "bdwf.experiments.weather_parse", "--logs", str(logs),
                        "--out", str(tmp_path / "res"), "--commits", "iTransformer=aaa,TSLib=bbb"],
                       capture_output=True, env=env)
    assert r.returncode == 0, r.stderr.decode("utf-8", "replace")
    assert "Đã ghi 2 file JSON" in r.stdout.decode("utf-8")
    assert "CẢNH BÁO" in r.stderr.decode("utf-8")
