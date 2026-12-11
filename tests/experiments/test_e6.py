"""Test E6 (đánh đổi độ chính xác / chi phí, Phase 4 Task 7). Bảng giả có đúng cột của vn_tables."""
import pandas as pd
import pytest

from bdwf.experiments.e6_tradeoff import build_tradeoff, main, plot_tradeoff

PNG_MAGIC = b"\x89PNG"


def acc_df(models="ABP", horizons=(8, 16)) -> pd.DataFrame:
    rows = [{"model": m, "horizon": h, "mse_norm": 0.4 + 0.01 * h + 0.02 * i, "mae_norm": 0.4, "n_points": 100,
             "result_file": f"results/models/vietnam/runs/{m}{h}.json"}
            for i, m in enumerate(models) for h in horizons]
    return pd.DataFrame(rows)


def cost_df(models="ABP", horizons=(8, 16)) -> pd.DataFrame:
    rows = [{"model": m, "horizon": h, "n_params": 1000 * (i + 1), "sec_per_epoch_mean": 10.0, "epochs_run": 3,
             "train_seconds_total": 30.0 * (i + 1) + h, "peak_gpu_mem_mb": 100.0, "latency_ms_per_batch": 3.0,
             "samples_per_s": 9000.0, "network_windows_per_s": 400.0 * (i + 1), "device": "cuda",
             "result_file": f"results/benchmarks/E4/{m}{h}.json"}
            for i, m in enumerate(models) for h in horizons]
    return pd.DataFrame(rows)


def test_tradeoff_join():
    a, c = acc_df(), cost_df()
    t = build_tradeoff(a, c)
    assert len(t) == len(a) == 6
    assert list(t.columns) == ["model", "horizon", "mse_norm", "train_seconds_total", "network_windows_per_s",
                               "n_params", "epochs_run", "sec_per_epoch_mean"]
    assert t["train_seconds_total"].notna().all() and not t.isna().any().any()
    # giá trị đúng cặp (model, horizon), không lệch dòng
    r = t[(t["model"] == "B") & (t["horizon"] == 16)].iloc[0]
    assert r["train_seconds_total"] == 30.0 * 2 + 16 and r["n_params"] == 2000
    assert r["epochs_run"] == 3 and r["sec_per_epoch_mean"] == 10.0


def test_tradeoff_unmatched_accuracy_row_raises():
    with pytest.raises(ValueError, match="P"):
        build_tradeoff(acc_df(models="ABP"), cost_df(models="AB"))


def test_tradeoff_extra_cost_rows_are_ignored():
    t = build_tradeoff(acc_df(models="AB"), cost_df(models="ABP"))
    assert len(t) == 4 and set(t["model"]) == {"A", "B"}


def test_plot_tradeoff_writes_two_png(tmp_path):
    t = build_tradeoff(acc_df(), cost_df())
    paths = plot_tradeoff(t, tmp_path / "figs")
    assert [p.name for p in paths] == ["e6_mse_vs_train_time.png", "e6_mse_vs_throughput.png"]
    for p in paths:
        assert p.is_file() and p.stat().st_size > 0 and p.read_bytes()[:4] == PNG_MAGIC


def test_cli_writes_csv_and_figures(tmp_path, capsys):
    rd = tmp_path / "vn"
    rd.mkdir()
    acc_df().to_csv(rd / "accuracy.csv", index=False)
    cost_df().to_csv(rd / "cost.csv", index=False)
    out = tmp_path / "figs"
    main(["--results-dir", str(rd), "--out-dir", str(out)])
    assert len(pd.read_csv(rd / "e6_tradeoff.csv")) == 6
    assert (out / "e6_mse_vs_train_time.png").is_file() and (out / "e6_mse_vs_throughput.png").is_file()
    assert "e6_mse_vs_throughput.png" in capsys.readouterr().out


def test_cli_uses_report_variants_from_model_comparison(tmp_path):
    models = ("A", "B", "P-V1", "P-V2", "P-V3", "P-V4", "P-V5")
    horizons = (8, 16, 40, 56)
    comparison = build_tradeoff(acc_df(models, horizons), cost_df(models, horizons))
    comparison.to_csv(tmp_path / "model_comparison.csv", index=False)

    result = main(["--results-dir", str(tmp_path), "--out-dir", str(tmp_path / "figures")])

    pd.testing.assert_frame_equal(result, comparison[comparison["model"] != "P-V3"].reset_index(drop=True))
    assert len(pd.read_csv(tmp_path / "e6_tradeoff.csv")) == 24
