"""Code nhóm viết (không thuộc thuml).

E6: đánh đổi giữa độ chính xác và chi phí của A, B và các biến thể Proposed trên tập Việt Nam.

Đầu vào ưu tiên là model_comparison.csv. Các thư mục kết quả cũ dùng accuracy.csv và cost.csv.
Đầu ra:
    results/models/vietnam/summary/e6_tradeoff.csv                   một dòng một (model, horizon): mse_norm, train_seconds_total,
                                                 network_windows_per_s, n_params, epochs_run, sec_per_epoch_mean
    results/figures/e6_mse_vs_train_time.png     MSE chuẩn hóa theo tổng thời gian huấn luyện (trục x log)
    results/figures/e6_mse_vs_throughput.png     MSE chuẩn hóa theo throughput suy luận (trục x log)
Mỗi điểm là MỘT lần chạy (một seed mỗi cấu hình): hình mô tả, không có khoảng tin cậy.

Chạy: python -m bdwf.experiments.e6_tradeoff [--results-dir results/models/vietnam/summary] [--out-dir results/figures]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

TRADEOFF_COLS = ["model", "horizon", "mse_norm", "train_seconds_total", "network_windows_per_s", "n_params",
                 "epochs_run", "sec_per_epoch_mean"]
_COST_USED = ["model", "horizon", "train_seconds_total", "network_windows_per_s", "n_params", "epochs_run",
              "sec_per_epoch_mean"]
REPORT_MODELS = ("A", "B", "P-V1", "P-V2", "P-V4", "P-V5")
REPORT_HORIZONS = (8, 16, 40, 56)
FOOTNOTE = ("Các ô dùng cùng trục ngang và thang MSE riêng. Mỗi điểm là một lần chạy với seed 2021.\n"
            "Batch 32 tính theo trạm với A/B và theo toàn bộ trạm với Proposed. Tổng thời gian train phụ thuộc số epoch đã chạy.")
STYLE = {"A": ("#2a78d6", "o", "A: iTransformer theo trạm"),
         "B": ("#eb6834", "s", "B: DLinear theo trạm"),
         "P": ("#1baf7a", "^", "Proposed: iTransformer gộp trạm"),
         "P-V1": ("#168667", "^", "P-V1"),
         "P-V2": ("#8454a8", "D", "P-V2"),
         "P-V4": ("#9a6311", "v", "P-V4"),
         "P-V5": ("#904264", "*", "P-V5")}
INK, INK_MUTED, GRID = "#0b0b0b", "#52514e", "#e1e0d9"
DPI = 150


def build_tradeoff(accuracy: pd.DataFrame, cost: pd.DataFrame) -> pd.DataFrame:
    """Nối `accuracy` và `cost` theo (model, horizon): giữ mọi dòng của `accuracy`.

    Cột: model, horizon, mse_norm, train_seconds_total, network_windows_per_s, n_params, epochs_run,
    sec_per_epoch_mean. ValueError nếu một dòng
    của `accuracy` không có dòng chi phí tương ứng (không điền ngầm), hoặc `cost` có hai dòng cùng (model, horizon).
    """
    c = cost[_COST_USED]
    dup = c[c.duplicated(["model", "horizon"], keep=False)]
    if not dup.empty:
        raise ValueError(f"cost có nhiều dòng cùng (model, horizon): {sorted(set(zip(dup['model'], dup['horizon'])))}")
    merged = accuracy[["model", "horizon", "mse_norm"]].merge(c, on=["model", "horizon"], how="left", indicator=True)
    lost = merged[merged["_merge"] != "both"]
    if not lost.empty:
        pairs = ", ".join(f"{m} h{h}" for m, h in zip(lost["model"], lost["horizon"]))
        raise ValueError(f"accuracy có dòng không có chi phí tương ứng trong cost: {pairs}")
    return merged.drop(columns="_merge")[TRADEOFF_COLS].reset_index(drop=True)


def _pyplot():
    import matplotlib
    matplotlib.use("Agg")                      # không cần màn hình
    import matplotlib.pyplot as plt
    return plt


def _scatter(df: pd.DataFrame, x: str, xlabel: str, title: str, png: Path) -> Path:
    from matplotlib.ticker import FuncFormatter, LogLocator, MaxNLocator, NullFormatter

    plt = _pyplot()
    horizons = sorted(df["horizon"].unique())
    columns = min(2, len(horizons))
    rows = (len(horizons) + columns - 1) // columns
    fig, axes = plt.subplots(rows, columns, figsize=(5.8 * columns, 2.8 * rows + 1.7),
                             sharex=True, squeeze=False)
    handles = {}
    for ax, (horizon, group) in zip(axes.flat, df.groupby("horizon", sort=True)):
        for model, (color, marker, label) in STYLE.items():
            points = group[group["model"] == model]
            if points.empty:
                continue
            outlined = model == "P-V1"
            size = {"P-V1": 140, "P-V5": 110}.get(model, 62)
            artist = ax.scatter(points[x], points["mse_norm"], s=size, marker=marker,
                                facecolors="none" if outlined else color,
                                edgecolors=color if outlined else "white", linewidths=1.4 if outlined else 0.8,
                                label=label, zorder=4 if outlined else 3)
            handles.setdefault(model, artist)
        ax.set_title(f"{horizon / 8:g} ngày", loc="left", color=INK)
        ax.set_xscale("log")
        ax.margins(x=0.09, y=0.16)
        ax.yaxis.set_major_locator(MaxNLocator(nbins=5))
        ax.grid(True, which="major", color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
    for ax in list(axes.flat)[len(horizons):]:
        ax.set_visible(False)
    axes[0, 0].xaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5)))
    axes[0, 0].xaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}"))
    axes[0, 0].xaxis.set_minor_formatter(NullFormatter())
    fig.suptitle(title, fontsize=14, fontweight="bold", color=INK, y=0.98)
    fig.legend(handles=[handles[model] for model in STYLE if model in handles],
               loc="upper center", bbox_to_anchor=(0.5, 0.945), ncol=min(3, len(handles)),
               frameon=False, fontsize=9)
    fig.supxlabel(xlabel, y=0.085)
    fig.supylabel("MSE chuẩn hóa trên tập test", x=0.015)
    fig.text(0.02, 0.015, FOOTNOTE, fontsize=8, color=INK_MUTED, va="bottom")
    png.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout(rect=(0.025, 0.115, 0.99, 0.85))
    fig.savefig(png, dpi=DPI)
    plt.close(fig)
    return png


def plot_tradeoff(df: pd.DataFrame, out_dir: Path) -> list[Path]:
    """Vẽ hai hình E6 vào `out_dir`; trả về [e6_mse_vs_train_time.png, e6_mse_vs_throughput.png]."""
    out = Path(out_dir)
    return [
        _scatter(df, "train_seconds_total", "Tổng thời gian huấn luyện (giây, trục log)",
                 "E6 · Sai số theo thời gian huấn luyện",
                 out / "e6_mse_vs_train_time.png"),
        _scatter(df, "network_windows_per_s", "Thông lượng dự báo (cửa sổ toàn mạng/giây, trục log)",
                 "E6 · Sai số theo thông lượng dự báo",
                 out / "e6_mse_vs_throughput.png"),
    ]


def main(argv: list[str] | None = None) -> pd.DataFrame:
    ap = argparse.ArgumentParser(description="E6: MSE theo chi phí huấn luyện và suy luận")
    ap.add_argument("--results-dir", default="results/models/vietnam/summary",
                    help="thư mục chứa model_comparison.csv hoặc cặp accuracy.csv và cost.csv")
    ap.add_argument("--out-dir", default="results/figures", help="thư mục ghi hai PNG")
    args = ap.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")

    rd = Path(args.results_dir)
    comparison = rd / "model_comparison.csv"
    if comparison.is_file():
        runs = pd.read_csv(comparison, float_precision="round_trip")
        runs = runs[runs["model"].isin(REPORT_MODELS) & runs["horizon"].isin(REPORT_HORIZONS)]
        missing = {(model, horizon) for model in REPORT_MODELS for horizon in REPORT_HORIZONS}
        missing.difference_update(zip(runs["model"], runs["horizon"]))
        if missing:
            raise ValueError(f"{comparison} thiếu các cặp (model, horizon): {sorted(missing)}")
        t = build_tradeoff(runs, runs).sort_values(["model", "horizon"]).reset_index(drop=True)
    else:
        for name in ("accuracy.csv", "cost.csv"):
            if not (rd / name).is_file():
                sys.exit(f"LỖI: thiếu {rd / name}. Chạy trước: python -m bdwf.experiments.vn_tables")
        t = build_tradeoff(pd.read_csv(rd / "accuracy.csv"), pd.read_csv(rd / "cost.csv"))
    t.to_csv(rd / "e6_tradeoff.csv", index=False)
    paths = plot_tradeoff(t, Path(args.out_dir))
    print(f"Đã ghi {len(t)} dòng vào {rd / 'e6_tradeoff.csv'}")
    for p in paths:
        print(p.as_posix())
    return t


if __name__ == "__main__":
    main()
