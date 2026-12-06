"""Code nhóm viết (không thuộc thuml).

E6: đánh đổi giữa độ chính xác và chi phí của Baseline A / B / Proposed trên tập Việt Nam (FR-ML-8, Phase 4 Task 7).

Đầu vào: results/models/vietnam/summary/accuracy.csv và results/models/vietnam/summary/cost.csv (do bdwf.experiments.vn_tables dựng, cấu hình chuẩn, 1 seed).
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
# Chú thích dưới hình: batch 32 khác nghĩa giữa A/B (mẫu theo trạm) và Proposed (cửa sổ đủ cột); tổng thời gian train
# phụ thuộc số epoch chạy trước early stopping nên so sánh cần đọc kèm cột epochs_run.
FOOTNOTE = ("Batch 32: với A/B là mẫu theo trạm, với Proposed là cửa sổ đủ cột; throughput mạng = cửa sổ-mạng/s.\n"
            "Thời gian train tổng phụ thuộc số epoch chạy trước early stopping (xem cột epochs_run).")
# Ba slot đầu của bảng màu categorical (xanh dương, cam, xanh ngọc); thêm marker khác hình để không phụ thuộc màu.
STYLE = {"A": ("#2a78d6", "o", "A: iTransformer theo trạm"),
         "B": ("#eb6834", "s", "B: DLinear theo trạm"),
         "P": ("#1baf7a", "^", "Proposed: iTransformer gộp trạm")}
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
    from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter   # matplotlib chỉ có trên máy host
    plt = _pyplot()
    fig, ax = plt.subplots(figsize=(7.2, 4.8))
    for model, (color, marker, label) in STYLE.items():
        g = df[df["model"] == model].sort_values("horizon")
        if g.empty:
            continue
        ax.plot(g[x], g["mse_norm"], color=color, linewidth=1, alpha=0.5, zorder=1)           # nối theo horizon
        ax.scatter(g[x], g["mse_norm"], s=64, color=color, marker=marker, edgecolors="#fcfcfb", linewidths=1.5,
                   label=label, zorder=3)
        for i, (xv, yv, h) in enumerate(zip(g[x], g["mse_norm"], g["horizon"])):
            # horizon liền kề thường gần nhau: so le nhãn (phải-trên / trái-dưới) để khỏi chồng
            xy, ha = ((6, 7), "left") if i % 2 == 0 else ((-6, -14), "right")
            ax.annotate(f"h={int(h)}", (xv, yv), textcoords="offset points", xytext=xy, ha=ha, fontsize=8,
                        color=INK_MUTED)
    ax.set_xscale("log")
    ax.margins(x=0.08)
    ax.xaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5)))     # 100, 200, 500, 1000, ...
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))          # 1000, 2000 thay vì 10^3
    ax.xaxis.set_minor_formatter(NullFormatter())
    ax.set_xlabel(xlabel)
    ax.set_ylabel("MSE chuẩn hóa trên tập test (thấp hơn là tốt hơn)")
    ax.set_title(title, fontsize=10, color=INK)
    ax.grid(True, which="major", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.legend(frameon=False, fontsize=8, loc="best", title="Nhãn h = horizon (số mốc 3 giờ)", title_fontsize=8)
    png.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout(rect=(0, 0.07, 1, 1))                  # chừa dải dưới cho chú thích
    fig.text(0.01, 0.01, FOOTNOTE, fontsize=7, color=INK_MUTED, ha="left", va="bottom")
    fig.savefig(png, dpi=DPI)
    plt.close(fig)
    return png


def plot_tradeoff(df: pd.DataFrame, out_dir: Path) -> list[Path]:
    """Vẽ hai hình E6 vào `out_dir`; trả về [e6_mse_vs_train_time.png, e6_mse_vs_throughput.png]."""
    out = Path(out_dir)
    return [
        _scatter(df, "train_seconds_total", "Tổng thời gian huấn luyện (giây, trục log)",
                 "E6: MSE chuẩn hóa theo thời gian huấn luyện (một seed mỗi cấu hình)",
                 out / "e6_mse_vs_train_time.png"),
        _scatter(df, "network_windows_per_s", "Throughput suy luận (cửa sổ đủ mọi trạm mỗi giây, trục log)",
                 "E6: MSE chuẩn hóa theo throughput dự báo (một seed mỗi cấu hình)",
                 out / "e6_mse_vs_throughput.png"),
    ]


def main(argv: list[str] | None = None) -> pd.DataFrame:
    ap = argparse.ArgumentParser(description="E6: MSE theo chi phí huấn luyện / suy luận của A, B, Proposed")
    ap.add_argument("--results-dir", default="results/models/vietnam/summary", help="thư mục chứa accuracy.csv, cost.csv; ghi e6_tradeoff.csv")
    ap.add_argument("--out-dir", default="results/figures", help="thư mục ghi hai PNG")
    args = ap.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")

    rd = Path(args.results_dir)
    for name in ("accuracy.csv", "cost.csv"):
        if not (rd / name).is_file():
            sys.exit(f"LỖI: thiếu {rd / name}; chạy trước: python -m bdwf.experiments.vn_tables")
    t = build_tradeoff(pd.read_csv(rd / "accuracy.csv"), pd.read_csv(rd / "cost.csv"))
    t.to_csv(rd / "e6_tradeoff.csv", index=False)
    paths = plot_tradeoff(t, Path(args.out_dir))
    print(f"Đã ghi {len(t)} dòng vào {rd / 'e6_tradeoff.csv'}")
    for p in paths:
        print(p.as_posix())
    return t


if __name__ == "__main__":
    main()
