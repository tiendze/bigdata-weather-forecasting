"""Code nhóm viết (không thuộc thuml).

Vẽ hình thống kê mô tả dataset từ `results/pipeline/profile` (FR-PRO-4, Phase 3 Task 7). matplotlib chỉ có trên
máy host (không có trong container) nên được import trong từng hàm vẽ; import module này không cần nó.

Chạy: python -m bdwf.experiments.plots describe --in results/pipeline/profile --out results/figures
Tạo describe_coverage.png (độ phủ quan sát trạm x kênh) và describe_interval.png (phân phối Δt).
"""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

DPI = 150
BIN_KEYS = ("[0,30)", "[30,60)", "[60,180)", "180", "(180,inf)")


def _pyplot():
    import matplotlib
    matplotlib.use("Agg")                      # không cần màn hình
    import matplotlib.pyplot as plt
    return plt


def plot_coverage_heatmap(csv_path, png_path) -> None:
    """Heatmap trạm x kênh của `share_observed` (tỷ lệ mốc 3 giờ có quan trắc thật, mask = 1)."""
    plt = _pyplot()
    with Path(csv_path).open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    stations = sorted({r["station"] for r in rows})
    channels = list(dict.fromkeys(r["channel"] for r in rows))          # giữ thứ tự xuất hiện trong CSV
    value = {(r["station"], r["channel"]): float(r["share_observed"]) for r in rows}
    grid = [[value.get((s, c), float("nan")) for c in channels] for s in stations]

    fig, ax = plt.subplots(figsize=(1.0 + 1.1 * len(channels), 1.5 + 0.32 * len(stations)))
    im = ax.imshow(grid, aspect="auto", cmap="viridis", vmin=0.0, vmax=1.0)
    ax.set_xticks(range(len(channels)), channels, rotation=45, ha="right")
    ax.set_yticks(range(len(stations)), stations)
    for i, row in enumerate(grid):
        for j, v in enumerate(row):
            if v == v:                                                  # bỏ NaN
                ax.text(j, i, f"{v:.2f}", ha="center", va="center", fontsize=7,
                        color="white" if v < 0.6 else "black")
    ax.set_xlabel("Kênh")
    ax.set_ylabel("Trạm")
    ax.set_title("Độ phủ quan sát thật theo trạm và kênh (mask = 1)")
    fig.colorbar(im, ax=ax, label="Tỷ lệ mốc 3 giờ có quan sát")
    _save(fig, png_path)


def plot_interval_hist(json_path, png_path, n_stations: int = 3) -> None:
    """Histogram 5 bin Δt: toàn bộ trạm và `n_stations` trạm có nhiều quan trắc nhất (cột = tỷ lệ khoảng)."""
    plt = _pyplot()
    prof = json.loads(Path(json_path).read_text(encoding="utf-8"))
    top = sorted(prof["by_station"].items(), key=lambda kv: (-kv[1]["n_obs"], kv[0]))[:n_stations]
    panels = [("Toàn bộ trạm", prof["overall"])] + [(s, v) for s, v in top]

    fig, axes = plt.subplots(1, len(panels), figsize=(3.6 * len(panels), 4.2), sharey=True, squeeze=False)
    for ax, (name, p) in zip(axes[0], panels):
        total = sum(p["hist"].get(k, 0) for k in BIN_KEYS)
        shares = [p["hist"].get(k, 0) / total if total else 0.0 for k in BIN_KEYS]
        ax.bar(range(len(BIN_KEYS)), shares, color="tab:blue")
        ax.set_xticks(range(len(BIN_KEYS)), BIN_KEYS, rotation=30)
        grid = p.get("share_on_3h_grid")
        ax.set_title(f"{name}\n{p['n_obs']} quan trắc; đúng mốc 3 giờ: "
                     + ("n/a" if grid is None else f"{grid:.0%}"), fontsize=9)
        ax.set_xlabel("Δt giữa hai quan trắc liên tiếp (phút)")
    axes[0][0].set_ylabel("Tỷ lệ khoảng cách")
    axes[0][0].set_ylim(0, 1)
    fig.suptitle("Phân phối khoảng cách giữa hai quan trắc liên tiếp")
    _save(fig, png_path)


def _save(fig, png_path) -> None:
    out = Path(png_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(out, dpi=DPI)
    _pyplot().close(fig)


def main() -> None:
    p = argparse.ArgumentParser(description="Vẽ hình kết quả thí nghiệm")
    sub = p.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("describe", help="hình thống kê mô tả (Phase 3 Task 7)")
    d.add_argument("--in", dest="in_dir", required=True, help="thư mục chứa feature_profile.csv, interval_profile.json")
    d.add_argument("--out", dest="out_dir", required=True, help="thư mục ghi PNG")
    a = p.parse_args()
    if a.cmd == "describe":
        src, out = Path(a.in_dir), Path(a.out_dir)
        plot_coverage_heatmap(src / "feature_profile.csv", out / "describe_coverage.png")
        plot_interval_hist(src / "interval_profile.json", out / "describe_interval.png")
        print(out / "describe_coverage.png")                  # chỉ in đường dẫn: console cp1252 không in được tiếng Việt
        print(out / "describe_interval.png")


if __name__ == "__main__":
    main()
