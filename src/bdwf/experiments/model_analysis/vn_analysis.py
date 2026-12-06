"""Code nhóm viết (không thuộc thuml).

Phân tích thực nghiệm trên tập Việt Nam (FR-ML-8, Phase 4 Task 7). Đây là PHÂN TÍCH THỰC NGHIỆM, KHÔNG PHẢI CẢI TIẾN
(CLAUDE.md mục 3: chỉnh look-back / số trạm không phải đóng góp của mô hình). Mỗi cấu hình chỉ một seed (2021), nên
chênh lệch nhỏ chưa đủ để kết luận.

1. Look-back (`lookback.csv`, `lookback.png`): A, B, Proposed ở horizon 16 (2 ngày), look-back {48, 96, 192, 336}.
   Tập điểm đích test không phụ thuộc look-back (PD-9), nên n_points và data_meta_commit phải giống nhau ở mọi dòng.
2. Số trạm (`stations.csv`, `stations.png`): tập con N trạm = `top_stations_by_coverage(coverage.json, N)` (đúng tập mà
   `run_vn --stations N` dùng) và tất cả trạm. Trong cùng một N, các biến thể được chấm trên CÙNG tập điểm đích:
       A_rescored / B_rescored / P_rescored  chấm lại dự báo đã lưu (`checkpoints/<M>_h16_l96/test_preds.npz`) chỉ trên cột
                                             của tập con (không train lại; P ở đây là P huấn luyện trên mọi trạm)
       P_trained_on_subset                   P huấn luyện riêng trên tập con (bản ghi vn_accuracy có stations_arg = N)
   So sánh có nghĩa trong cùng N; không so sánh MSE giữa các N khác nhau vì tập trạm (độ khó) khác nhau.

Bản ghi thiếu (chưa train) không làm chương trình lỗi: CLI liệt kê ô thiếu và ghi phần đã có.
Chạy: python -m bdwf.experiments.vn_analysis [--results-dir results] [--data data/vn_3h] [--checkpoints-dir checkpoints]
          [--out-dir results/models/vietnam/summary] [--figures-dir results/figures] [--sizes 10,20]
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from bdwf.common.splits import LOOKBACK
from bdwf.experiments.model_analysis.e6_tradeoff import GRID, INK, INK_MUTED, STYLE
from bdwf.experiments.model_analysis.vn_tables import MODEL_ORDER, STANDARD_SEED, load_runs
from bdwf.ml.evaluate import score
from bdwf.ml.vn_data import VNArrays, load_vn_arrays, top_stations_by_coverage

HORIZON = 16                         # 2 ngày
LOOKBACKS = (48, 96, 192, 336)
SIZES = (10, 20)
DPI = 150
NOTE = ("Đây là phân tích thực nghiệm, không phải cải tiến (CLAUDE.md mục 3); "
        f"mỗi cấu hình một seed ({STANDARD_SEED}).")
VARIANTS = (("A", "A_rescored"), ("B", "B_rescored"), ("P", "P_rescored"))
TRAINED = "P_trained_on_subset"
# màu theo thực thể: A/B/P_rescored dùng màu của E6; P train riêng trên tập con dùng slot 7 (tím)
VARIANT_COLOR = {"A_rescored": STYLE["A"][0], "B_rescored": STYLE["B"][0], "P_rescored": STYLE["P"][0],
                 TRAINED: "#6250d6"}
VARIANT_LABEL = {"A_rescored": "A (chấm lại trên tập con)", "B_rescored": "B (chấm lại trên tập con)",
                 "P_rescored": "Proposed huấn luyện trên mọi trạm (chấm lại)",
                 TRAINED: "Proposed huấn luyện riêng trên tập con"}


def rescore_subset(preds_npz: Path, stations: list[str], arr: VNArrays) -> dict:
    """Chấm lại dự báo đã lưu (`pred`, `target`, `mask` bố cục wide (N, H, C)) chỉ trên cột của `stations`.

    Giữ thứ tự trạm-chính của `arr.columns` (không phụ thuộc thứ tự đối số). Dùng đúng `score()` của lúc train, với lát
    cắt tương ứng của `arr.mean/std/columns`. Trả về dict của `score` (mse_norm, mae_norm, n_points, per_variable).
    ValueError nếu trạm không có trong `arr` hoặc số cột của file khác `len(arr.columns)`.
    """
    unknown = sorted(set(stations) - set(arr.stations))
    if unknown:
        raise ValueError(f"trạm không có trong dữ liệu: {unknown}")
    wanted = set(stations)
    idx = [i for i, c in enumerate(arr.columns) if c.split("__", 1)[0] in wanted]
    with np.load(preds_npz) as z:
        pred, target, mask = z["pred"], z["target"], z["mask"]
    if pred.shape[2] != len(arr.columns):
        raise ValueError(f"{preds_npz}: có {pred.shape[2]} cột, dữ liệu có {len(arr.columns)} cột")
    return score(pred[:, :, idx], target[:, :, idx], mask[:, :, idx], arr.mean[idx], arr.std[idx],
                 [arr.columns[i] for i in idx])


def _metrics_row(metrics: dict) -> dict:
    """mse_norm, mae_norm, `<kênh>_mae_phys` (chỉ kênh có số vật lý), n_points — từ metrics của bản ghi hoặc dict `score`."""
    row = {"mse_norm": metrics["mse_norm"], "mae_norm": metrics["mae_norm"]}
    for ch, v in metrics["per_variable"].items():
        if v.get("mae_phys") is not None:
            row[f"{ch}_mae_phys"] = v["mae_phys"]
    row["n_points"] = metrics["n_points"]
    return row


def _order_columns(df: pd.DataFrame, head: list[str], tail: list[str]) -> pd.DataFrame:
    mid = [c for c in df.columns if c not in head and c not in tail]
    return df[head + mid + tail].reset_index(drop=True)


def _check_same(values: dict, what: str, context: str) -> None:
    """ValueError (nêu tên `what`) nếu các giá trị trong `values` {nhãn: giá trị} không giống nhau."""
    if len(set(values.values())) > 1:
        detail = ", ".join(f"{k}={v}" for k, v in values.items())
        raise ValueError(f"Không công bằng ({context}): {what} khác nhau ({detail})")


# ---------- look-back ----------

def build_lookback_table(results_dir: Path) -> tuple[pd.DataFrame, list[tuple[str, int]]]:
    """Bảng look-back từ bản ghi vn_accuracy: horizon 16, stations_arg "all", seed 2021, A/B/P.

    Mỗi (model, lookback) lấy bản ghi có `timestamp_utc` mới nhất. Trả về (bảng, danh sách (model, lookback) còn thiếu).
    Cột: model, lookback, mse_norm, mae_norm, <kênh>_mae_phys, n_points, result_file. ValueError (nêu `n_points` hoặc
    `data_meta_commit`) nếu các dòng không cùng tập điểm đích / cùng dữ liệu.
    """
    cells = [(m, L) for m in MODEL_ORDER for L in LOOKBACKS]
    runs = load_runs(results_dir, "vn_accuracy")
    if not runs.empty:
        runs = runs[(runs["horizon"] == HORIZON) & (runs["stations_arg"] == "all") & (runs["seed"] == STANDARD_SEED)
                    & runs["lookback"].isin(LOOKBACKS) & runs["model"].isin(MODEL_ORDER)]
    if runs.empty:
        return pd.DataFrame(columns=["model", "lookback", "mse_norm", "mae_norm", "n_points", "result_file"]), cells
    runs = runs.sort_values(["timestamp_utc", "result_file"]).drop_duplicates(["model", "lookback"], keep="last")
    order = {m: i for i, m in enumerate(MODEL_ORDER)}
    runs = runs.assign(_o=runs["model"].map(order)).sort_values(["_o", "lookback"]).drop(columns="_o")

    rows = []
    for _, r in runs.iterrows():
        rows.append({"model": r["model"], "lookback": int(r["lookback"]), **_metrics_row(r["metrics"]),
                     "result_file": r["result_file"]})
    keys = [f"{r['model']}@{r['lookback']}" for r in rows]
    _check_same(dict(zip(keys, (r["n_points"] for r in rows))), "n_points", "look-back, PD-9")
    _check_same(dict(zip(keys, runs["data_meta_commit"])), "data_meta_commit", "look-back")
    missing = [c for c in cells if c not in {(r["model"], r["lookback"]) for r in rows}]
    df = _order_columns(pd.DataFrame(rows), ["model", "lookback", "mse_norm", "mae_norm"], ["n_points", "result_file"])
    return df, missing


def _pyplot():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    return plt


def _style_axes(ax) -> None:
    ax.grid(True, axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def plot_lookback(df: pd.DataFrame, png: Path) -> Path:
    """MSE chuẩn hóa theo look-back, một đường mỗi model."""
    plt = _pyplot()
    fig, ax = plt.subplots(figsize=(6.4, 4.4))
    for model in MODEL_ORDER:
        g = df[df["model"] == model].sort_values("lookback")
        if g.empty:
            continue
        color, marker, label = STYLE[model]
        ax.plot(g["lookback"], g["mse_norm"], color=color, marker=marker, markersize=8, linewidth=2,
                markeredgecolor="#fcfcfb", markeredgewidth=1.5, label=label)
    ax.set_xticks(list(LOOKBACKS), [f"{L}\n({L * 3 / 24:g} ngày)" for L in LOOKBACKS])
    ax.set_xlabel("Look-back (số mốc 3 giờ)")
    ax.set_ylabel("MSE chuẩn hóa trên tập test")
    ax.set_title(f"Phân tích thực nghiệm (không phải cải tiến): MSE theo look-back,\nhorizon {HORIZON} (2 ngày), "
                 "một seed mỗi cấu hình", fontsize=10, color=INK)
    _style_axes(ax)
    ax.legend(frameon=False, fontsize=8)
    return _save(fig, png)


def _save(fig, png: Path) -> Path:
    png = Path(png)
    png.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(png, dpi=DPI)
    _pyplot().close(fig)
    return png


# ---------- số trạm ----------

def build_stations_table(results_dir: Path, checkpoints_dir: Path, data_dir: Path,
                         sizes: tuple[int, ...] = SIZES) -> tuple[pd.DataFrame, list[str]]:
    """Bảng số trạm (xem docstring module). Trả về (bảng, danh sách mô tả artifact còn thiếu).

    Cột: n_stations, stations_arg ("10", "20", "all"), model_variant, mse_norm, mae_norm, <kênh>_mae_phys, n_points,
    source (file npz hoặc file kết quả). ValueError (nêu `n_points` hoặc `data_meta_commit`) nếu trong cùng một N các
    biến thể không cùng tập điểm đích / bản ghi P huấn luyện riêng không cùng dữ liệu hoặc số trạm với tập con.
    """
    results_dir, checkpoints_dir, data_dir = Path(results_dir), Path(checkpoints_dir), Path(data_dir)
    arr = load_vn_arrays(data_dir)
    meta_commit = json.loads((data_dir / "meta.json").read_text(encoding="utf-8"))["git_commit"]
    runs = load_runs(results_dir, "vn_accuracy")
    subsets = [(str(n), top_stations_by_coverage(data_dir / "coverage.json", n)) for n in sizes]
    subsets.append(("all", list(arr.stations)))

    rows: list[dict] = []
    missing: list[str] = []
    for arg, sts in subsets:
        part: list[dict] = []
        for model, variant in VARIANTS:
            npz = checkpoints_dir / f"{model}_h{HORIZON}_l{LOOKBACK}" / "test_preds.npz"
            if not npz.is_file():
                missing.append(f"{npz.as_posix()} (chạy {model} horizon {HORIZON} với --save-preds): thiếu {variant} cho N={arg}")
                continue
            part.append({"n_stations": len(sts), "stations_arg": arg, "model_variant": variant,
                         **_metrics_row(rescore_subset(npz, sts, arr)), "source": npz.as_posix()})
        if arg != "all":                                   # với "all", P train trên tập con chính là bản chuẩn P_rescored
            rec = _trained_record(runs, arg)
            if rec is None:
                missing.append(f"vn_accuracy: P, horizon {HORIZON}, lookback {LOOKBACK}, seed {STANDARD_SEED}, "
                               f"stations_arg \"{arg}\" (chưa train)")
            else:
                if rec["n_stations"] != len(sts):
                    raise ValueError(f"{rec['result_file']}: n_stations {rec['n_stations']} != {len(sts)} trạm của tập top-{arg}")
                if rec["data_meta_commit"] != meta_commit:
                    raise ValueError(f"{rec['result_file']}: data_meta_commit {rec['data_meta_commit']} != {meta_commit} "
                                     "của data/meta.json")
                part.append({"n_stations": len(sts), "stations_arg": arg, "model_variant": TRAINED,
                             **_metrics_row(rec["metrics"]), "source": rec["result_file"]})
        _check_same({p["model_variant"]: p["n_points"] for p in part}, "n_points", f"số trạm N={arg}")
        rows.extend(part)

    if not rows:
        return pd.DataFrame(columns=["n_stations", "stations_arg", "model_variant", "mse_norm", "mae_norm",
                                     "n_points", "source"]), missing
    df = _order_columns(pd.DataFrame(rows), ["n_stations", "stations_arg", "model_variant", "mse_norm", "mae_norm"],
                        ["n_points", "source"])
    return df, missing


def _trained_record(runs: pd.DataFrame, arg: str):
    if runs.empty:
        return None
    sel = runs[(runs["model"] == "P") & (runs["horizon"] == HORIZON) & (runs["lookback"] == LOOKBACK)
               & (runs["seed"] == STANDARD_SEED) & (runs["stations_arg"] == arg)]
    if sel.empty:
        return None
    return sel.sort_values(["timestamp_utc", "result_file"]).iloc[-1]


def plot_stations(df: pd.DataFrame, png: Path) -> Path:
    """Cột nhóm: mỗi nhóm một N (10, 20, tất cả), mỗi cột một biến thể; chỉ so sánh trong cùng nhóm."""
    plt = _pyplot()
    groups = list(dict.fromkeys(df["stations_arg"]))
    variants = [v for v in VARIANT_COLOR if v in set(df["model_variant"])]
    width = 0.8 / max(len(variants), 1)
    fig, ax = plt.subplots(figsize=(7.4, 4.6))
    labeled: set[str] = set()
    for j, v in enumerate(variants):
        for i, g in enumerate(groups):
            sel = df[(df["stations_arg"] == g) & (df["model_variant"] == v)]
            if sel.empty:
                continue
            x = i + (j - (len(variants) - 1) / 2) * width
            y = float(sel.iloc[0]["mse_norm"])
            ax.bar(x, y, width=width * 0.9, color=VARIANT_COLOR[v], label=None if v in labeled else VARIANT_LABEL[v])
            labeled.add(v)
            ax.annotate(f"{y:.3f}", (x, y), textcoords="offset points", xytext=(0, 3), ha="center", fontsize=7,
                        color=INK_MUTED)
    n_of = df.groupby("stations_arg")["n_stations"].first()
    ax.set_xticks(range(len(groups)), [f"{'tất cả' if g == 'all' else 'top ' + g} ({int(n_of[g])} trạm)" for g in groups])
    ax.set_xlabel("Tập trạm (top = theo độ phủ quan sát cao nhất)")
    ax.set_ylabel("MSE chuẩn hóa trên tập test")
    ax.set_title(f"Phân tích thực nghiệm (không phải cải tiến): MSE theo số trạm, horizon {HORIZON},\n"
                 "một seed mỗi cấu hình; chỉ so sánh các cột trong cùng một nhóm", fontsize=10, color=INK)
    _style_axes(ax)
    ax.legend(frameon=False, fontsize=8, loc="upper center", bbox_to_anchor=(0.5, -0.22), ncol=2)
    return _save(fig, png)


# ---------- CLI ----------

def main(argv: list[str] | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    ap = argparse.ArgumentParser(description="Phân tích thực nghiệm look-back / số trạm trên tập Việt Nam")
    ap.add_argument("--results-dir", default="results", help="thư mục gốc chứa bản ghi độ chính xác Việt Nam")
    ap.add_argument("--data", default="data/vn_3h", help="thư mục dữ liệu VN (meta.json, coverage.json, wide_*.parquet)")
    ap.add_argument("--checkpoints-dir", default="checkpoints", help="thư mục chứa <M>_h16_l96/test_preds.npz")
    ap.add_argument("--out-dir", default="results/models/vietnam/summary", help="thư mục ghi lookback.csv, stations.csv")
    ap.add_argument("--figures-dir", default="results/figures", help="thư mục ghi lookback.png, stations.png")
    ap.add_argument("--sizes", default=",".join(map(str, SIZES)), help="các N của tập con trạm, ngăn bởi dấu phẩy")
    args = ap.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    sizes = tuple(int(s) for s in args.sizes.split(",") if s.strip())
    out, figs = Path(args.out_dir), Path(args.figures_dir)
    print("LƯU Ý:", NOTE)
    failures: list[str] = []

    lb, lb_missing = build_lookback_table(Path(args.results_dir))
    if lb.empty or not (lb["lookback"] == LOOKBACK).any():
        failures.append(f"thiếu bản ghi look-back {LOOKBACK} (horizon {HORIZON}, stations_arg \"all\", seed {STANDARD_SEED})")
    if not lb.empty:
        out.mkdir(parents=True, exist_ok=True)
        lb.to_csv(out / "lookback.csv", index=False)
        print(f"Look-back: {len(lb)} dòng -> {(out / 'lookback.csv').as_posix()}, {plot_lookback(lb, figs / 'lookback.png').as_posix()}")
    if lb_missing:
        print("Thiếu (model, look-back):", ", ".join(f"{m}@{L}" for m, L in lb_missing))

    data = Path(args.data)
    st = pd.DataFrame()
    if not (data / "meta.json").is_file():
        failures.append(f"không thấy dữ liệu VN tại {data} (cần meta.json, coverage.json, wide_*.parquet)")
    else:
        st, st_missing = build_stations_table(Path(args.results_dir), Path(args.checkpoints_dir), data, sizes)
        if st.empty:
            failures.append("không dựng được dòng nào cho bảng số trạm")
        else:
            out.mkdir(parents=True, exist_ok=True)
            st.to_csv(out / "stations.csv", index=False)
            print(f"Số trạm: {len(st)} dòng -> {(out / 'stations.csv').as_posix()}, {plot_stations(st, figs / 'stations.png').as_posix()}")
        for m in st_missing:
            print("Thiếu:", m)
    if failures:
        sys.exit("LỖI: " + "; ".join(failures))
    return lb, st


if __name__ == "__main__":
    main()
