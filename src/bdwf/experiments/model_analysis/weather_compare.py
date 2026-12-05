"""Code nhóm viết (không thuộc thuml).

So sánh kết quả tái hiện Weather với bảng số trong paper iTransformer (G1, FR-ML-1, FR-EXP-1).

Đầu vào:
    results/weather_repro/*.json     do bdwf.experiments.weather_parse ghi (3 cấu hình x 4 horizon = 12 file)
    results/weather/paper_reference.csv   cột model,horizon,mse,mae,source (arXiv 2310.06625v4, Table 10)
Đầu ra:
    results/weather/comparison.csv   mỗi dòng một (cấu hình x horizon), có cột result_file trỏ về file JSON
    results/weather/comparison.md    bảng sinh tự động, nằm giữa hai dòng đánh dấu MARKER_START / MARKER_END;
                                     phần giải thích viết tay nằm NGOÀI hai dấu, chạy lại CLI không đụng tới nó.

Chạy: python -m bdwf.experiments.weather_compare   (mặc định đọc/ghi trong results/)
Quy ước: d_* = tái hiện - paper; rel_* = d_* / paper. Số iTransformer của paper chỉ có một dòng nên lặp lại
cho cả repo chính thức và TSLib.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

MARKER_START = "<!-- TABLE:START -->"
MARKER_END = "<!-- TABLE:END -->"

# Thứ tự hiển thị: (repo, model) -> nhãn.
CONFIG_LABELS = {
    ("iTransformer", "iTransformer"): "iTransformer (repo chính thức)",
    ("TSLib", "iTransformer"): "iTransformer (TSLib)",
    ("TSLib", "DLinear"): "DLinear (TSLib)",
}
EXTRA_COLS = ["sec_per_epoch_mean", "n_epochs", "peak_gpu_mem_mb"]
_BASE_COLS = ["model", "repo", "horizon", "mse", "mae"]
_DEFAULT_PLACEHOLDER = "## Giải thích chênh lệch\n\n(chưa viết)\n"


def load_repro(results_dir: Path) -> pd.DataFrame:
    """Đọc các file JSON `weather_repro` thành bảng: model, repo, horizon, mse, mae, result_file + chi phí.

    results_dir là thư mục gốc `results/` (đọc `results_dir/weather_repro/*.json`); nếu không có thư mục con đó
    thì coi results_dir chính là thư mục chứa JSON. result_file là đường dẫn file JSON (dấu `/`). Hai file cùng
    (repo, model, horizon) là lỗi (ValueError), không chọn ngầm.
    """
    root = Path(results_dir)
    directory = root / "weather_repro" if (root / "weather_repro").is_dir() else root
    rows = []
    for path in sorted(directory.glob("*.json")):
        rec = json.loads(path.read_text(encoding="utf-8"))
        if rec.get("experiment") != "weather_repro":
            continue
        cfg, met = rec["config"], rec["metrics"]
        rows.append({"model": cfg["model"], "repo": cfg["repo"], "horizon": int(cfg["pred_len"]),
                     "mse": float(met["mse"]), "mae": float(met["mae"]),
                     **{c: met.get(c) for c in EXTRA_COLS}, "result_file": path.as_posix()})
    df = pd.DataFrame(rows, columns=_BASE_COLS + EXTRA_COLS + ["result_file"])
    dup = df[df.duplicated(["repo", "model", "horizon"], keep=False)]
    if not dup.empty:
        raise ValueError("Nhiều file kết quả cho cùng (repo, model, horizon):\n"
                         + dup[["repo", "model", "horizon", "result_file"]].to_string(index=False))
    return df


def build_table(repro: pd.DataFrame, paper: pd.DataFrame) -> pd.DataFrame:
    """Ghép số tái hiện với số paper theo (model, horizon); thêm paper_*, d_*, rel_*.

    Thiếu dòng paper cho một (model, horizon) thì KeyError (không điền ngầm).
    """
    ref = paper.set_index(["model", "horizon"])
    keys = list(zip(repro["model"], repro["horizon"]))
    missing = [k for k in keys if k not in ref.index]
    if missing:
        raise KeyError(f"Không có số paper cho (model, horizon): {sorted(set(missing))}")
    t = repro.copy()
    picked = ref.loc[keys]
    t["paper_mse"] = picked["mse"].to_numpy()
    t["paper_mae"] = picked["mae"].to_numpy()
    t["d_mse"] = t["mse"] - t["paper_mse"]
    t["d_mae"] = t["mae"] - t["paper_mae"]
    t["rel_mse"] = t["d_mse"] / t["paper_mse"]
    t["rel_mae"] = t["d_mae"] / t["paper_mae"]
    t["source"] = picked["source"].to_numpy()
    order = {k: i for i, k in enumerate(CONFIG_LABELS)}
    t["_o"] = [order.get(k, len(order)) for k in zip(t["repo"], t["model"])]
    t = t.sort_values(["_o", "horizon"]).drop(columns="_o").reset_index(drop=True)
    lead = _BASE_COLS + ["paper_mse", "paper_mae", "d_mse", "d_mae", "rel_mse", "rel_mae"]
    rest = [c for c in t.columns if c not in lead and c not in ("result_file", "source")]
    return t[lead + rest + ["result_file", "source"]]


def max_abs_rel(table: pd.DataFrame) -> pd.DataFrame:
    """Với mỗi (repo, model): max |rel_mse|, |rel_mae| và horizon đạt max."""
    rows = []
    for (repo, model), g in table.groupby(["repo", "model"], sort=False):
        im, ia = g["rel_mse"].abs().idxmax(), g["rel_mae"].abs().idxmax()
        rows.append({"repo": repo, "model": model,
                     "max_abs_rel_mse": abs(g.loc[im, "rel_mse"]), "horizon_mse": int(g.loc[im, "horizon"]),
                     "max_abs_rel_mae": abs(g.loc[ia, "rel_mae"]), "horizon_mae": int(g.loc[ia, "horizon"])})
    return pd.DataFrame(rows)


def official_vs_tslib(table: pd.DataFrame) -> pd.DataFrame:
    """Theo horizon: iTransformer TSLib trừ iTransformer chính thức (d_*), và tương đối so với bản chính thức."""
    it = table[table["model"] == "iTransformer"]
    off = it[it["repo"] == "iTransformer"].set_index("horizon")
    tsl = it[it["repo"] == "TSLib"].set_index("horizon")
    h = sorted(set(off.index) & set(tsl.index))
    out = pd.DataFrame({"horizon": h,
                        "mse_official": off.loc[h, "mse"].to_numpy(), "mse_tslib": tsl.loc[h, "mse"].to_numpy(),
                        "mae_official": off.loc[h, "mae"].to_numpy(), "mae_tslib": tsl.loc[h, "mae"].to_numpy()})
    out["d_mse"] = out["mse_tslib"] - out["mse_official"]
    out["d_mae"] = out["mae_tslib"] - out["mae_official"]
    out["rel_mse"] = out["d_mse"] / out["mse_official"]
    out["rel_mae"] = out["d_mae"] / out["mae_official"]
    return out


def _pct(x: float) -> str:
    return f"{x * 100:+.2f}%"


def _md_table(header: list[str], rows: list[list[str]]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    lines += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(lines)


def _fmt_opt(x, fmt: str) -> str:
    return "n/a" if x is None or pd.isna(x) else format(x, fmt)


def render_tables(table: pd.DataFrame) -> str:
    """Các bảng Markdown sinh tự động (bảng chính, max |rel|, official vs TSLib, chi phí)."""
    label = lambda r: CONFIG_LABELS.get((r["repo"], r["model"]), f"{r['model']} ({r['repo']})")  # noqa: E731
    main_rows = [[label(r), str(r["horizon"]), f"{r['mse']:.4f}", f"{r['paper_mse']:.3f}", f"{r['d_mse']:+.4f}",
                  _pct(r["rel_mse"]), f"{r['mae']:.4f}", f"{r['paper_mae']:.3f}", f"{r['d_mae']:+.4f}",
                  _pct(r["rel_mae"])] for _, r in table.iterrows()]
    main_tbl = _md_table(["Cấu hình", "Horizon", "MSE", "MSE paper", "Δ MSE", "Δ MSE %", "MAE", "MAE paper",
                          "Δ MAE", "Δ MAE %"], main_rows)

    s = max_abs_rel(table)
    sum_rows = [[CONFIG_LABELS.get((r["repo"], r["model"]), f"{r['model']} ({r['repo']})"),
                 f"{r['max_abs_rel_mse'] * 100:.2f}% (h={r['horizon_mse']})",
                 f"{r['max_abs_rel_mae'] * 100:.2f}% (h={r['horizon_mae']})"] for _, r in s.iterrows()]
    sum_tbl = _md_table(["Cấu hình", "max abs rel MSE", "max abs rel MAE"], sum_rows)

    c = official_vs_tslib(table)
    cmp_rows = [[str(int(r["horizon"])), f"{r['mse_official']:.4f}", f"{r['mse_tslib']:.4f}", f"{r['d_mse']:+.4f}",
                 _pct(r["rel_mse"]), f"{r['mae_official']:.4f}", f"{r['mae_tslib']:.4f}", f"{r['d_mae']:+.4f}",
                 _pct(r["rel_mae"])] for _, r in c.iterrows()]
    cmp_tbl = _md_table(["Horizon", "MSE chính thức", "MSE TSLib", "TSLib - chính thức", "tương đối",
                         "MAE chính thức", "MAE TSLib", "TSLib - chính thức", "tương đối"], cmp_rows)
    if not c.empty:
        def _mx(col: str) -> str:
            i = c[col].abs().idxmax()
            return f"{abs(c.loc[i, col]):{'.4f' if col.startswith('d_') else '.2%'}} (h={int(c.loc[i, 'horizon'])})"
        cmp_tbl += (f"\n\nLớn nhất theo trị tuyệt đối: |Δ MSE| {_mx('d_mse')}, |Δ MAE| {_mx('d_mae')}. "
                    f"Lớn nhất theo tương đối: |MSE| {_mx('rel_mse')}, |MAE| {_mx('rel_mae')}.")

    cost_rows = [[label(r), str(r["horizon"]), _fmt_opt(r.get("sec_per_epoch_mean"), ".2f"),
                  _fmt_opt(r.get("n_epochs"), ".0f"), _fmt_opt(r.get("peak_gpu_mem_mb"), ".0f"),
                  f"`{r['result_file']}`"] for _, r in table.iterrows()]
    cost_tbl = _md_table(["Cấu hình", "Horizon", "giây/epoch (trung bình)", "số epoch", "đỉnh GPU memory.used (MiB)",
                          "File kết quả"], cost_rows)

    return "\n\n".join([
        "### Bảng chính: tái hiện so với paper\n\nΔ = tái hiện - paper; Δ % = Δ / paper. Nguồn paper: "
        + str(table["source"].iloc[0]) + ".\n\n" + main_tbl,
        "### Max |chênh lệch tương đối| theo cấu hình\n\n" + sum_tbl,
        "### iTransformer: TSLib so với repo chính thức\n\n" + cmp_tbl,
        "### Thời gian, bộ nhớ và file nguồn\n\n" + cost_tbl,
    ])


def write_markdown(path: Path, table_md: str) -> None:
    """Ghi table_md giữa MARKER_START và MARKER_END; giữ nguyên mọi thứ ngoài hai dấu.

    File chưa có thì tạo với phần giải thích rỗng. File có dấu đầu mà thiếu dấu cuối (hoặc ngược lại) là ValueError.
    """
    path = Path(path)
    block = f"{MARKER_START}\n{table_md}\n{MARKER_END}"
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"# So sánh tái hiện Weather với paper\n\n{block}\n\n{_DEFAULT_PLACEHOLDER}", encoding="utf-8")
        return
    text = path.read_text(encoding="utf-8")
    i, j = text.find(MARKER_START), text.find(MARKER_END)
    if i < 0 or j < i:
        raise ValueError(f"{path} thiếu cặp dấu {MARKER_START} ... {MARKER_END}")
    path.write_text(text[:i] + block + text[j + len(MARKER_END):], encoding="utf-8")


def main(argv: list[str] | None = None) -> pd.DataFrame:
    ap = argparse.ArgumentParser(description="So sánh tái hiện Weather với paper")
    ap.add_argument("--results", default="results", help="thư mục gốc chứa weather_repro/")
    ap.add_argument("--paper", default="results/weather/paper_reference.csv")
    ap.add_argument("--out", default="results/weather", help="thư mục ghi comparison.csv và comparison.md")
    args = ap.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):  # stdout bị pipe trên Windows mặc định cp1252, không in được tiếng Việt
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")

    repro = load_repro(Path(args.results))
    if repro.empty:
        sys.exit(f"LỖI: không có file weather_repro/*.json trong {args.results}")
    table = build_table(repro, pd.read_csv(args.paper))
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    table.to_csv(out / "comparison.csv", index=False)
    write_markdown(out / "comparison.md", render_tables(table))
    if len(table) != 12:
        print(f"CẢNH BÁO: kỳ vọng 12 dòng (3 cấu hình x 4 horizon), thực tế {len(table)}", file=sys.stderr)
    print(f"Đã ghi {len(table)} dòng vào {out / 'comparison.csv'} và {out / 'comparison.md'}")
    return table


if __name__ == "__main__":
    main()
