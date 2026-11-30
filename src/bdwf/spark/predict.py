"""Code nhóm viết (không thuộc thuml).

Dự báo phân tán bằng `mapInPandas` (FR-SRV-1, FR-ML-9, AD-9): mỗi Python worker nạp `model.ts` (TorchScript, CPU)
MỘT lần rồi chạy forward theo batch trên các cửa sổ của partition. Đầu vào là `WINDOW_SCHEMA`
(`bdwf.spark.windows`: x đã z-score, độ dài lookback*n_channels), đầu ra là `PRED_SCHEMA`: MỘT dòng mỗi cửa sổ,
`y` = horizon*n_channels phẳng theo hàng (H, C), VẪN ở không gian z-score (không khử chuẩn hóa).

Lõi suy luận tách thành hàm nhỏ dùng chung với baseline một tiến trình (Task 3): `load_model` (nạp + cache),
`stack_windows` (kiểm độ dài + xếp mảng), `forward_array` (forward theo chunk), `predict_partition` (một partition).

Phân phối model (R6, đã kiểm trên Spark 3.5.3): `predict_windows` gửi thư mục model bằng
`sc.addFile(model_dir, recursive=True)` và worker tìm lại bằng `SparkFiles.get(<tên thư mục>)`. Khi master KHÔNG phải
local, Spark từ chối thư mục cục bộ ([UNSUPPORTED_ADD_FILE.LOCAL_DIRECTORY] "not supported in a non-local master
mode"), nên trên cụm phải đưa `hdfs://` (`check_distributable` báo lỗi rõ ràng ở driver thay vì để job chết muộn).
Số luồng torch của worker lấy từ `TaskContext.get().cpus()` (= spark.task.cpus; có từ PySpark 3.3).
"""
from __future__ import annotations

import json
import os
import posixpath
import time
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Iterable, Iterator

import numpy as np
import pandas as pd
import torch

from bdwf.ml.export import load_torchscript_cpu

if TYPE_CHECKING:       # pyspark chỉ cần cho kiểu: baseline một tiến trình (e5_single) import lõi suy luận mà không có pyspark
    from pyspark.sql import DataFrame

PRED_SCHEMA = "station string, t_start timestamp, horizon int, y array<float>, model string, run_id string"

_MODELS: dict[str, tuple[torch.jit.ScriptModule, dict]] = {}     # cache theo đường dẫn đã resolve; một bản mỗi tiến trình
_LOADS = 0


def model_load_count() -> int:
    """Số lần tiến trình Python này đã nạp model (cache trúng không tính); dùng để test `nạp một lần mỗi worker`."""
    return _LOADS


def load_model(model_dir: str | Path) -> tuple[torch.jit.ScriptModule, dict]:
    """(model TorchScript CPU eval, config.json) của `model_dir`; nạp lần đầu rồi cache theo đường dẫn tuyệt đối."""
    global _LOADS
    d = Path(model_dir)
    if not d.is_dir():
        raise FileNotFoundError(f"thư mục model không có trên máy này: {d} (cần model.ts + config.json; "
                                f"trên cụm phải đưa hdfs://… để addFile gửi tới worker)")
    key = str(d.resolve())
    if key not in _MODELS:
        config = json.loads((d / "config.json").read_text(encoding="utf-8"))
        _MODELS[key] = (load_torchscript_cpu(d / "model.ts"), config)
        _LOADS += 1
    return _MODELS[key]


def stack_windows(x: pd.Series, lookback: int, n_channels: int) -> np.ndarray:
    """Cột `x` (mỗi phần tử một mảng) -> (N, lookback*n_channels) float32; sai độ dài thì báo lỗi rõ ràng."""
    want = lookback * n_channels
    lens = x.map(len)
    if not (lens == want).all():
        raise ValueError(f"độ dài x phải bằng lookback*n_channels = {lookback}*{n_channels} = {want}, "
                         f"gặp {sorted(set(lens))[:5]} (model có hợp với cửa sổ đã dựng không?)")
    return np.stack(x.to_numpy()).astype(np.float32, copy=False) if len(x) else np.empty((0, want), dtype=np.float32)


def forward_array(model: torch.jit.ScriptModule, x: np.ndarray, lookback: int, n_channels: int,
                  batch_size: int) -> np.ndarray:
    """(N, L*C) float32 -> (N, H*C) float32, forward từng chunk `batch_size` hàng dưới `torch.no_grad`."""
    if batch_size < 1:
        raise ValueError(f"batch_size phải >= 1, nhận {batch_size}")
    chunks = []
    with torch.no_grad():
        for i in range(0, len(x), batch_size):
            xb = torch.from_numpy(np.ascontiguousarray(x[i:i + batch_size])).reshape(-1, lookback, n_channels)
            chunks.append(model(xb).reshape(len(xb), -1).numpy())
    return np.concatenate(chunks) if chunks else np.empty((0, 0), dtype=np.float32)


def predict_partition(batches: Iterable[pd.DataFrame], model_dir: str, batch_size: int, run_id: str,
                      num_threads: int | None = None, *,
                      on_forward: Callable[[float, int], None] | None = None) -> Iterator[pd.DataFrame]:
    """Hàm chạy trong worker: các batch pandas `station, t_start, x` -> các batch `PRED_SCHEMA`.

    `model_dir` là đường dẫn CỤC BỘ đã resolve (worker: `SparkFiles.get`). Model nạp một lần mỗi tiến trình,
    `num_threads` (nếu có) đặt cho torch. Batch rỗng không sinh dòng nào.

    `on_forward(giây, số_lần_forward)` (tùy chọn, E5): sau mỗi batch pandas gọi một lần với thời gian của riêng
    `forward_array` (không tính xếp mảng) và số lần forward = ceil(số dòng / batch_size). Cùng định nghĩa "một lô" với
    baseline một tiến trình (`e5_single`); không đặt thì hành vi y như cũ.
    """
    model, cfg = load_model(model_dir)
    if num_threads:
        torch.set_num_threads(num_threads)
    lookback, horizon, n_channels = int(cfg["lookback"]), int(cfg["horizon"]), int(cfg["n_channels"])
    for pdf in batches:
        if len(pdf) == 0:
            continue
        x = stack_windows(pdf["x"], lookback, n_channels)
        t0 = time.perf_counter()
        y = forward_array(model, x, lookback, n_channels, batch_size)
        if on_forward is not None:
            on_forward(time.perf_counter() - t0, -(-len(pdf) // batch_size))
        if y.shape[1] != horizon * n_channels:
            raise ValueError(f"model trả {y.shape[1]} giá trị mỗi cửa sổ, config nói horizon*n_channels = "
                             f"{horizon}*{n_channels}")
        yield pd.DataFrame({"station": pdf["station"].to_numpy(), "t_start": pdf["t_start"].to_numpy(),
                            "horizon": np.full(len(pdf), horizon, dtype=np.int32),
                            "y": pd.Series(list(y), dtype=object),
                            "model": cfg["model"], "run_id": run_id})


def is_local_master(master: str) -> bool:
    """Giống `Utils.isLocalMaster` của Spark: "local" hoặc "local[...]"; `local-cluster[...]` KHÔNG phải local."""
    return master == "local" or master.startswith("local[")


def check_distributable(master: str, model_dir: str) -> None:
    """Báo lỗi rõ ràng nếu thư mục model cục bộ sẽ bị `addFile` từ chối (master không phải local)."""
    if is_local_master(master):
        return
    scheme = model_dir.split("://", 1)[0] if "://" in model_dir else None
    if scheme in (None, "file"):
        raise ValueError(f"master {master!r} không phải local: Spark 3.5 không addFile được thư mục cục bộ "
                         f"({model_dir}); hãy đưa model lên HDFS và dùng đường dẫn hdfs://… (vd. hdfs:///models/<run>)")


def predict_windows(df_windows: DataFrame, model_dir: str, batch_size: int = 256, *,
                    timing_accumulators: tuple | None = None) -> DataFrame:
    """Dự báo phân tán: `df_windows` (`WINDOW_SCHEMA`) -> DataFrame `PRED_SCHEMA`, một dòng mỗi cửa sổ.

    `model_dir` chứa model.ts + config.json (Phase 4 `export_checkpoint`), gửi tới worker bằng addFile (xem docstring
    module). `run_id` = tên thư mục model. Không collect dữ liệu về driver.

    `timing_accumulators` (tùy chọn, E5): cặp `(giây_forward, số_lần_forward)` là hai accumulator Spark (hoặc object nào có
    `.add`) do driver tạo MỚI cho mỗi lần chạy; `predict_partition` cộng vào đó qua `on_forward`. Đọc `.value` sau
    khi action kết thúc. Không truyền thì hành vi như cũ.
    """
    sc = df_windows.sparkSession.sparkContext
    check_distributable(sc.master, model_dir)
    sc.addFile(model_dir, recursive=True)
    name = posixpath.basename(model_dir.rstrip("/\\"))

    on_forward = None
    if timing_accumulators is not None:
        sec_acc, calls_acc = timing_accumulators

        def on_forward(seconds: float, calls: int) -> None:
            sec_acc.add(seconds)
            calls_acc.add(calls)

    def run(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
        from pyspark import SparkFiles, TaskContext

        ctx = TaskContext.get()
        path = SparkFiles.get(name)
        if not os.path.isdir(path):        # addFile hỏng vẫn trả đường dẫn; báo rõ thay vì lỗi torch.jit.load khó hiểu
            raise FileNotFoundError(f"worker không thấy thư mục model {name!r} ở {path} (addFile {model_dir} thất bại?)")
        yield from predict_partition(batches, path, batch_size, name, num_threads=ctx.cpus() if ctx else None,
                                     on_forward=on_forward)

    return df_windows.mapInPandas(run, PRED_SCHEMA)
