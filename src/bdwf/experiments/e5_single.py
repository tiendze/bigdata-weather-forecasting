"""Code nhóm viết (không thuộc thuml).

Baseline một tiến trình Python cho E5 (FR-SRV-1, G6): chạy ĐÚNG lõi suy luận của Spark (`bdwf.spark.predict`:
`load_model`, `stack_windows`, `forward_array`) trên cùng thư mục Parquet cửa sổ, nhưng không đi qua Spark.

- `export_windows`: Spark ghi cửa sổ (`WINDOW_SCHEMA`) ra Parquet MỘT lần; cả hai cách (Spark và một tiến trình) đọc
  đúng đầu ra này nên so sánh công bằng. Cần Spark nhưng module import được khi không có pyspark.
- `single_process_predict`: đọc bằng pyarrow theo từng lô (không nạp hết dataset), gom lại thành lô đúng
  `batch_size` (dư từ row group/file trước được chuyển sang lô sau) nên số lần forward = ceil(n / batch_size).

`load_model` có cache theo tiến trình: lần gọi thứ hai trong CÙNG tiến trình cho `load_seconds` ~ 0. Runner E5 cần
mỗi lượt đo chạy ở một tiến trình mới nếu muốn tính cả thời gian nạp model.
"""
from __future__ import annotations

import time
from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
import psutil
import pyarrow as pa
import pyarrow.parquet as pq
import torch

from bdwf.spark.predict import forward_array, load_model, stack_windows

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

_GB = 1024 ** 3
_INPUT_COLUMNS = ["station", "t_start", "x"]


def export_windows(df_windows: DataFrame, path: str | Path) -> None:
    """Spark ghi `df_windows` (`WINDOW_SCHEMA`) thành thư mục Parquet `path` (ghi đè); không collect về driver."""
    df_windows.write.mode("overwrite").parquet(str(path))


def _parquet_files(path: Path) -> list[Path]:
    """Một file .parquet, hoặc các part-*.parquet (thứ tự tên) trong thư mục đầu ra Spark; bỏ _SUCCESS và .crc."""
    if not path.exists():
        raise FileNotFoundError(f"không có đầu vào cửa sổ: {path}")
    if path.is_file():
        return [path]
    files = sorted(f for f in path.iterdir() if f.is_file() and f.name.endswith(".parquet")
                   and not f.name.startswith((".", "_")))
    if not files:
        raise ValueError(f"không thấy file .parquet nào trong {path}")
    return files


def _read_chunks(files: list[Path], batch_size: int):
    """Duyệt file theo thứ tự tên, mỗi file đọc tuần tự bằng iter_batches: bộ nhớ chỉ giữ vài lô một lúc."""
    for f in files:
        for rb in pq.ParquetFile(f).iter_batches(batch_size=batch_size, columns=_INPUT_COLUMNS):
            yield pa.Table.from_batches([rb])


def _predictions_table(table: pa.Table, y: np.ndarray, horizon: int, model_name: str, run_id: str) -> pa.Table:
    """Bảng đúng cột/kiểu `PRED_SCHEMA`: y là list<float32> độ dài horizon*n_channels."""
    n, width = y.shape
    y_col = pa.ListArray.from_arrays(pa.array(np.arange(0, (n + 1) * width, width, dtype=np.int32)),
                                     pa.array(np.ascontiguousarray(y).reshape(-1), pa.float32()))
    t_start = table["t_start"].cast(pa.timestamp("us", tz="UTC"))     # Spark 3.x đọc được micros; INT96 -> ns thì bị từ chối
    return pa.table({"station": table["station"], "t_start": t_start,
                     "horizon": pa.array(np.full(n, horizon, dtype=np.int32)), "y": y_col,
                     "model": pa.array([model_name] * n, pa.string()), "run_id": pa.array([run_id] * n, pa.string())})


def single_process_predict(windows_parquet: str | Path, model_dir: str | Path, batch_size: int, *,
                           out_path: Path | None = None, num_threads: int | None = None) -> dict:
    """Dự báo một tiến trình trên Parquet cửa sổ; trả số đo cho E5.

    `out_path` (một file Parquet): ghi dự báo (cột `PRED_SCHEMA`, cùng giá trị như Spark) từng lô; None thì tính rồi bỏ.
    `num_threads`: đặt `torch.set_num_threads` (ảnh hưởng cả tiến trình). `seconds` gồm nạp model + đọc + forward
    (+ ghi); `latency_ms_per_batch` chỉ tính lời gọi forward; `peak_rss_gb` = RSS lớn nhất lấy mẫu sau mỗi lô.
    """
    if batch_size < 1:
        raise ValueError(f"batch_size phải >= 1, nhận {batch_size}")
    files = _parquet_files(Path(windows_parquet))
    if num_threads:
        torch.set_num_threads(num_threads)
    proc = psutil.Process()
    peak = proc.memory_info().rss
    t0 = time.perf_counter()
    model, cfg = load_model(model_dir)
    load_seconds = time.perf_counter() - t0
    lookback, horizon, n_channels = int(cfg["lookback"]), int(cfg["horizon"]), int(cfg["n_channels"])
    run_id = Path(str(model_dir).rstrip("/\\")).name

    writer = None
    n_windows = n_batches = 0
    forward_seconds = 0.0

    def run_batch(table: pa.Table) -> None:
        nonlocal writer, n_windows, n_batches, forward_seconds, peak
        x = stack_windows(table["x"].to_pandas(), lookback, n_channels)
        t = time.perf_counter()
        y = forward_array(model, x, lookback, n_channels, batch_size)
        forward_seconds += time.perf_counter() - t
        if y.shape[1] != horizon * n_channels:
            raise ValueError(f"model trả {y.shape[1]} giá trị mỗi cửa sổ, config nói horizon*n_channels = "
                             f"{horizon}*{n_channels}")
        if out_path is not None:
            out = _predictions_table(table, y, horizon, cfg["model"], run_id)
            if writer is None:
                Path(out_path).parent.mkdir(parents=True, exist_ok=True)
                writer = pq.ParquetWriter(str(out_path), out.schema)
            writer.write_table(out)
        n_windows += len(table)
        n_batches += 1
        peak = max(peak, proc.memory_info().rss)

    try:
        pending: list[pa.Table] = []                      # phần dư chưa đủ một lô
        pending_n = 0
        for chunk in _read_chunks(files, batch_size):
            pending.append(chunk)
            pending_n += len(chunk)
            if pending_n < batch_size:
                continue
            merged = pa.concat_tables(pending)
            start = 0
            while pending_n - start >= batch_size:
                run_batch(merged.slice(start, batch_size))
                start += batch_size
            rest = merged.slice(start)
            pending, pending_n = ([rest], len(rest)) if len(rest) else ([], 0)
        if pending_n:
            run_batch(pa.concat_tables(pending))
    finally:
        if writer is not None:
            writer.close()
    seconds = time.perf_counter() - t0
    if n_windows == 0:
        raise ValueError(f"không có cửa sổ nào trong {windows_parquet}")
    peak = max(peak, proc.memory_info().rss)
    return {"seconds": seconds, "load_seconds": load_seconds, "n_windows": n_windows,
            "windows_per_s": n_windows / seconds, "n_batches": n_batches,
            "latency_ms_per_batch": forward_seconds / n_batches * 1000, "peak_rss_gb": peak / _GB,
            "torch_num_threads": torch.get_num_threads(), "batch_size": batch_size}
