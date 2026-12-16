"""Code nhóm viết (không thuộc thuml).

E7b: dự báo theo luồng cho TOÀN MẠNG trạm bằng Main Proposed (P-V5, Spatial Factorized iTransformer), TorchScript CPU.
Kafka (producer của E7a, mỗi bản tin một trạm) -> ghép trạm theo mốc + cửa sổ 96 mốc (`bdwf.streaming.network_state`)
-> [B, 96, 176] -> mô hình -> [B, 8, 176] -> sink. Dùng lại nguồn Kafka, log tiến độ và điều kiện dừng của E7a
(`bdwf.streaming.stream_job`), lõi suy luận của Phase 6 và phép kiểm metadata của E5b.

Hai bản ghi của mỗi micro-batch, đều GHI ĐÈ theo batch_id nên chạy lại một batch sau sự cố không tạo dự báo trùng:
- `--out`/batch_id=<N>/: một dòng mỗi cửa sổ mạng, `y` = 8 x 176 phẳng theo hàng, thang z-score.
- `--local-copy`/part-<N>.parquet: một dòng mỗi (cửa sổ, trạm), cùng lược đồ sink E7a nên dashboard đọc được ngay.

Khôi phục: chạy lại với cùng --out, --checkpoint, --local-copy và một --log-dir mới.

Chạy trong bdwf-tools trên node-1 (thường gọi qua `python -m bdwf.experiments.e7b_stream`):

    spark-submit --master local[4] --conf spark.task.cpus=2 --conf spark.hadoop.dfs.replication=1 \
        src/bdwf/streaming/network_stream_job.py --bootstrap localhost:9092 --topic observations \
        --features file:///workspace/data/vn_3h --model file:///workspace/checkpoints/P-V5_h8_l96 \
        --out hdfs:///predictions/e7b/<tên> --checkpoint file:///e2/e7b/<tên>/checkpoint
"""
from __future__ import annotations

import argparse
import os
import posixpath
import time
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Iterator

import numpy as np
import pandas as pd

from bdwf.common.channels import CHANNELS
from bdwf.common.results import write_result
from bdwf.spark.predict import check_distributable, forward_array, load_model, stack_windows
from bdwf.streaming.network_state import COUNTERS, NETWORK_STATE_SCHEMA, NETWORK_WINDOW_SCHEMA, update_network_state
from bdwf.streaming.stream_job import (MESSAGE_SCHEMA, NOTE, drain_listener, parse_trigger, progress_listener,
                                       qualify_path, read_kafka, wait_until_stop)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
    from pyspark.sql.streaming import StreamingQuery

NETWORK_PRED_SCHEMA = ("t_start timestamp, ts_last timestamp, horizon int, y array<float>, model string, run_id string, "
                       "sent_at double, warmup boolean, processed_at double, n_missing_stations int, "
                       + ", ".join(f"{c} bigint" for c in COUNTERS))
PRED_COLUMNS = [field.strip().split()[0] for field in NETWORK_PRED_SCHEMA.split(",")]


def parse_network_messages(raw: DataFrame) -> DataFrame:
    """Cột `value` (JSON của producer) -> network, station, ts, 8 kênh, sent_at, warmup. Giá trị có mask = 0 thành null:
    lưới phát lại đã nội suy sẵn các ô đó bằng quan trắc của mốc SAU. Bản tin hỏng (thiếu trạm/ts/sent_at) bị bỏ."""
    from pyspark.sql import functions as F

    m = raw.select(F.from_json(F.col("value"), MESSAGE_SCHEMA).alias("m")).select("m.*")
    values = [F.when(F.col(f"mask_{c}") == 1, F.col(c)).alias(c) for c in CHANNELS]
    return (m.dropna(subset=["station", "ts", "sent_at"])
            .select(F.lit("network").alias("network"), "station", "ts", *values, "sent_at",
                    F.coalesce("warmup", F.lit(False)).alias("warmup")))


def predict_network(batches: Iterator[pd.DataFrame], model_dir: str, run_id: str, batch_size: int) -> Iterator[pd.DataFrame]:
    """Hàm cho mapInPandas: cửa sổ mạng -> `NETWORK_PRED_SCHEMA`; processed_at gắn ngay sau forward (như E7a)."""
    model, cfg = load_model(model_dir)                  # chạy cả với batch rỗng: mô hình nạp xong trong lúc warm-up
    lookback, horizon, width = int(cfg["lookback"]), int(cfg["horizon"]), int(cfg["n_channels"])
    for pdf in batches:
        if len(pdf) == 0:
            continue
        y = forward_array(model, stack_windows(pdf["x"], lookback, width), lookback, width, batch_size)
        if y.shape[1] != horizon * width:
            raise ValueError(f"mô hình trả {y.shape[1]} giá trị mỗi cửa sổ, cần {horizon}*{width}")
        yield pdf.assign(horizon=np.int32(horizon), y=pd.Series(list(y), index=pdf.index, dtype=object),
                         model=cfg["model"], run_id=run_id, processed_at=time.time())[PRED_COLUMNS]


def build_network_predictions(parsed: DataFrame, stations: list[str], stats: dict, model_dir: str, run_id: str, *,
                              lookback: int, timeout_s: float, batch_size: int = 16) -> DataFrame:
    """Bản tin đã parse -> dự báo toàn mạng `NETWORK_PRED_SCHEMA`."""
    from pyspark.sql.streaming.state import GroupStateTimeout

    sc = parsed.sparkSession.sparkContext
    check_distributable(sc.master, model_dir)
    sc.addFile(model_dir, recursive=True)
    name = posixpath.basename(model_dir.rstrip("/\\"))
    update = partial(update_network_state, stations=stations, stats=stats, lookback=lookback,
                     timeout_ms=int(timeout_s * 1000))
    windows = parsed.groupBy("network").applyInPandasWithState(
        update, NETWORK_WINDOW_SCHEMA, NETWORK_STATE_SCHEMA, "append", GroupStateTimeout.ProcessingTimeTimeout)

    def run(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
        import torch
        from pyspark import SparkFiles, TaskContext

        torch.set_num_threads(TaskContext.get().cpus())                        # = spark.task.cpus
        yield from predict_network(batches, SparkFiles.get(name), run_id, batch_size)

    return windows.mapInPandas(run, NETWORK_PRED_SCHEMA)


def station_rows(network: pd.DataFrame, stations: list[str], batch_id: int) -> pd.DataFrame:
    """Dự báo toàn mạng -> một dòng mỗi (cửa sổ, trạm); `y` = (horizon, 8) phẳng theo hàng như sink E7a."""
    s, k = len(stations), len(CHANNELS)
    y = np.stack(network["y"].to_numpy()).astype(np.float32).reshape(len(network), -1, s, k).transpose(0, 2, 1, 3)
    rows = network.drop(columns="y").loc[network.index.repeat(s)].reset_index(drop=True)
    return rows.assign(station=stations * len(network), batch_id=batch_id,
                       y=pd.Series(list(y.reshape(len(rows), -1)), dtype=object))


def write_station_file(rows: pd.DataFrame, folder: str, batch_id: int) -> None:
    """Một file mỗi micro-batch, thay thế nguyên tử: dashboard không đọc phải file dở, chạy lại batch không nhân đôi."""
    path = Path(folder) / f"part-{batch_id:06d}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    rows.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def start_network_stream(preds: DataFrame, out: str, local_copy: str, checkpoint: str, trigger: dict,
                         stations: list[str]) -> StreamingQuery:
    """foreachBatch ghi đè theo batch_id; Spark chạy lại đúng batch dở dang (cùng offset, cùng state) sau khi khôi phục."""
    def write_batch(df: DataFrame, batch_id: int) -> None:
        df = df.persist()                                                       # mapInPandas chạy một lần
        try:
            if df.count() == 0:                                                 # count vẫn chạy để Spark lưu state
                return
            df.write.mode("overwrite").parquet(f"{out}/batch_id={batch_id}")
            # toPandas chỉ trên một micro-batch dự báo (tối đa vài trăm dòng), không phải tập dữ liệu lớn
            write_station_file(station_rows(df.toPandas(), stations, batch_id), local_copy, batch_id)
        finally:
            df.unpersist()

    return (preds.writeStream.foreachBatch(write_batch).trigger(**trigger)
            .option("checkpointLocation", checkpoint).start())


def path_exists(spark, path: str) -> bool:
    p = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="E7b: dự báo streaming toàn mạng trạm bằng Main Proposed")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="observations")
    p.add_argument("--features", default="file:///workspace/data/vn_3h", help="thư mục có meta.json và stats.json")
    p.add_argument("--model", default="file:///workspace/checkpoints/P-V5_h8_l96", help="thư mục model.ts + config.json")
    p.add_argument("--out", required=True, help="ví dụ hdfs:///predictions/e7b/<tên>")
    p.add_argument("--checkpoint", required=True, help="ví dụ file:///e2/e7b/<tên>/checkpoint")
    p.add_argument("--log-dir", default=None, help="mặc định logs/stream/<tên>; phải MỚI ở mỗi lần khởi động")
    p.add_argument("--local-copy", default=None, help="thư mục cục bộ, mặc định <log-dir>/predictions")
    p.add_argument("--trigger", type=parse_trigger, default="5 seconds")
    p.add_argument("--step-timeout", type=float, default=15.0, help="giây chờ tối đa các trạm còn thiếu của một mốc")
    p.add_argument("--batch-size", type=int, default=16)
    p.add_argument("--starting-offsets", default="latest", help="chỉ dùng khi chưa có checkpoint")
    p.add_argument("--idle-stop", type=float, default=60.0, help="giây không có bản tin mới thì dừng; > step-timeout")
    p.add_argument("--max-seconds", type=float, default=0.0, help="0 = không giới hạn")
    a = p.parse_args(argv)
    if a.idle_stop <= a.step_timeout:
        p.error("--idle-stop phải lớn hơn --step-timeout, nếu không mốc thiếu trạm cuối cùng sẽ không được chốt")
    a.out = a.out.rstrip("/")
    a.run_name = posixpath.basename(a.out)
    a.log_dir = a.log_dir or f"logs/stream/{a.run_name}"
    a.local_copy = a.local_copy or f"{a.log_dir}/predictions"
    return a


def main(argv: list[str] | None = None) -> dict:
    from bdwf.experiments.e5b_inference import validate_inputs
    from bdwf.spark.jobs.predict_job import read_json
    from bdwf.spark.session import get_spark

    a = parse_args(argv)
    spark = get_spark("e7b_network_stream")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "1")                        # một khóa state: một partition
    spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "256")      # một cửa sổ ~68 KB, như E5b
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    feat, model = a.features.rstrip("/"), a.model.rstrip("/")
    meta, stats = read_json(spark, f"{feat}/meta.json"), read_json(spark, f"{feat}/stats.json")
    cfg = read_json(spark, f"{model}/config.json")
    stations = validate_inputs(meta, cfg, stats)       # thứ tự trạm/kênh, z-score, bản dữ liệu khớp checkpoint
    out, checkpoint = qualify_path(spark, a.out), qualify_path(spark, a.checkpoint)
    resumed = path_exists(spark, f"{checkpoint}/offsets")
    if not resumed and path_exists(spark, out):
        raise FileExistsError(f"{a.out} đã có dữ liệu nhưng {a.checkpoint} chưa có checkpoint: chọn --out mới, "
                              f"nếu không batch_id đếm lại từ 0 sẽ trộn hai lần chạy")
    listener = progress_listener(a.log_dir, a.run_name)

    preds = build_network_predictions(
        parse_network_messages(read_kafka(spark, a.bootstrap, a.topic, a.starting_offsets)), stations, stats, model,
        posixpath.basename(model), lookback=int(cfg["lookback"]), timeout_s=a.step_timeout, batch_size=a.batch_size)
    spark.streams.addListener(listener)
    t0 = time.time()
    query = start_network_stream(preds, out, a.local_copy, checkpoint, {"processingTime": a.trigger}, stations)
    try:
        stop_reason = wait_until_stop(query, listener, a.idle_stop, a.max_seconds)
    except KeyboardInterrupt:
        stop_reason = "interrupted"
    finally:
        query.stop()
    seconds = time.time() - t0
    drain_listener(query, listener)
    spark.streams.removeListener(listener)

    ts = spark.read.parquet(out).select("ts_last") if path_exists(spark, out) else None
    n_predictions = ts.count() if ts else 0
    config = {"bootstrap": a.bootstrap, "topic": a.topic, "features": a.features, "model": a.model,
              "model_run_id": cfg.get("run_id"), "role": cfg["role"], "n_stations": len(stations),
              "lookback": cfg["lookback"], "horizon": cfg["horizon"], "out": out, "checkpoint": checkpoint,
              "local_copy": a.local_copy, "trigger": a.trigger, "step_timeout_s": a.step_timeout,
              "batch_size": a.batch_size, "spark_master": spark.sparkContext.master,
              "spark_task_cpus": spark.sparkContext.getConf().get("spark.task.cpus", "1"),
              "idle_stop": a.idle_stop, "max_seconds": a.max_seconds, "run_name": a.run_name, "note": NOTE}
    metrics = {"resumed": resumed, "stop_reason": stop_reason, "seconds": seconds, "n_batches": listener.n_batches,
               "n_input_rows": listener.n_input_rows, "n_predictions": n_predictions,
               "n_duplicate_predictions": n_predictions - ts.distinct().count() if ts else 0,
               "progress_log": os.path.join(a.log_dir, "progress.jsonl")}
    print(f"đã ghi {write_result('E7b_run', config, metrics)}")
    return metrics


if __name__ == "__main__":
    main()
