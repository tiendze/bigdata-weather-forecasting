"""Code nhóm viết (không thuộc thuml).

Job Structured Streaming dự báo theo luồng (FR-SRV-3, X1): đọc message quan trắc từ Kafka (producer
`bdwf.streaming.producer`), giữ 96 mốc gần nhất mỗi trạm bằng `applyInPandasWithState`
(`bdwf.streaming.state.update_station_state`), mỗi mốc mới đủ 96 mốc -> MỘT cửa sổ -> dự báo bằng model TorchScript
(`mapInPandas`, dùng lại lõi suy luận của `bdwf.spark.predict`) -> `foreachBatch` ghi append Parquet vào `--out`
(HDFS, dfs.replication=1) và bản sao cục bộ `--local-copy` (file://, cho dashboard). `y` vẫn ở không gian z-score
(như Phase 6); `x` không ra sink. `processed_at` = time.time() trong Python worker ngay sau forward, cùng đồng hồ
node-1 với `sent_at` của producer.

Chạy master local trong bdwf-tools trên node-1, không phải cụm (R2); master KHÔNG viết cứng (get_spark):

    spark-submit --master local[4] --conf spark.hadoop.dfs.replication=1 --py-files /workspace/dist/bdwf.zip \
        /workspace/src/bdwf/streaming/stream_job.py run \
        --bootstrap localhost:9092 --topic observations --features hdfs:///features/vn_3h \
        --model hdfs:///models/A_h8_l96 --out hdfs:///predictions/stream_<run_id> --trigger 5s
    spark-submit ... stream_job.py compare --stream hdfs:///predictions/stream_<run_id> \
        --batch hdfs:///predictions/A_h8_l96_vn_test

pyspark chỉ import bên trong hàm: test host import được phần thuần.
"""
from __future__ import annotations

import argparse
import json
import os
import posixpath
import re
import sys
import time
from datetime import datetime, timezone
from functools import partial
from typing import TYPE_CHECKING, Iterator

import numpy as np
import pandas as pd

from bdwf.common.channels import CHANNELS
from bdwf.common.results import write_result
from bdwf.spark.predict import check_distributable, forward_array, load_model, stack_windows
from bdwf.streaming.producer import MASKS, MESSAGE_KEYS
from bdwf.streaming.state import STATE_SCHEMA, WINDOW_OUT_SCHEMA, update_station_state

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming import StreamingQuery

_TYPES = {"station": "string", "ts": "bigint", "warmup": "boolean", "sent_at": "double",
          **{c: "double" for c in CHANNELS}, **{m: "int" for m in MASKS}}
MESSAGE_SCHEMA = ", ".join(f"{k} {_TYPES[k]}" for k in MESSAGE_KEYS)
STREAM_PRED_SCHEMA = ("station string, t_start timestamp, ts_last timestamp, horizon int, y array<float>, model string, "
                      "run_id string, sent_at double, warmup boolean, processed_at double, n_dup bigint, n_late bigint")
NOTE = "chạy local trên node-1, không phải cụm (R2)"


# ---------------------------------------------------------------- dựng luồng (dùng chung nguồn Kafka và nguồn file)

def parse_messages(raw: DataFrame) -> DataFrame:
    """Cột `value` (chuỗi JSON của producer) -> station, ts, 8 kênh, sent_at, warmup (cột cần cho state)."""
    from pyspark.sql import functions as F

    m = raw.select(F.from_json(F.col("value"), MESSAGE_SCHEMA).alias("m"))
    return m.select("m.station", "m.ts", *[f"m.{c}" for c in CHANNELS], "m.sent_at", "m.warmup")


def read_kafka(spark: SparkSession, bootstrap: str, topic: str, starting_offsets: str) -> DataFrame:
    """Nguồn Kafka -> DataFrame streaming một cột `value` (chuỗi)."""
    from pyspark.sql import functions as F

    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("subscribe", topic)
           .option("startingOffsets", starting_offsets).option("failOnDataLoss", "false").load())
    return raw.select(F.col("value").cast("string").alias("value"))


def predict_stream(batches: Iterator[pd.DataFrame], model_dir: str, run_id: str,
                   batch_size: int) -> Iterator[pd.DataFrame]:
    """Hàm cho mapInPandas: các batch cửa sổ (`WINDOW_OUT_SCHEMA`) -> các batch `STREAM_PRED_SCHEMA`.

    `model_dir` là đường dẫn cục bộ đã resolve (worker: SparkFiles.get). processed_at = time.time() ngay sau forward
    của batch pandas đó."""
    model, cfg = load_model(model_dir)
    lookback, horizon, n_channels = int(cfg["lookback"]), int(cfg["horizon"]), int(cfg["n_channels"])
    for pdf in batches:
        if len(pdf) == 0:
            continue
        y = forward_array(model, stack_windows(pdf["x"], lookback, n_channels), lookback, n_channels, batch_size)
        processed_at = time.time()
        yield pd.DataFrame({"station": pdf["station"].to_numpy(), "t_start": pdf["t_start"].to_numpy(),
                            "ts_last": pdf["ts_last"].to_numpy(),
                            "horizon": np.full(len(pdf), horizon, dtype=np.int32),
                            "y": pd.Series(list(y), dtype=object), "model": cfg["model"], "run_id": run_id,
                            "sent_at": pdf["sent_at"].to_numpy(), "warmup": pdf["warmup"].to_numpy(),
                            "processed_at": np.full(len(pdf), processed_at),
                            "n_dup": pdf["n_dup"].to_numpy(), "n_late": pdf["n_late"].to_numpy()})


def build_predictions(parsed_df: DataFrame, stats: dict, model_dir: str, run_id: str, batch_size: int,
                      lookback: int) -> DataFrame:
    """DataFrame streaming đã parse -> dự báo `STREAM_PRED_SCHEMA`. Model gửi tới worker như `predict_windows`."""
    from pyspark.sql.streaming.state import GroupStateTimeout

    sc = parsed_df.sparkSession.sparkContext
    check_distributable(sc.master, model_dir)
    sc.addFile(model_dir, recursive=True)
    name = posixpath.basename(model_dir.rstrip("/\\"))
    windows = parsed_df.groupBy("station").applyInPandasWithState(
        partial(update_station_state, stats=stats, lookback=lookback), WINDOW_OUT_SCHEMA, STATE_SCHEMA, "append",
        GroupStateTimeout.NoTimeout)

    def run(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
        import torch
        from pyspark import SparkFiles, TaskContext

        ctx = TaskContext.get()
        if ctx:
            torch.set_num_threads(ctx.cpus())       # như predict_partition: không giành hết lõi của các task khác
        path = SparkFiles.get(name)
        if not os.path.isdir(path):
            raise FileNotFoundError(f"worker không thấy thư mục model {name!r} ở {path} (addFile {model_dir} thất bại?)")
        yield from predict_stream(batches, path, run_id, batch_size)

    return windows.mapInPandas(run, STREAM_PRED_SCHEMA)


def start_stream(preds: DataFrame, out: str, local_copy: str, checkpoint: str, trigger: dict) -> StreamingQuery:
    """foreachBatch: thêm batch_id, persist (mapInPandas chạy MỘT lần), ghi append `out` và `local_copy`, unpersist."""
    from pyspark.sql import functions as F

    def write_batch(df: DataFrame, batch_id: int) -> None:
        df = df.withColumn("batch_id", F.lit(batch_id).cast("bigint")).persist()
        try:
            df.write.mode("append").parquet(out)
            df.write.mode("append").parquet(local_copy)
        finally:
            df.unpersist()

    return (preds.writeStream.foreachBatch(write_batch).trigger(**trigger)
            .option("checkpointLocation", checkpoint).start())


# ---------------------------------------------------------------- log tiến độ và điều kiện dừng (R9)

def progress_listener(log_dir: str, run_name: str):
    """StreamingQueryListener: mỗi onQueryProgress thành một dòng `<log_dir>/progress.jsonl`; sự kiện đầu tiên (batch
    đầu xong hoặc query rảnh) ghi `<log_dir>/started.json` để biết đã có thể chạy producer. Giữ n_batches,
    n_input_rows, last_rows_at (time.time() lúc nhận progress có dòng vào) cho `wait_until_stop`."""
    from pyspark.sql.streaming import StreamingQueryListener

    old = [n for n in ("started.json", "progress.jsonl") if os.path.exists(os.path.join(log_dir, n))]
    if old:
        raise FileExistsError(f"{log_dir} đã có {old} của lần chạy trước: dùng --out (hoặc --log-dir) MỚI cho mỗi lần "
                              f"chạy (dùng lại sẽ resume checkpoint cũ và báo producer chạy quá sớm)")
    os.makedirs(log_dir, exist_ok=True)

    class ProgressLog(StreamingQueryListener):
        def __init__(self):
            self.n_batches = self.n_input_rows = 0
            self.last_rows_at = self.last_batch_id = None
            self._started = False

        def _mark_started(self):
            if not self._started:
                self._started = True
                now = time.time()
                with open(os.path.join(log_dir, "started.json"), "w", encoding="utf-8") as f:
                    json.dump({"run_name": run_name, "started_at": now,
                               "started_at_utc": datetime.fromtimestamp(now, timezone.utc).isoformat()}, f)

        def onQueryStarted(self, event):
            pass

        def onQueryProgress(self, event):
            p = event.progress
            with open(os.path.join(log_dir, "progress.jsonl"), "a", encoding="utf-8") as f:
                f.write(json.dumps(json.loads(p.json)) + "\n")
            self.n_batches += 1
            self.n_input_rows += p.numInputRows
            self.last_batch_id = p.batchId
            if p.numInputRows > 0:
                self.last_rows_at = time.time()
            self._mark_started()

        def onQueryIdle(self, event):
            self._mark_started()

        def onQueryTerminated(self, event):
            pass

    return ProgressLog()


def wait_until_stop(query, tracker, idle_stop: float, max_seconds: float) -> str:
    """Chờ tới khi query kết thúc ("terminated"), quá `max_seconds` ("max_seconds", 0 = không giới hạn) hoặc đã nhận
    ít nhất một dòng và `idle_stop` giây liên tục không có dữ liệu chờ ("idle"). R20: trong lúc một batch có dữ liệu
    đang chạy không có sự kiện progress nào tới, nên idle tính từ max(last_rows_at, lần cuối query.status báo
    isDataAvailable), không chỉ từ progress cuối có dòng."""
    t0 = time.time()
    busy_at = None
    while not query.awaitTermination(1):
        now = time.time()
        if max_seconds and now - t0 >= max_seconds:
            return "max_seconds"
        if query.status.get("isDataAvailable"):
            busy_at = now
        if tracker.last_rows_at is not None and now - max(tracker.last_rows_at, busy_at or 0.0) >= idle_stop:
            return "idle"
    return "terminated"


def drain_listener(query, listener, timeout: float = 10.0) -> None:
    """Sự kiện listener tới bất đồng bộ: sau khi dừng, chờ (tối đa `timeout` giây) tới khi listener đã thấy progress
    của batch cuối mà query báo, để số đếm trong stream_run không thiếu batch cuối."""
    last = query.lastProgress
    deadline = time.time() + timeout
    while last is not None and listener.last_batch_id != last["batchId"] and time.time() < deadline:
        time.sleep(0.2)


# ---------------------------------------------------------------- kiểm trước khi chạy và đối chiếu

def check_inputs(cfg: dict, meta: dict, stats: dict) -> None:
    """Model theo trạm (role A/B, 8 kênh; Proposed không hợp state theo trạm, R5), cùng bản dữ liệu, đủ stats."""
    if cfg.get("role") not in ("A", "B"):
        raise ValueError(f"model role {cfg.get('role')!r}: streaming giữ state theo trạm, chỉ dùng model A hoặc B")
    if int(cfg.get("n_channels", 0)) != len(CHANNELS):
        raise ValueError(f"model n_channels = {cfg.get('n_channels')}, cần {len(CHANNELS)} (một trạm)")
    if meta.get("git_commit") != cfg.get("data_meta_commit"):
        raise ValueError(f"commit dữ liệu không khớp: meta.json git_commit = {meta.get('git_commit')!r}, "
                         f"config.json data_meta_commit = {cfg.get('data_meta_commit')!r}")
    missing = [f"{s}__{c}" for s in meta["stations"] for c in CHANNELS if f"{s}__{c}" not in stats]
    if missing:
        raise ValueError(f"stats.json thiếu {len(missing)} cột, ví dụ {missing[:3]}")


def compare_stream(spark: SparkSession, stream: str, batch: str, atol: float) -> dict:
    """Join (station, t_start) dự báo streaming với dự báo batch Phase 6; max |y_stream - y_batch| tính bằng Spark,
    chỉ collect vài con số tổng hợp. Lệch độ dài y, horizon hoặc run_id đều là không đạt."""
    from pyspark.sql import functions as F

    s = spark.read.parquet(stream).select("station", "t_start", F.col("y").alias("ys"),
                                          F.col("horizon").alias("hs"), F.col("run_id").alias("rs"))
    b = spark.read.parquet(batch).select("station", "t_start", F.col("y").alias("yb"),
                                         F.col("horizon").alias("hb"), F.col("run_id").alias("rb"))
    diff = F.array_max(F.zip_with("ys", "yb", lambda p, q: F.abs(p.cast("double") - q.cast("double"))))
    bad = (F.col("hs") != F.col("hb")) | (F.col("rs") != F.col("rb")) | (F.size("ys") != F.size("yb"))
    agg = s.join(b, ["station", "t_start"]).agg(F.count(F.lit(1)).alias("n_joined"), F.max(diff).alias("max_abs_diff"),
                                                 F.sum(bad.cast("int")).alias("n_mismatch")).first()
    n_stream = s.count()
    n_joined, worst, n_mismatch = int(agg.n_joined), agg.max_abs_diff, int(agg.n_mismatch or 0)
    passed = n_joined > 0 and worst is not None and worst <= atol and n_mismatch == 0
    return {"n_stream": n_stream, "n_joined": n_joined, "n_unmatched": n_stream - n_joined, "max_abs_diff": worst,
            "n_mismatch": n_mismatch, "atol": atol, "passed": passed}


# ---------------------------------------------------------------- CLI

def qualify_path(spark: SparkSession, path: str) -> str:
    """Đường dẫn đầy đủ scheme + authority theo Hadoop FileSystem.makeQualified: "hdfs:///x" ->
    "hdfs://<namenode>:8020/x", không scheme -> theo fs.defaultFS. Cần cho checkpointLocation: streaming dùng Hadoop
    FileContext, vốn báo "Uri without authority" với "hdfs:///…" (FileSystem/spark.read thì tự điền)."""
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).makeQualified(p).toString()


def parse_trigger(value: str) -> str:
    """"5s" -> "5 seconds" (Spark nhận "5 seconds"); giá trị khác giữ nguyên."""
    m = re.fullmatch(r"(\d+)\s*s", value.strip())
    return f"{m.group(1)} seconds" if m else value


def local_uri(path: str) -> str:
    """Đường dẫn cục bộ -> file:///… tuyệt đối (fs.defaultFS trong container là HDFS); đã có scheme thì giữ nguyên."""
    return path if "://" in path else "file://" + os.path.abspath(path)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Dự báo streaming (Kafka + Structured Streaming + TorchScript), X1")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="chạy job streaming")
    r.add_argument("--bootstrap", required=True, help="ví dụ localhost:9092")
    r.add_argument("--topic", required=True, help="ví dụ observations")
    r.add_argument("--features", required=True, help="ví dụ hdfs:///features/vn_3h (stats.json, meta.json)")
    r.add_argument("--model", required=True, help="ví dụ hdfs:///models/A_h8_l96")
    r.add_argument("--out", required=True, help="ví dụ hdfs:///predictions/stream_<run_id>")
    r.add_argument("--trigger", type=parse_trigger, default="5 seconds")
    r.add_argument("--checkpoint", default=None, help="mặc định <out>_checkpoint")
    r.add_argument("--local-copy", default=None, help="mặc định logs/stream/<run_name>/predictions")
    r.add_argument("--log-dir", default=None, help="mặc định logs/stream/<run_name>")
    r.add_argument("--starting-offsets", default="latest")
    r.add_argument("--batch-size", type=int, default=256)
    r.add_argument("--shuffle-partitions", type=int, default=4)
    r.add_argument("--idle-stop", type=float, default=30.0, help="giây liên tục không có dòng vào thì dừng")
    r.add_argument("--max-seconds", type=float, default=0.0, help="0 = không giới hạn")
    c = sub.add_parser("compare", help="đối chiếu dự báo streaming với dự báo batch Phase 6 (R10)")
    c.add_argument("--stream", required=True)
    c.add_argument("--batch", required=True, help="ví dụ hdfs:///predictions/A_h8_l96_vn_test")
    c.add_argument("--atol", type=float, default=1e-5)
    a = p.parse_args(argv)
    if a.cmd == "run":
        a.out = a.out.rstrip("/")
        a.run_name = posixpath.basename(a.out)
        a.checkpoint = a.checkpoint or f"{a.out}_checkpoint"
        a.log_dir = a.log_dir or f"logs/stream/{a.run_name}"
        a.local_copy = a.local_copy or f"{a.log_dir}/predictions"
    return a


def run(a: argparse.Namespace) -> dict:
    from bdwf.spark.jobs.predict_job import read_json
    from bdwf.spark.session import get_spark

    spark = get_spark("p7_stream")
    spark.conf.set("spark.sql.session.timeZone", "UTC")                       # t_start/ts_last là UTC
    spark.conf.set("spark.sql.shuffle.partitions", str(a.shuffle_partitions))  # phải đặt trước lần chạy đầu của query
    spark._jsc.hadoopConfiguration().set("dfs.replication", "1")             # /predictions: nhân bản 1
    feat, model = a.features.rstrip("/"), a.model.rstrip("/")
    meta, stats = read_json(spark, f"{feat}/meta.json"), read_json(spark, f"{feat}/stats.json")
    cfg = read_json(spark, f"{model}/config.json")
    check_inputs(cfg, meta, stats)
    lookback, horizon = int(cfg["lookback"]), int(cfg["horizon"])
    run_id = posixpath.basename(model)
    listener = progress_listener(a.log_dir, a.run_name)                     # fail sớm nếu log-dir của lần chạy cũ
    out_q, checkpoint_q = qualify_path(spark, a.out), qualify_path(spark, a.checkpoint)

    parsed = parse_messages(read_kafka(spark, a.bootstrap, a.topic, a.starting_offsets))
    preds = build_predictions(parsed, stats, model, run_id, a.batch_size, lookback)
    spark.streams.addListener(listener)
    t0 = time.time()
    query = start_stream(preds, out_q, local_uri(a.local_copy), checkpoint_q, {"processingTime": a.trigger})
    try:
        stop_reason = wait_until_stop(query, listener, a.idle_stop, a.max_seconds)
    except KeyboardInterrupt:
        stop_reason = "interrupted"
    finally:
        query.stop()
    seconds = time.time() - t0
    drain_listener(query, listener)
    spark.streams.removeListener(listener)
    n_predictions = spark.read.parquet(out_q).count() if query.lastProgress is not None else 0   # chưa batch nào: chưa có --out

    config = {"bootstrap": a.bootstrap, "topic": a.topic, "features": a.features, "model": a.model, "out": a.out,
              "checkpoint": a.checkpoint, "checkpoint_qualified": checkpoint_q, "out_qualified": out_q,
              "local_copy": a.local_copy, "trigger": a.trigger,
              "starting_offsets": a.starting_offsets, "shuffle_partitions": a.shuffle_partitions,
              "batch_size": a.batch_size, "spark_master": spark.sparkContext.master,
              "session_timezone": spark.conf.get("spark.sql.session.timeZone"), "run_name": a.run_name,
              "run_id": run_id, "lookback": lookback, "horizon": horizon, "idle_stop": a.idle_stop,
              "max_seconds": a.max_seconds, "note": NOTE}
    metrics = {"n_batches": listener.n_batches, "n_input_rows": listener.n_input_rows, "n_predictions": n_predictions,
               "seconds": seconds, "stop_reason": stop_reason,
               "progress_log": os.path.join(a.log_dir, "progress.jsonl")}
    print(f"đã ghi {write_result('stream_run', config, metrics)}")
    return metrics


def compare(a: argparse.Namespace) -> dict:
    from bdwf.spark.session import get_spark

    spark = get_spark("p7_stream_check")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    res = compare_stream(spark, a.stream, a.batch, a.atol)
    path = write_result("stream_check", {"stream": a.stream, "batch": a.batch, "atol": a.atol}, res)
    print(json.dumps(res, ensure_ascii=False))
    print(f"đã ghi {path}")
    return res


def main(argv: list[str] | None = None) -> dict:
    a = parse_args(argv)
    return run(a) if a.cmd == "run" else compare(a)


if __name__ == "__main__":
    if main().get("passed") is False:
        sys.exit(1)
