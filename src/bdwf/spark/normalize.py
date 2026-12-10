"""Code nhóm viết (không thuộc thuml).

Thống kê z-score (mean, std) theo (trạm, kênh), chỉ tính trên split train và chỉ trên điểm quan sát
thật (`mask_<kênh>` = 1) để val/test và giá trị nội suy không rò rỉ vào chuẩn hóa (FR-PRO-2, so sánh
công bằng CLAUDE.md §3). Hàm thuần trên DataFrame; bảng kết quả nhỏ (trạm x kênh).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Row
from pyspark.sql import functions as F

from bdwf.common.splits import SPLITS, SplitRanges
from bdwf.spark.fill import _epoch


def compute_train_stats(df_features: DataFrame, channels: list[str], split: str | None = "train", *,
                        splits: SplitRanges | None = None) -> DataFrame:
    """`station, channel, mean, std, n, std_was_zero` cho mọi (trạm có trong `df_features`) x `channels`.

    Chỉ đếm dòng có `mask_<kênh>` = 1 và giá trị khác null, và (nếu `split` không phải None) có `ts`
    trong khoảng của `splits` (mặc định `SPLITS`, gồm cả hai đầu, theo UTC).
    `split=None`: không lọc thời gian (dự phòng cho trạm không có dòng train). `std` = độ lệch chuẩn
    tổng thể (stddev_pop, như StandardScaler của thuml); `std` null hoặc 0 -> `std` = 1.0 và
    `std_was_zero` = true. Cặp (trạm, kênh) không có điểm nào được đếm vẫn có dòng:
    `mean` = 0.0 (giá trị trung tính, không phải số đo), `std` = 1.0, `n` = 0, `std_was_zero` = true;
    `n` = 0 báo hiệu "không có dữ liệu" (z-score của kênh thiếu hoàn toàn vô nghĩa vì mask của nó là 0).
    """
    # stack(): mỗi dòng (station, ts) -> một dòng cho mỗi kênh (channel, value, mask).
    pairs = ", ".join(f"'{c}', cast(`{c}` as double), `mask_{c}`" for c in channels)
    long = df_features.select(
        "station", "ts", F.expr(f"stack({len(channels)}, {pairs}) as (channel, value, m)"))

    counted = long.where((F.col("m") == 1) & F.col("value").isNotNull())
    if split is not None:
        start, end = (SPLITS if splits is None else splits)[split]
        ts = F.col("ts").cast("long")
        counted = counted.where((ts >= F.lit(_epoch(start))) & (ts <= F.lit(_epoch(end))))

    agg = counted.groupBy("station", "channel").agg(
        F.avg("value").alias("_mean"), F.stddev_pop("value").alias("_std"), F.count(F.lit(1)).alias("_n"))

    spark = df_features.sparkSession
    wanted = (df_features.select("station").distinct()
              .crossJoin(spark.createDataFrame([(c,) for c in channels], "channel string")))
    joined = wanted.join(agg, on=["station", "channel"], how="left")
    zero = F.col("_std").isNull() | (F.col("_std") == 0)
    return joined.select(
        "station", "channel",
        F.coalesce(F.col("_mean"), F.lit(0.0)).alias("mean"),
        F.when(zero, F.lit(1.0)).otherwise(F.col("_std")).alias("std"),
        F.coalesce(F.col("_n"), F.lit(0)).alias("n"),
        (zero).alias("std_was_zero"))


def stats_to_json(stats_rows: list[Row]) -> dict:
    """{"<station>__<channel>": {"mean", "std", "n", "std_was_zero"}} bằng kiểu Python thuần (json.dumps được)."""
    return {f"{r['station']}__{r['channel']}": {"mean": float(r["mean"]), "std": float(r["std"]),
                                               "n": int(r["n"]), "std_was_zero": bool(r["std_was_zero"])}
            for r in stats_rows}
