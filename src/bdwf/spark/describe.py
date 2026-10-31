"""Code nhóm viết (không thuộc thuml).

Thống kê mô tả dataset (FR-PRO-4, Phase 3 Task 7): hồ sơ dữ liệu thô, phân phối khoảng cách giữa hai
quan trắc liên tiếp, độ phủ đặc trưng theo trạm x kênh. Hàm thuần trên DataFrame; mỗi hàm chỉ gom về
driver các bảng tổng hợp nhỏ (theo trạm, theo trạm x năm, theo trạm x kênh), không gom dữ liệu gốc.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from bdwf.spark.features import CHANNELS

STEP_SECONDS = 3 * 3600
# Khóa bin Δt (phút) của `interval_profile`, theo đúng thứ tự: [0,30) [30,60) [60,180) =180 >180.
BINS = ("[0,30)", "[30,60)", "[60,180)", "180", "(180,inf)")


def raw_profile(df_raw: DataFrame, rules: dict) -> dict:
    """Hồ sơ dữ liệu thô (một hay nhiều năm đã đọc bằng `read_raw`).

    - `n_records`, `n_stations`: số dòng và số giá trị `STATION` khác nhau (không đếm file).
    - `records_per_station_year`: [{station, year, n}] sắp theo (station, year); năm lấy từ 4 ký tự đầu
      của `DATE` (chuỗi ISO UTC, đúng nguồn `clean` dùng cho `ts_utc`), không dùng cột `Year` vì Parquet
      và PSV khác kiểu.
    - `n_exact_duplicates`: số dòng - số dòng khác nhau trên mọi cột TRỪ `source_file` (hai file trùng
      nội dung như VMUg / VMUg_ngai-1 vẫn bị tính).
    - `n_multi_record_slots`: số cặp (STATION, DATE) có > 1 bản ghi (gồm cả bản trùng hẳn).
    - `missing_ratio`: theo từng biến trong `rules["variables"]`, tỷ lệ bản ghi có giá trị null hoặc
      chuỗi rỗng (Parquet và PSV đều có thể có hai dạng này).
    """
    variables = rules["variables"]
    aggs = [F.count(F.lit(1)).alias("n"), F.countDistinct("STATION").alias("s")]
    aggs += [F.sum(F.when(F.col(v).isNull() | (F.trim(F.col(v).cast("string")) == ""), 1).otherwise(0)).alias(f"m_{v}")
             for v in variables]
    head = df_raw.agg(*aggs).first()
    n = head["n"]

    cols = [c for c in df_raw.columns if c != "source_file"]
    n_distinct = df_raw.select(*cols).distinct().count()
    multi = df_raw.groupBy("STATION", "DATE").count().where(F.col("count") > 1).count()
    per_year = (df_raw.withColumn("year", F.substring(F.col("DATE").cast("string"), 1, 4).cast("int"))
                .groupBy("STATION", "year").count().orderBy("STATION", "year").collect())
    return {"n_records": n, "n_stations": head["s"],
            "records_per_station_year": [{"station": r["STATION"], "year": r["year"], "n": r["count"]} for r in per_year],
            "n_exact_duplicates": n - n_distinct, "n_multi_record_slots": multi,
            "missing_ratio": {v: (head[f"m_{v}"] / n if n else None) for v in variables}}


def interval_profile(df_curated: DataFrame) -> dict:
    """Phân phối Δt (phút) giữa hai quan trắc liên tiếp của từng trạm, theo bin `BINS`.

    Cần cột `station` và `ts_utc`. Chỉ dùng số học epoch UTC nên không phụ thuộc múi giờ phiên:
    quan trắc "đúng mốc 3 giờ" khi epoch chia hết cho 10800 s (= phút 0, giây 0, giờ UTC chia hết cho 3).
    Quan trắc đầu của trạm không có Δt: không vào histogram nhưng vào `share_on_3h_grid`. Hai quan trắc
    cùng thời điểm (Δt = 0) vào bin "[0,30)". Histogram là số đếm khoảng cách (không phải tỷ lệ).
    Trả về {"by_station": {trạm: {n_obs, hist, share_on_3h_grid}}, "overall": {n_obs, hist, share_on_3h_grid}}.
    """
    w = Window.partitionBy("station").orderBy("t")
    d = (df_curated.select("station", F.col("ts_utc").cast("long").alias("t"))
         .withColumn("dt", F.col("t") - F.lag("t").over(w)))
    cond = {"[0,30)": F.col("dt") < 1800, "[30,60)": (F.col("dt") >= 1800) & (F.col("dt") < 3600),
            "[60,180)": (F.col("dt") >= 3600) & (F.col("dt") < STEP_SECONDS),
            "180": F.col("dt") == STEP_SECONDS, "(180,inf)": F.col("dt") > STEP_SECONDS}
    rows = d.groupBy("station").agg(
        F.count(F.lit(1)).alias("n_obs"),
        F.sum((F.col("t") % STEP_SECONDS == 0).cast("int")).alias("on_grid"),
        *[F.sum(F.when(cond[k], 1).otherwise(0)).alias(f"b{i}") for i, k in enumerate(BINS)]).collect()

    by_station, total_hist, total_n, total_on = {}, dict.fromkeys(BINS, 0), 0, 0
    for r in sorted(rows, key=lambda r: r["station"]):
        hist = {k: r[f"b{i}"] for i, k in enumerate(BINS)}
        by_station[r["station"]] = {"n_obs": r["n_obs"], "hist": hist, "share_on_3h_grid": r["on_grid"] / r["n_obs"]}
        total_n += r["n_obs"]
        total_on += r["on_grid"]
        for k in BINS:
            total_hist[k] += hist[k]
    return {"by_station": by_station,
            "overall": {"n_obs": total_n, "hist": total_hist, "share_on_3h_grid": total_on / total_n if total_n else None}}


def feature_profile(spark: SparkSession, features_path: str) -> list[dict]:
    """Độ phủ theo (trạm, kênh) của `<features_path>/grid` (đầu ra `build_dataset`).

    Mỗi dòng {station, channel, n_steps, share_observed, share_interpolated, share_missing_long}:
    observed = mask 1; interpolated = mask 0 mà giá trị vẫn có (điểm nội suy ngắn); missing_long =
    mask 0 và giá trị null/NaN (khoảng thiếu dài, hoặc hai đầu chuỗi). Ba tỷ lệ cộng lại bằng 1.
    Một lượt gộp qua `stack`; sắp theo trạm rồi thứ tự `CHANNELS`.
    """
    grid = spark.read.parquet(f"{features_path.rstrip('/')}/grid")
    pairs = ", ".join(f"'{c}', cast(`{c}` as double), `mask_{c}`" for c in CHANNELS)
    long = grid.select("station", F.expr(f"stack({len(CHANNELS)}, {pairs}) as (channel, value, m)"))
    obs = F.col("m").cast("int") == 1
    has_value = F.col("value").isNotNull() & ~F.isnan("value")
    rows = long.groupBy("station", "channel").agg(
        F.count(F.lit(1)).alias("n_steps"),
        F.avg(obs.cast("int")).alias("share_observed"),
        F.avg((~obs & has_value).cast("int")).alias("share_interpolated"),
        F.avg((~obs & ~has_value).cast("int")).alias("share_missing_long")).collect()
    order = {c: i for i, c in enumerate(CHANNELS)}
    rows.sort(key=lambda r: (r["station"], order[r["channel"]]))
    return [{"station": r["station"], "channel": r["channel"], "n_steps": r["n_steps"],
             "share_observed": r["share_observed"], "share_interpolated": r["share_interpolated"],
             "share_missing_long": r["share_missing_long"]} for r in rows]
