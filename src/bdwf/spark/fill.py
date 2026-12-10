"""Code nhóm viết (không thuộc thuml).

Lưới đầy đủ, lọc trạm theo độ phủ, nội suy khoảng thiếu ngắn và mask (FR-PRO-2, PD-7). Luật cứng:
chỉ nội suy tuyến tính khoảng thiếu ngắn (<= max_gap mốc) nằm giữa hai giá trị thật của cùng trạm;
khoảng dài và hai đầu chuỗi giữ null, `mask_<cột>` = 0 để loss bỏ qua. Hàm thuần trên DataFrame.
"""
from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from bdwf.common.splits import STEP_HOURS


def _epoch(text: str) -> int:
    """"YYYY-MM-DD HH:MM" (UTC) -> epoch giây, không phụ thuộc múi giờ phiên Spark."""
    return int(datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp())


def complete_grid(df_grid: DataFrame, start: str, end: str, step_hours: int = 3) -> DataFrame:
    """Mọi (station, ts) với ts từ `start` đến `end` (gồm cả hai đầu, bước `step_hours`, chuỗi UTC).

    Trạm lấy từ chính `df_grid`; dòng thiếu có biến null nhưng vẫn giữ `country` của trạm. Dòng đầu
    vào ngoài [start, end] bị bỏ. Số dòng = số trạm x số mốc. Cột và thứ tự cột như đầu vào.
    """
    spark = df_grid.sparkSession
    axis = (spark.range(1)
            .select(F.explode(F.sequence(F.lit(_epoch(start)), F.lit(_epoch(end)),
                                         F.lit(step_hours * 3600))).alias("_e"))
            .select(F.timestamp_seconds("_e").alias("ts")))
    stations = df_grid.groupBy("station").agg(F.min("country").alias("country"))
    values = df_grid.drop("country")
    return (stations.crossJoin(axis)
            .join(values, on=["station", "ts"], how="left")
            .select(*df_grid.columns))


def station_coverage(df_grid: DataFrame) -> DataFrame:
    """`station, coverage` = (số dòng có `temperature` khác null) / (số dòng của trạm).

    Giả định `df_grid` là kết quả `complete_grid` (mỗi trạm đủ mọi mốc), nên mẫu số là số mốc của lưới.
    """
    return df_grid.groupBy("station").agg(
        (F.count("temperature") / F.count(F.lit(1))).alias("coverage"))


def filter_stations(df_grid: DataFrame, min_coverage: float = 0.8) -> tuple[DataFrame, DataFrame]:
    """(df chỉ còn trạm đạt, bảng coverage của mọi trạm kèm cột boolean `kept`).

    `kept` = coverage >= min_coverage, gồm cả dấu bằng (đúng 0.8 vẫn giữ). Không cần sai số: n/m là
    phép chia double làm tròn đúng, nên 8/10 bằng đúng literal 0.8 (có test 8/10, 799/1000, 800/1000).
    """
    cov = station_coverage(df_grid).withColumn(
        "kept", F.col("coverage") >= F.lit(min_coverage))
    kept = df_grid.join(cov.where("kept").select("station"), on="station", how="left_semi")
    return kept, cov


def interpolate_short_gaps(df: DataFrame, cols: list[str], max_gap: int = 2,
                           step_hours: int = STEP_HOURS, *, group: Column | None = None) -> DataFrame:
    """Thêm `mask_<col>` và nội suy tuyến tính khoảng null ngắn cho từng cột trong `cols`.

    Giả định `df` là lưới đầy đủ (`complete_grid`): các dòng liên tiếp của một trạm cách nhau
    `step_hours`. `mask_<col>` = 1 nếu giá trị gốc khác null, ngược lại 0 (điểm nội suy cũng là 0).
    Một ô null được điền khi cả hai giá trị thật gần nhất của CÙNG trạm (trước và sau) đều có và số
    mốc thiếu giữa chúng, (ts_sau - ts_trước)/bước - 1, <= `max_gap`. Hai đầu chuỗi và khoảng dài
    hơn giữ null. Nếu có `group`, chỉ dùng các giá trị trong cùng nhóm của trạm.
    Đầu ra: các cột đầu vào (cùng thứ tự) rồi các mask theo thứ tự `cols`.
    """
    step = step_hours * 3600
    # Cả hai cửa sổ dùng frame (unboundedPreceding, currentRow): Spark tính tăng dần O(n) mỗi trạm.
    # "Giá trị thật kế tiếp" lấy bằng cửa sổ NGƯỢC (ts giảm dần) + last(ignorenulls): trong frame
    # gồm các dòng có ts >= ts hiện tại, giá trị khác null cuối cùng chính là giá trị gần nhất phía sau.
    # (Frame (currentRow, unboundedFollowing) với first(ignorenulls) tính lại từng dòng: O(n^2).)
    partition = Window.partitionBy("station") if group is None else Window.partitionBy("station", group)
    w_prev = (partition.orderBy("ts")
              .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    w_next = (partition.orderBy(F.col("ts").desc())
              .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    epoch = F.col("ts").cast("long")

    filled = {}
    for c in cols:
        v = F.col(c)
        t_real = F.when(v.isNotNull(), epoch)
        prev_v, prev_t = F.last(v, ignorenulls=True).over(w_prev), F.last(t_real, ignorenulls=True).over(w_prev)
        next_v, next_t = F.last(v, ignorenulls=True).over(w_next), F.last(t_real, ignorenulls=True).over(w_next)
        missing = (next_t - prev_t) / F.lit(step) - 1               # null nếu thiếu một đầu
        linear = prev_v + (next_v - prev_v) * (epoch - prev_t) / (next_t - prev_t)
        filled[c] = F.when(v.isNotNull(), v).when(missing <= max_gap, linear)   # missing null -> không điền
    # Một select duy nhất: mask lấy từ giá trị gốc (cột c trong biểu thức mask chưa bị thay thế).
    return df.select(*[filled[c].alias(c) if c in filled else F.col(c) for c in df.columns],
                     *[F.col(c).isNotNull().cast("int").alias(f"mask_{c}") for c in cols])
