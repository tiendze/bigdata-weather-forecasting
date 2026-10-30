"""Code nhóm viết (không thuộc thuml).

Đưa bảng curated (mốc không đều: synop 3 giờ + bản tin sân bay mỗi 30-60 phút) lên lưới thời gian
đều của tập Việt Nam (FR-PRO-2). Không nội suy: mỗi ô lưới lấy nguyên một quan trắc thật nằm trong
dung sai, không lấy trung bình. Hàm thuần trên DataFrame, không đọc/ghi file.
"""
from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from bdwf.spark.clean import RULE_VARIABLES


def to_grid(df_curated: DataFrame, step_hours: int = 3, tolerance_minutes: int = 30) -> DataFrame:
    """Curated -> lưới đều: cột `station, country, ts, <8 biến theo RULE_VARIABLES>`.

    1. Mốc lưới `ts` = `ts_utc` làm tròn tới bội số gần nhất của `step_hours` (tính trên epoch giây UTC,
       nên 23:50 làm tròn sang 00:00 ngày sau). Bỏ bản ghi lệch mốc quá `tolerance_minutes`.
    2. Mỗi (trạm, mốc, biến) chọn riêng giá trị khác null của bản ghi gần mốc nhất; bằng nhau thì lấy
       `ts_utc` sớm hơn. Chọn theo từng biến để bản ghi gần hơn nhưng thiếu biến này không che bản ghi
       xa hơn có biến đó. Không trung bình, không nội suy (luật cứng: tập VN giữ bước 3 giờ).
    3. Ô lưới mà cả 8 biến đều null thì không phát ra dòng nào.
    `step_hours=1` chỉ để thí nghiệm sau (X3), không phải nội suy 3 giờ -> 1 giờ.
    """
    step = step_hours * 3600
    epoch = F.col("ts_utc").cast("double")
    slot = F.floor((epoch + step / 2) / step).cast("long") * step           # làm tròn nửa lên
    prepared = (df_curated
                .withColumn("_slot", slot)
                .withColumn("_delta", F.abs(epoch - F.col("_slot")))
                .where(F.col("_delta") <= tolerance_minutes * 60))

    def nearest(v: str):
        key = F.struct(F.col("_delta"), F.col("ts_utc"))
        # key null khi giá trị null: min_by bỏ qua dòng có khóa null.
        return F.min_by(F.col(v), F.when(F.col(v).isNotNull(), key)).alias(v)

    grid = (prepared.groupBy("station", "country", "_slot")
            .agg(*[nearest(v) for v in RULE_VARIABLES])
            .where(reduce(lambda a, b: a | b, [F.col(v).isNotNull() for v in RULE_VARIABLES]))
            .withColumn("ts", F.timestamp_seconds("_slot")))
    return grid.select("station", "country", "ts", *RULE_VARIABLES)
