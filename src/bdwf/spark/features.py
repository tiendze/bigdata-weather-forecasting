"""Code nhóm viết (không thuộc thuml).

Đổi 8 biến của lưới (đầu ra `to_grid`) thành 8 kênh đầu vào mô hình (FR-PRO-2): hướng gió -> sin/cos,
áp suất mực biển với altimeter dự phòng. Làm TRƯỚC khi nội suy để không nội suy góc (góc 350 -> 10 độ
sẽ ra 180). Hàm thuần trên DataFrame, không đọc/ghi file.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CHANNELS = ["temperature", "dew_point_temperature", "relative_humidity", "pressure",
            "wind_speed", "wind_dir_sin", "wind_dir_cos", "visibility"]

CALM = 999.0        # NOAA ghi hướng gió 999 khi lặng gió (không có hướng)


def add_wind_sincos(df: DataFrame) -> DataFrame:
    """`wind_direction` (độ) -> `wind_dir_sin`, `wind_dir_cos`; bỏ cột `wind_direction` khỏi kết quả.

    999.0 (lặng gió) -> (0.0, 0.0); null -> (null, null); còn lại sin/cos của radians. Cột gốc bị bỏ vì
    `select_channels` không dùng và để không ai vô tình nội suy góc.
    """
    wd = F.col("wind_direction")
    rad = F.radians(wd)
    calm = wd == F.lit(CALM)
    sin = F.when(calm, F.lit(0.0)).otherwise(F.sin(rad))        # wd null -> điều kiện null -> otherwise -> sin(null) = null
    cos = F.when(calm, F.lit(0.0)).otherwise(F.cos(rad))
    return df.withColumn("wind_dir_sin", sin).withColumn("wind_dir_cos", cos).drop("wind_direction")


def add_pressure(df: DataFrame) -> DataFrame:
    """`pressure` = `sea_level_pressure`, thiếu thì lấy `altimeter` (hai cột gốc được giữ nguyên)."""
    return df.withColumn("pressure", F.coalesce(F.col("sea_level_pressure"), F.col("altimeter")))


def select_channels(df: DataFrame) -> DataFrame:
    """Đúng các cột `station, country, ts, *CHANNELS` theo thứ tự này."""
    return df.select("station", "country", "ts", *CHANNELS)
