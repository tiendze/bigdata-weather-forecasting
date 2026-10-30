"""Code nhóm viết (không thuộc thuml).

Làm sạch dữ liệu thô NOAA GHCNh (dạng rộng, 329 cột) thành bảng curated: mỗi dòng một
(trạm, mốc UTC) với 8 biến đã lọc theo quy tắc `config/ghcnh_rules.yaml` (FR-PRO-1).
Hàm thuần trên DataFrame, không đọc/ghi file. Lý do từng quy tắc: docs/notes/ghcnh-rules.md.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# Thứ tự khớp `variables` trong config/ghcnh_rules.yaml (có test kiểm tra). Viết cứng ở đây, không
# nạp YAML lúc import, vì thư mục làm việc của executor khác driver.
RULE_VARIABLES = ("temperature", "dew_point_temperature", "relative_humidity", "sea_level_pressure",
                  "altimeter", "wind_speed", "wind_direction", "visibility")

CURATED_COLUMNS = ["station", "country", "year", "ts_utc", "latitude", "longitude", "elevation", *RULE_VARIABLES]


def _rank(col: Column, order: list[str]) -> Column:
    """Hạng 1.. theo vị trí trong `order`; giá trị ngoài danh sách (hoặc null) xếp cuối."""
    expr = F.lit(len(order) + 1)
    for i, code in reversed(list(enumerate(order, start=1))):
        expr = F.when(F.trim(col) == code, F.lit(i)).otherwise(expr)
    return expr


def _unpivot(df: DataFrame) -> DataFrame:
    """Rộng -> dài: (station, ts_utc, lat, lon, elev, var, value_raw, qc, report_type, source_code).

    Mọi cột giá trị / QC / loại bản tin / nguồn ép về string trước `stack()` (stack cần một kiểu;
    Parquet thật có biến double lẫn string, PSV toàn string).
    """
    parts = ", ".join(
        f"'{v}', CAST(`{v}` AS STRING), CAST(`{v}_Quality_Code` AS STRING), "
        f"CAST(`{v}_Report_Type` AS STRING), CAST(`{v}_Source_Code` AS STRING)"
        for v in RULE_VARIABLES)
    return df.select(
        F.col("STATION").cast("string").alias("station"),
        F.to_timestamp(F.col("DATE").cast("string")).alias("ts_utc"),
        F.col("LATITUDE").cast("double").alias("latitude"),
        F.col("LONGITUDE").cast("double").alias("longitude"),
        F.col("ELEVATION").cast("double").alias("elevation"),
        F.expr(f"stack({len(RULE_VARIABLES)}, {parts}) AS (var, value_raw, qc, report_type, source_code)"),
    )


def clean(df_raw: DataFrame, rules: dict) -> DataFrame:
    """Dữ liệu thô GHCNh -> bảng curated với cột `CURATED_COLUMNS` (biến kiểu double).

    1. `ts_utc` từ `DATE` (chuỗi ISO, UTC), `country` = 2 ký tự đầu `STATION`, `year` từ `ts_utc`.
       Cần `spark.sql.session.timeZone=UTC` để mốc không bị lệch (clean_job đặt sẵn).
    2. Unpivot từng biến thành (station, ts_utc, var, value, qc, report_type, source_code).
    3. Bỏ bản ghi có giá trị rỗng / không ép được sang số (cả NaN, vô cực) hoặc `qc` không nằm
       trong `qc_pass` (ô qc trống được nhận nếu `qc_empty_is_pass`). Bỏ trước bước 4 để bản ghi
       hỏng không chặn bản ghi ưu tiên thấp hơn nhưng hợp lệ.
    4. Mỗi (station, ts_utc, var) giữ một bản: theo `report_type_priority`, rồi `source_code_priority`
       (ngoài danh sách xếp cuối), vẫn bằng nhau thì lấy giá trị nhỏ nhất để kết quả tất định.
    5. Về dạng rộng bằng gộp có điều kiện (tương đương pivot), nhân `unit_scale`. Mốc mà cả 8 biến
       đều bị loại thì không còn dòng nào. Lat/lon/độ cao lấy `min` để một trạm không tách dòng.
    Cột thừa của dữ liệu thô (ví dụ `source_file`) bị bỏ.
    """
    qc_pass = [str(c) for c in rules["qc_pass"]["default"]]
    qc = F.trim(F.col("qc"))
    qc_ok = qc.isin(qc_pass)
    if rules.get("qc_empty_is_pass", False):
        qc_ok = qc_ok | qc.isNull() | (qc == "")

    value = F.trim(F.col("value_raw")).cast("double")          # không ép được -> null (ANSI tắt)
    long = (_unpivot(df_raw)
            .where(F.col("ts_utc").isNotNull())
            .withColumn("value", value)
            .where(F.col("value").isNotNull() & ~F.isnan("value") & ~F.col("value").isin(float("inf"), float("-inf")))
            .where(qc_ok))

    order = Window.partitionBy("station", "ts_utc", "var").orderBy(
        _rank(F.col("report_type"), [str(c) for c in rules["report_type_priority"]]),
        _rank(F.col("source_code"), [str(c) for c in rules["source_code_priority"]]),
        F.col("value"))
    best = long.withColumn("_rn", F.row_number().over(order)).where(F.col("_rn") == 1)

    scale = rules["unit_scale"]
    wide = best.groupBy("station", "ts_utc").agg(
        F.min("latitude").alias("latitude"),
        F.min("longitude").alias("longitude"),
        F.min("elevation").alias("elevation"),
        *[(F.max(F.when(F.col("var") == v, F.col("value"))) * F.lit(float(scale[v]))).alias(v)
          for v in RULE_VARIABLES])
    return wide.select(
        "station",
        F.substring("station", 1, 2).alias("country"),
        F.year("ts_utc").alias("year"),
        "ts_utc", "latitude", "longitude", "elevation", *RULE_VARIABLES)
