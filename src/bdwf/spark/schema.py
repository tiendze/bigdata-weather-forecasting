"""Code nhóm viết (không thuộc thuml).

Đọc dữ liệu thô NOAA GHCNh từ HDFS/ổ đĩa thành DataFrame (FR-INF-1, chuẩn bị FR-PRO-1).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import input_file_name


def read_raw(spark: SparkSession, path: str, fmt: str) -> DataFrame:
    """Đọc một file hoặc một thư mục (ví dụ `<raw_root>/psv/year=2023`) và thêm cột `source_file`.

    - `psv`: phân tách bằng `|`, có header, mọi cột là string (không inferSchema, để bước làm sạch
      của Phase 3 tự ép kiểu và không mất giá trị lạ như "999" hay chuỗi mã chất lượng).
    - `parquet`: đọc nguyên schema NOAA.
    Truyền `path` là thư mục thì Spark đọc mọi file trong đó (header của từng file đều bị bỏ).
    """
    if fmt == "psv":
        df = spark.read.csv(path, sep="|", header=True, inferSchema=False)
    elif fmt == "parquet":
        df = spark.read.parquet(path)
    else:
        raise ValueError(f"fmt phải là 'psv' hoặc 'parquet', nhận được {fmt!r}")
    return df.withColumn("source_file", input_file_name())
