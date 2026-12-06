"""Code nhóm viết (không thuộc thuml).

Đọc dữ liệu thô NOAA GHCNh từ HDFS/ổ đĩa thành DataFrame (FR-INF-1, chuẩn bị FR-PRO-1).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import input_file_name


def read_raw(spark: SparkSession, path: str | list[str], fmt: str, *, check_psv_header: bool = False) -> DataFrame:
    """Đọc một file, một thư mục (ví dụ `<raw_root>/psv/year=2023`) hoặc danh sách đường dẫn, và thêm cột `source_file`.

    Nhiều năm: truyền danh sách thư mục lá `.../year=YYYY`, đừng truyền gốc `<raw_root>/<fmt>`
    (header PSV đã có cột `Year`, Spark có thể suy thêm cột partition `year` trùng tên).

    - `psv`: phân tách bằng `|`, có header, mọi cột là string (không inferSchema, để bước làm sạch
      của Phase 3 tự ép kiểu và không mất giá trị lạ như "999" hay chuỗi mã chất lượng).
      Đặt `check_psv_header=True` để kiểm tra tên và vị trí cột khi đọc nhiều file.
    - `parquet`: đọc nguyên schema NOAA.
    Truyền `path` là thư mục thì Spark đọc mọi file trong đó (header của từng file đều bị bỏ).
    """
    if fmt == "psv":
        reader = spark.read
        if check_psv_header:
            reader = reader.option("enforceSchema", False)
        df = reader.csv(path, sep="|", header=True, inferSchema=False)
    elif fmt == "parquet":
        df = spark.read.parquet(*([path] if isinstance(path, str) else path))   # parquet nhận *paths, khác csv
    else:
        raise ValueError(f"fmt phải là 'psv' hoặc 'parquet', nhận được {fmt!r}")
    return df.withColumn("source_file", input_file_name())
