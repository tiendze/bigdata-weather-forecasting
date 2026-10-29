"""Code nhóm viết (không thuộc thuml).

Tạo SparkSession dùng chung cho các job (FR-INF-1, FR-PRO-1).
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    """Chỉ gọi `.master()` khi biến môi trường SPARK_MASTER_URL được đặt.

    Không đặt thì để Spark tự quyết: `spark-submit --master spark://...` có hiệu lực; còn chạy
    `python` trần thì Spark dùng những gì spark-defaults.conf cung cấp (trong `bdwf-tools`, file
    sinh từ template đặt `spark.master=spark://...`), và chỉ khi không có cấu hình nào đặt master
    mới rơi về `local[*]`. Gọi `.master("local[*]")` cứng trong code sẽ ghi đè
    `--master` của spark-submit và job chạy local mà không báo gì.
    """
    builder = SparkSession.builder.appName(app_name)
    master = os.environ.get("SPARK_MASTER_URL")
    if master:
        builder = builder.master(master)
    return builder.getOrCreate()
