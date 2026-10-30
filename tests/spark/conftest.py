"""Fixture Spark cho test: phiên local[2] tự dựng, không phụ thuộc SPARK_MASTER_URL.

Trong container, spark-defaults.conf đặt master cụm, event log và fs.defaultFS trỏ tới HDFS; test
tắt cả ba để chỉ đọc file cục bộ và không ghi gì lên HDFS.
"""
import pytest


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[2]").appName("bdwf-tests")
               .config("spark.ui.enabled", "false")
               .config("spark.eventLog.enabled", "false")
               .config("spark.hadoop.fs.defaultFS", "file:///")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.session.timeZone", "UTC")
               .getOrCreate())
    yield session
    session.stop()
