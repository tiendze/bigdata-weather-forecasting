"""Code nhóm viết (không thuộc thuml).

Test E3 cần Spark: kiểm tập worker trên phiên local (không có executor ngoài driver nên phải báo lệch, không ghi gì) và
`get_spark` nhận conf khởi động (spark.executor.cores / spark.cores.max của --cores-per-worker).

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_e3_scaling.py -q
(máy host không có Java/pyspark nên module này tự bỏ qua).
"""
import pytest

pytest.importorskip("pyspark")

from bdwf.experiments import e3_scaling as e3  # noqa: E402
from bdwf.spark.session import get_spark  # noqa: E402


def test_wait_for_workers_on_local_session_reports_no_executors(spark):
    with pytest.raises(e3.WorkerMismatch) as ei:
        e3.wait_for_workers(spark, ["node-3"], wait_s=0)
    assert "không có executor" in str(ei.value)


def test_get_spark_passes_startup_conf_to_builder(spark, monkeypatch):
    monkeypatch.delenv("SPARK_MASTER_URL", raising=False)
    s = get_spark("e3-test", {"spark.executor.cores": "4", "spark.cores.max": "8"})
    assert s.conf.get("spark.executor.cores") == "4" and s.conf.get("spark.cores.max") == "8"
