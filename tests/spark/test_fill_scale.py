"""Code nhóm viết (không thuộc thuml).

Kiểm tra `interpolate_short_gaps` ở quy mô thật của tập Việt Nam: 1 trạm x 46.752 mốc 3 giờ
(2010-2025) x 8 kênh, khoảng thiếu ngẫu nhiên có seed (gap 1-2, gap 3+, null ở hai biên).
Test chỉ assert kết quả đúng (so với cài đặt tham chiếu thuần Python trên toàn bộ dữ liệu), KHÔNG
assert ngưỡng giây; thời gian chạy được in ra (xem bằng `-s`) để ghi vào báo cáo.

Chạy (BDWF_SCALE_N đổi số mốc, chỉ để đo thang quy mô): docker exec -w /workspace bdwf-tools python -m pytest tests/spark/test_fill_scale.py -q -s
"""
import os
import random
import time

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType, StringType, StructField, StructType  # noqa: E402

from bdwf.spark.features import CHANNELS  # noqa: E402
from bdwf.spark.fill import interpolate_short_gaps  # noqa: E402

T0 = 1262304000            # 2010-01-01 00:00 UTC
STEP = 3 * 3600
N = int(os.environ.get("BDWF_SCALE_N", 46752))     # mặc định: số mốc 3 giờ 2010-2025 (để đo thang quy mô, đặt nhỏ hơn)
MAX_GAP = 2


def make_columns(seed=20260101):
    """8 cột giá trị (list float|None, dài N): gap ngẫu nhiên dài 1,2,3,4,10 + null ở hai biên."""
    rng = random.Random(seed)
    cols = []
    for k in range(len(CHANNELS)):
        vals = [rng.uniform(-5.0, 35.0) for _ in range(N)]
        i = 0
        while i < N:
            if rng.random() < 0.05:
                length = rng.choice([1, 1, 2, 2, 3, 4, 10])
                for j in range(i, min(i + length, N)):
                    vals[j] = None
                i += length
            i += 1
        for j in range(k % 3 + 1):                 # biên đầu 1-3 null, biên cuối 1-3 null (không được điền)
            vals[j] = None
            vals[N - 1 - j] = None
        cols.append(vals)
    return cols


def reference(vals, max_gap=MAX_GAP):
    """Cài đặt tham chiếu thuần Python: (giá trị sau nội suy, mask)."""
    out, mask = list(vals), [0 if v is None else 1 for v in vals]
    real = [i for i, v in enumerate(vals) if v is not None]
    for a, b in zip(real, real[1:]):
        if 1 < b - a <= max_gap + 1:               # có null ở giữa và số mốc thiếu b-a-1 <= max_gap
            for i in range(a + 1, b):
                out[i] = vals[a] + (vals[b] - vals[a]) * (i - a) / (b - a)
    return out, mask


def test_interpolate_short_gaps_at_vietnam_scale(spark):
    cols = make_columns()
    schema = StructType([StructField("station", StringType()), StructField("country", StringType()),
                         StructField("epoch", DoubleType()), *[StructField(c, DoubleType()) for c in CHANNELS]])
    rows = [("S1", "VM", float(T0 + i * STEP), *[col[i] for col in cols]) for i in range(N)]
    df = (SparkSession.getActiveSession().createDataFrame(rows, schema)
          .select("station", "country", F.timestamp_seconds("epoch").alias("ts"), *CHANNELS)
          .cache())
    assert df.count() == N                                         # nạp xong trước khi đo giờ

    out = interpolate_short_gaps(df, CHANNELS)
    t0 = time.perf_counter()
    totals = out.agg(*[F.sum(c).alias(c) for c in CHANNELS], *[F.sum(f"mask_{c}").alias(f"mask_{c}") for c in CHANNELS]
                     ).first()                                     # action nhỏ: 16 tổng, cần tính cả cửa sổ
    seconds = time.perf_counter() - t0
    print(f"\n[SCALE] interpolate_short_gaps 1 station x {N} steps x {len(CHANNELS)} cols: {seconds:.2f} s (agg action)")

    got = out.orderBy("ts").collect()                              # 46.752 dòng: nhỏ, chỉ để so với tham chiếu
    assert [r["ts"] for r in got] == sorted(r["ts"] for r in got)
    for k, c in enumerate(CHANNELS):
        expect_vals, expect_mask = reference(cols[k])
        assert [r[f"mask_{c}"] for r in got] == expect_mask, c
        assert [r[c] is None for r in got] == [v is None for v in expect_vals], c
        assert [r[c] for r in got if r[c] is not None] == pytest.approx([v for v in expect_vals if v is not None]), c
        assert totals[f"mask_{c}"] == sum(expect_mask)
    assert out.columns == df.columns + [f"mask_{c}" for c in CHANNELS]
