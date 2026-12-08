"""Thống kê độ phủ nhiệt độ trên lưới 1 giờ theo năm và giai đoạn liền nhau."""
from __future__ import annotations

import argparse
import json
from calendar import isleap
from collections.abc import Iterable, Sequence
from datetime import datetime, timezone
from itertools import accumulate
from pathlib import Path

from bdwf.common.channels import CHANNELS
from bdwf.ingest.noaa import parse_years


def _calendar_hours(years: Sequence[int], min_coverage: float) -> dict[int, int]:
    if not years or list(years) != list(range(years[0], years[-1] + 1)):
        raise ValueError("Cần danh sách năm liên tiếp theo thứ tự tăng dần")
    if not 0 < min_coverage <= 1:
        raise ValueError("--min-coverage phải lớn hơn 0 và không quá 1")
    return {year: (366 if isleap(year) else 365) * 24 for year in years}


def summarize_coverage(counts: Iterable[tuple[str, int, int]], years: Sequence[int],
                       min_coverage: float) -> dict:
    """Dùng số giờ có nhiệt độ trên tổng số giờ của cả giai đoạn, kể cả năm nhuận."""
    hours = _calendar_hours(years, min_coverage)
    observed: dict[str, dict[int, int]] = {}
    for station, year, n in counts:
        by_year = observed.setdefault(station, {})
        if year in hours:
            if year in by_year or not 0 <= n <= hours[year]:
                raise ValueError(f"Số giờ trùng hoặc không hợp lệ cho {station}, năm {year}: {n}")
            by_year[year] = n
    if not observed:
        raise ValueError("Không có trạm nào trên lưới từ dữ liệu curated")

    observed = {station: {year: by_year.get(year, 0) for year in years}
                for station, by_year in sorted(observed.items())}
    hour_prefix = list(accumulate(hours.values(), initial=0))
    station_prefix = [list(accumulate(by_year.values(), initial=0)) for by_year in observed.values()]
    windows = []
    for start, first in enumerate(years):
        for stop in range(start + 1, len(years) + 1):
            total = hour_prefix[stop] - hour_prefix[start]
            n_stations = sum((p[stop] - p[start]) / total >= min_coverage for p in station_prefix)
            windows.append({"start_year": first, "end_year": years[stop - 1], "n_years": stop - start,
                            "hours_per_station": total, "n_stations": n_stations,
                            "n_tokens": n_stations * len(CHANNELS)})
    return {"n_stations_on_grid": len(observed), "hours_by_year": hours,
            "station_year_observed_hours": observed, "windows": windows}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curated", required=True, help="thư mục Parquet đã làm sạch trên HDFS")
    parser.add_argument("--country", default="US")
    parser.add_argument("--years", default="2010-2025")
    parser.add_argument("--min-coverage", type=float, default=0.8)
    parser.add_argument("--out", type=Path, default=Path("results/benchmarks/X3/annual_coverage_1h.json"))
    args = parser.parse_args(argv)
    try:
        years = parse_years(args.years)
        _calendar_hours(years, args.min_coverage)
    except ValueError as exc:
        parser.error(str(exc))

    from pyspark.sql import functions as F

    from bdwf.spark.grid import to_grid
    from bdwf.spark.session import get_spark

    spark = get_spark("x3_annual_coverage_1h")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        curated = spark.read.parquet(args.curated).where(F.col("country") == args.country)
        # Dùng đúng mốc và lựa chọn quan trắc của build. Không tạo lưới đầy đủ hay nội suy.
        counts = (to_grid(curated, step_hours=1)
                  .groupBy("station", F.year("ts").alias("year"))
                  .agg(F.count("temperature").alias("observed_hours"))
                  .collect())
        report = summarize_coverage(counts, years, args.min_coverage)
    finally:
        spark.stop()

    report.update(curated=args.curated, country=args.country, step_hours=1, min_coverage=args.min_coverage,
                  timestamp_utc=datetime.now(timezone.utc).isoformat())
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"Đã ghi {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
