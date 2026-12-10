"""Code nhóm viết (không thuộc thuml).

Ghép các bước Phase 3 thành tập đặc trưng 3 giờ từ bảng curated (FR-PRO-2, FR-PRO-3): một tham số `scope`
chọn Việt Nam, toàn cầu hoặc một nhóm nước. Thứ tự cố định:
`to_grid -> add_wind_sincos -> add_pressure -> select_channels -> complete_grid -> filter_stations ->
interpolate_short_gaps(CHANNELS)`. Chỉ gom về driver các bảng nhỏ (độ phủ và thống kê theo trạm), không
bao giờ gom dòng lưới.

Bố cục `<out>/` (PD-11): `grid/`, `wide_values/`, `wide_mask/`, `stats.json`, `coverage.json`, `meta.json`.
"""
from __future__ import annotations

import json

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

from bdwf.common.env import git_commit
from bdwf.common.splits import SPLITS, SplitRanges
from bdwf.spark.clean import CURATED_COLUMNS
from bdwf.spark.features import CHANNELS, add_pressure, add_wind_sincos, select_channels
from bdwf.spark.fill import _epoch, complete_grid, filter_stations, interpolate_short_gaps
from bdwf.spark.grid import to_grid
from bdwf.spark.normalize import compute_train_stats, stats_to_json

SCOPES = ("vn", "global", "region")


def _write_text(spark: SparkSession, path: str, text: str) -> None:
    """Ghi `text` (UTF-8, ghi đè, tạo thư mục cha) bằng Hadoop FileSystem API.

    `Path.getFileSystem(conf)` resolve đường dẫn y như Spark (`fs.defaultFS` cho đường dẫn không scheme,
    `hdfs://`, `file://`), nên JSON luôn nằm cạnh các thư mục Parquet cùng `out_path`.
    """
    hpath = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    stream = fs.create(hpath, True)
    try:
        stream.write(bytearray(text.encode("utf-8")))
    finally:
        stream.close()


def _json(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, indent=2)


def _wide(grid: DataFrame, names: list[str]) -> tuple[DataFrame, DataFrame]:
    """(wide_values, wide_mask): `ts` + cột `names` (`<trạm>__<kênh>`), một partition, sắp theo ts.

    Dạng dài (name, ts, value, mask) rồi `pivot` với danh sách tên cho trước (không chạy thêm job distinct,
    thứ tự cột tất định). Mỗi (ts, name) đúng một dòng nên `first` không mất dữ liệu; giá trị thiếu giữ null.
    """
    pairs = ", ".join(f"'{c}', cast(`{c}` as double), `mask_{c}`" for c in CHANNELS)
    long = (grid.select("station", "ts", F.expr(f"stack({len(CHANNELS)}, {pairs}) as (channel, value, m)"))
            .select("ts", F.concat_ws("__", "station", "channel").alias("name"), "value",
                    F.col("m").cast("int").alias("m")))

    def pivot(col: str) -> DataFrame:
        return (long.groupBy("ts").pivot("name", names).agg(F.first(col))
                .select("ts", *names).coalesce(1).sortWithinPartitions("ts"))

    return pivot("value"), pivot("m")


def build_dataset(spark: SparkSession, curated_path: str, out_path: str, scope: str, rules: dict, *,
                  countries: list[str] | None = None, start: str = "2010-01-01 00:00",
                  end: str = "2025-12-31 21:00", step_hours: int = 3, min_coverage: float = 0.8,
                  max_gap: int = 2, write_wide: bool | None = None,
                  report: dict | None = None, splits: SplitRanges | None = None) -> dict:
    """Curated -> tập đặc trưng ở `out_path`; trả về `meta` (cũng ghi ra `<out_path>/meta.json`).

    `scope`: "vn" -> countries=["VM"]; "global" -> không lọc nước; "region" -> `countries` bắt buộc.
    `write_wide` mặc định True cho vn/region, False cho global. Độ phủ tính trên toàn [start, end] nên
    global/region phải truyền khoảng thật đã ingest. Thống kê chuẩn hóa dùng train. Với `splits` riêng,
    nội suy trong từng split và báo lỗi nếu trạm giữ lại không có điểm train. Với mốc mặc định, trạm
    không có điểm train dùng thống kê toàn giai đoạn và được ghi ở `stats_fallback_stations`.
    `report` (tùy chọn, dict do người gọi cấp) được điền `rows_in` (dòng curated sau lọc nước), `rows_out`
    (dòng của `grid/` đã ghi, đếm thật) và `coverage` (list {station, coverage, kept}) cho file kết quả của job;
    `meta` trả về không đổi. Ghi đè thư mục đầu ra. Đặt `spark.sql.session.timeZone=UTC` cho phiên.
    """
    if scope not in SCOPES:
        raise ValueError(f"scope phải là một trong {SCOPES}, nhận {scope!r}")
    if scope == "vn":
        countries = ["VM"]
    elif scope == "region":
        if not countries:
            raise ValueError("scope 'region' cần `countries`")
    else:
        countries = None
    if write_wide is None:
        write_wide = scope != "global"

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    out = out_path.rstrip("/")

    curated = spark.read.parquet(curated_path)                      # country/year là cột phân vùng
    if countries:
        curated = curated.where(F.col("country").isin(countries))   # cắt phân vùng trước mọi bước nặng
    curated = curated.select(*CURATED_COLUMNS)

    if report is not None:
        report["rows_in"] = curated.count()                         # đếm cột phân vùng/cột cắt tỉa: rẻ

    channels = select_channels(add_pressure(add_wind_sincos(to_grid(curated, step_hours))))
    full = complete_grid(channels, start, end, step_hours).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        kept_df, cov_df = filter_stations(full, min_coverage)
        cov_rows = sorted(cov_df.collect(), key=lambda r: r["station"])       # bảng nhỏ: một dòng mỗi trạm
        coverage = {r["station"]: {"coverage": float(r["coverage"]), "kept": bool(r["kept"])} for r in cov_rows}
        stations = [r["station"] for r in cov_rows if r["kept"]]
        if report is not None:
            report["coverage"] = [{"station": r["station"], "coverage": float(r["coverage"]), "kept": bool(r["kept"])}
                                  for r in cov_rows]
        _write_text(spark, f"{out}/coverage.json", _json(coverage))
        if not stations:
            raise ValueError(f"không trạm nào đạt min_coverage={min_coverage} trên [{start}, {end}] "
                             f"(xem {out}/coverage.json)")

        group = None
        if splits is not None:
            ts = F.col("ts").cast("long")
            group = (F.when(ts <= _epoch(splits["train"][1]), "train")
                     .when(ts <= _epoch(splits["val"][1]), "val").otherwise("test"))
        filled = interpolate_short_gaps(kept_df, CHANNELS, max_gap, step_hours, group=group)
        writer = filled.write.mode("overwrite")
        if scope == "global":
            writer = writer.partitionBy("country")
        writer.parquet(f"{out}/grid")
    finally:
        full.unpersist()

    grid = spark.read.parquet(f"{out}/grid")                        # đọc lại: không tính lại cửa sổ nội suy
    if report is not None:
        report["rows_out"] = grid.count()

    stats_rows = compute_train_stats(grid, CHANNELS, "train", splits=splits).collect()
    n_train = {}
    for r in stats_rows:
        n_train[r["station"]] = n_train.get(r["station"], 0) + int(r["n"])
    fallback = sorted(s for s in stations if n_train.get(s, 0) == 0)
    if fallback:
        if splits is not None:
            raise ValueError(f"Các trạm giữ lại không có quan trắc train: {', '.join(fallback)}")
        redo = compute_train_stats(grid.where(F.col("station").isin(fallback)), CHANNELS, None).collect()
        stats_rows = [r for r in stats_rows if r["station"] not in fallback] + redo
    order = {c: i for i, c in enumerate(CHANNELS)}
    stats_rows.sort(key=lambda r: (r["station"], order[r["channel"]]))
    _write_text(spark, f"{out}/stats.json", _json(stats_to_json(stats_rows)))

    columns = [f"{s}__{c}" for s in stations for c in CHANNELS]
    if write_wide:
        values, mask = _wide(grid, columns)
        values.write.mode("overwrite").parquet(f"{out}/wide_values")
        mask.write.mode("overwrite").parquet(f"{out}/wide_mask")

    n_steps = (_epoch(end) - _epoch(start)) // (step_hours * 3600) + 1
    ranges = SPLITS if splits is None else splits
    meta = {"scope": scope, "countries": countries, "stations": stations, "channels": list(CHANNELS),
            "columns": columns, "start": start, "end": end, "step_hours": step_hours, "n_steps": n_steps,
            "splits": {k: list(v) for k, v in ranges.items()}, "min_coverage": min_coverage,
            "max_gap": max_gap, "rules_version": rules.get("version"), "git_commit": git_commit()[0],
            "stats_fallback_stations": fallback}
    _write_text(spark, f"{out}/meta.json", _json(meta))
    return meta
