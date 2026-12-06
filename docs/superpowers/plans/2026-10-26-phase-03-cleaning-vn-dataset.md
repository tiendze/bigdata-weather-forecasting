# Phase 3: Pipeline làm sạch + tập Việt Nam bước 3 giờ + thống kê mô tả

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Biến GHCNh thô trên HDFS thành `/curated/ghcnh/` (sạch, phân vùng country/year), rồi thành `/features/vn_3h/` (lưới 3 giờ, mask, thống kê chuẩn hóa trên train), kèm thống kê mô tả và bản export cho huấn luyện (G3).

**Architecture:** Các bước là hàm thuần trên DataFrame (`clean`, `to_grid`, `complete_grid`, `interpolate_short_gaps`, `add_wind_sincos`, `compute_train_stats`), test được bằng fixture nhỏ ở `local[2]`. `build_dataset` ghép các hàm này theo `scope` (vn / global / region), nên cùng một đường code cho Việt Nam và toàn cầu (FR-PRO-3). Quy tắc QC/nguồn đọc từ `config/ghcnh_rules.yaml`, không viết cứng trong code.

**Tech Stack:** PySpark 3.5 (DataFrame API, window functions), PyYAML, pyarrow.

**Spec:** `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` §4.2, §4.3, §6.2. Kế hoạch tổng: [`2026-10-26-weather-forecasting-bigdata-master-plan.md`](2026-10-26-weather-forecasting-bigdata-master-plan.md) (Global Constraints, PD-6, PD-7, PD-8, PD-11, PD-12).

## Global Constraints

Áp dụng toàn bộ mục 2 của kế hoạch tổng. Riêng phase này:

- **Không nội suy 3 giờ → 1 giờ.** `step_hours=3` cho VN. Chỉ nội suy tuyến tính khoảng thiếu ≤ 2 mốc liên tiếp, trong cùng một trạm, không nội suy ở hai đầu chuỗi.
- Sân bay: giá trị **gần nhất** trong ±30 phút quanh mốc; bằng khoảng cách thì lấy bản ghi **sớm hơn**; không lấy trung bình.
- Mask = 1 chỉ khi là quan trắc thật (PD-6). Hướng gió 999 → (0, 0) và mask = 1 (gió lặng là quan trắc thật).
- Thống kê z-score chỉ dùng mốc thuộc train (2010-01-01 00:00 → 2021-12-31 21:00) và có mask = 1. Dùng độ lệch chuẩn tổng thể (`stddev_pop`, như `StandardScaler` của code thuml).
- Không `.toPandas()`/`collect()` dữ liệu lớn. Chỉ được `collect()` kết quả tổng hợp nhỏ (thống kê theo trạm × kênh, độ phủ theo trạm).
- Mọi job Spark có `main()` ghi một file kết quả qua `write_result` (số dòng vào/ra, số trạm, thời gian, đường dẫn HDFS).

---

### Task 1: Đọc tài liệu GHCNh và chốt quy tắc làm sạch thành file cấu hình

**Yêu cầu:** FR-PRO-1 (quy tắc QC, ưu tiên nguồn, mã đặc biệt, đơn vị)

**Files:**
- Create: `config/ghcnh_rules.yaml`, `docs/notes/ghcnh-rules.md`
- Create: `src/bdwf/spark/rules.py`, `tests/spark/test_rules.py`

**Interfaces:**
- Consumes: không có.
- Produces:

```python
def load_rules(path: str | Path = "config/ghcnh_rules.yaml") -> dict   # thuần Python, không cần pyspark
```

```yaml
# config/ghcnh_rules.yaml — các khóa bắt buộc
version: 1
source_docs: [...]          # tên PDF + ngày tải
variables: [temperature, dew_point_temperature, relative_humidity, sea_level_pressure,
            altimeter, wind_speed, wind_direction, visibility]
qc_pass: {default: [...], <biến>: [...]}       # giá trị _Quality_Code được nhận
qc_empty_is_pass: true|false                    # ô _Quality_Code trống có được nhận không
report_type_priority: [...]                     # cao → thấp
source_code_priority: [...]                     # cao → thấp, dùng khi report_type bằng nhau
special_values: {wind_direction: {calm: 999}}
unit_scale: {<biến>: 1.0, ...}                  # nhân để ra °C, %, hPa, m/s, km
units: {temperature: "°C", ...}
```

- [ ] **Step 1: Đọc tài liệu** — [Claude chạy]: đọc `ghcnh-columns.pdf` và `ghcnh_DOCUMENTATION.pdf` (references.md D6, D7). Đối chiếu với tên cột thật trong fixture `tests/fixtures/ghcnh/GHCNh_SAMPLE_2023.psv`. Ghi vào `docs/notes/ghcnh-rules.md`, mỗi quy tắc kèm trang PDF: ý nghĩa từng mã `_Quality_Code`, các giá trị `_Report_Type` và `_Source_Code` có trong dữ liệu VN, đơn vị từng biến, mã đặc biệt (999 của hướng gió và các mã khác nếu có), định dạng cột `DATE`.
- [ ] **Step 2: Đề xuất thứ tự ưu tiên** — viết đề xuất `report_type_priority`/`source_code_priority` trong `ghcnh-rules.md` kèm lý do; **hỏi người dùng chốt** trước khi ghi vào YAML (spec §4.3: "ghi lại quy tắc").
- [ ] **Step 3: Viết test thất bại**

```python
def test_rules_have_required_keys():
    r = load_rules()
    assert {"version", "variables", "qc_pass", "qc_empty_is_pass", "report_type_priority",
            "source_code_priority", "special_values", "unit_scale", "units"} <= set(r)

def test_rules_cover_all_variables():
    r = load_rules()
    assert set(r["unit_scale"]) == set(r["variables"]) == set(r["units"])
    assert r["special_values"]["wind_direction"]["calm"] == 999
    assert len(r["report_type_priority"]) > 0 and "default" in r["qc_pass"]

def test_rules_variables_exist_in_raw_header():
    header = FIX_PSV.read_text(encoding="utf-8").splitlines()[0].split("|")
    for v in load_rules()["variables"]:
        assert v in header and f"{v}_Quality_Code" in header and f"{v}_Report_Type" in header
```

- [ ] **Step 4: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/spark/test_rules.py -q` → FAIL.
- [ ] **Step 5: Viết `config/ghcnh_rules.yaml` và `rules.py`.**
- [ ] **Step 6: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [ ] **Step 7: Commit (local)** — `config docs/notes src/bdwf/spark/rules.py tests/spark/test_rules.py` · `feat(spark): GHCNh cleaning rules from official docs`.

---

### Task 2: Job làm sạch `/raw` → `/curated`

**Yêu cầu:** FR-PRO-1

**Files:**
- Create: `src/bdwf/spark/clean.py`, `src/bdwf/spark/jobs/clean_job.py`, `tests/spark/test_clean.py`

**Interfaces:**
- Consumes: `read_raw`, `get_spark` (Phase 2 Task 3); `load_rules` (Task 1); `list_files`, `ingest` (Phase 2 Task 2).
- Produces:

```python
CURATED_COLUMNS = ["station", "country", "year", "ts_utc", "latitude", "longitude", "elevation",
                   *RULE_VARIABLES]                    # biến là double; wind_direction giữ nguyên 999
def clean(df_raw: DataFrame, rules: dict) -> DataFrame
#   1) ts_utc từ DATE (UTC); country = 2 ký tự đầu của STATION; year từ ts_utc
#   2) unpivot từng biến → (station, ts_utc, var, value, qc, report_type, source_code)
#   3) value không ép được sang số → null; qc không nằm trong qc_pass → loại
#   4) với mỗi (station, ts_utc, var) giữ 1 giá trị theo report_type_priority rồi source_code_priority
#      (giá trị ngoài danh sách xếp cuối; vẫn bằng nhau thì lấy giá trị nhỏ nhất để kết quả tất định)
#   5) pivot về wide với danh sách biến cố định; nhân unit_scale
```

Job: `clean_job.py --raw hdfs:///raw/ghcnh/parquet --years 2010-2025 --countries VM --out hdfs:///curated/ghcnh`; ghi `partitionBy("country", "year")`, `spark.sql.sources.partitionOverwriteMode=dynamic`.

- [ ] **Step 1: Viết test thất bại** (DataFrame tự dựng trong test, cột đúng tên header thật)

```python
def test_qc_failed_value_dropped(spark):
    out = clean(raw_rows([row(temperature="25.0", temperature_Quality_Code=BAD_QC)]), RULES)
    assert out.first()["temperature"] is None

def test_priority_picks_higher_report_type(spark):
    rows = [row(temperature="20.0", temperature_Report_Type=LOW), row(temperature="21.0", temperature_Report_Type=HIGH)]
    assert clean(raw_rows(rows), RULES).first()["temperature"] == 21.0

def test_priority_is_per_variable(spark):
    # bản ghi HIGH thiếu dew_point, bản ghi LOW có → dew_point lấy từ LOW
    out = clean(raw_rows(rows), RULES).first()
    assert out["temperature"] == 21.0 and out["dew_point_temperature"] == 18.0

def test_exact_duplicates_collapse(spark):
    assert clean(raw_rows([row(), row()]), RULES).count() == 1

def test_country_year_ts(spark):
    o = clean(raw_rows([row(STATION="VMM00048820", DATE="2023-05-01T03:00:00")]), RULES).first()
    assert (o["country"], o["year"]) == ("VM", 2023) and o["ts_utc"] == datetime(2023, 5, 1, 3, 0)

def test_non_numeric_becomes_null(spark):
    assert clean(raw_rows([row(temperature="abc")]), RULES).first()["temperature"] is None

def test_wind_999_kept(spark):
    assert clean(raw_rows([row(wind_direction="999")]), RULES).first()["wind_direction"] == 999.0

def test_output_columns(spark):
    assert clean(raw_rows([row()]), RULES).columns == CURATED_COLUMNS

def test_real_fixture_runs(spark):
    out = clean(read_raw(spark, str(FIX_PSV), "psv"), RULES)
    assert out.count() > 0 and out.select("station").distinct().count() == 1
```

`BAD_QC`, `LOW`, `HIGH` lấy từ `config/ghcnh_rules.yaml` trong test, không viết cứng.

- [ ] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy nếu được phép]: `docker exec bdwf-tools python -m pytest tests/spark/test_clean.py -q` → FAIL.
- [ ] **Step 3: Cài đặt `clean`** theo 5 bước ở Interfaces. Unpivot bằng `stack()`; chọn ưu tiên bằng `row_number()` trên window `(station, ts_utc, var)`; pivot bằng `groupBy(...).pivot("var", RULE_VARIABLES).agg(first("value"))`.
- [ ] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [ ] **Step 5: Ingest đủ năm cho VN** — [Người dùng chạy]: `docker exec bdwf-tools python -m bdwf.ingest.ghcnh_ingest --years 2010-2025 --format parquet --country VM --node node-1 2>&1 | Tee-Object logs/p3_ingest_vn.log`. Ước tính: ~16 năm × ~33 file, vài trăm MB. Gửi lại log + manifest.
- [ ] **Step 6: Chạy job làm sạch** — [Người dùng chạy]: `spark-submit … clean_job.py --raw hdfs:///raw/ghcnh/parquet --years 2010-2025 --countries VM --out hdfs:///curated/ghcnh 2>&1 | Tee-Object logs/p3_clean_vn.log`. Nếu gặp lỗi schema Parquet không khớp giữa các file (cột rỗng có kiểu khác nhau), gửi log cho Claude. Cách xử lý dự kiến: trong `read_raw`, ép các cột cần dùng sang string trước khi `unionByName` từng nhóm năm, kèm thêm test cho trường hợp này.
- [ ] **Step 7: Kiểm tra** — [Claude chạy]: đọc `results/pipeline/clean/*.json`. Kỳ vọng: rows_in, rows_out, n_stations theo từng năm (29–33 trạm/năm theo spec §4.3); `hdfs dfs -ls /curated/ghcnh/country=VM/` có 16 thư mục `year=`.
> **Ghi chú từ Phase 2 (đọc trước Step 6-7; thấy từ dữ liệu thật VM 2023, xem `results/README.md` mục `p2_read_check`):**
> - **Đếm trạm theo cột `STATION`, không theo tên file hay `RemoteFile.station`.** VM 2023 có 33 file mỗi định dạng nhưng chỉ 32 giá trị `STATION` khác nhau: `GHCNh_VMUg_2023.*` và `GHCNh_VMUg_ngai-1_2023.*` là hai file trùng nhau (đo trên node-1 ngày 2026-10-29, **chưa lưu thành file kết quả**: psv giống từng byte, md5 `768003e5c31cd0c6a52f8456ca74b6c4`, 2889 dòng mỗi file, cùng `STATION` = `VMUg_ngai-1`; tái tạo bằng `docker exec bdwf-tools bash -c "hdfs dfs -cat /raw/ghcnh/psv/year=2023/GHCNh_VMUg_2023.psv | md5sum"`, tương tự cho `GHCNh_VMUg_ngai-1_2023.psv`, và `wc -l` / `head -3 | cut -d'|' -f1-4`). Bằng chứng đã commit: `size_bytes` giống nhau trong `results/cluster/manifests/VM_2023_{psv,parquet}.csv`, `n_stations` = 32 và `rows_per_station['VMUg_ngai-1']` = 5776 trong `results/pipeline/read_check/*.json`; 5776 = 2 × 2888 (suy ra từ hai file trùng). Phải khử trùng (bước 4 của `clean` đã gộp bản ghi y hệt theo `(station, ts_utc, var)`; vẫn nên kiểm tra thêm ở mức file) và **kiểm tra xem cặp trùng này có lặp lại ở 2010-2025 không** trước khi tin kỳ vọng "29-33 trạm/năm" ở Step 7.
> - **Đừng trỏ `read_raw` vào gốc `hdfs:///raw/ghcnh/<fmt>`.** Header PSV đã có cột `Year`, còn thư mục HDFS chia theo `year=YYYY`; có thể Spark suy luận partition từ gốc rồi thêm cột `year` thứ hai trùng tên (dự đoán, chưa kiểm chứng trên Spark thật). Để phòng ngừa, truyền danh sách thư mục lá `.../year=YYYY` (ví dụ `--years 2010-2025` → 16 đường dẫn), hoặc đặt `basePath` có chủ đích; thêm một test fixture 2 năm kiểm tra không có cột `year` trùng và `count` đúng.
> - **Cho Phase 3:** `git_dirty` đã thấy `true` ở cả hai kết quả `p2_read_check` (kiểm lại bằng `docker exec -w /workspace bdwf-tools git status --porcelain`); một nguyên nhân là git trong container không thấy `core.autocrlf=true` của máy chủ. Thử đặt cho service `tools` các biến `GIT_CONFIG_COUNT=1`, `GIT_CONFIG_KEY_0=core.autocrlf`, `GIT_CONFIG_VALUE_0=true`, rồi kiểm tra `git status --porcelain` trong `bdwf-tools` rỗng khi working tree sạch (chưa làm ở Phase 2). Có tính file chưa theo dõi là dirty không vẫn là câu hỏi mở cho người dùng.

- [ ] **Step 8: Commit (local)** — `src/bdwf/spark/clean.py src/bdwf/spark/jobs/clean_job.py tests/spark/test_clean.py results/pipeline/clean results/cluster/manifests` · `feat(spark): GHCNh cleaning job to /curated`.

---

### Task 3: Đưa về lưới thời gian (synop + sân bay ±30 phút)

**Yêu cầu:** FR-PRO-2

**Files:**
- Create: `src/bdwf/spark/grid.py`, `tests/spark/test_grid.py`

**Interfaces:**
- Consumes: output schema `CURATED_COLUMNS` (Task 2).
- Produces:

```python
def to_grid(df_curated: DataFrame, step_hours: int = 3, tolerance_minutes: int = 30) -> DataFrame
#   cột: station, country, ts (mốc lưới UTC, giờ chia hết step_hours), <các biến>
#   với mỗi (station, mốc, biến): giá trị khác null có |ts_utc - mốc| nhỏ nhất, |Δ| <= tolerance;
#   bằng nhau → ts_utc sớm hơn
```

- [ ] **Step 1: Viết test thất bại**

```python
def test_synop_exact_time_kept(spark):
    g = to_grid(cur([obs("03:00", t=25.0)]))
    assert g.collect()[0]["ts"] == dt("03:00") and g.collect()[0]["temperature"] == 25.0

def test_airport_nearest_within_30_min(spark):
    g = to_grid(cur([obs("02:50", t=1.0), obs("03:20", t=2.0)]))
    assert value_at(g, "03:00", "temperature") == 1.0

def test_tie_prefers_earlier(spark):
    assert value_at(to_grid(cur([obs("02:45", t=1.0), obs("03:15", t=2.0)])), "03:00", "temperature") == 1.0

def test_not_mean(spark):
    assert value_at(to_grid(cur([obs("02:50", t=10.0), obs("03:10", t=20.0)])), "03:00", "temperature") == 10.0

def test_outside_tolerance_dropped(spark):
    assert value_at(to_grid(cur([obs("02:20", t=1.0)])), "03:00", "temperature") is None

def test_nearest_is_per_variable(spark):
    g = to_grid(cur([obs("03:00", t=25.0, rh=None), obs("03:10", t=None, rh=80.0)]))
    assert (value_at(g, "03:00", "temperature"), value_at(g, "03:00", "relative_humidity")) == (25.0, 80.0)

def test_grid_hours_multiple_of_3(spark):
    hours = {r["ts"].hour for r in to_grid(cur(many_obs_30min)).collect()}
    assert hours <= {0, 3, 6, 9, 12, 15, 18, 21}

def test_step_hours_1_for_x3(spark):
    assert {r["ts"].hour for r in to_grid(cur(many_obs_30min), step_hours=1).collect()} == set(range(24))

def test_obs_near_midnight_maps_to_next_day(spark):
    assert value_at(to_grid(cur([obs("2023-01-01 23:50", t=5.0)])), "2023-01-02 00:00", "temperature") == 5.0
```

- [ ] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy nếu được phép]: `docker exec bdwf-tools python -m pytest tests/spark/test_grid.py -q` → FAIL.
- [ ] **Step 3: Cài đặt `to_grid`** — mốc = `ts_utc` làm tròn tới bội số gần nhất của `step_hours` (theo epoch giây); giữ dòng có `|Δ| <= tolerance`; với mỗi biến dùng `min_by(value, struct(abs_delta, ts_utc))` trên dòng có value khác null, `groupBy(station, country, ts)`.
- [ ] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [ ] **Step 5: Commit (local)** — `src/bdwf/spark/grid.py tests/spark/test_grid.py` · `feat(spark): nearest-in-tolerance 3h grid`.

---

### Task 4: Lưới đầy đủ, lọc trạm, nội suy khoảng ngắn, mask, kênh đặc trưng

**Yêu cầu:** FR-PRO-2

**Files:**
- Create: `src/bdwf/spark/fill.py`, `src/bdwf/spark/features.py`, `tests/spark/test_fill.py`, `tests/spark/test_features.py`

**Interfaces:**
- Consumes: output của `to_grid` (Task 3); `STEP_HOURS` (Phase 1).
- Produces:

```python
# features.py
CHANNELS = ["temperature", "dew_point_temperature", "relative_humidity", "pressure",
            "wind_speed", "wind_dir_sin", "wind_dir_cos", "visibility"]
def add_wind_sincos(df: DataFrame) -> DataFrame     # 999 → (0.0, 0.0); null → (null, null); khác → sin/cos(radians)
def add_pressure(df: DataFrame) -> DataFrame        # pressure = coalesce(sea_level_pressure, altimeter)
def select_channels(df: DataFrame) -> DataFrame     # station, country, ts, *CHANNELS

# fill.py
def complete_grid(df_grid: DataFrame, start: str, end: str, step_hours: int = 3) -> DataFrame
#   mọi (station, ts) trong [start, end]; dòng thiếu có giá trị null
def station_coverage(df_grid: DataFrame) -> DataFrame   # station, coverage = tỷ lệ mốc có temperature khác null (PD-7)
def filter_stations(df_grid: DataFrame, min_coverage: float = 0.8) -> tuple[DataFrame, DataFrame]
#   (df đã lọc, bảng coverage của mọi trạm kèm cột kept)
def interpolate_short_gaps(df: DataFrame, cols: list[str], max_gap: int = 2) -> DataFrame
#   thêm mask_<col> (1 nếu ban đầu khác null, ngược lại 0); khoảng null dài <= max_gap nằm giữa
#   hai giá trị thật của cùng trạm → nội suy tuyến tính; còn lại giữ null
```

Thứ tự áp dụng trong `build_dataset` (Task 6): `to_grid → add_wind_sincos → add_pressure → select_channels → complete_grid → filter_stations → interpolate_short_gaps(CHANNELS)`. Đổi hướng gió sang sin/cos **trước** khi nội suy để không nội suy góc.

- [ ] **Step 1: Viết test thất bại**

```python
# test_features.py
def test_wind_999_is_calm(spark):
    r = add_wind_sincos(df(wind_direction=[999.0])).first()
    assert (r["wind_dir_sin"], r["wind_dir_cos"]) == (0.0, 0.0)

def test_wind_90_degrees(spark):
    r = add_wind_sincos(df(wind_direction=[90.0])).first()
    assert r["wind_dir_sin"] == pytest.approx(1.0) and r["wind_dir_cos"] == pytest.approx(0.0, abs=1e-9)

def test_wind_null_stays_null(spark):
    r = add_wind_sincos(df(wind_direction=[None])).first()
    assert r["wind_dir_sin"] is None and r["wind_dir_cos"] is None

def test_pressure_coalesce(spark):
    rows = add_pressure(df(sea_level_pressure=[1010.0, None], altimeter=[None, 1012.0])).collect()
    assert [r["pressure"] for r in rows] == [1010.0, 1012.0]

def test_select_channels_order(spark):
    assert select_channels(full_df).columns == ["station", "country", "ts", *CHANNELS]

# test_fill.py
def test_complete_grid_row_count(spark):
    g = complete_grid(two_stations_sparse, "2023-01-01 00:00", "2023-01-02 21:00")
    assert g.count() == 2 * 16

def test_coverage_counts_real_temperature_only(spark):
    cov = {r["station"]: r["coverage"] for r in station_coverage(grid_with_8_of_10_temp).collect()}
    assert cov["S1"] == pytest.approx(0.8)

def test_filter_keeps_exactly_80_percent(spark):
    kept, cov = filter_stations(grid_s1_80pct_s2_79pct, 0.8)
    assert {r["station"] for r in kept.select("station").distinct().collect()} == {"S1"}
    assert cov.filter("kept = false").count() == 1

def test_gap_of_one_and_two_interpolated(spark):
    assert series(interpolate_short_gaps(s([1.0, None, 3.0]), ["temperature"])) == [1.0, 2.0, 3.0]
    assert series(interpolate_short_gaps(s([0.0, None, None, 3.0]), ["temperature"])) == [0.0, 1.0, 2.0, 3.0]

def test_gap_of_three_not_interpolated(spark):
    assert series(interpolate_short_gaps(s([0.0, None, None, None, 4.0]), ["temperature"])) == [0.0, None, None, None, 4.0]

def test_interpolated_points_have_mask_zero(spark):
    assert masks(interpolate_short_gaps(s([1.0, None, 3.0]), ["temperature"])) == [1, 0, 1]

def test_edges_not_interpolated(spark):
    assert series(interpolate_short_gaps(s([None, 1.0, None]), ["temperature"])) == [None, 1.0, None]

def test_no_interpolation_across_stations(spark):
    # S1 = [1, None], S2 = [None, 3] liền kề theo thứ tự → không nội suy
    assert all_values(interpolate_short_gaps(two_station_edge, ["temperature"])).count(None) == 2
```

- [ ] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy nếu được phép]: `docker exec bdwf-tools python -m pytest tests/spark/test_fill.py tests/spark/test_features.py -q` → FAIL.
- [ ] **Step 3: Cài đặt** — `complete_grid`: danh sách trạm × `sequence(start, end, interval step_hours hours)` rồi `explode`, `left join`. `interpolate_short_gaps`: window `partitionBy(station).orderBy(ts)`; với mỗi cột lấy `last(col, ignorenulls)` và `first(col, ignorenulls)` kèm `ts` của chúng ở hai phía; số mốc thiếu = (ts_sau − ts_trước)/bước − 1; nội suy khi ≤ `max_gap`.
- [ ] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [ ] **Step 5: Commit (local)** — `src/bdwf/spark/fill.py src/bdwf/spark/features.py tests/spark/test_fill.py tests/spark/test_features.py` · `feat(spark): complete grid, station filter, short-gap interpolation, masks`.

---

### Task 5: Thống kê chuẩn hóa chỉ trên train

**Yêu cầu:** FR-PRO-2, so sánh công bằng (CLAUDE.md §3)

**Files:**
- Create: `src/bdwf/spark/normalize.py`, `tests/spark/test_normalize.py`

**Interfaces:**
- Consumes: output của `interpolate_short_gaps` (cột `CHANNELS` + `mask_<kênh>`); `SPLITS` (Phase 1).
- Produces:

```python
def compute_train_stats(df_features: DataFrame, channels: list[str], split: str = "train") -> DataFrame
#   cột: station, channel, mean, std, n, std_was_zero
#   chỉ dùng dòng có ts trong SPLITS[split] và mask_<kênh> = 1; std = stddev_pop;
#   std null/0 → std = 1.0, std_was_zero = true
def stats_to_json(stats_rows: list[Row]) -> dict     # {"<station>__<channel>": {"mean", "std", "n", "std_was_zero"}}
```

- [ ] **Step 1: Viết test thất bại**

```python
def test_stats_ignore_val_test(spark):
    a = stats_dict(compute_train_stats(features(train=[1.0, 3.0], val=[100.0], test=[-50.0]), ["temperature"]))
    b = stats_dict(compute_train_stats(features(train=[1.0, 3.0], val=[7.0], test=[9.0]), ["temperature"]))
    assert a == b and a[("S1", "temperature")]["mean"] == 2.0

def test_stats_ignore_masked_points(spark):
    # giá trị nội suy (mask 0) = 1000 không được tính
    assert stats_dict(compute_train_stats(features_with_interpolated_1000, ["temperature"]))[("S1", "temperature")]["mean"] == 2.0

def test_population_std(spark):
    assert stats_dict(compute_train_stats(features(train=[1.0, 3.0]), ["temperature"]))[("S1", "temperature")]["std"] == pytest.approx(1.0)

def test_constant_channel_flagged(spark):
    s = stats_dict(compute_train_stats(features(train=[5.0, 5.0]), ["temperature"]))[("S1", "temperature")]
    assert s["std"] == 1.0 and s["std_was_zero"] is True

def test_train_boundary_inclusive(spark):
    # mốc 2021-12-31 21:00 thuộc train, 2022-01-01 00:00 thì không
    assert stats_dict(compute_train_stats(boundary_features, ["temperature"]))[("S1", "temperature")]["n"] == 1
```

- [ ] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy nếu được phép]: `docker exec bdwf-tools python -m pytest tests/spark/test_normalize.py -q` → FAIL.
- [ ] **Step 3: Cài đặt** — unpivot `CHANNELS` + mask bằng `stack()`, lọc, `groupBy(station, channel).agg(avg, stddev_pop, count)`.
- [ ] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [ ] **Step 5: Commit (local)** — `src/bdwf/spark/normalize.py tests/spark/test_normalize.py` · `feat(spark): train-only normalization stats`.

---

### Task 6: `build_dataset` cho VN / toàn cầu bằng một tham số phạm vi

**Yêu cầu:** FR-PRO-2, FR-PRO-3

**Files:**
- Create: `src/bdwf/spark/build_dataset.py`, `src/bdwf/spark/jobs/build_job.py`, `tests/spark/test_build_dataset.py`

**Interfaces:**
- Consumes: mọi hàm của Task 2–5.
- Produces (Phase 4, 6, 8 dùng):

```python
def build_dataset(spark, curated_path: str, out_path: str, scope: str, rules: dict, *,
                  countries: list[str] | None = None, start: str = "2010-01-01 00:00",
                  end: str = "2025-12-31 21:00", step_hours: int = 3,
                  min_coverage: float = 0.8, max_gap: int = 2, write_wide: bool | None = None) -> dict
#   scope "vn" → countries=["VM"]; "global" → không lọc quốc gia; "region" → countries bắt buộc
#   write_wide mặc định True cho vn/region, False cho global
#   trả về meta (cũng ghi ra <out_path>/meta.json)
```

Bố cục đầu ra (PD-11):

| Đường dẫn | Nội dung |
|---|---|
| `<out>/grid/` | Parquet: station, country, ts, `CHANNELS`, `mask_<kênh>` (global: `partitionBy("country")`) |
| `<out>/wide_values/` | Parquet một file: `ts` + cột `<station>__<kênh>`, trạm sắp theo tên, kênh theo thứ tự `CHANNELS` |
| `<out>/wide_mask/` | Cùng cột như `wide_values`, giá trị 0/1 |
| `<out>/stats.json` | `stats_to_json(...)` |
| `<out>/coverage.json` | độ phủ từng trạm + `kept` |
| `<out>/meta.json` | scope, countries, stations, channels, columns, start, end, step_hours, n_steps, splits, min_coverage, max_gap, rules_version, git_commit, stats_fallback_stations |

Độ phủ (≥ 80%) được tính trên toàn khoảng `[start, end]`, nên scope `global`/`region` **phải** truyền `start`/`end` bằng giai đoạn thật sự đã ingest (Phase 6, 8). Job `build_job.py` bắt buộc có `--start/--end` khi `--scope` khác `vn`. Thêm test `test_global_requires_explicit_range` trong Step 1.

Trạm không có dòng train (chỉ gặp ở global) thì tính thống kê trên mọi năm có dữ liệu và ghi tên vào `stats_fallback_stations`. Global chỉ dùng cho đo hiệu năng E5, không chấm độ chính xác.

- [ ] **Step 1: Viết test thất bại** (curated tổng hợp: 3 trạm VM + 1 trạm TH, 6 ngày, một trạm VM phủ < 80%)

```python
def test_vn_scope_outputs(spark, tmp_path):
    meta = build_dataset(spark, CUR, str(tmp_path / "vn"), "vn", RULES, start=S, end=E)
    assert meta["stations"] == ["VMS1", "VMS2"]            # VMS3 bị lọc, TH không thuộc VN
    assert meta["columns"] == [f"{s}__{c}" for s in meta["stations"] for c in CHANNELS]
    for name in ("grid", "wide_values", "wide_mask", "stats.json", "meta.json", "coverage.json"):
        assert (tmp_path / "vn" / name).exists()

def test_wide_time_axis_continuous(spark, tmp_path):
    meta = build_dataset(spark, CUR, str(tmp_path / "vn"), "vn", RULES, start=S, end=E)
    ts = pd.read_parquet(tmp_path / "vn" / "wide_values")["ts"]
    assert ts.is_monotonic_increasing and (ts.diff().dropna() == pd.Timedelta(hours=3)).all()
    assert len(ts) == meta["n_steps"]

def test_mask_matches_values(spark, tmp_path):
    v, m = read_wide(tmp_path / "vn")
    assert ((m == 1) <= v.notna()).all().all()            # mask 1 thì luôn có giá trị
    assert set(np.unique(m.values)) <= {0, 1}

def test_global_scope_keeps_other_countries_and_no_wide(spark, tmp_path):
    meta = build_dataset(spark, CUR, str(tmp_path / "gl"), "global", RULES, start=S, end=E)
    assert "THS1" in meta["stations"] and not (tmp_path / "gl" / "wide_values").exists()

def test_region_requires_countries(spark, tmp_path):
    with pytest.raises(ValueError):
        build_dataset(spark, CUR, str(tmp_path / "r"), "region", RULES)

def test_unknown_scope_raises(spark, tmp_path):
    with pytest.raises(ValueError):
        build_dataset(spark, CUR, str(tmp_path / "x"), "asia", RULES)

def test_global_requires_explicit_range():
    with pytest.raises(SystemExit):
        build_job.parse_args(["--scope", "global", "--curated", "c", "--out", "o"])   # thiếu --start/--end
```

- [ ] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy nếu được phép]: `docker exec bdwf-tools python -m pytest tests/spark/test_build_dataset.py -q` → FAIL.
- [ ] **Step 3: Cài đặt `build_dataset`** — ghép theo thứ tự ở Task 4. Wide: `groupBy("ts").pivot("station", stations)` trên dạng dài (station, ts, channel, value) với cột đặt tên `<station>__<kênh>`, `coalesce(1)`, sắp theo `ts`. Thống kê và độ phủ là bảng nhỏ (≤ vài nghìn dòng) nên được `collect()` để ghi JSON. Ghi JSON lên HDFS bằng Hadoop FileSystem API qua `spark._jvm`; đường dẫn local thì ghi trực tiếp.
- [ ] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [ ] **Step 5: Chạy thật cho VN** — [Người dùng chạy]: `spark-submit --py-files /workspace/dist/bdwf.zip … build_job.py --scope vn --curated hdfs:///curated/ghcnh --out hdfs:///features/vn_3h 2>&1 | Tee-Object logs/p3_build_vn.log`, sau đó `hdfs dfs -cat /features/vn_3h/meta.json`. Gửi lại log + meta.
- [ ] **Step 6: Kiểm tra** — [Claude chạy]: đọc meta + `results/pipeline/build/*.json`. Ghi lại số trạm giữ/loại và độ phủ thật (spec dự kiến ~30 trạm, ~46–47 nghìn mốc; số thật có thể khác và phải ghi đúng số thật). `n_steps` phải bằng số mốc 3 giờ từ 2010-01-01 00:00 đến 2025-12-31 21:00 = 46.752.
- [ ] **Step 7: Commit (local)** — `src/bdwf/spark/build_dataset.py src/bdwf/spark/jobs/build_job.py tests/spark/test_build_dataset.py results/pipeline/build` · `feat(spark): build VN/global 3h feature sets`.

---

### Task 7: Thống kê mô tả dataset

**Yêu cầu:** FR-PRO-4

**Files:**
- Create: `src/bdwf/spark/describe.py`, `src/bdwf/spark/jobs/describe_job.py`, `tests/spark/test_describe.py`
- Create (khi chạy): `results/pipeline/profile/*.json`, `results/pipeline/profile/*.csv`, `results/figures/describe_*.png`

**Interfaces:**
- Consumes: `read_raw`, `clean`, `/curated`, `/features/vn_3h`.
- Produces:

```python
def raw_profile(df_raw: DataFrame, rules: dict) -> dict
#   n_records, n_stations, records_per_station_year (bảng nhỏ), n_exact_duplicates,
#   n_multi_record_slots (số (station, ts) có > 1 bản ghi), missing_ratio theo biến
def interval_profile(df_curated: DataFrame) -> dict
#   phân phối Δt giữa hai quan trắc liên tiếp của từng trạm: histogram theo bin phút
#   [0,30), [30,60), [60,180), 180, (180, ∞); tỷ lệ quan trắc rơi đúng mốc 3 giờ
def feature_profile(features_path: str) -> dict
#   theo trạm × kênh: tỷ lệ mask=1, tỷ lệ nội suy, tỷ lệ thiếu dài; bảng ở dạng CSV
```

Dung lượng trên HDFS lấy bằng `hdfs dfs -du -s` cho từng vùng (`/raw/ghcnh/psv/year=2023`, `/raw/ghcnh/parquet/...`, `/curated`, `/features/vn_3h`), ghi vào cùng file kết quả.

- [ ] **Step 1: Viết test thất bại**

```python
def test_raw_profile_counts_duplicates_and_multi_slots(spark):
    p = raw_profile(raw_rows([row(), row(), row(temperature_Report_Type=OTHER)]), RULES)
    assert p["n_records"] == 3 and p["n_exact_duplicates"] == 1 and p["n_multi_record_slots"] == 1

def test_missing_ratio(spark):
    assert raw_profile(raw_rows([row(temperature="1"), row(temperature="")]), RULES)["missing_ratio"]["temperature"] == 0.5

def test_interval_profile_synop_vs_airport(spark):
    p = interval_profile(cur(synop_every_3h + airport_every_30min))
    assert p["by_station"]["SYN"]["share_on_3h_grid"] == 1.0
    assert p["by_station"]["AIR"]["hist"]["[30,60)"] > 0
```

- [ ] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy nếu được phép]: `docker exec bdwf-tools python -m pytest tests/spark/test_describe.py -q` → FAIL.
- [ ] **Step 3: Cài đặt** `describe.py` + job (`write_result("describe", …)` + CSV bảng theo trạm) + hàm vẽ trong `bdwf.experiments.plots` (`plot_coverage_heatmap(csv, png)`, `plot_interval_hist(json, png)`).
- [ ] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [ ] **Step 5: Chạy thật** — [Người dùng chạy]: `spark-submit … describe_job.py --year-raw 2023 --curated hdfs:///curated/ghcnh --features hdfs:///features/vn_3h 2>&1 | Tee-Object logs/p3_describe.log`.
> **Ghi chú từ Phase 2:** `raw_profile` đếm `n_stations` và `records_per_station_year` theo cột `STATION`, không theo tên file; 2023 VM có 33 file nhưng 32 `STATION` vì cặp file trùng `VMUg`/`VMUg_ngai-1` (xem ghi chú ở Task 2). `n_exact_duplicates` phải tính cả cặp trùng này; Step 5 đọc `--year-raw 2023` qua thư mục lá `year=2023`, không qua gốc `/raw/ghcnh/<fmt>`.

- [ ] **Step 6: Vẽ hình** — [Claude chạy]: `.venv/Scripts/python -m bdwf.experiments.plots describe --in results/pipeline/profile --out results/figures`.
- [ ] **Step 7: Commit (local)** — `src/bdwf/spark/describe.py src/bdwf/spark/jobs/describe_job.py src/bdwf/experiments/plots.py tests/spark/test_describe.py results/pipeline/profile results/figures` · `feat(spark): dataset descriptive statistics`.

---

### Task 8: Export tập VN cho huấn luyện

**Yêu cầu:** FR-PRO-5

**Files:**
- Create: `src/bdwf/spark/export.py`, `tests/spark/test_export.py`, `infra/scripts/export_vn.ps1`
- Create: `tests/helpers/__init__.py`, `tests/helpers/tiny_export.py` — `make_tiny_export(dir, *, drop_row=None, mask_drop_col=False, long_gap_row=None, interp_row=None) -> Path` (2 trạm `VMS1`, `VMS2` × 8 kênh, 10 mốc 3 giờ, có `stats.json`, `meta.json`, `coverage.json`); Phase 4 dùng lại

**Interfaces:**
- Consumes: bố cục `/features/vn_3h/` (Task 6).
- Produces:

```python
def check_export(local_dir: Path) -> dict
#   thuần pyarrow/pandas (không cần Spark); kiểm tra: wide_values và wide_mask cùng cột == meta["columns"],
#   số dòng == meta["n_steps"], ts liên tục bước 3 giờ, mask ∈ {0,1}, stats.json có đủ mọi cột
#   trả về {"n_steps", "n_columns", "mask_ratio", "ok": True}; lỗi → AssertionError có thông báo rõ
def write_kaggle_metadata(local_dir: Path, dataset_slug: str) -> Path     # dataset-metadata.json
```

Thư mục local: `data/vn_3h/` (gitignore) chứa `wide_values.parquet`, `wide_mask.parquet`, `stats.json`, `meta.json`, `coverage.json`, `dataset-metadata.json`.

- [ ] **Step 1: Viết test thất bại**

```python
def test_check_export_ok(tmp_path):
    make_tiny_export(tmp_path)                       # 2 trạm × 8 kênh, 10 mốc
    r = check_export(tmp_path)
    assert r["ok"] and r["n_columns"] == 16 and r["n_steps"] == 10

def test_check_export_detects_gap(tmp_path):
    make_tiny_export(tmp_path, drop_row=4)
    with pytest.raises(AssertionError, match="3h"):
        check_export(tmp_path)

def test_check_export_detects_column_mismatch(tmp_path):
    make_tiny_export(tmp_path, mask_drop_col=True)
    with pytest.raises(AssertionError, match="columns"):
        check_export(tmp_path)
```

- [ ] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/spark/test_export.py -q` → FAIL.
- [ ] **Step 3: Cài đặt** `export.py` và `export_vn.ps1` (gọi `hdfs dfs -get` trong `bdwf-tools` vào `/workspace/data/vn_3h/`, ghép part file thành một file Parquet mỗi loại, chạy `check_export`).
- [ ] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [ ] **Step 5: Export và đưa lên Kaggle** — [Người dùng chạy]:

### Lệnh cần bạn chạy: export tập VN và tạo Kaggle Dataset

**Chạy ở:** node-1 · PowerShell
**Lệnh:**
```powershell
powershell -File infra/scripts/export_vn.ps1 2>&1 | Tee-Object logs/p3_export.log
kaggle datasets create -p data/vn_3h --dir-mode zip
```
**Lệnh này làm gì:** kéo `/features/vn_3h/` từ HDFS về `data/vn_3h/`, kiểm tra tính toàn vẹn, rồi tạo Kaggle Dataset **riêng tư** (mặc định của `kaggle datasets create`).
**Ước tính:** vài chục MB · **Rủi ro:** đẩy dữ liệu lên dịch vụ ngoài (riêng tư); xóa được trên Kaggle.
**Kiểm tra kết quả:** log có `"ok": true`; Kaggle hiện dataset mới.
**Gửi lại cho Claude:** log + slug dataset Kaggle.

- [ ] **Step 6: Ghi kết quả** — [Claude chạy]: `write_result("p3_export", config={slug, hdfs_path}, metrics=check_export(...))`.
- [ ] **Step 7: Commit (local)** — `src/bdwf/spark/export.py tests/spark/test_export.py infra/scripts/export_vn.ps1 results/pipeline/export` · `feat(spark): export VN dataset for training`.

**Phase 3 xong khi:** `/features/vn_3h/` có đủ 6 thành phần; thống kê mô tả và hình nằm trong `results/`; `data/vn_3h/` qua `check_export`; Kaggle Dataset đã tạo.
