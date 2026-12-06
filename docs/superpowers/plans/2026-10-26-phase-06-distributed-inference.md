# Phase 6: Dự báo phân tán trên Spark; E5

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Mức chi tiết: task.** Trước khi bắt đầu, bổ sung bước chi tiết dựa trên checkpoint thật (Phase 4), số trạm toàn cầu thật trong `/features/global_3h/` và cấu hình cụm thật (Phase 5).

**Goal:** Chạy dự báo theo lô trên cụm: tạo cửa sổ bằng Spark theo đúng quy tắc của DataLoader, mỗi Python worker của executor nạp checkpoint TorchScript **một lần**, dự báo bằng `mapInPandas`, ghi `/predictions/`. Đo throughput/latency so với một tiến trình Python khi số trạm tăng, chỉ ra điểm hòa vốn (G6, E5).

**Architecture:** `build_dataset(scope="global")` (Phase 3) tạo `/features/global_3h/grid/`. `bdwf.spark.windows` dùng `window_starts`/`slice_window` (Phase 4 Task 1) trong `applyInPandas` theo trạm để sinh dòng cửa sổ (station, t_start, x phẳng L×8). `bdwf.spark.predict` dùng `mapInPandas`: cache model ở cấp module (một lần mỗi Python worker, `spark.python.worker.reuse=true`), dự báo theo lô `batch_size`. Baseline một máy đọc cùng file cửa sổ bằng pyarrow và dự báo bằng cùng model, cùng batch size.

**Tech Stack:** PySpark (`applyInPandas`, `mapInPandas`, Arrow), PyTorch CPU (TorchScript), pyarrow.

**Spec:** `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` §6.2 (dự báo phân tán, khối lượng E5), §7. Kế hoạch tổng: [`2026-10-26-weather-forecasting-bigdata-master-plan.md`](2026-10-26-weather-forecasting-bigdata-master-plan.md) (AD-9, AD-10, PD-10).

## Global Constraints

Áp dụng toàn bộ mục 2 của kế hoạch tổng. Riêng phase này:

- E5 dùng **mô hình theo trạm** (Baseline A, DLinear) trên trạm toàn cầu; **chỉ đo throughput/latency, không đánh giá độ chính xác ngoài Việt Nam** (FR-SRV-2). Proposed không tham gia E5 (AD-10).
- `build_dataset(scope="global")` phải truyền `start`/`end` **đúng các năm đã ingest** của thang (ví dụ `2023-01-01 00:00` → `2023-12-31 21:00`). Để mặc định 2010–2025 thì độ phủ của gần như mọi trạm < 80% (bị lọc hết) và `complete_grid` phình thành ~18k trạm × 46.752 mốc.
- Trạm toàn cầu được chuẩn hóa bằng thống kê của chính trạm đó (`/features/global_3h/stats.json`, có thể là `stats_fallback_stations`); ghi rõ trong báo cáo.
- Cửa sổ dự báo phải tạo bằng **cùng** `window_starts`/`slice_window` của `bdwf.ml.windows`, không viết lại quy tắc.
- Không `collect()`/`toPandas()` dữ liệu cửa sổ về driver. Baseline một máy đọc từ file, không đi qua Spark.
- Báo cáo nêu thẳng: ở quy mô nhỏ Spark chậm hơn do chi phí khởi tạo/lập lịch; điểm hòa vốn là số đo, không phải giả định.

---

### Task 1: Tạo cửa sổ dự báo bằng Spark

**Yêu cầu:** FR-SRV-1, AD-9

**Files:** `src/bdwf/spark/windows.py`, `tests/spark/test_spark_windows.py`.

**Interfaces:**
- Consumes: `window_starts`, `slice_window` (Phase 4 Task 1); `CHANNELS`; bố cục `grid/` (Phase 3 Task 6); `stats.json`.

```python
WINDOW_SCHEMA = "station string, t_start timestamp, x array<float>"     # x = L×8 phẳng theo hàng, đã z-score, thiếu dài = 0
def make_windows(df_grid: DataFrame, stats: dict, lookback: int, horizon: int,
                 target_range: tuple[str, str] | None = None, last_n: int | None = None) -> DataFrame
#   groupBy("station").applyInPandas(...): sắp theo ts, chuẩn hóa, window_starts trên chuỗi của trạm
#   target_range=None → mọi cửa sổ có đủ lookback; last_n → chỉ n cửa sổ cuối mỗi trạm
```

**Tiêu chí kiểm tra:**
- [x] `test_spark_and_loader_windows_identical` (Review Focus 1): trên `tiny_export`, các cửa sổ test Spark tạo từ `grid/` trùng từng phần tử với `WideWindowDataset`/`StationWindowDataset` (Phase 4) cho cùng trạm và `t_start`. **[Claude chạy nếu được phép]**
- [x] Test: thiếu dài → 0 sau chuẩn hóa; trạm có ít hơn `lookback` mốc → không sinh cửa sổ; số cửa sổ mỗi trạm đúng công thức.

### Task 2: Dự báo phân tán bằng `mapInPandas`

**Yêu cầu:** FR-SRV-1, FR-ML-9

**Files:** `src/bdwf/spark/predict.py`, `src/bdwf/spark/jobs/predict_job.py`, `tests/spark/test_predict.py`.

**Interfaces:**

```python
PRED_SCHEMA = "station string, t_start timestamp, horizon int, y array<float>, model string, run_id string"
def predict_windows(df_windows: DataFrame, model_dir: str, batch_size: int = 256) -> DataFrame
#   mapInPandas; model_dir chứa model.ts + config.json (Phase 4 Task 5), được thêm qua SparkFiles (addFile)
#   model nạp một lần mỗi Python worker (biến cấp module), torch.set_num_threads theo spark.task.cpus
def model_load_count() -> int        # bộ đếm số lần nạp trong worker, để test
```

Job: `predict_job.py --features hdfs:///features/<vn|global>_3h --model hdfs:///models/<run> --out hdfs:///predictions/<run_id> --stations N --batch-size B`; ghi `write_result("predict", …)` gồm n_windows, seconds, windows_per_s.

**Tiêu chí kiểm tra:**
- [x] Test (`local[2]`, model nhỏ export thật): đầu ra Spark trùng `model.ts` gọi trực tiếp trên cùng cửa sổ (atol 1e-5); số lần nạp model mỗi worker = 1 dù có nhiều batch. **[Claude chạy nếu được phép]**
- [x] Chạy trên cụm với tập test VN (Baseline A, horizon 8) → `/predictions/` có đủ cửa sổ; đối chiếu một mẫu với `test_preds.npz` của Phase 4. **[Người dùng chạy]**

### Task 3: Baseline một tiến trình Python

**Yêu cầu:** E5

**Files:** `src/bdwf/experiments/e5_single.py`, `tests/experiments/test_e5_single.py`.

**Interfaces:** `export_windows(df_windows, path)` (Spark ghi Parquet cửa sổ một lần, dùng chung cho cả hai cách); `single_process_predict(windows_parquet: Path, model_dir: Path, batch_size: int) -> dict` → seconds, n_windows, windows_per_s, latency_ms_per_batch, peak_rss_gb (đọc bằng pyarrow theo row group, không nạp hết vào RAM một lần).

**Tiêu chí kiểm tra:**
- [x] Test: kết quả trùng `predict_windows` trên cùng file nhỏ; đọc theo lô (số lô = ceil(n / batch_size)). **[Claude chạy]**

### Task 4: E5 — thang số trạm × số node, điểm hòa vốn

**Yêu cầu:** G6, E5, FR-SRV-2 (E5 là mảnh cuối của G5)

**Files:** `src/bdwf/experiments/e5_predict.py`, `tests/experiments/test_e5.py`, `results/benchmarks/E5/*.json`, `results/benchmarks/E5/summary.csv`, `results/figures/e5_*.png`.

**Interfaces:** `break_even(summary: pd.DataFrame) -> dict` → với mỗi số node, số trạm nhỏ nhất mà throughput Spark ≥ một tiến trình (nội suy tuyến tính giữa hai mức đo liền kề, ghi rõ là nội suy giữa các điểm đo); `e5_run(n_stations: int, engine: str, n_nodes: int | None, model: str) -> dict`.

**Tiêu chí kiểm tra:**
- [x] Chuẩn bị: `build_dataset(scope="global")` trên curated của các năm thang E2 (Parquet). **[Người dùng chạy]**
- [x] Test `break_even`: trường hợp có giao điểm, không có giao điểm (trả `None` + lý do), giao điểm nằm đúng tại một mức đo. **[Claude chạy]**
- [x] Thang (chốt khi bổ sung bước, dựa trên số trạm thật): ví dụ {100, 500, 1 000, 2 000, 5 000, tất cả} trạm × {một tiến trình, Spark 1/2/3 node} × {Baseline A, DLinear}; `run_repeated` 1 + 3 lần; latency/lô, throughput, CPU/RAM từng node. **[Người dùng chạy]**
- [x] `summary.csv` mean ± std; hình throughput theo số trạm, đánh dấu điểm hòa vốn; nêu chỗ bị mạng chặn (đọc block từ xa, broadcast model).

**Phase 6 xong khi:** `/predictions/` có kết quả của cụm; `results/benchmarks/E5/summary.csv` và hình cho thấy throughput theo số trạm/số node và điểm hòa vốn thật (hoặc ghi rõ là không có hòa vốn trong khoảng đã đo).
