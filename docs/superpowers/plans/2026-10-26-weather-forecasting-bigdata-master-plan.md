# Kế hoạch thực thi tổng: Hệ thống dự báo thời tiết trên dữ liệu lớn

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> Dự án này dùng **superpowers:subagent-driven-development** (người dùng đã chọn). Sau **mỗi task** (đã review + commit local) thì dừng, báo ngắn và hỏi người dùng có làm task tiếp không; báo cáo phase đầy đủ **sau mỗi phase** (CLAUDE.md §2, §6). Cách xử lý bước "[Người dùng chạy]" giữa chừng: xem mục 8.

**Goal:** Xây hệ thống HDFS + Spark trên cụm 3 laptop thật, xử lý NOAA GHCNh thành tập Việt Nam bước 3 giờ, so sánh Baseline A (iTransformer theo trạm), Baseline B (DLinear) và Proposed (iTransformer gộp trạm), và đo các thí nghiệm hệ thống E1–E8.

**Architecture:** Mỗi laptop chạy cùng một image Docker `bdwf-node` (Hadoop + Spark + Python), `network_mode: host`, nối với nhau qua Tailscale. Spark làm sạch `/raw` → `/curated` → `/features`, rồi dự báo phân tán bằng `mapInPandas`. Huấn luyện chạy ngoài cụm (Kaggle / RTX 3070) bằng PyTorch với model class gốc của `thuml/Time-Series-Library`; phần nhóm viết (dataset VN, loss/metric có mask, train loop, export checkpoint) nằm trong `src/bdwf/`.

**Tech Stack:** Docker + WSL2 (mirrored networking), Tailscale, Java 11, Hadoop 3.4.1, Spark 3.5.3 (standalone), Python 3.10, PySpark, pandas, pyarrow, PyTorch, pytest, Kafka 3.8 (X1).

**Spec:** `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md`. Đọc kèm `docs/PRD.md` (mã yêu cầu), `docs/architecture.md` (AD-1…AD-11), `CLAUDE.md`, `.claude/rules/heavy-commands.md`.

---

## 1. Danh sách file kế hoạch

| Phase | File | Yêu cầu chính | Mức chi tiết |
|---|---|---|---|
| — | `2026-10-26-weather-forecasting-bigdata-master-plan.md` (file này) | Ràng buộc chung, cấu trúc repo, interface xuyên phase | — |
| 1 | [`2026-10-26-phase-01-weather-reproduction.md`](2026-10-26-phase-01-weather-reproduction.md) | G1, FR-ML-1, FR-ML-2, FR-EXP-1 | Từng bước + test |
| 2 | [`2026-10-26-phase-02-single-node-stack.md`](2026-10-26-phase-02-single-node-stack.md) | FR-INF-1 (1 máy), FR-INF-4, FR-ING-1, FR-ING-3, FR-ING-4, FR-EXP-4 | Từng bước + test |
| 3 | [`2026-10-26-phase-03-cleaning-vn-dataset.md`](2026-10-26-phase-03-cleaning-vn-dataset.md) | G3, FR-PRO-1…5 | Từng bước + test |
| 4 | [`2026-10-26-phase-04-vn-models.md`](2026-10-26-phase-04-vn-models.md) | G4, FR-ML-3…9, E4, E6 | Từng bước + test |
| 5 | [`2026-10-26-phase-05-cluster-3-nodes.md`](2026-10-26-phase-05-cluster-3-nodes.md) | G2, FR-INF-1…5, FR-ING-2, FR-EXP-2, FR-EXP-3, E1, E2, E3 | Mức task |
| 6 | [`2026-10-26-phase-06-distributed-inference.md`](2026-10-26-phase-06-distributed-inference.md) | G6, FR-SRV-1, FR-SRV-2, E5 | Mức task |
| 7 | [`2026-10-26-phase-07-streaming-x1.md`](2026-10-26-phase-07-streaming-x1.md) | X1, FR-SRV-3, E7 | Mức task |
| 8 | [`2026-10-26-phase-08-mapreduce-dense-region.md`](2026-10-26-phase-08-mapreduce-dense-region.md) | X2, X3, FR-SRV-4, E8 | Mức task |
| 9 | [`2026-10-26-phase-09-report-notes.md`](2026-10-26-phase-09-report-notes.md) | Tư liệu báo cáo (Markdown) | Mức task |

**Phase 5–9 viết ở mức task** (file, interface, tiêu chí kiểm tra). Trước khi bắt đầu mỗi phase này, việc đầu tiên là **bổ sung bước chi tiết** vào file phase dựa trên kết quả thật của các phase trước (cột GHCNh thật, mạng Tailscale thật, checkpoint thật), rồi mới thực thi.

## 2. Global Constraints

Mọi task trong mọi phase ngầm định gồm các ràng buộc này.

**Cách làm việc (CLAUDE.md §2, §6):**

- Viết và trả lời bằng tiếng Việt. Mỗi task ghi mã yêu cầu (FR-*, E*, G*, X*) nó đáp ứng.
- Mỗi task làm trọn (subagent làm → subagent review → sửa đến khi đạt → commit local), rồi dừng hỏi người dùng có làm task tiếp không; chỉ làm tiếp khi được xác nhận. Làm xong **một phase** thì dừng, viết báo cáo phase theo mẫu CLAUDE.md §6, chờ người dùng xác nhận rồi mới sang phase kế.
- Trong phase chỉ dừng giữa chừng khi: (a) gặp bước **[Người dùng chạy]**, (b) task yêu cầu người dùng chốt một quyết định (ví dụ thứ tự ưu tiên nguồn ở Phase 3 Task 1), (c) test/lệnh thất bại mà không tự sửa được.
- Bước "Commit" của mỗi task: commit **local trên nhánh feature** sau khi task đã qua review. Không push, không merge, không commit lên `main` khi chưa được yêu cầu.
- Mọi lệnh thuộc `.claude/rules/heavy-commands.md` được viết theo mẫu **"Lệnh cần bạn chạy"** (chạy ở đâu, lệnh, làm gì, ước tính, rủi ro, kiểm tra, gửi lại gì). Gồm: `docker build/compose up`, `spark-submit`/job Spark trên dữ liệu thật, ingest NOAA, tải dataset, huấn luyện, `pip install` torch/pyspark/requirements đầy đủ, `.wslconfig`, firewall, Tailscale, lệnh xóa dữ liệu HDFS, mọi lệnh trên node-2/node-3.
- Mỗi bước kiểm tra ghi rõ một trong hai nhãn: **[Claude chạy]** (unit test/lint trên fixture nhỏ, < 1 phút, không container/GPU) hoặc **[Người dùng chạy]**.
- Test Spark cần container. Mặc định đó là **[Người dùng chạy]**. Ở Phase 2 Task 1 có bước hỏi người dùng có cho phép Claude tự chạy `docker exec bdwf-tools pytest tests/spark -q` (chỉ fixture nhỏ) không; nếu đồng ý thì ghi vào mục 2 của `.claude/rules/heavy-commands.md`.

**Luật cứng (CLAUDE.md §3):**

- Mọi con số có log hoặc file kết quả. Không ghi số ước lượng như số đo.
- Không nội suy 3 giờ → 1 giờ. Chỉ nội suy tuyến tính khoảng thiếu ≤ 2 mốc; thiếu dài dùng mask.
- Không giả cụm. Nhiều container trên một máy phải ghi là mô phỏng.
- Không `.toPandas()` / `collect()` dữ liệu lớn. Được phép `collect()` kết quả tổng hợp nhỏ (thống kê ~240 dòng, bảng đếm theo trạm).
- So sánh công bằng: A, B, Proposed dùng cùng split, cùng z-score tính trên train, cùng look-back, cùng cách điền đầu vào, cùng tập điểm đích có mask = 1.
- Chỉnh look-back/siêu tham số là **phân tích thực nghiệm**, không gọi là cải tiến.
- Code gốc `thuml/*` để nguyên trong `third_party/` (submodule, pin commit). Phần nhóm viết nằm trong `src/bdwf/` và ghi rõ trong docstring đầu file: `"Code nhóm viết (không thuộc thuml)."`.
- Không commit dữ liệu thô/đã xử lý, checkpoint, log lớn. Fixture test ≤ 200 dòng được phép commit, ghi nguồn trong `tests/fixtures/README.md`.

**Giá trị đã chốt trong spec (chép nguyên văn vào assertion, không đổi):**

| Hằng số | Giá trị | Nơi định nghĩa |
|---|---|---|
| `LOOKBACK` | 96 | `bdwf.common.splits` |
| `HORIZONS_VN` | (8, 16, 40, 56) | `bdwf.common.splits` |
| `HORIZONS_WEATHER` | (96, 192, 336, 720) | `bdwf.common.splits` |
| Weather split | 7 : 1 : 2 theo thời gian (do code gốc thực hiện) | code thuml |
| `STEP_HOURS` (VN) | 3; mốc 00, 03, …, 21 UTC | `bdwf.common.splits` |
| `SPLITS` | train 2010-01-01 00:00 → 2021-12-31 21:00; val 2022-01-01 00:00 → 2023-12-31 21:00; test 2024-01-01 00:00 → 2025-12-31 21:00 (UTC) | `bdwf.common.splits` |
| Lọc trạm | tỷ lệ mốc 3 giờ hợp lệ ≥ 0.80 trong 2010–2025 | `bdwf.spark.fill` |
| Nội suy | tuyến tính, chỉ khi khoảng thiếu ≤ 2 mốc liên tiếp | `bdwf.spark.fill` |
| Hướng gió | 999 → (sin, cos) = (0.0, 0.0); null → null | `bdwf.spark.features` |
| Sân bay | lấy bản ghi **gần nhất** trong ±30 phút quanh mốc 3 giờ, **không** lấy trung bình | `bdwf.spark.grid` |
| Nhân bản HDFS | 2 cho `/curated`, `/features`, `/models`; 1 cho dữ liệu thô chỉ dùng E2/E3 và `/predictions` | Phase 5 |
| Lặp thí nghiệm hệ thống | 1 lần đầu ghi riêng + ≥ 3 lần đo; báo trung bình ± độ lệch chuẩn của các lần đo | `bdwf.common.stats` |

## 3. Quyết định của plan (builder tự quyết theo spec §11)

Các quyết định này chưa có trong spec. Báo cáo/README phải ghi lại.

| # | Quyết định | Lý do |
|---|---|---|
| PD-1 | Một image `bdwf-node` cho mọi vai trò (namenode, datanode, spark-master, spark-worker, tools, monitor); vai trò chọn bằng tham số entrypoint | Teammate chỉ cần build/chạy một image; giống nhau trên 3 máy |
| PD-2 | Java 11, Hadoop 3.4.1, Spark 3.5.3 (`bin-hadoop3`), Python 3.10, PyTorch CPU trong image | Hadoop 3.4 chạy ổn trên Java 11; Spark 3.5 hỗ trợ Java 11; executor cần torch CPU (FR-ML-9). Phiên bản thật được in ra `results/cluster/env/` |
| PD-3 | Mô hình trên tập VN dùng model class của `thuml/Time-Series-Library` (cả iTransformer và DLinear). Repo chính thức `thuml/iTransformer` chỉ dùng cho tái hiện Weather | Hai repo cùng có package `layers/` nên không import chung một tiến trình được; Phase 1 so iTransformer TSLib với bản chính thức trên Weather để chứng minh dùng TSLib là hợp lệ (spec §5.1) |
| PD-4 | Proposed = model iTransformer của TSLib **không sửa**, chạy trên ma trận gộp ~240 kênh. Phần mới của nhóm: dataset gộp trạm, loss/metric có mask | Đúng định nghĩa spec §5.2 (token = trạm × biến); giữ tách code gốc/code nhóm |
| PD-5 | Baseline A và B dùng **một mô hình dùng chung cho mọi trạm**, mỗi mẫu là một (cửa sổ, trạm) với 8 kênh | Spec §5.2 cho phép; cùng mô hình này dùng lại cho E5 toàn cầu |
| PD-6 | Mask: 1 = quan trắc thật; 0 = thiếu **hoặc nội suy**. Giá trị nội suy chỉ dùng làm đầu vào, không được chấm | Spec: "loss và metric chỉ tính trên điểm đích có quan trắc thật" |
| PD-7 | "Mốc hợp lệ" để lọc trạm ≥ 80% = mốc có `temperature` quan trắc thật | Nhiệt độ là biến chính, có ở cả sân bay và synop |
| PD-8 | Kênh mỗi trạm (8): `temperature, dew_point_temperature, relative_humidity, pressure, wind_speed, wind_dir_sin, wind_dir_cos, visibility`; `pressure = coalesce(sea_level_pressure, altimeter)` | Spec §4.3 (synop dùng sea_level_pressure, sân bay dùng altimeter) |
| PD-9 | Quy tắc cửa sổ: một cửa sổ thuộc split chứa **toàn bộ** H bước đích; look-back được phép lấn sang split trước | Giống cách code thuml cắt biên (`border1 = border - seq_len`); không rò rỉ vì đích luôn nằm trong split |
| PD-10 | Checkpoint xuất 2 dạng: `state_dict.pt` + `config.json` (để train tiếp) và `model.ts` (TorchScript trace, CPU) cho Spark executor/streaming | Executor chỉ cần torch, không cần code thuml (FR-ML-9) |
| PD-11 | Lưu `/features/vn_3h/` ở hai dạng: `grid/` (mỗi dòng = trạm × thời điểm, 8 cột giá trị + 8 cột mask) cho Spark, và `wide_values/` + `wide_mask/` (thời gian × ~240 cột) cho huấn luyện | Spark cần dạng dài để chia theo trạm; DataLoader cần ma trận |
| PD-12 | `to_grid(..., step_hours=3)` có tham số bước; VN luôn dùng 3; chỉ X3 (dữ liệu gốc đã theo giờ) dùng 1 | Không chặn đường X3 (spec §10) mà không nội suy 3h → 1h |
| PD-13 | Bộ đo CPU/RAM là service `monitor` (psutil, 1 giây/mẫu) trong compose của mỗi node, ghi CSV có timestamp | Teammate không phải chạy thêm lệnh; ghép với khoảng thời gian chạy job sau |
| PD-14 | Một seed (2021, mặc định của thuml) cho thí nghiệm độ chính xác; ghi seed vào file kết quả | Spec không yêu cầu nhiều seed; hạn GPU Kaggle |

## 4. Cấu trúc repo đích

```
infra/
  docker/Dockerfile, entrypoint.sh, requirements-node.txt
  conf/            core-site.xml.tmpl, hdfs-site.xml.tmpl, spark-defaults.conf.tmpl, spark-env.sh.tmpl
  compose/         single-node.yaml, node1.yaml, worker.yaml, .env.example
  scripts/         render_conf.py, print_versions.sh, setup-node.ps1, open-firewall.ps1
  README-teammate.md
third_party/
  iTransformer/            (git submodule, pin commit)
  Time-Series-Library/     (git submodule, pin commit)
config/
  ghcnh_rules.yaml         (Phase 3 Task 1)
src/bdwf/
  common/   results.py, env.py, splits.py, stats.py, timing.py, monitor.py
  ingest/   noaa.py, hdfs.py, ghcnh_ingest.py, manifest.py
  spark/    session.py, schema.py, rules.py, clean.py, grid.py, fill.py, features.py, normalize.py,
            build_dataset.py, describe.py, export.py, windows.py, predict.py, jobs/
  ml/       windows.py, vn_data.py, masked.py, evaluate.py, models.py, train.py, export.py, run_vn.py
  experiments/ weather_parse.py, weather_compare.py, e1_formats.py, e2_job.py, e3_scaling.py,
               e5_predict.py, e6_tradeoff.py, plots.py
  streaming/ producer.py, stream_job.py, dashboard.py        (X1)
  mapreduce/ mapper.py, reducer.py                            (X2)
tests/      common/, ingest/, spark/, ml/, experiments/, infra/, streaming/, mapreduce/, helpers/, fixtures/
notebooks/  kaggle_weather_repro.ipynb, kaggle_vn_train.ipynb
results/    weather/, vn/, env/, manifests/, E1/ … E8/, figures/   (CSV/JSON nhỏ, có commit)
report/     tư liệu Markdown (Phase 9)
data/ logs/ checkpoints/                                      (gitignore)
pyproject.toml, requirements-dev.txt, requirements-ml.txt
```

## 5. Interface xuyên phase

Mỗi phase file lặp lại phần liên quan trong khối **Interfaces** của task. Đây là bản gốc; đổi tên ở đây thì phải đổi ở mọi phase.

**`bdwf.common` (Phase 1, 2, 5)**

```python
# results.py
def write_result(experiment: str, config: dict, metrics: dict, *, out_dir: str | Path = "results",
                 env: dict | None = None, run_index: int | None = None, notes: str = "") -> Path
#   -> results/<experiment>/<YYYYmmddTHHMMSSZ>_<commit7>[_r<run_index>].json
#   keys: experiment, timestamp_utc, git_commit, git_dirty, config, env, metrics, run_index, notes

# env.py
def git_commit(repo: str | Path = ".") -> tuple[str, bool]      # (hash đầy đủ, dirty)
def collect_env() -> dict                                       # hostname, os, cpu, cpu_count, ram_gb, python, packages, gpu

# splits.py
LOOKBACK = 96; HORIZONS_VN = (8, 16, 40, 56); HORIZONS_WEATHER = (96, 192, 336, 720); STEP_HOURS = 3
SPLITS: dict[str, tuple[str, str]]                              # như bảng mục 2
def split_index_range(ts: pd.DatetimeIndex, split: str) -> tuple[int, int]   # [i0, i1) theo SPLITS

# stats.py
def summarize_runs(values: list[float]) -> dict                 # first_run, mean, std, n_measured; cần len >= 4

# timing.py
class Timer: ...                                                # context manager, thuộc tính .seconds

# monitor.py (Phase 5)
def sample_forever(out_csv: str | Path, interval_s: float = 1.0, node: str = "") -> None
def summarize_interval(monitor_csv: Path, start_utc: str, end_utc: str) -> dict

# experiments/runner.py (Phase 5)
def run_repeated(fn: Callable[[], dict], n_measured: int = 3) -> dict   # 1 lần đầu + n_measured lần đo
```

**`bdwf.ingest` (Phase 2, 5)**

```python
@dataclass(frozen=True)
class RemoteFile: key: str; size: int; station: str; year: int; fmt: str   # fmt in {"psv","parquet"}

def parse_list_xml(xml_text: str) -> tuple[list[RemoteFile], str | None]   # (file, continuation token)
def list_files(year: int, fmt: str, country: str | None = None) -> list[RemoteFile]
def hdfs_path_for(f: RemoteFile, raw_root: str = "/raw/ghcnh") -> str      # /raw/ghcnh/<fmt>/year=<YYYY>/<tên file>
class HdfsClient(Protocol): list_names(hdfs_dir) -> set[str]; put(local: Path, hdfs_path: str) -> None
def ingest(files, hdfs: HdfsClient, download, tmp_dir: Path, *, raw_root="/raw/ghcnh", retries=3) -> IngestReport
def write_manifest(report: IngestReport, path: Path, node: str, raw_root: str = "/raw/ghcnh") -> None
#   CSV: key,hdfs_path,size_bytes,status,fetched_at_utc,node,error
def read_manifest(path: Path) -> list[RemoteFile]
def parse_years(spec: str) -> list[int]                                   # "2023" | "2010-2025" | "2019,2023"
```

**`bdwf.spark` (Phase 3, 5, 6, 8)**

```python
def get_spark(app_name: str) -> SparkSession                    # master lấy từ env SPARK_MASTER_URL, mặc định local[*]
def read_raw(spark, path: str, fmt: str) -> DataFrame           # psv: mọi cột string; thêm source_file
def load_rules(path: str = "config/ghcnh_rules.yaml") -> dict   # bdwf.spark.rules, thuần Python
def clean(df_raw: DataFrame, rules: dict) -> DataFrame          # -> schema CURATED_COLUMNS
def to_grid(df_curated: DataFrame, step_hours: int = 3, tolerance_minutes: int = 30) -> DataFrame
def add_wind_sincos(df) -> DataFrame; def add_pressure(df) -> DataFrame; def select_channels(df) -> DataFrame
def complete_grid(df_grid: DataFrame, start: str, end: str, step_hours: int = 3) -> DataFrame
def station_coverage(df_grid: DataFrame) -> DataFrame           # station, coverage
def filter_stations(df_grid: DataFrame, min_coverage: float = 0.8) -> tuple[DataFrame, DataFrame]
def interpolate_short_gaps(df: DataFrame, cols: list[str], max_gap: int = 2) -> DataFrame   # thêm mask_<col>
def compute_train_stats(df_features: DataFrame, channels: list[str], split: str = "train") -> DataFrame
#   station, channel, mean, std, n, std_was_zero
def build_dataset(spark, curated_path: str, out_path: str, scope: str, rules: dict, *,
                  countries=None, start="2010-01-01 00:00", end="2025-12-31 21:00", step_hours=3,
                  min_coverage=0.8, max_gap=2, write_wide=None) -> dict     # scope in {"vn","global","region"}
def make_windows(df_grid, stats: dict, lookback: int, horizon: int, target_range=None, last_n=None) -> DataFrame  # Phase 6
def predict_windows(df_windows: DataFrame, model_dir: str, batch_size: int = 256) -> DataFrame                 # Phase 6
CHANNELS = ["temperature", "dew_point_temperature", "relative_humidity", "pressure",
            "wind_speed", "wind_dir_sin", "wind_dir_cos", "visibility"]
```

**`bdwf.ml` (Phase 4, 6, 7, 8)**

```python
def window_starts(n_steps: int, lookback: int, horizon: int, target_range: tuple[int, int]) -> np.ndarray
#   start s hợp lệ khi s >= 0, [s+lookback, s+lookback+horizon) nằm trong [t0, t1) (PD-9)
def slice_window(values: np.ndarray, s: int, lookback: int, horizon: int) -> tuple[np.ndarray, np.ndarray]
def load_vn_arrays(data_dir, stations: list[str] | None = None) -> VNArrays
def top_stations_by_coverage(coverage_json: Path, n: int) -> list[str]
class WideWindowDataset; class StationWindowDataset     # Proposed / Baseline A, B; cùng .starts
def masked_mse(pred: Tensor, target: Tensor, mask: Tensor) -> Tensor
def masked_mae(pred: Tensor, target: Tensor, mask: Tensor) -> Tensor
def score(pred: np.ndarray, target: np.ndarray, mask: np.ndarray, mean: np.ndarray, std: np.ndarray,
          channel_names: list[str]) -> dict                     # mse_norm, mae_norm, n_points, per_channel{mae_phys, rmse_phys}
def build_model(name: str, n_channels: int, lookback: int, horizon: int, hparams: dict) -> nn.Module   # name in {"itransformer","dlinear"}
def export_checkpoint(model, meta: dict, out_dir: str | Path, example_input: Tensor) -> Path   # state_dict.pt, config.json, model.ts
def load_torchscript_cpu(path: str | Path) -> torch.jit.ScriptModule
```

**Đường dẫn HDFS (CLAUDE.md §4):** `/raw/ghcnh/{psv,parquet}/year=YYYY/` → `/curated/ghcnh/country=XX/year=YYYY/` → `/features/vn_3h/{grid,wide_values,wide_mask}/` + `stats.json` + `meta.json`; `/features/global_3h/grid/country=XX/` → `/models/<model>_h<H>/` → `/predictions/<run_id>/`.

## 6. Review Focus

Năm lỗi dễ gặp mà spec ngụ ý nhưng không task nào tự nhiên kiểm tra. Mỗi dòng đã gắn test vào task sở hữu.

1. **Cửa sổ trượt huấn luyện và dự báo lệch nhau** (AD-9) — người dùng mong dự báo Spark trên một cửa sổ cho đúng kết quả như khi đánh giá offline. Cả hai nơi gọi chung `window_starts`/`slice_window` (Phase 4 Task 1). Test: `tests/ml/test_vn_data.py::test_loader_window_matches_shared_rule` (Phase 4 Task 3) và `tests/spark/test_spark_windows.py::test_spark_and_loader_windows_identical` (Phase 6 Task 1).
2. **Z-score rò dữ liệu val/test** — đổi dữ liệu val/test không được làm đổi thống kê chuẩn hóa. Test: `tests/spark/test_normalize.py::test_stats_ignore_val_test` (Phase 3 Task 5).
3. **Cửa sổ ở biên split** — cửa sổ test đầu tiên có đích bắt đầu đúng 2024-01-01 00:00, không cửa sổ nào có đích lấn sang split khác. Test: `tests/ml/test_windows.py::test_boundary_targets_inside_split` (Phase 4 Task 1).
4. **A/B/Proposed chấm trên tập điểm khác nhau** — một hàm `score` chung, số điểm chấm (`n_points`) bằng nhau cho cả ba. Test: `tests/ml/test_evaluate.py::test_station_and_wide_layout_same_points` (Phase 4 Task 2).
5. **Ingest bị ngắt giữa chừng** — không để lại file dở trên HDFS, chạy lại chỉ tải phần còn thiếu. Test: `tests/ingest/test_ingest.py::test_interrupted_download_leaves_no_partial_and_resumes` (Phase 2 Task 2).

## 7. Lịch và thứ tự cắt

Hôm nay 2026-10-26; giữa kỳ tuần 7 (~2026-11-01, không ưu tiên); cuối kỳ tuần 10 (~cuối tháng 11/2026). Lịch là ước tính, chỉnh khi thực tế khác.

| Tuần | Khoảng ngày | Phase | Ghi chú |
|---|---|---|---|
| 1 | 26/10 – 01/11 | 1, 2 | Phase 1 chạy trên Kaggle song song với dựng stack Phase 2 |
| 2 | 02/11 – 08/11 | 3, bắt đầu 4 | Phase 9 bắt đầu ghi tư liệu chương 1–3 |
| 3 | 09/11 – 15/11 | hết 4, 5 | Cần teammate bật máy cho Phase 5 |
| 4 | 16/11 – 22/11 | 6, 7, 8 | Dồn đo E3/E5 vào buổi cả nhóm online cùng lúc |
| — | 23/11 → hạn | 9 | Chốt tư liệu báo cáo |

Thứ tự ưu tiên khi trễ (spec §10): Phase 1–6 là lõi, phải xong trước. Phase 7, rồi 8 vẫn trong phạm vi (người dùng không muốn cắt); nếu trễ thì thu nhỏ phạm vi của chúng (ví dụ X3 ít mức token hơn), không bỏ.

## 8. Cách thực thi (subagent-driven, báo cáo theo phase)

**Đầu mỗi phase (controller = phiên chính):**
1. Phase 5–9: bổ sung bước chi tiết vào file phase trước (mục 1), rồi mới giao task.
2. Tạo/chuyển sang nhánh feature của phase, ví dụ `phase-01-weather`.

**Mỗi task:**
1. Controller giao task cho subagent implementer, kèm khối Interfaces của task và mục 2, 5 của file này.
2. Implementer làm từng bước. Bước **[Claude chạy]** thì tự chạy. Gặp bước **[Người dùng chạy]** thì **dừng ngay**, trả về cho controller trạng thái `NEEDS_USER_COMMAND` kèm khối "Lệnh cần bạn chạy" đã soạn đủ (không tự chạy, không đoán kết quả).
3. Controller chuyển nguyên khối lệnh cho người dùng, chờ output/log, rồi giao tiếp cho implementer (gửi tiếp vào cùng subagent, hoặc subagent mới kèm log) để làm các bước sau.
4. Subagent reviewer kiểm tra task theo spec và Global Constraints; implementer sửa đến khi đạt; commit local.
5. Đánh dấu `- [x]` các bước đã xong trong file phase.
6. Báo ngắn cho người dùng (task làm gì, kiểm tra gì + kết quả, commit hash, task kế tiếp) và hỏi có làm tiếp không. Chờ xác nhận rồi mới giao task kế.

**Cuối phase:** chạy tiêu chí "Phase N xong khi" ở cuối file phase, viết **một báo cáo phase** theo mẫu CLAUDE.md §6 (liệt kê các task, file, lệnh đã kiểm tra và kết quả thật, danh sách commit local), rồi dừng chờ người dùng xác nhận. Push/merge chỉ khi người dùng yêu cầu.

## 9. Bản đồ yêu cầu → phase

| Mã | Phase / Task |
|---|---|
| G1, FR-ML-1, FR-ML-2 | 1 / T2–T5 |
| G2, FR-INF-1…5, FR-ING-2 | 2 / T1 (1 máy), 5 / T1–T4 |
| G3, FR-PRO-1…5 | 3 / T1–T8 |
| G4, FR-ML-3…7, FR-ML-9 | 4 / T1–T6 |
| FR-ML-8 | 4 / T7 |
| G5 | E1–E6 ở phase 4, 5, 6 |
| G6, FR-SRV-1, FR-SRV-2 | 6 / T1–T4 |
| FR-ING-1, FR-ING-3, FR-ING-4 | 2 / T2 |
| FR-EXP-1 | 1 / T1 (dùng ở mọi phase) |
| FR-EXP-2, FR-EXP-3 | 5 / T5 (dùng ở 5, 6, 7, 8) |
| FR-EXP-4 | 2 / T1, 5 / T5 |
| NFR-1…7 | Global Constraints + Phase 2, 5 |
| E1, E2, E3 | 5 / T6, T7, T8 |
| E4, E6 | 4 / T4, T6, T7 |
| E5 | 6 / T4 |
| X1, FR-SRV-3, E7 | 7 |
| X2, FR-SRV-4, E8 | 8 / T1–T3 |
| X3 | 8 / T4–T5 |
