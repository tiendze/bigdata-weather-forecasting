# Phase 1: Tái hiện iTransformer + DLinear trên Weather

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Chạy iTransformer (repo chính thức và TSLib) và DLinear (TSLib) trên Weather benchmark theo đúng giao thức paper, ghi kết quả có metadata, đặt cạnh số của paper và giải thích chênh lệch (G1).

**Architecture:** Repo gốc nằm nguyên trong `third_party/` dưới dạng submodule có pin commit. Notebook Kaggle (hoặc máy RTX 3070) chạy script gốc, không sửa gì. Phần nhóm viết chỉ gồm: bộ ghi file kết quả dùng chung, parser đọc output gốc, và bảng so sánh.

**Tech Stack:** Python 3.10, pytest, pandas; PyTorch + GPU (Kaggle / RTX 3070) cho phần chạy.

**Spec:** `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` §4.1, §5.1. Kế hoạch tổng: [`2026-10-26-weather-forecasting-bigdata-master-plan.md`](2026-10-26-weather-forecasting-bigdata-master-plan.md).

## Global Constraints

Áp dụng toàn bộ mục 2 của [`2026-10-26-weather-forecasting-bigdata-master-plan.md`](2026-10-26-weather-forecasting-bigdata-master-plan.md). Riêng phase này:

- **Không sửa một dòng nào** trong `third_party/`. Siêu tham số lấy từ script gốc, không chép lại từ trí nhớ.
- Giao thức Weather: look-back 96, horizon `HORIZONS_WEATHER = (96, 192, 336, 720)`, split 7:1:2 và MSE/MAE trên dữ liệu chuẩn hóa (code gốc tự làm).
- Số tham chiếu của paper chỉ được dùng sau khi đã đối chiếu với PDF (Task 3). Bảng trong spec §4.1 chỉ là bản nháp.
- Ghi seed, phiên bản thư viện, GPU, thời gian/epoch, bộ nhớ GPU cho mỗi lần chạy (spec §5.1).

---

### Task 1: Khung repo, `.gitignore` và bộ ghi file kết quả dùng chung

**Yêu cầu:** FR-EXP-1, NFR-6, NFR-7

**Files:**
- Create: `pyproject.toml`, `requirements-dev.txt`, `requirements-ml.txt`
- Create: `src/bdwf/__init__.py`, `src/bdwf/common/__init__.py`, `src/bdwf/common/results.py`, `src/bdwf/common/env.py`, `src/bdwf/common/splits.py`, `src/bdwf/common/stats.py`, `src/bdwf/common/timing.py`
- Create: `tests/common/test_results.py`, `tests/common/test_splits.py`, `tests/common/test_stats.py`
- Create: `results/README.md`, `tests/fixtures/README.md`
- Modify: `.gitignore` (thêm vào cuối file)

**Interfaces:**
- Consumes: không có.
- Produces: `write_result`, `git_commit`, `collect_env`, `LOOKBACK`, `HORIZONS_VN`, `HORIZONS_WEATHER`, `STEP_HOURS`, `SPLITS`, `split_index_range`, `summarize_runs`, `Timer` đúng chữ ký ở [`2026-10-26-weather-forecasting-bigdata-master-plan.md` mục 5](2026-10-26-weather-forecasting-bigdata-master-plan.md#5-interface-xuyên-phase). Mọi phase sau dùng các hàm này.

- [ ] **Step 1: Thêm vào cuối `.gitignore`**

```gitignore
# Dữ liệu, checkpoint, log lớn (CLAUDE.md §3, NFR-6)
/data/
/logs/
/checkpoints/
/third_party/*/dataset/
/third_party/*/checkpoints/
/third_party/*/results/
/third_party/*/test_results/
*.pt
*.ts
*.pth
```

Tạo `pyproject.toml` tối thiểu: tên `bdwf`, `requires-python = ">=3.10"`, `[tool.pytest.ini_options] pythonpath = ["src"]`, `testpaths = ["tests"]`. `requirements-dev.txt`: `pytest`, `pandas`, `pyarrow`, `numpy`, `pyyaml`, `requests`, `psutil`, `matplotlib`. `requirements-ml.txt`: dòng `torch` kèm ghi chú cài bản CPU bằng `--index-url https://download.pytorch.org/whl/cpu`.

`results/README.md`: mô tả bố cục `results/<experiment>/*.json` và các khóa bắt buộc (mục 5 của kế hoạch tổng). `tests/fixtures/README.md`: quy định fixture ≤ 200 dòng, ghi nguồn từng file.

- [ ] **Step 2: Viết test thất bại**

```python
# tests/common/test_results.py
def test_write_result_has_required_keys(tmp_path):
    p = write_result("demo", config={"lr": 1e-4}, metrics={"mse": 0.17}, out_dir=tmp_path,
                     env={"hostname": "x"})
    d = json.loads(p.read_text(encoding="utf-8"))
    assert set(d) >= {"experiment", "timestamp_utc", "git_commit", "git_dirty",
                      "config", "env", "metrics", "run_index", "notes"}
    assert d["metrics"]["mse"] == 0.17 and d["env"] == {"hostname": "x"}
    assert p.parent == tmp_path / "demo"

def test_write_result_run_index_in_name(tmp_path):
    p = write_result("demo", {}, {}, out_dir=tmp_path, env={}, run_index=2)
    assert p.name.endswith("_r2.json")

def test_two_writes_do_not_overwrite(tmp_path):
    a = write_result("demo", {}, {}, out_dir=tmp_path, env={}, run_index=0)
    b = write_result("demo", {}, {}, out_dir=tmp_path, env={}, run_index=1)
    assert a != b and a.exists() and b.exists()

def test_git_commit_returns_hash():
    h, dirty = git_commit()
    assert len(h) == 40 and isinstance(dirty, bool)

# tests/common/test_splits.py
def test_constants_match_spec():
    assert LOOKBACK == 96 and HORIZONS_VN == (8, 16, 40, 56)
    assert HORIZONS_WEATHER == (96, 192, 336, 720) and STEP_HOURS == 3
    assert SPLITS["train"] == ("2010-01-01 00:00", "2021-12-31 21:00")
    assert SPLITS["val"] == ("2022-01-01 00:00", "2023-12-31 21:00")
    assert SPLITS["test"] == ("2024-01-01 00:00", "2025-12-31 21:00")

def test_split_index_range_on_3h_grid():
    ts = pd.date_range("2021-12-31 00:00", "2022-01-01 06:00", freq="3h")
    assert split_index_range(ts, "train") == (0, 8)   # 00:00 … 21:00 ngày 31/12
    assert split_index_range(ts, "val") == (8, 11)

# tests/common/test_stats.py
def test_summarize_runs_excludes_first():
    s = summarize_runs([10.0, 4.0, 5.0, 6.0])
    assert s["first_run"] == 10.0 and s["mean"] == 5.0 and s["n_measured"] == 3
    assert s["std"] == pytest.approx(1.0)   # độ lệch chuẩn mẫu (ddof=1)

def test_summarize_runs_needs_four():
    with pytest.raises(ValueError):
        summarize_runs([1.0, 2.0, 3.0])
```

- [ ] **Step 3: Chạy test, xác nhận thất bại** — [Người dùng chạy] lần đầu tạo venv:

```powershell
python -m venv .venv; .\.venv\Scripts\pip install -r requirements-dev.txt
```

Sau đó [Claude chạy]: `.venv/Scripts/python -m pytest tests/common -q` → FAIL (ImportError).

- [ ] **Step 4: Cài đặt các module `bdwf.common`**

- `results.py`: `write_result(...)` theo chữ ký ở kế hoạch tổng mục 5. Tên file `<YYYYmmddTHHMMSSZ>_<commit7>[_r<run_index>].json`; nếu trùng tên thì thêm hậu tố `_1`, `_2`. `env=None` thì gọi `collect_env()`. JSON ghi `ensure_ascii=False, indent=2`.
- `env.py`: `git_commit` dùng `git rev-parse HEAD` và `git status --porcelain`; `collect_env` dùng `platform`, `psutil`, `importlib.metadata` cho `torch, pyspark, pandas, numpy, pyarrow` (bỏ qua gói chưa cài), `gpu` = tên CUDA device nếu `torch.cuda.is_available()`, ngược lại `None`.
- `splits.py`: hằng số như kế hoạch tổng mục 2; `split_index_range` dùng `ts.searchsorted` trên hai mốc của split (mốc cuối tính là bao gồm).
- `stats.py`: `summarize_runs` dùng `statistics.mean` và `statistics.stdev` trên `values[1:]`.
- `timing.py`: `Timer` dùng `time.perf_counter()`.

- [ ] **Step 5: Chạy test, xác nhận qua** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/common -q` → toàn bộ PASS.

- [ ] **Step 6: Commit (local, nhánh feature, không push)**

```
git add .gitignore pyproject.toml requirements-*.txt src/bdwf tests/common results/README.md tests/fixtures/README.md
git commit -m "feat(common): add result writer, env capture, split constants"
```

---

### Task 2: Thêm code gốc làm submodule và ghi lại giao thức chạy

**Yêu cầu:** FR-ML-1, FR-ML-2, NFR-7

**Files:**
- Create: `.gitmodules`, `third_party/iTransformer/` (submodule), `third_party/Time-Series-Library/` (submodule)
- Create: `third_party/README.md`

**Interfaces:**
- Consumes: không có.
- Produces: commit đã pin của hai repo (Task 4 clone đúng các commit này trên Kaggle); đường dẫn ba script Weather; định dạng file kết quả gốc (Task 4 viết parser theo định dạng này); vị trí model class `Model` của TSLib cho iTransformer và DLinear (Phase 4 Task 4 dùng).

- [ ] **Step 1: Thêm submodule** — [Người dùng chạy] (tải repo qua mạng):

```powershell
git submodule add https://github.com/thuml/iTransformer third_party/iTransformer
git submodule add https://github.com/thuml/Time-Series-Library third_party/Time-Series-Library
git submodule status
```

Gửi lại: output của `git submodule status` (hai hash commit).

- [ ] **Step 2: Đọc code gốc, ghi vào `third_party/README.md`** — [Claude chạy] (chỉ đọc file):
  - Bảng: repo, URL, commit đã pin, ngày commit, giấy phép.
  - Đường dẫn ba script: iTransformer chính thức cho Weather, TSLib iTransformer cho Weather, TSLib DLinear cho Weather (tìm trong thư mục `scripts/` của từng repo). Với mỗi script, chép **nguyên văn** các tham số `seq_len, pred_len, e_layers, d_model, d_ff, batch_size, learning_rate, train_epochs, patience, itr` kèm `file:dòng`.
  - Định dạng file kết quả do `exp/exp_long_term_forecasting.py` (hoặc tên tương đương) ghi ra: tên file, dòng `setting`, dòng `mse:…, mae:…`; dòng in thời gian mỗi epoch trong log (ví dụ `cost time`). Chép đoạn code ghi file kèm `file:dòng`.
  - Seed mặc định trong `run.py` của từng repo.
  - Vị trí class `Model` của iTransformer và DLinear trong TSLib, và danh sách thuộc tính `configs.*` mà hai class này đọc.
  - Link tải Weather dataset theo README gốc.
  - Một dòng ghi rõ: "Thư mục này là code gốc, nhóm không sửa."

- [ ] **Step 3: Kiểm tra** — [Claude chạy]: `git -C third_party/iTransformer status --porcelain` và tương tự cho TSLib → rỗng (không có sửa đổi). `third_party/README.md` có đủ 3 script với `file:dòng`.

- [ ] **Step 4: Commit (local, nhánh feature, không push)**

```
git add .gitmodules third_party/iTransformer third_party/Time-Series-Library third_party/README.md
git commit -m "chore: vendor thuml iTransformer and TSLib as pinned submodules"
```

---

### Task 3: Đối chiếu số tham chiếu với PDF của paper

**Yêu cầu:** G1 (spec §4.1: "cần đối chiếu lại với bản PDF")

**Files:**
- Create: `results/models/weather/paper_reference.csv`

**Interfaces:**
- Consumes: không có.
- Produces: `paper_reference.csv` với cột `model,horizon,mse,mae,source`; `model ∈ {iTransformer, DLinear}`; `source` ghi bảng và trang PDF, ví dụ `"arXiv 2310.06625v4, Table 10, p.21"`. Task 5 đọc file này.

- [ ] **Step 1: Đọc PDF** — [Claude chạy]: đọc `https://arxiv.org/pdf/2310.06625` (references.md P1), tìm bảng kết quả đầy đủ của long-term forecasting có dòng Weather, lấy MSE/MAE của iTransformer và DLinear ở 4 horizon. Ghi số phiên bản arXiv đã đọc.
- [ ] **Step 2: Ghi file** `results/models/weather/paper_reference.csv` (8 dòng + header).
- [ ] **Step 3: So với bản nháp trong spec §4.1** — [Claude chạy]: liệt kê ô nào khác bản nháp. Nếu có khác, ghi ở phần "Chưa làm / hạn chế" của báo cáo phase để người dùng sửa spec (không tự sửa spec).
- [ ] **Step 4: Commit (local)** — `git add results/models/weather/paper_reference.csv` · `docs: add verified paper reference numbers for Weather`.

---

### Task 4: Chạy tái hiện và thu kết quả có metadata

**Yêu cầu:** FR-ML-1, FR-ML-2, FR-EXP-1

**Files:**
- Create: `src/bdwf/experiments/__init__.py`, `src/bdwf/experiments/weather_parse.py`
- Create: `tests/experiments/test_weather_parse.py`, `tests/fixtures/thuml/result_long_term_forecast.txt`, `tests/fixtures/thuml/train_log_excerpt.txt`
- Create: `notebooks/kaggle_weather_repro.ipynb`

**Interfaces:**
- Consumes: `write_result` (Task 1); commit pin, đường dẫn script, định dạng output (Task 2).
- Produces:

```python
def parse_thuml_result(text: str) -> list[dict]
#   mỗi phần tử: {"setting": str, "model": str, "seq_len": int, "pred_len": int, "mse": float, "mae": float}
def parse_epoch_times(log_text: str) -> list[float]       # giây/epoch theo thứ tự
def collect_weather_run(result_txt: Path, log_dir: Path, env_json: Path, repo: str, repo_commit: str,
                        out_dir: Path = Path("results")) -> list[Path]
#   gọi write_result("weather_repro", config={repo, repo_commit, model, seq_len, pred_len, setting, seed},
#   metrics={mse, mae, sec_per_epoch_mean, n_epochs, peak_gpu_mem_mb}, env=<đọc từ env_json>)
```

Thư mục log do notebook tạo: `logs/weather/<repo>/<model>_<pred_len>.log`, `logs/weather/<repo>/gpu_mem.csv`, `logs/weather/env.json`.

- [ ] **Step 1: Tạo fixture từ định dạng thật** — chép 2 khối `setting` + `mse/mae` theo đúng mẫu code ở Task 2 Step 2 vào `tests/fixtures/thuml/result_long_term_forecast.txt` (giá trị số giả, ghi chú là giả trong `tests/fixtures/README.md`), và vài dòng log epoch vào `train_log_excerpt.txt`.

- [ ] **Step 2: Viết test thất bại**

```python
def test_parse_result_reads_setting_and_metrics():
    rows = parse_thuml_result(FIXTURE.read_text())
    assert len(rows) == 2
    assert rows[0]["model"] == "iTransformer" and rows[0]["seq_len"] == 96
    assert rows[0]["pred_len"] in (96, 192, 336, 720)
    assert isinstance(rows[0]["mse"], float) and isinstance(rows[0]["mae"], float)

def test_parse_result_ignores_blank_lines_and_trailing_spaces():
    text = FIXTURE.read_text().replace("\n", "  \n\n")
    assert len(parse_thuml_result(text)) == 2

def test_parse_epoch_times():
    assert parse_epoch_times(LOG_FIXTURE.read_text()) == [EXPECTED_EPOCH_SECONDS]  # giá trị trong fixture

def test_collect_weather_run_writes_one_file_per_horizon(tmp_path):
    paths = collect_weather_run(..., out_dir=tmp_path)
    assert len(paths) == 2
    d = json.loads(paths[0].read_text())
    assert d["config"]["repo_commit"] == "abc1234" and "mse" in d["metrics"]
```

- [ ] **Step 3: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/experiments/test_weather_parse.py -q` → FAIL.

- [ ] **Step 4: Cài đặt `weather_parse.py`** — regex trên dòng `setting` lấy `model` (đoạn giữa `long_term_forecast_<data>_` và `_<model>_` theo mẫu setting thật ở Task 2), `sl(\d+)`, `pl(\d+)`; dòng `mse:(.*), mae:(.*)`. `peak_gpu_mem_mb` = max cột `memory.used` của `gpu_mem.csv` trong khoảng chạy, không có file thì `None`.

- [ ] **Step 5: Chạy test, xác nhận qua** — [Claude chạy]: cùng lệnh → PASS.

- [ ] **Step 6: Viết notebook `kaggle_weather_repro.ipynb`** — các ô:
  1. Ghi `env.json`: tên GPU, `torch.__version__`, CUDA, Python, thời điểm.
  2. `git clone` hai repo thuml rồi `git checkout <commit pin ở Task 2>`.
  3. Trỏ dataset Weather (Kaggle input do người dùng thêm, hoặc tải theo link ở Task 2) vào đúng đường dẫn mà script gốc đọc.
  4. Chạy nền `nvidia-smi --query-gpu=timestamp,memory.used --format=csv -l 1 > gpu_mem.csv`.
  5. Chạy ba script gốc **không sửa**, mỗi script `2>&1 | tee <model>_<pred_len>.log`.
  6. Nén `logs/weather/` để tải về.

- [ ] **Step 7: Chạy tái hiện** — [Người dùng chạy]:

### Lệnh cần bạn chạy: tái hiện Weather

**Chạy ở:** Kaggle Notebook (GPU T4/P100) hoặc node-1 (RTX 3070, môi trường có torch CUDA)
**Lệnh:** mở `notebooks/kaggle_weather_repro.ipynb`, bật GPU, Run All.
**Lệnh này làm gì:** chạy 3 script gốc × 4 horizon trên Weather, ghi log, file kết quả gốc và bộ nhớ GPU.
**Ước tính:** vài giờ GPU tổng (DLinear vài phút; iTransformer lâu nhất ở horizon 720) · **Rủi ro:** tốn hạn mức GPU Kaggle tuần; không ảnh hưởng dữ liệu.
**Kiểm tra kết quả:** mỗi repo có `result_long_term_forecast.txt` với 4 dòng `mse:…, mae:…`.
**Gửi lại cho Claude:** giải nén vào `logs/weather/` trong repo rồi báo đường dẫn.

- [ ] **Step 8: Thu kết quả** — [Claude chạy] trên log thật:

```powershell
.venv/Scripts/python -m bdwf.experiments.weather_parse --logs logs/weather --out results
```

Kỳ vọng: 12 file JSON trong `results/models/weather/runs/` (3 cấu hình × 4 horizon). Mở một file kiểm tra có `git_commit`, `repo_commit`, `env.gpu`, `sec_per_epoch_mean`.

- [ ] **Step 9: Commit (local)** — `src/bdwf/experiments tests/experiments tests/fixtures/thuml notebooks/kaggle_weather_repro.ipynb results/models/weather/runs` · `feat(weather): parse thuml outputs into result files`.

---

### Task 5: Bảng so sánh với paper và giải thích chênh lệch

**Yêu cầu:** G1

**Files:**
- Create: `src/bdwf/experiments/weather_compare.py`, `tests/experiments/test_weather_compare.py`
- Create: `results/models/weather/comparison.csv`, `results/models/weather/comparison.md`

**Interfaces:**
- Consumes: `results/models/weather/runs/*.json` (Task 4), `results/models/weather/paper_reference.csv` (Task 3).
- Produces:

```python
def load_repro(results_dir: Path) -> pd.DataFrame          # model, repo, horizon, mse, mae, result_file
def build_table(repro: pd.DataFrame, paper: pd.DataFrame) -> pd.DataFrame
#   thêm paper_mse, paper_mae, d_mse = mse - paper_mse, d_mae, rel_mse = d_mse / paper_mse, rel_mae
```

- [ ] **Step 1: Viết test thất bại**

```python
def test_build_table_diff_and_relative():
    repro = pd.DataFrame([{"model": "DLinear", "repo": "TSLib", "horizon": 96, "mse": 0.200, "mae": 0.250, "result_file": "x.json"}])
    paper = pd.DataFrame([{"model": "DLinear", "horizon": 96, "mse": 0.196, "mae": 0.255, "source": "T"}])
    t = build_table(repro, paper)
    assert t.loc[0, "d_mse"] == pytest.approx(0.004)
    assert t.loc[0, "rel_mae"] == pytest.approx(-0.005 / 0.255)

def test_build_table_keeps_both_itransformer_repos():
    # cùng model iTransformer, hai repo → 2 dòng, cùng số paper
    ...
    assert set(t["repo"]) == {"iTransformer", "TSLib"}

def test_build_table_missing_paper_row_raises():
    with pytest.raises(KeyError):
        build_table(repro_with_horizon_999, paper)
```

- [ ] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/experiments/test_weather_compare.py -q` → FAIL.
- [ ] **Step 3: Cài đặt** `load_repro`, `build_table`, CLI `python -m bdwf.experiments.weather_compare` ghi `comparison.csv` và bảng Markdown vào `comparison.md`.
- [ ] **Step 4: Chạy test, xác nhận qua** — [Claude chạy]: cùng lệnh → PASS.
- [ ] **Step 5: Sinh bảng thật** — [Claude chạy]: `.venv/Scripts/python -m bdwf.experiments.weather_compare` → `comparison.csv` có 12 dòng.
- [ ] **Step 6: Viết phần giải thích trong `comparison.md`** — chỉ dựa trên số trong file: chênh lệch tuyệt đối/tương đối từng ô; iTransformer chính thức vs TSLib chênh bao nhiêu (spec §5.1: nếu khác đáng kể thì dùng repo chính thức làm số "tái hiện"; kết luận này cũng quyết định PD-3 có giữ được không); nguyên nhân có thể (seed, GPU khác, phiên bản PyTorch, `itr`, drop_last), mỗi nguyên nhân ghi là giả thuyết nếu chưa kiểm chứng.
- [ ] **Step 7: Commit (local)** — `src/bdwf/experiments/weather_compare.py tests/experiments/test_weather_compare.py results/models/weather` · `feat(weather): compare reproduction with paper`.

**Phase 1 xong khi:** `results/models/weather/comparison.csv` có đủ 3 cấu hình × 4 horizon, mỗi dòng trỏ được về một file JSON có commit hash và môi trường; `comparison.md` giải thích chênh lệch.
