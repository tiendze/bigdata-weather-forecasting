# Phase 4: Baseline A / Baseline B / Proposed trên tập Việt Nam; E4, E6

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Huấn luyện và đánh giá ba mô hình trên cùng tập test VN, cùng giao thức, cùng tập điểm được chấm. Đo chi phí (E4), vẽ đánh đổi độ chính xác ↔ tốc độ (E6), xuất checkpoint chạy được trên CPU cho Spark (G4).

**Architecture:** Phần nhóm viết trong `src/bdwf/ml/`: quy tắc cửa sổ chung (numpy thuần, Spark dùng lại được), hai dataset (theo trạm cho A/B, gộp trạm cho Proposed), loss/metric có mask, một hàm chấm điểm chung trên bố cục "wide" (thời gian × trạm × kênh), vòng train gọi model class **không sửa** của TSLib (PD-3, PD-4, PD-5), và export TorchScript (PD-10). Một CLI `run_vn` chạy được cả trên Kaggle lẫn RTX 3070.

**Tech Stack:** PyTorch, numpy, pandas, pyarrow; `third_party/Time-Series-Library` (iTransformer, DLinear).

**Spec:** `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` §4.3, §5.2, §5.3, §6.3. Kế hoạch tổng: [`2026-10-26-weather-forecasting-bigdata-master-plan.md`](2026-10-26-weather-forecasting-bigdata-master-plan.md) (PD-3…PD-6, PD-9, PD-10, PD-14).

## Global Constraints

Áp dụng toàn bộ mục 2 của kế hoạch tổng. Riêng phase này:

- **So sánh công bằng.** A, B, Proposed dùng cùng: `data/vn_3h/` (cùng `meta.json`), split `SPLITS`, z-score từ `stats.json`, `LOOKBACK = 96`, `HORIZONS_VN = (8, 16, 40, 56)`, đầu vào thiếu dài điền 0 sau chuẩn hóa, cùng tập điểm đích có mask = 1, cùng seed 2021. Mọi file kết quả ghi `meta.git_commit` của tập dữ liệu, `n_points` và seed.
- **Không sửa `third_party/`.** Phần sửa của nhóm (loss/metric có mask, dataset VN) ghi docstring `"Code nhóm viết (không thuộc thuml)."`.
- Siêu tham số khởi điểm lấy từ script Weather của TSLib (ghi ở `third_party/README.md`, Phase 1 Task 2), chép vào `config/vn_models.yaml` kèm nguồn. Thay đổi nào cũng ghi lý do; đây là phân tích, không phải cải tiến.
- Metric: MSE/MAE chuẩn hóa + MAE/RMSE đơn vị vật lý cho `temperature (°C)`, `dew_point_temperature (°C)`, `relative_humidity (%)`, `pressure (hPa)`, `wind_speed (m/s)`, `visibility` (đơn vị theo `config/ghcnh_rules.yaml`). `wind_dir_sin/cos` chỉ báo chuẩn hóa. Không dùng MAPE.
- Test ML chạy bằng venv có torch CPU (`requirements-ml.txt`). Người dùng cài một lần: `.\.venv\Scripts\pip install -r requirements-ml.txt --index-url https://download.pytorch.org/whl/cpu` (**[Người dùng chạy]**). Sau đó test là **[Claude chạy]**.

---

### Task 1: Quy tắc cửa sổ trượt dùng chung

**Yêu cầu:** FR-ML-6, AD-9

**Files:**
- Create: `src/bdwf/ml/__init__.py`, `src/bdwf/ml/windows.py`, `tests/ml/test_windows.py`

**Interfaces:**
- Consumes: `LOOKBACK`, `HORIZONS_VN`, `SPLITS`, `split_index_range` (Phase 1).
- Produces (DataLoader ở Task 3 và Spark ở Phase 6/7 dùng chung; chỉ numpy, không import torch):

```python
def window_starts(n_steps: int, lookback: int, horizon: int, target_range: tuple[int, int]) -> np.ndarray
#   mọi s (int64, tăng dần) với s >= 0 và t0 <= s + lookback, s + lookback + horizon <= t1   (PD-9)
def slice_window(values: np.ndarray, s: int, lookback: int, horizon: int) -> tuple[np.ndarray, np.ndarray]
#   (values[s : s+lookback], values[s+lookback : s+lookback+horizon])
```

- [x] **Step 1: Viết test thất bại**

```python
TS = pd.date_range("2010-01-01 00:00", "2025-12-31 21:00", freq="3h")

def test_grid_size_matches_spec():
    assert len(TS) == 46752

@pytest.mark.parametrize("h", HORIZONS_VN)
def test_boundary_targets_inside_split(h):
    t0, t1 = split_index_range(TS, "test")
    st = window_starts(len(TS), LOOKBACK, h, (t0, t1))
    assert TS[st[0] + LOOKBACK] == pd.Timestamp("2024-01-01 00:00")
    assert TS[st[-1] + LOOKBACK + h - 1] == pd.Timestamp("2025-12-31 21:00")
    assert len(st) == (t1 - t0) - h + 1

def test_lookback_may_reach_previous_split():
    t0, t1 = split_index_range(TS, "val")
    assert window_starts(len(TS), LOOKBACK, 8, (t0, t1))[0] < t0

def test_first_train_window_starts_at_zero():
    t0, t1 = split_index_range(TS, "train")
    assert window_starts(len(TS), LOOKBACK, 8, (t0, t1))[0] == 0

def test_split_too_short_gives_empty():
    assert window_starts(100, 96, 8, (90, 100)).size == 0

def test_test_targets_identical_across_lookbacks():
    # nhờ PD-9: đổi look-back không đổi tập điểm đích test (dùng ở Task 7)
    t0, t1 = split_index_range(TS, "test")
    tg = {L: window_starts(len(TS), L, 16, (t0, t1)) + L for L in (48, 96, 192, 336)}
    assert all(np.array_equal(tg[48], v) for v in tg.values())

def test_slice_window_shapes():
    x, y = slice_window(np.arange(200).reshape(100, 2), 3, 96, 1)
    assert x.shape == (96, 2) and y.shape == (1, 2) and x[0, 0] == 6
```

- [x] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/ml/test_windows.py -q` → FAIL.
- [x] **Step 3: Cài đặt `windows.py`** — `np.arange(max(0, t0 - lookback), t1 - lookback - horizon + 1)`, trả mảng rỗng khi cận trên < cận dưới.
- [x] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [x] **Step 5: Commit (local)** — `src/bdwf/ml/__init__.py src/bdwf/ml/windows.py tests/ml/test_windows.py` · `feat(ml): shared sliding-window rule`.

---

### Task 2: Loss/metric có mask và hàm chấm điểm chung

**Yêu cầu:** FR-ML-7, spec §5.3

**Files:**
- Create: `src/bdwf/ml/masked.py`, `src/bdwf/ml/evaluate.py`, `tests/ml/test_masked.py`, `tests/ml/test_evaluate.py`

**Interfaces:**
- Consumes: không có.
- Produces:

```python
# masked.py (torch)
def masked_mse(pred: Tensor, target: Tensor, mask: Tensor) -> Tensor   # Σ mask·(p−t)² / max(Σ mask, 1); an toàn với NaN ở chỗ mask=0
def masked_mae(pred: Tensor, target: Tensor, mask: Tensor) -> Tensor

# evaluate.py (numpy)
NO_PHYS_CHANNELS = ("wind_dir_sin", "wind_dir_cos")
def station_to_wide(a: np.ndarray, n_stations: int) -> np.ndarray     # (N·S, H, K) → (N, H, S·K); trạm chạy nhanh nhất
def wide_to_station(a: np.ndarray, n_stations: int) -> np.ndarray     # nghịch đảo
def score(pred: np.ndarray, target: np.ndarray, mask: np.ndarray, mean: np.ndarray, std: np.ndarray,
          columns: list[str]) -> dict
#   pred/target/mask: (N, H, C) chuẩn hóa, bố cục wide; columns dạng "<station>__<channel>"
#   → {"mse_norm", "mae_norm", "n_points",
#      "per_variable": {channel: {"mae_norm", "mse_norm", "mae_phys", "rmse_phys", "n"}}}
#   mae_phys/rmse_phys tính sau khi đảo z-score (v·std + mean); None cho NO_PHYS_CHANNELS
```

- [x] **Step 1: Viết test thất bại**

```python
# test_masked.py
def test_full_mask_equals_plain_mse():
    p, t = torch.randn(4, 8, 3), torch.randn(4, 8, 3)
    assert torch.allclose(masked_mse(p, t, torch.ones_like(p)), F.mse_loss(p, t))

def test_masked_points_ignored_even_if_nan():
    p, t, m = torch.zeros(1, 2, 1), torch.tensor([[[1.0], [float("nan")]]]), torch.tensor([[[1.0], [0.0]]])
    assert masked_mse(p, t, m).item() == 1.0 and masked_mae(p, t, m).item() == 1.0

def test_empty_mask_returns_zero_not_nan():
    assert masked_mse(torch.ones(1, 2, 1), torch.zeros(1, 2, 1), torch.zeros(1, 2, 1)).item() == 0.0

def test_gradient_zero_at_masked_points():
    p = torch.zeros(1, 2, 1, requires_grad=True)
    masked_mse(p, torch.ones(1, 2, 1), torch.tensor([[[1.0], [0.0]]])).backward()
    assert p.grad[0, 1, 0] == 0

# test_evaluate.py
def test_score_matches_manual(): ...
    assert s["mse_norm"] == pytest.approx(manual_mse) and s["n_points"] == int(mask.sum())

def test_score_ignores_garbage_at_mask_zero():
    assert score(p, t_with_garbage_where_mask0, m, mu, sd, cols)["mse_norm"] == score(p, t, m, mu, sd, cols)["mse_norm"]

def test_physical_units_scale_with_std():
    s = score(p, t, m, mean=np.zeros(C), std=np.full(C, 2.0), columns=cols)
    assert s["per_variable"]["temperature"]["mae_phys"] == pytest.approx(2 * s["per_variable"]["temperature"]["mae_norm"])

def test_sincos_has_no_physical_metric():
    assert score(p, t, m, mu, sd, cols)["per_variable"]["wind_dir_sin"]["mae_phys"] is None

def test_station_wide_roundtrip():
    a = np.random.rand(5 * 3, 8, 8)
    assert np.array_equal(wide_to_station(station_to_wide(a, 3), 3), a)

def test_station_and_wide_layout_same_points():
    # A/B dự báo theo trạm rồi đổi sang wide → cùng n_points với Proposed trên cùng mask
    assert score(station_to_wide(pa, S), t, m, mu, sd, cols)["n_points"] == score(pp, t, m, mu, sd, cols)["n_points"]
```

- [x] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/ml/test_masked.py tests/ml/test_evaluate.py -q` → FAIL.
- [x] **Step 3: Cài đặt** — dùng `torch.where(mask > 0, diff, 0)` để NaN ở chỗ mask = 0 không lan ra. `station_to_wide`: reshape `(N, S, H, K)` → transpose `(N, H, S, K)` → reshape `(N, H, S·K)`.
- [x] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [x] **Step 5: Commit (local)** — `src/bdwf/ml/masked.py src/bdwf/ml/evaluate.py tests/ml/test_masked.py tests/ml/test_evaluate.py` · `feat(ml): masked loss/metrics and shared scorer`.

---

### Task 3: Nạp tập VN và hai dataset (theo trạm / gộp trạm)

**Yêu cầu:** FR-ML-3, FR-ML-4, FR-ML-5, FR-ML-6

**Files:**
- Create: `src/bdwf/ml/vn_data.py`, `tests/ml/test_vn_data.py`, `tests/ml/conftest.py` (fixture `tiny_export` gọi `make_tiny_export` từ `tests/helpers/tiny_export.py`, Phase 3 Task 8)

**Interfaces:**
- Consumes: bố cục `data/vn_3h/` (Phase 3 Task 8); `window_starts`, `slice_window` (Task 1); `split_index_range`.
- Produces:

```python
@dataclass
class VNArrays:
    values: np.ndarray      # (T, C) float32, đã z-score, thiếu dài → 0.0, giá trị nội suy giữ nguyên
    mask: np.ndarray        # (T, C) float32 ∈ {0, 1}
    ts: pd.DatetimeIndex
    columns: list[str]; stations: list[str]; channels: list[str]
    mean: np.ndarray; std: np.ndarray          # (C,) theo stats.json
def load_vn_arrays(data_dir: str | Path, stations: list[str] | None = None) -> VNArrays
#   stations ≠ None → chỉ giữ cột của các trạm đó (FR-ML-8)
def top_stations_by_coverage(coverage_json: Path, n: int) -> list[str]
#   trạm có kept = true, sắp coverage giảm dần, bằng nhau → theo tên; dùng cho --stations N (Task 4, 7)

class WideWindowDataset(torch.utils.data.Dataset):       # Proposed
    def __init__(self, arr: VNArrays, split: str, lookback: int, horizon: int): ...
    starts: np.ndarray
    def __getitem__(self, i) -> tuple[Tensor, Tensor, Tensor]   # x (L, C), y (H, C), m (H, C)

class StationWindowDataset(torch.utils.data.Dataset):    # Baseline A, B
    def __init__(self, arr: VNArrays, split: str, lookback: int, horizon: int): ...
    starts: np.ndarray                                    # giống hệt WideWindowDataset cùng tham số
    def __len__(self) -> int                              # len(starts) * n_stations
    def __getitem__(self, k) -> tuple[Tensor, Tensor, Tensor]   # cửa sổ k // S, trạm k % S; x (L, K), y (H, K), m (H, K)
```

- [x] **Step 1: Viết test thất bại**

```python
def test_normalization_uses_stats_json(tiny_export):
    a = load_vn_arrays(tiny_export)
    raw = raw_value(tiny_export, row=0, col=0); st = stats(tiny_export)[a.columns[0]]
    assert a.values[0, 0] == pytest.approx((raw - st["mean"]) / st["std"])

def test_long_gap_filled_zero_after_norm(tiny_export_with_long_gap):
    a = load_vn_arrays(tiny_export_with_long_gap)
    assert a.values[GAP_ROW, 0] == 0.0 and a.mask[GAP_ROW, 0] == 0.0

def test_interpolated_value_kept_with_mask_zero(tiny_export_with_interp):
    a = load_vn_arrays(tiny_export_with_interp)
    assert a.values[INTERP_ROW, 0] != 0.0 and a.mask[INTERP_ROW, 0] == 0.0

def test_wide_dataset_shapes(tiny_export):
    x, y, m = WideWindowDataset(load_vn_arrays(tiny_export), "test", 4, 2)[0]
    assert x.shape == (4, 16) and y.shape == (2, 16) and m.shape == (2, 16)

def test_station_dataset_order_matches_wide_columns(tiny_export):
    a = load_vn_arrays(tiny_export)
    w, s = WideWindowDataset(a, "test", 4, 2), StationWindowDataset(a, "test", 4, 2)
    assert len(s) == len(w) * 2 and np.array_equal(w.starts, s.starts)
    assert torch.equal(s[1][0], w[0][0][:, 8:16])          # cửa sổ 0, trạm 1

def test_loader_window_matches_shared_rule(tiny_export):
    a = load_vn_arrays(tiny_export); ds = WideWindowDataset(a, "test", 4, 2)
    x, y = slice_window(a.values, int(ds.starts[0]), 4, 2)
    assert np.array_equal(ds[0][0].numpy(), x) and np.array_equal(ds[0][1].numpy(), y)

def test_station_subset(tiny_export):
    a = load_vn_arrays(tiny_export, stations=["VMS2"])
    assert a.columns == [f"VMS2__{c}" for c in CHANNELS]

def test_top_stations_deterministic(tmp_path):
    write_cov(tmp_path, {"B": 0.9, "A": 0.9, "C": 0.95})
    assert top_stations_by_coverage(tmp_path / "coverage.json", 2) == ["C", "A"]
```

- [x] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/ml/test_vn_data.py -q` → FAIL.
- [x] **Step 3: Cài đặt `vn_data.py`** — đọc Parquet bằng pyarrow, sắp cột theo `meta["columns"]`, chuẩn hóa bằng `stats.json`, `np.nan_to_num(..., nan=0.0)` **sau** khi chuẩn hóa.
- [x] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [x] **Step 5: Commit (local)** — `src/bdwf/ml/vn_data.py tests/ml/test_vn_data.py tests/ml/conftest.py` · `feat(ml): VN arrays and per-station / pooled window datasets`.

---

### Task 4: Bọc model TSLib, vòng train có mask, đo chi phí (E4) và CLI `run_vn`

**Yêu cầu:** FR-ML-3, FR-ML-4, FR-ML-5, FR-ML-6, FR-ML-7, E4

**Files:**
- Create: `src/bdwf/ml/models.py`, `src/bdwf/ml/train.py`, `src/bdwf/ml/run_vn.py`, `config/vn_models.yaml`
- Create: `tests/ml/test_models.py`, `tests/ml/test_train.py`, `tests/ml/test_run_vn.py`

**Interfaces:**
- Consumes: Task 1–3; `write_result`, `Timer`; vị trí class `Model` và `configs.*` của TSLib (Phase 1 Task 2).
- Produces:

```python
# models.py — chỉ thêm third_party/Time-Series-Library vào sys.path (PD-3)
class ThumlForecaster(nn.Module):
    def forward(self, x: Tensor) -> Tensor          # (B, L, C) → (B, H, C); gọi Model(x, None, dec_zeros, None)
def build_model(name: str, n_channels: int, lookback: int, horizon: int, hparams: dict) -> ThumlForecaster
#   name ∈ {"itransformer", "dlinear"}; hparams từ config/vn_models.yaml
def count_params(model: nn.Module) -> int

# train.py
@dataclass
class TrainConfig: epochs: int; lr: float; batch_size: int; patience: int; seed: int = 2021; device: str = "cuda"; num_workers: int = 2
class EarlyStopping:
    def __init__(self, patience: int): ...
    def step(self, val_loss: float) -> bool         # True = dừng
@dataclass
class TrainResult: best_state: dict; best_val_loss: float; epochs_run: int; sec_per_epoch: list[float]; peak_gpu_mem_mb: float | None; n_params: int
def train(model, train_ds, val_ds, cfg: TrainConfig) -> TrainResult            # loss = masked_mse
def predict(model, ds, batch_size: int, device: str) -> tuple[np.ndarray, np.ndarray, np.ndarray]   # pred, y, m theo bố cục của ds
def measure_inference(model, ds, batch_size: int, device: str, n_batches: int = 50, warmup: int = 5) -> dict
#   {"latency_ms_per_batch", "samples_per_s", "device", "batch_size"}

# run_vn.py — CLI
#   python -m bdwf.ml.run_vn --model {A,B,P} --horizon H [--lookback 96] [--data data/vn_3h]
#          [--stations all|N] [--out checkpoints] [--epochs …] [--device cuda|cpu] [--save-preds]
#   A → itransformer + StationWindowDataset; B → dlinear + StationWindowDataset; P → itransformer + WideWindowDataset
#   chấm test bằng score() trên bố cục wide (A/B qua station_to_wide)
#   ghi write_result("vn_accuracy", …) và write_result("E4", …); --save-preds → checkpoints/<run>/test_preds.npz
#   E4 có thêm "network_windows_per_s" = samples_per_s / n_stations với A/B, = samples_per_s với P
```

- [x] **Step 1: Đọc mã TSLib** — [Claude chạy]: xác nhận chữ ký `forward` của iTransformer và DLinear trong TSLib, cách chúng xử lý `x_mark_enc=None`, và các `configs.*` bắt buộc (đã ghi ở `third_party/README.md`). Chép siêu tham số script Weather của TSLib vào `config/vn_models.yaml` (khóa `itransformer`, `dlinear`, `train`) kèm `source: <file:dòng>`.

- [x] **Step 2: Viết test thất bại**

```python
# test_models.py
@pytest.mark.parametrize("name", ["itransformer", "dlinear"])
@pytest.mark.parametrize("c", [8, 240])
def test_output_shape(name, c):
    m = build_model(name, c, 96, 16, HP[name])
    assert m(torch.randn(2, 96, c)).shape == (2, 16, c)

def test_same_seed_same_init():
    torch.manual_seed(2021); a = build_model("itransformer", 8, 96, 8, HP["itransformer"])
    torch.manual_seed(2021); b = build_model("itransformer", 8, 96, 8, HP["itransformer"])
    assert all(torch.equal(p, q) for p, q in zip(a.parameters(), b.parameters()))

def test_third_party_untouched():
    assert subprocess.run(["git", "-C", TSLIB, "status", "--porcelain"], capture_output=True, text=True).stdout == ""

# test_train.py (CPU, dữ liệu sin nhỏ)
def test_early_stopping():
    es = EarlyStopping(patience=2)
    assert [es.step(v) for v in [1.0, 0.9, 0.95, 0.96]] == [False, False, False, True]

def test_train_reduces_val_loss_on_toy():
    r = train(build_model("dlinear", 2, 16, 4, HP["dlinear"]), toy_train, toy_val, TrainConfig(epochs=3, lr=1e-2, batch_size=16, patience=3, device="cpu"))
    assert r.best_val_loss < initial_val_loss and len(r.sec_per_epoch) == r.epochs_run and r.peak_gpu_mem_mb is None

def test_garbage_at_mask_zero_does_not_change_training():
    # cùng seed; wrapper dataset chỉ sửa tensor y TRẢ VỀ ở chỗ m = 0 (không sửa mảng values dùng chung,
    # vì các vị trí đó còn là look-back của cửa sổ khác) → best_val_loss giống hệt
    assert r_clean.best_val_loss == r_garbage.best_val_loss

def test_measure_inference_fields():
    assert {"latency_ms_per_batch", "samples_per_s", "device", "batch_size"} <= set(measure_inference(model, toy_val, 8, "cpu", n_batches=2, warmup=1))

# test_run_vn.py (tiny_export, CPU, 1 epoch)
def test_run_vn_writes_results_and_checkpoint(tiny_export, tmp_path): ...
    assert (tmp_path / "results" / "vn_accuracy").exists() and (tmp_path / "results" / "E4").exists()

def test_all_three_models_scored_on_same_points(tiny_export, tmp_path):
    n = {m: json.loads(run(m).read_text())["metrics"]["n_points"] for m in ("A", "B", "P")}
    assert len(set(n.values())) == 1
```

- [x] **Step 3: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/ml/test_models.py tests/ml/test_train.py tests/ml/test_run_vn.py -q` → FAIL.
- [x] **Step 4: Cài đặt** `models.py`, `train.py`, `run_vn.py`. Đặt seed như `run.py` của thuml (random, numpy, torch). Đo thời gian epoch với `torch.cuda.synchronize()` khi có GPU; bộ nhớ đỉnh bằng `torch.cuda.max_memory_allocated()`. Lịch learning rate theo cách thuml đang dùng trong script Weather (ghi rõ trong `vn_models.yaml`).
- [x] **Step 5: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [x] **Step 6: Commit (local)** — `src/bdwf/ml/models.py src/bdwf/ml/train.py src/bdwf/ml/run_vn.py config/vn_models.yaml tests/ml` · `feat(ml): masked training loop and run_vn CLI for A/B/Proposed`.

---

### Task 5: Export checkpoint nạp được trên CPU

**Yêu cầu:** FR-ML-9 (dùng lại ở Phase 6, 7)

**Files:**
- Create: `src/bdwf/ml/export.py`, `tests/ml/test_export.py`
- Modify: `src/bdwf/ml/run_vn.py` (gọi `export_checkpoint` sau khi train)

**Interfaces:**
- Consumes: `build_model`, `TrainResult` (Task 4); `VNArrays` (Task 3).
- Produces:

```python
def export_checkpoint(model: nn.Module, meta: dict, out_dir: str | Path, example_input: Tensor) -> Path
#   out_dir/state_dict.pt, out_dir/config.json, out_dir/model.ts (torch.jit.trace, CPU, eval())
#   config.json: model, role (A|B|P), n_channels, lookback, horizon, hparams, channels, columns hoặc stations,
#                stats (đường dẫn hoặc nhúng mean/std), data_meta_commit, code_commit, torch_version
def load_torchscript_cpu(path: str | Path) -> torch.jit.ScriptModule
```

Thư mục checkpoint: `checkpoints/<role>_h<H>_l<L>/` (local, gitignore) → Phase 5 đưa lên `hdfs:///models/<role>_h<H>_l<L>/`.

- [x] **Step 1: Viết test thất bại**

```python
def test_traced_equals_eager(tmp_path):
    m = build_model("itransformer", 8, 96, 8, HP["itransformer"]).eval()
    d = export_checkpoint(m, META, tmp_path, torch.randn(4, 96, 8))
    ts = load_torchscript_cpu(d / "model.ts"); x = torch.randn(4, 96, 8)
    assert torch.allclose(ts(x), m(x), atol=1e-5)

@pytest.mark.parametrize("b", [1, 7, 64])
def test_traced_handles_other_batch_sizes(tmp_path, b):
    assert load_torchscript_cpu(exported(tmp_path) / "model.ts")(torch.randn(b, 96, 8)).shape == (b, 8, 8)

def test_config_json_fields(tmp_path):
    c = json.loads((exported(tmp_path) / "config.json").read_text())
    assert {"model", "role", "n_channels", "lookback", "horizon", "channels", "data_meta_commit", "code_commit"} <= set(c)

def test_loads_without_thuml_on_path(tmp_path):
    p = exported(tmp_path) / "model.ts"
    code = f"import torch; m=torch.jit.load(r'{p}', map_location='cpu'); print(tuple(m(torch.randn(2,96,8)).shape))"
    out = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, cwd=tmp_path)
    assert out.stdout.strip() == "(2, 8, 8)"
```

- [x] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/ml/test_export.py -q` → FAIL.
- [x] **Step 3: Cài đặt `export.py`.** Nếu `torch.jit.trace` cố định kích thước batch (test batch khác thất bại), đổi sang `torch.export` + `torch.export.save`, sửa `load_torchscript_cpu` tương ứng, và ghi lý do vào docstring.
- [x] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [x] **Step 5: Commit (local)** — `src/bdwf/ml/export.py src/bdwf/ml/run_vn.py tests/ml/test_export.py` · `feat(ml): CPU TorchScript checkpoint export`.

---

### Task 6: Huấn luyện thật A / B / Proposed × 4 horizon và bảng kết quả

**Yêu cầu:** G4, FR-ML-3…6, E4

**Files:**
- Create: `notebooks/kaggle_vn_train.ipynb`, `src/bdwf/experiments/vn_tables.py`, `tests/experiments/test_vn_tables.py`
- Create (khi chạy): `results/models/vietnam/runs/*.json`, `results/benchmarks/E4/*.json`, `results/models/vietnam/summary/accuracy.csv`, `results/models/vietnam/summary/cost.csv`

**Interfaces:**
- Consumes: CLI `run_vn` (Task 4–5); Kaggle Dataset (Phase 3 Task 8).
- Produces:

```python
def load_runs(results_dir: Path, experiment: str) -> pd.DataFrame
def build_accuracy_table(results_dir: Path) -> pd.DataFrame
#   dòng = (model, horizon); cột mse_norm, mae_norm, <biến>_mae_phys, <biến>_rmse_phys, n_points, result_file
#   raise ValueError nếu cùng horizon mà n_points hoặc data_meta_commit khác nhau giữa các model (công bằng)
def build_cost_table(results_dir: Path) -> pd.DataFrame
#   n_params, sec_per_epoch_mean, epochs_run, train_seconds_total, peak_gpu_mem_mb,
#   latency_ms_per_batch, samples_per_s, network_windows_per_s, device
```

- [x] **Step 1: Viết test thất bại**

```python
def test_accuracy_table_one_row_per_model_horizon(tmp_path):
    fake_runs(tmp_path, models="ABP", horizons=(8, 16)); t = build_accuracy_table(tmp_path)
    assert len(t) == 6 and set(t["model"]) == {"A", "B", "P"}

def test_unfair_runs_rejected(tmp_path):
    fake_runs(tmp_path, models="AP", horizons=(8,), n_points={"A": 100, "P": 99})
    with pytest.raises(ValueError, match="n_points"):
        build_accuracy_table(tmp_path)

def test_cost_table_train_seconds_total(tmp_path):
    fake_runs(tmp_path, models="A", horizons=(8,), sec_per_epoch=[10.0, 12.0])
    assert build_cost_table(tmp_path).loc[0, "train_seconds_total"] == 22.0
```

- [x] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/experiments/test_vn_tables.py -q` → FAIL.
- [x] **Step 3: Cài đặt `vn_tables.py`** + CLI ghi `results/models/vietnam/summary/accuracy.csv`, `results/models/vietnam/summary/cost.csv`.
- [x] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [x] **Step 5: Hỏi người dùng cách đưa code lên Kaggle** — (a) repo GitHub công khai → notebook `git clone` đúng commit; (b) repo riêng tư → nén `src/` + `config/` + `third_party/Time-Series-Library` thành Kaggle Dataset `bdwf-code` (người dùng chạy `kaggle datasets create/version`). Viết notebook theo lựa chọn: ghi env, chạy 12 lệnh `run_vn` (`--model A|B|P --horizon 8|16|40|56 --save-preds`), tee log, nén `checkpoints/` + `results/` + `logs/` để tải về.
- [x] **Step 6: Huấn luyện** — [Người dùng chạy]:

### Lệnh cần bạn chạy: huấn luyện 12 cấu hình trên tập VN

**Chạy ở:** Kaggle (GPU) hoặc node-1 (RTX 3070), cùng một notebook/CLI
**Lệnh:** mở `notebooks/kaggle_vn_train.ipynb`, bật GPU, Run All. Chạy local thì: `python -m bdwf.ml.run_vn --model P --horizon 8 --device cuda --save-preds 2>&1 | Tee-Object logs/vn/P_h8.log` (lặp cho 12 cấu hình).
**Lệnh này làm gì:** train + chấm test + đo E4 + export checkpoint cho A, B, Proposed ở 4 horizon.
**Ước tính:** Proposed và A tốn nhất (vài chục phút đến ~1 giờ mỗi cấu hình tùy GPU); tổng vài giờ GPU · **Rủi ro:** tốn hạn mức GPU Kaggle.
**Kiểm tra kết quả:** 12 file trong `results/models/vietnam/runs/`, 12 trong `results/benchmarks/E4/`, 12 thư mục trong `checkpoints/`.
**Gửi lại cho Claude:** giải nén vào repo (`results/`, `logs/vn/`, `checkpoints/`), báo đường dẫn.

- [x] **Step 7: Sinh bảng** — [Claude chạy]: `.venv/Scripts/python -m bdwf.experiments.vn_tables` → `accuracy.csv` (12 dòng), `cost.csv` (12 dòng); không có `ValueError` công bằng.
- [x] **Step 8: Đưa checkpoint lên HDFS** — [Người dùng chạy]: `docker exec bdwf-tools hdfs dfs -put -f /workspace/checkpoints/* /models/` (Phase 5 đặt nhân bản 2 cho `/models`).
- [x] **Step 9: Commit (local)** — `notebooks/kaggle_vn_train.ipynb src/bdwf/experiments/vn_tables.py tests/experiments/test_vn_tables.py results/models/vietnam/runs results/benchmarks/E4 results/models/vietnam/summary` · `exp(vn): train A/B/Proposed and record accuracy + E4`.

---

### Task 7: E6 và phân tích thực nghiệm (look-back, số trạm)

**Yêu cầu:** E6, FR-ML-8

**Files:**
- Create: `src/bdwf/experiments/e6_tradeoff.py`, `src/bdwf/experiments/vn_analysis.py`, `tests/experiments/test_e6.py`
- Create (khi chạy): `results/models/vietnam/summary/e6_tradeoff.csv`, `results/models/vietnam/summary/lookback.csv`, `results/models/vietnam/summary/stations.csv`, `results/figures/e6_*.png`, `results/figures/lookback.png`, `results/figures/stations.png`

**Interfaces:**
- Consumes: `accuracy.csv`, `cost.csv` (Task 6); `test_preds.npz` (Task 4 `--save-preds`); `coverage.json`; `score`.
- Produces:

```python
def build_tradeoff(accuracy: pd.DataFrame, cost: pd.DataFrame) -> pd.DataFrame
#   join theo (model, horizon): mse_norm, train_seconds_total, network_windows_per_s, n_params
def plot_tradeoff(df: pd.DataFrame, out_dir: Path) -> list[Path]      # MSE vs thời gian train; MSE vs throughput dự báo
# tập con trạm chọn bằng top_stations_by_coverage (Task 3)
def rescore_subset(preds_npz: Path, stations: list[str], arr: VNArrays) -> dict
#   chấm lại dự báo đã lưu của A/B chỉ trên cột của các trạm này (không train lại)
```

Thiết kế phân tích (quyết định của plan, ghi trong báo cáo là **phân tích thực nghiệm, không phải cải tiến**):

| Phân tích | Mô hình | Cấu hình | Số lần train |
|---|---|---|---|
| Look-back ∈ {48, 96, 192, 336} | A, B, P | horizon 16 (2 ngày) | 9 (L = 96 đã có ở Task 6) |
| Số trạm ∈ {10, 20, tất cả} | P train lại trên tập con; A, B chấm lại tập con từ dự báo đã lưu | horizon 16, L = 96 | 2 |

Tập điểm đích test giống nhau ở mọi look-back (`test_test_targets_identical_across_lookbacks`, Task 1).

- [x] **Step 1: Viết test thất bại**

```python
def test_tradeoff_join():
    t = build_tradeoff(acc_df, cost_df)
    assert len(t) == len(acc_df) and t["train_seconds_total"].notna().all()

def test_rescore_subset_counts_only_subset(tmp_path):
    r = rescore_subset(fake_npz(tmp_path), ["VMS1"], tiny_arr)
    # helper: tổng mask của các điểm đích test, chỉ trên 8 cột của VMS1
    assert r["n_points"] == expected_test_points(tiny_arr, horizon=16, columns=slice(0, 8))
```

- [x] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/experiments/test_e6.py -q` → FAIL.
- [x] **Step 3: Cài đặt** `e6_tradeoff.py`, `vn_analysis.py` (CLI tổng hợp `lookback.csv`, `stations.csv` + hình).
- [x] **Step 4: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [x] **Step 5: E6 từ kết quả có sẵn** — [Claude chạy]: `.venv/Scripts/python -m bdwf.experiments.e6_tradeoff` → `e6_tradeoff.csv` + 2 hình.
- [x] **Step 6: Train phân tích** — [Người dùng chạy]: 11 lệnh `run_vn` theo bảng trên (`--lookback 48|192|336 --horizon 16`; `--model P --stations 10|20 --horizon 16`), cùng mẫu "Lệnh cần bạn chạy" như Task 6 Step 6.
- [x] **Step 7: Tổng hợp** — [Claude chạy]: `.venv/Scripts/python -m bdwf.experiments.vn_analysis` → `lookback.csv`, `stations.csv` + hình.
- [x] **Step 8: Commit (local)** — `src/bdwf/experiments/e6_tradeoff.py src/bdwf/experiments/vn_analysis.py tests/experiments/test_e6.py results/models/vietnam/summary results/figures results/models/vietnam/runs results/benchmarks/E4` · `exp(vn): E6 trade-off and look-back/station-count analysis`.

**Phase 4 xong khi:** `results/models/vietnam/summary/accuracy.csv` và `cost.csv` đủ 3 mô hình × 4 horizon, cùng `n_points` ở mỗi horizon; có E6 và hai bảng phân tích; 12 checkpoint có `model.ts` chạy được trên CPU và đã nằm trên `/models/`.
