# So sánh tái hiện Weather với paper

<!-- TABLE:START -->
### Bảng chính: tái hiện so với paper

Δ = tái hiện - paper; Δ % = Δ / paper. Nguồn paper: arXiv 2310.06625v4, Table 10, p.23.

| Cấu hình | Horizon | MSE | MSE paper | Δ MSE | Δ MSE % | MAE | MAE paper | Δ MAE | Δ MAE % |
|---|---|---|---|---|---|---|---|---|---|
| iTransformer (repo chính thức) | 96 | 0.1755 | 0.174 | +0.0015 | +0.88% | 0.2154 | 0.214 | +0.0014 | +0.67% |
| iTransformer (repo chính thức) | 192 | 0.2243 | 0.221 | +0.0033 | +1.50% | 0.2574 | 0.254 | +0.0034 | +1.35% |
| iTransformer (repo chính thức) | 336 | 0.2819 | 0.278 | +0.0039 | +1.41% | 0.2996 | 0.296 | +0.0036 | +1.22% |
| iTransformer (repo chính thức) | 720 | 0.3593 | 0.358 | +0.0013 | +0.37% | 0.3504 | 0.347 | +0.0034 | +0.97% |
| iTransformer (TSLib) | 96 | 0.1753 | 0.174 | +0.0013 | +0.73% | 0.2154 | 0.214 | +0.0014 | +0.66% |
| iTransformer (TSLib) | 192 | 0.2236 | 0.221 | +0.0026 | +1.18% | 0.2568 | 0.254 | +0.0028 | +1.11% |
| iTransformer (TSLib) | 336 | 0.2827 | 0.278 | +0.0047 | +1.69% | 0.3002 | 0.296 | +0.0042 | +1.40% |
| iTransformer (TSLib) | 720 | 0.3603 | 0.358 | +0.0023 | +0.65% | 0.3516 | 0.347 | +0.0046 | +1.34% |
| DLinear (TSLib) | 96 | 0.1962 | 0.196 | +0.0002 | +0.11% | 0.2561 | 0.255 | +0.0011 | +0.44% |
| DLinear (TSLib) | 192 | 0.2389 | 0.237 | +0.0019 | +0.82% | 0.2992 | 0.296 | +0.0032 | +1.08% |
| DLinear (TSLib) | 336 | 0.2811 | 0.283 | -0.0019 | -0.69% | 0.3306 | 0.335 | -0.0044 | -1.32% |
| DLinear (TSLib) | 720 | 0.3454 | 0.345 | +0.0004 | +0.10% | 0.3819 | 0.381 | +0.0009 | +0.23% |

### Max |chênh lệch tương đối| theo cấu hình

| Cấu hình | max abs rel MSE | max abs rel MAE |
|---|---|---|
| iTransformer (repo chính thức) | 1.50% (h=192) | 1.35% (h=192) |
| iTransformer (TSLib) | 1.69% (h=336) | 1.40% (h=336) |
| DLinear (TSLib) | 0.82% (h=192) | 1.32% (h=336) |

### iTransformer: TSLib so với repo chính thức

| Horizon | MSE chính thức | MSE TSLib | TSLib - chính thức | tương đối | MAE chính thức | MAE TSLib | TSLib - chính thức | tương đối |
|---|---|---|---|---|---|---|---|---|
| 96 | 0.1755 | 0.1753 | -0.0003 | -0.15% | 0.2154 | 0.2154 | -0.0000 | -0.00% |
| 192 | 0.2243 | 0.2236 | -0.0007 | -0.31% | 0.2574 | 0.2568 | -0.0006 | -0.24% |
| 336 | 0.2819 | 0.2827 | +0.0008 | +0.28% | 0.2996 | 0.3002 | +0.0006 | +0.18% |
| 720 | 0.3593 | 0.3603 | +0.0010 | +0.28% | 0.3504 | 0.3516 | +0.0013 | +0.37% |

Lớn nhất theo trị tuyệt đối: |Δ MSE| 0.0010 (h=720), |Δ MAE| 0.0013 (h=720). Lớn nhất theo tương đối: |MSE| 0.31% (h=192), |MAE| 0.37% (h=720).

### Thời gian, bộ nhớ và file nguồn

| Cấu hình | Horizon | giây/epoch (trung bình) | số epoch | đỉnh GPU memory.used (MiB) | File kết quả |
|---|---|---|---|---|---|
| iTransformer (repo chính thức) | 96 | 18.53 | 6 | 475 | `results/models/weather/runs/20261026T160928Z_02e57e1.json` |
| iTransformer (repo chính thức) | 192 | 18.79 | 9 | 477 | `results/models/weather/runs/20261026T160928Z_02e57e1_1.json` |
| iTransformer (repo chính thức) | 336 | 19.01 | 7 | 479 | `results/models/weather/runs/20261026T160928Z_02e57e1_2.json` |
| iTransformer (repo chính thức) | 720 | 20.23 | 8 | 493 | `results/models/weather/runs/20261026T160928Z_02e57e1_3.json` |
| iTransformer (TSLib) | 96 | 18.40 | 6 | 477 | `results/models/weather/runs/20261026T160928Z_02e57e1_4.json` |
| iTransformer (TSLib) | 192 | 18.67 | 6 | 477 | `results/models/weather/runs/20261026T160928Z_02e57e1_5.json` |
| iTransformer (TSLib) | 336 | 18.96 | 6 | 479 | `results/models/weather/runs/20261026T160928Z_02e57e1_6.json` |
| iTransformer (TSLib) | 720 | 20.40 | 7 | 495 | `results/models/weather/runs/20261026T160928Z_02e57e1_7.json` |
| DLinear (TSLib) | 96 | 7.18 | 7 | 285 | `results/models/weather/runs/20261026T160929Z_02e57e1.json` |
| DLinear (TSLib) | 192 | 7.53 | 5 | 287 | `results/models/weather/runs/20261026T160929Z_02e57e1_1.json` |
| DLinear (TSLib) | 336 | 8.29 | 6 | 291 | `results/models/weather/runs/20261026T160929Z_02e57e1_2.json` |
| DLinear (TSLib) | 720 | 9.58 | 6 | 307 | `results/models/weather/runs/20261026T160929Z_02e57e1_3.json` |
<!-- TABLE:END -->

## Giải thích chênh lệch

Phần này do nhóm viết tay, sau khi sinh các bảng trên. Mọi con số lấy từ các bảng trên (sinh từ `comparison.csv`, mỗi dòng
trỏ về một file JSON trong `results/models/weather/runs/`). Mỗi nguyên nhân ghi rõ là **sự kiện** (đã kiểm chứng, có nguồn)
hay **giả thuyết** (chưa kiểm chứng; nhóm chưa chạy thí nghiệm nào để loại trừ). Yêu cầu: G1.

### 1. Tái hiện so với paper

- Cả 12 ô đều lệch dưới 2% so với paper. Lớn nhất: |Δ MSE| tương đối 1,69% (iTransformer TSLib, horizon 336) và |Δ MAE|
  tương đối 1,40% (cũng ở iTransformer TSLib, horizon 336).
- iTransformer repo chính thức: lệch MSE lớn nhất 1,50% (h=192), MAE 1,35% (h=192). Tái hiện **cao hơn paper ở cả 4 horizon**,
  cả MSE lẫn MAE (4/4 ô dương). Sai số tuyệt đối lớn nhất là 0,0039 (MSE, h=336) và 0,0036 (MAE, h=336).
- iTransformer TSLib: lệch MSE lớn nhất 1,69% (h=336), MAE 1,40% (h=336). Cũng cao hơn paper ở cả 4 horizon (4/4 ô dương);
  sai số tuyệt đối lớn nhất 0,0047 (MSE, h=336) và 0,0046 (MAE, h=720).
- DLinear (TSLib): lệch MSE lớn nhất 0,82% (h=192), MAE 1,32% (h=336). Ba trong bốn horizon cao hơn paper, riêng h=336 thấp hơn
  paper (Δ MSE -0,0019; Δ MAE -0,0044). Đây là cấu hình sát paper nhất về MSE, nhưng chỉ có 4 ô nên không rút ra quy luật.
- MSE tăng theo horizon ở cả 3 cấu hình, giống xu hướng của paper. Thứ tự iTransformer / DLinear giống paper ở h=96, 192, 720
  nhưng **đảo ở h=336**: DLinear có MSE 0,2811, thấp hơn iTransformer (0,2819 bản chính thức, 0,2827 TSLib), trong khi paper
  có iTransformer 0,278 thấp hơn DLinear 0,283. Chênh lệch này (≈0,0009 so với bản chính thức; 0,2819 - 0,2811 = 0,00085 tính từ `comparison.csv`) nhỏ hơn sai số tái hiện
  của từng ô, nên không nên đọc là bằng chứng DLinear tốt hơn.
  Số DLinear trong bảng là số mà **paper iTransformer** báo cáo cho DLinear (Table 10), không phải số trong paper DLinear gốc.

### 2. iTransformer: TSLib so với repo chính thức (liên quan quyết định PD-3 và spec §5.1)

- Chênh lệch TSLib - chính thức (xem bảng "iTransformer: TSLib so với repo chính thức"): |Δ MSE| lớn nhất là 0,0010 ở h=720
  (tương đối lớn nhất là 0,31% ở h=192); |Δ MAE| lớn nhất là 0,0013 ở h=720 (0,37%). Dấu không nhất quán: TSLib thấp hơn ở
  h=96 và h=192, cao hơn ở h=336 và h=720.
- Chênh lệch giữa hai repo (tối đa 0,0013) cùng bậc hoặc nhỏ hơn khoảng cách của mỗi repo tới paper (từ 0,0013 đến 0,0047 ở các ô
  iTransformer). Không repo nào gần paper một cách nhất quán hơn repo kia: TSLib gần paper hơn ở MSE h=96, 192; bản chính thức gần hơn ở MSE h=336, 720.
- **Kết luận theo spec §5.1:** chênh lệch này không đáng kể theo ngưỡng nhóm tự chọn là 1% tương đối (số thực đo: tối đa
  0,37%). Ngưỡng 1% là phán đoán của nhóm, không có căn cứ thống kê (nhóm không đo phương sai giữa các seed, xem mục 4).
  Dù vậy, theo spec §5.1, số được dùng làm "tái hiện" của iTransformer là **số của repo chính thức** (4 dòng đầu của bảng chính).
- **Về PD-3** (dùng model class của TSLib cho thực nghiệm Việt Nam ở Phase 4): với bằng chứng này PD-3 **giữ được**,
  vì không thấy khác biệt vượt 0,37% giữa iTransformer TSLib và bản chính thức trên Weather. Giới hạn của kết luận: mỗi cấu hình
  chỉ chạy một lần, một seed khác nhau cho mỗi repo (mục 3), nên đây là bằng chứng "không thấy khác biệt lớn", không phải chứng minh hai bản tương đương.

### 3. Nguyên nhân có thể của chênh lệch

**Sự kiện (đã kiểm chứng, có nguồn trong repo):**

| # | Sự kiện | Nguồn |
|---|---|---|
| F1 | Môi trường chạy: Tesla T4, Python 3.13.15, torch 2.11.0+cu128, CUDA 12.8, numpy 2.1.3, pandas 2.3.3 (12 file JSON ghi cùng một `env`) | trường `env` trong `results/models/weather/runs/*.json`, `logs/weather/env.json` |
| F2 | Seed cố định trong `run.py` và khác nhau: repo chính thức 2023, TSLib 2021; ở đường chạy mặc định (không bật augmentation) cờ `--seed` của TSLib không có tác dụng; `utils/augmentation.py:334` và `:352` có dùng `args.seed` khi chạy augmentation (với Dataset_Custom: `data_provider/data_loader.py:308-309`, chỉ khi `augmentation_ratio > 0`, mặc định 0 ở `run.py:117`) | `third_party/iTransformer/run.py:9-12`, `third_party/Time-Series-Library/run.py:10-13`, `third_party/README.md` mục 5 |
| F3 | Mọi lệnh dùng `--itr 1`: mỗi (cấu hình, horizon) chỉ chạy **một lần**, không có độ lệch chuẩn | `third_party/README.md` mục 8.3 |
| F4 | iTransformer chính thức chạy qua launcher NumPy 2 do nhóm viết (thêm bí danh `np.Inf = np.inf`, chạy nguyên `run.py` bằng `runpy`), vì Kaggle dùng NumPy 2 đã bỏ `np.Inf` mà `third_party/iTransformer/utils/tools.py:34` còn dùng. Bí danh này chỉ là tên khác của cùng một giá trị nên không đổi phép tính | `notebooks/kaggle_weather_repro.ipynb`, `tests/experiments/test_compat_launcher.py` |
| F5 | DLinear trên Weather là lệnh do nhóm tự ghép dựa trên `ECL_script/DLinear.sh` của TSLib, thuml không có script DLinear cho Weather; `e_layers`, `d_model`, `d_ff` không ảnh hưởng DLinear | `third_party/README.md` mục 2.3 và 6 |
| F6 | Script iTransformer của TSLib khác script chính thức ở `--task_name long_term_forecast`, `--label_len 48`, `--d_layers 1`, `--factor 3` (bản chính thức dùng `factor` mặc định 1) | `third_party/README.md` mục 2.1, 2.2 |
| F7 | `drop_last` khác nhau: bản chính thức đặt `drop_last=True` cho train/val (`third_party/iTransformer/data_provider/data_factory.py:33`) và cho test nhưng test dùng `batch_size = 1` (`:22-23`); TSLib đặt `drop_last=False` cho mọi tập (`third_party/Time-Series-Library/data_provider/data_factory.py:27`). Với `batch_size = 1` ở test, `drop_last` không loại mẫu nào, nên khác biệt chỉ nằm ở train/val | file:dòng ở cột này |
| F8 | Không có `torch.cuda.manual_seed`/`cudnn.deterministic` trong `run.py` (đã `grep` `run.py` của hai repo, chưa kiểm tra cả cây), nên GPU không đảm bảo lặp lại từng bit | `third_party/README.md` mục 5 |
| F9 | Ba tham số khác nhau giữa hai script (`--factor`, `--label_len`, `--d_layers`) không đổi phép tính của iTransformer ở đường chạy này: (a) `label_len` và `d_layers` không được đọc trong `Model` của cả hai repo (`third_party/iTransformer/model/iTransformer.py`, `third_party/Time-Series-Library/models/iTransformer.py`: `grep` hai tên này không có kết quả; `third_party/README.md` mục 6); (b) `factor` được truyền vào `FullAttention` (`third_party/iTransformer/model/iTransformer.py:30`, `third_party/Time-Series-Library/models/iTransformer.py:28`) nhưng hàm khởi tạo `FullAttention` chỉ nhận mà không dùng (`third_party/iTransformer/layers/SelfAttention_Family.py:134-165`, tham số ở `:135`; `third_party/Time-Series-Library/layers/SelfAttention_Family.py:48-78`, tham số ở `:49`; `self.factor` chỉ được gán trong `ProbAttention`, bản chính thức `:168`), không phải trong `FullAttention`; (c) `__len__` của `Dataset_Custom` không phụ thuộc `label_len` (`third_party/iTransformer/data_provider/data_loader.py:282-283`, `third_party/Time-Series-Library/data_provider/data_loader.py:326-327`: `len(data_x) - seq_len - pred_len + 1`), và nhãn dùng cho loss (bước huấn luyện) lấy `batch_y[:, -pred_len:, f_dim:]` nên không phụ thuộc `label_len` (chính thức `third_party/iTransformer/experiments/exp_long_term_forecasting.py:70`, TSLib `third_party/Time-Series-Library/exp/exp_long_term_forecasting.py:64`); `label_len` chỉ đổi độ dài `dec_inp` (`:54-55` ở cả hai), và `dec_inp` (tham số `x_dec`) không được `Model.forecast` dùng | các file:dòng ở cột này |

**Giả thuyết (chưa kiểm chứng; nhóm chưa làm thí nghiệm để xác nhận hay loại trừ):**

| # | Giả thuyết | Dựa trên |
|---|---|---|
| H1 | Chênh lệch cỡ 1e-3 so với paper (và giữa hai repo) có thể là **nhiễu do một lần chạy một seed**. Nhóm không đo phương sai giữa các seed nên không biết nhiễu này lớn cỡ nào | F2, F3, F8 |
| H2 | Sự kiện có nguồn: bảng số paper dùng giao thức hợp nhất với input 96 (arXiv 2310.06625v4, Table 10). Giả thuyết (chưa kiểm chứng): số paper có thể là **trung bình nhiều lần chạy** hoặc từ một phiên bản code khác commit nhóm ghim | F3; nhóm không có bằng chứng về cách paper tính số |
| H3 | GPU khác (T4, so với GPU của tác giả) và phiên bản PyTorch khác (nhóm dùng torch 2.11; nhóm không biết phiên bản paper dùng) làm đổi thứ tự phép tính dấu phẩy động / thuật toán cuDNN, nên khác kết quả | F1, F8 |
| H4 | Theo F9, khác biệt `--factor/--label_len/--d_layers` giữa hai script rất có thể **không** có tác dụng số học. Nguồn còn lại của chênh lệch iTransformer chính thức so với TSLib là seed (2023 so với 2021, F2) và `drop_last` ở train/val (F7); độ lớn đóng góp của từng nguồn vẫn là giả thuyết, nhóm chưa làm thí nghiệm tách (ví dụ chạy cùng seed, cùng `drop_last`) | F2, F7, F9 |
| H5 | Việc iTransformer **cao hơn paper ở cả 4 horizon** ở cả hai repo cho thấy có thể có nguyên nhân hệ thống chung (ví dụ H2 hoặc H3) thay vì nhiễu thuần túy; nhóm chưa phân biệt được | bảng chính, 8/8 ô dương |

### 4. Hạn chế

1. **Một lần chạy mỗi ô** (`--itr 1`): không có trung bình ± độ lệch chuẩn, nên không thể nói chênh lệch ~1e-3 là thật hay chỉ là nhiễu (H1). Nhóm không đo phương sai giữa các seed.
2. **Hai repo khác seed** (2023 và 2021), nên phần chênh lệch "TSLib - chính thức" gộp lẫn ảnh hưởng của seed và của khác biệt code (F6, F7); không tách được.
3. **GPU T4 trên Kaggle**, torch 2.11, Python 3.13: khác môi trường của paper (H3). Số `giây/epoch` trong bảng cuối chỉ có nghĩa trên T4 và không so được với GPU khác (RTX 3070 ở Phase sau).
4. **DLinear do nhóm tự ghép lệnh** (F5), không phải script chính thức của thuml; siêu tham số lấy mặc định `run.py` của TSLib. Nhóm chưa kiểm tra siêu tham số DLinear trong paper gốc.
5. **Launcher tương thích NumPy 2** cho iTransformer chính thức (F4): chỉ thêm bí danh `np.Inf`, `run.py` không sửa; nhóm không thấy tác động số học nhưng chưa chạy so sánh có/không có launcher (Kaggle không chạy được bản không có).
6. **`git_dirty = true` trong cả 12 file JSON.** Điều kiểm chứng được: lúc ghi mỗi file, `git status --porcelain` (hàm `git_commit()` trong `bdwf.common.env`) không rỗng, và `git status --porcelain` không phân biệt file chưa theo dõi với file đã sửa. Khi kiểm tra lại sau đó, chỉ thấy các mục chưa theo dõi (`weather_logs/`, `weather_logs.zip`, và chính các file đầu ra trong `results/`) và không có file đã theo dõi nào bị sửa. Nguyên nhân "nhiều khả năng" là các mục chưa theo dõi này (giả thuyết, vì trạng thái lúc ghi không còn để kiểm tra; 12 file được ghi lần lượt nên các file sau có thể đã thấy cả file JSON ghi trước đó). Commit của repo thuml đã ghim nằm ở trường `config.repo_commit`.
7. **`peak_gpu_mem_mb` là `memory.used` của cả GPU** (từ `nvidia-smi`, gồm mọi tiến trình khác và phần nền), không phải bộ nhớ riêng của tiến trình huấn luyện.
8. **`giây/epoch`** là trung bình các dòng `Epoch: N cost time` (chưa gồm validation/test), số epoch khác nhau giữa các ô do early stopping (patience 3), nên không dùng so sánh hiệu năng hệ thống.
9. Chưa có phân tích thống kê nào (kiểm định, khoảng tin cậy); mọi "ngưỡng" ở trên là phán đoán của nhóm.
10. **`timestamp_utc` cấp ngoài của các file JSON là thời điểm parse (lúc ghi file), không phải lúc chạy huấn luyện.** Thời điểm bắt đầu lần chạy nằm ở `env.timestamp_utc` (xem `results/README.md`).
