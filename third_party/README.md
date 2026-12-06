# third_party: code gốc đã ghim commit

Thư mục này là code gốc, nhóm không sửa.

Mọi giá trị dưới đây được chép nguyên văn từ code ở đúng commit đã ghim, kèm `file:dòng` (đường dẫn tính từ thư mục repo tương ứng). Chỗ nào không xác định được thì ghi "chưa xác định".

Yêu cầu: FR-ML-1, FR-ML-2, NFR-7.

## 1. Bảng ghim commit

| Repo | URL | Commit đã ghim | Ngày commit (`git log -1 --format=%cI`) | Giấy phép (file `LICENSE`) |
|---|---|---|---|---|
| `third_party/iTransformer` | https://github.com/thuml/iTransformer | `c2426e68ca13f74aaec08045c5c724d8ad328124` | 2025-07-17T23:53:47+08:00 | MIT (`LICENSE:1`, "MIT License", Copyright (c) 2022 THUML) |
| `third_party/Time-Series-Library` (TSLib) | https://github.com/thuml/Time-Series-Library | `4e938a1767106324dd753b2a44832bf870a0252e` | 2026-04-18T17:01:39-04:00 | MIT (`LICENSE:1`, "MIT License", Copyright (c) 2021 THUML) |

## 2. Ba cấu hình Weather (long-term forecasting, pred_len 96/192/336/720)

Phát hiện quan trọng: **TSLib không có script DLinear cho Weather.** `Time-Series-Library/scripts/long_term_forecast/Weather_script/` có 17 file, không có file nào cho DLinear. Script DLinear long-term trong TSLib chỉ có cho ECL (`scripts/long_term_forecast/ECL_script/DLinear.sh`) và ETTh1 (`scripts/long_term_forecast/ETT_script/DLinear_ETTh1.sh`). Vì vậy cấu hình DLinear/Weather phải do nhóm tự ghép lệnh (mục 2.3), không có file để chép.

### 2.1 iTransformer chính thức, Weather

Script: `third_party/iTransformer/scripts/multivariate_forecasting/Weather/iTransformer.sh` (82 dòng, 4 lệnh `python -u run.py`, mỗi lệnh một `pred_len`).

| Tham số | Giá trị trong script (lần lượt pred_len 96 / 192 / 336 / 720) | `file:dòng` |
|---|---|---|
| `--seq_len` | `96` | 13 / 33 / 53 / 73 |
| `--pred_len` | `96` / `192` / `336` / `720` | 14 / 34 / 54 / 74 |
| `--e_layers` | `3` | 15 / 35 / 55 / 75 |
| `--d_model` | `512` (viết liền `512\`, không có dấu cách trước `\`) | 20 / 40 / 60 / 80 |
| `--d_ff` | `512` (viết liền `512\`) | 21 / 41 / 61 / 81 |
| `--itr` | `1` | 22 / 42 / 62 / 82 |
| `--batch_size` | không có trong script, lấy mặc định `run.py`: `32` | `run.py:63` |
| `--learning_rate` | không có trong script, mặc định `0.0001` | `run.py:65` |
| `--train_epochs` | không có trong script, mặc định `10` | `run.py:62` |
| `--patience` | không có trong script, mặc định `3` | `run.py:64` |

Các tham số khác trong script (nguyên văn): `--is_training 1` (dòng 6), `--root_path ./dataset/weather/` (7), `--data_path weather.csv` (8), `--model_id weather_96_96` (9; các lệnh sau `weather_96_192`, `weather_96_336`, `weather_96_720` ở dòng 29, 49, 69), `--model $model_name` với `model_name=iTransformer` (dòng 3), `--data custom` (11), `--features M` (12), `--enc_in 21` (16), `--dec_in 21` (17), `--c_out 21` (18), `--des 'Exp'` (19). Không có `--task_name`, `--label_len`, `--factor`, `--d_layers` (lấy mặc định `run.py:35`: `label_len 48`; `run.py:48`: `factor 1`; `run.py:45`: `d_layers 1`; `n_heads 8` ở `run.py:43`).

Script còn một biến thể không dùng làm chuẩn: `third_party/iTransformer/scripts/boost_performance/Weather/iTransformer.sh` (so sánh Transformer và iTransformer) dùng hyperparameter khác: `--e_layers 2` (dòng 16, 35, 53, 71), `--batch_size 128` (dòng 22, 40, 58, 76), `--train_epochs 3` (dòng 23), không đặt `d_model`/`d_ff` (mặc định `d_ff 2048`). Không dùng biến thể này để tái hiện bảng Weather.

### 2.2 TSLib iTransformer, Weather

Script: `third_party/Time-Series-Library/scripts/long_term_forecast/Weather_script/iTransformer.sh` (98 dòng, 4 lệnh).

| Tham số | Giá trị trong script (pred_len 96 / 192 / 336 / 720) | `file:dòng` |
|---|---|---|
| `--seq_len` | `96` | 14 / 38 / 62 / 86 |
| `--pred_len` | `96` / `192` / `336` / `720` | 16 / 40 / 64 / 88 |
| `--e_layers` | `3` | 17 / 41 / 65 / 89 |
| `--d_model` | `512` (viết liền `512\`) | 24 / 48 / 72 / 96 |
| `--d_ff` | `512` (viết liền `512\`) | 25 / 49 / 73 / 97 |
| `--itr` | `1` | 26 / 50 / 74 / 98 |
| `--batch_size` | không có trong script, mặc định `32` | `run.py:91` |
| `--learning_rate` | không có trong script, mặc định `0.0001` | `run.py:93` |
| `--train_epochs` | không có trong script, mặc định `10` | `run.py:90` |
| `--patience` | không có trong script, mặc định `3` | `run.py:92` |

Các tham số khác (nguyên văn): `--task_name long_term_forecast` (dòng 6), `--is_training 1` (7), `--root_path ./dataset/weather/` (8), `--data_path weather.csv` (9), `--model_id weather_96_96` (10; sau đó `weather_96_192` dòng 34, `weather_96_336` dòng 58, `weather_96_720` dòng 82), `--data custom` (12), `--features M` (13), `--label_len 48` (15), `--d_layers 1` (18), `--factor 3` (19), `--enc_in 21` (20), `--dec_in 21` (21), `--c_out 21` (22), `--des 'Exp'` (23). Khác bản chính thức: có `--task_name`, `--label_len 48`, `--d_layers 1`, `--factor 3` (bản chính thức dùng `factor` mặc định 1). Dòng `--itr 1 \` ở 26, 50, 74 có dấu `\` ở cuối rồi đến dòng trống (vẫn chạy được); dòng 98 không có `\`.

### 2.3 TSLib DLinear, Weather: không có script, mẫu gần nhất

Không có file nào. Hai script DLinear gần nhất dùng để suy ra cách ghép lệnh:

- `Time-Series-Library/scripts/long_term_forecast/ECL_script/DLinear.sh` (87 dòng, cùng cấu trúc 4 lệnh): `model_name=DLinear` (dòng 3), `--task_name long_term_forecast` (6), `--data custom` (12), `--features M` (13), `--seq_len 96` (14, 35, 56, 77), `--label_len 48` (15), `--pred_len 96/192/336/720` (16, 37, 58, 79), `--e_layers 2` (17), `--d_layers 1` (18), `--factor 3` (19), `--enc_in 321 --dec_in 321 --c_out 321` (20-22), `--des 'Exp'` (23), `--itr 1` (24). Không có `--d_model`, `--d_ff`, `--batch_size`, `--learning_rate`, `--train_epochs`, `--patience`: dùng mặc định `run.py:61` (`d_model 512`), `run.py:65` (`d_ff 2048`), `run.py:91` (`batch_size 32`), `run.py:93` (`learning_rate 0.0001`), `run.py:90` (`train_epochs 10`), `run.py:92` (`patience 3`). DLinear không đọc `d_model`, `d_ff`, `e_layers` (xem mục 4), nhưng các giá trị này vẫn đi vào chuỗi `setting`.
- `Time-Series-Library/scripts/long_term_forecast/ETT_script/DLinear_ETTh1.sh`: cùng mẫu, `--data ETTh1`.

**Quyết định của nhóm: DLinear trên Weather là lệnh do nhóm tự ghép dựa trên `ECL_script/DLinear.sh` với tham số dataset Weather; đây KHÔNG phải script của thuml.** Lệnh Weather cho DLinear (nhóm ghép, không phải code gốc): lấy mẫu `ECL_script/DLinear.sh`, đổi `--root_path ./dataset/weather/`, `--data_path weather.csv`, `--model_id weather_96_<pred_len>`, `--enc_in 21 --dec_in 21 --c_out 21`, giữ `--data custom`. Số kênh 21 lấy từ các script Weather ở mục 2.1 và 2.2. Đã kiểm tra trên file `weather.csv` thật: ô dữ liệu của `notebooks/kaggle_weather_repro.ipynb` (ô "5. Đặt dữ liệu Weather") có `assert cols[0] == "date" and "OT" in cols and len(cols) - 1 == 21`, và lần chạy thật trên Tesla T4 (`env.json`: `gpu` = `Tesla T4`; cả 12 lần chạy ghi trong `results/models/weather/runs/*.json`) đi qua assert này. Vậy `weather.csv` có cột `date`, cột `OT` và đúng 21 cột không phải `date`.

Siêu tham số DLinear trong bài báo gốc (batch size, lr, epochs cho Weather): chưa xác định từ nội dung thư mục này. Nếu bài báo/repo DLinear gốc khác mặc định TSLib thì ghi riêng khi tái hiện; mặc định để đối chiếu công bằng với iTransformer là mặc định `run.py` ở trên.

## 3. Định dạng file kết quả do class Exp ghi ra

Cả hai repo có hàm `test()` ghi thêm (mode `'a'`) vào cùng một file tên `result_long_term_forecast.txt`, tạo ở **thư mục làm việc hiện tại khi chạy `run.py`** (đường dẫn tương đối, không nằm trong `results/`).

Code ghi file, bản chính thức `iTransformer/experiments/exp_long_term_forecasting.py`:

```python
265        print('mse:{}, mae:{}'.format(mse, mae))
266        f = open("result_long_term_forecast.txt", 'a')
267        f.write(setting + "  \n")
268        f.write('mse:{}, mae:{}'.format(mse, mae))
269        f.write('\n')
270        f.write('\n')
271        f.close()
```

Code ghi file, TSLib `Time-Series-Library/exp/exp_long_term_forecasting.py`:

```python
256        print('mse:{}, mae:{}, dtw:{}'.format(mse, mae, dtw))
257        f = open("result_long_term_forecast.txt", 'a')
258        f.write(setting + "  \n")
259        f.write('mse:{}, mae:{}, dtw:{}'.format(mse, mae, dtw))
260        f.write('\n')
261        f.write('\n')
262        f.close()
```

Mỗi lần `test()` thêm đúng một khối 3 dòng:

```
<setting>␣␣          (dòng 1: setting + 2 dấu cách cuối dòng)
mse:<float>, mae:<float>            (bản chính thức)
mse:<float>, mae:<float>, dtw:Not calculated   (TSLib, mặc định không bật --use_dtw)
<dòng trống>
```

`dtw` là chuỗi `Not calculated` khi không có `--use_dtw` (`Time-Series-Library/exp/exp_long_term_forecasting.py:253`; cờ `--use_dtw` mặc định False ở `run.py:113`).

Khác nhau giữa hai bản (trả lời cho parser ở Task 4):

| Điểm | iTransformer chính thức | TSLib |
|---|---|---|
| Tên file | `result_long_term_forecast.txt` | cùng tên |
| Ghi nối (append) | có, `'a'` | có, `'a'` |
| Dòng metric | `mse:{}, mae:{}` | `mse:{}, mae:{}, dtw:{}` (thêm trường dtw) |
| Dạng `setting` | xem mục 3.1 | xem mục 3.1 |
| Số tính ở thang nào | dữ liệu đã chuẩn hóa, vì `--inverse` mặc định tắt (`run.py:81`; `exp_long_term_forecasting.py:233`) | dữ liệu đã chuẩn hóa vì `--inverse` mặc định tắt (`run.py:41`; `exp_long_term_forecasting.py:204`) |

Regex gợi ý cho parser, chấp nhận cả hai dạng: `mse:(?P<mse>\S+), mae:(?P<mae>[^,\s]+)(?:, dtw:.*)?`. Số được ghi bằng `str()` của giá trị numpy (ví dụ `0.1234...`), chưa kiểm chứng định dạng chữ số cụ thể vì chưa chạy.

Ngoài file này, mỗi lần chạy còn ghi `./results/<setting>/metrics.npy` (thứ tự `[mae, mse, rmse, mape, mspe]`), `pred.npy`, `true.npy` (chính thức: `exp_long_term_forecasting.py:273-275`; TSLib: `:264-266`) và `./checkpoints/<setting>/checkpoint.pth`.

### 3.1 Chuỗi `setting` và cách xác định mô hình

Bản chính thức, `iTransformer/run.py:111-128` (trường hợp `is_training=1`; bản `is_training=0` ở `:144-161` giống hệt):

```python
setting = '{}_{}_{}_{}_ft{}_sl{}_ll{}_pl{}_dm{}_nh{}_el{}_dl{}_df{}_fc{}_eb{}_dt{}_{}_{}'.format(
    args.model_id,
    args.model,
    args.data,
    args.features,
    args.seq_len,
    args.label_len,
    args.pred_len,
    args.d_model,
    args.n_heads,
    args.e_layers,
    args.d_layers,
    args.d_ff,
    args.factor,
    args.embed,
    args.distil,
    args.des,
    args.class_strategy, ii)
```

**Lỗi lệch nhãn trong code gốc:** có 18 giá trị truyền vào nhưng 4 `{}` đầu không có nhãn, nên nhãn bị lệch một vị trí: `ft` đứng trước `seq_len` (không phải `features`), `sl` đứng trước `label_len`, `ll` trước `pred_len`, `pl` trước `d_model`, `dm` trước `n_heads`, `nh` trước `e_layers`, `el` trước `d_layers`, `dl` trước `d_ff`, `df` trước `factor`, `fc` trước `embed`, `eb` trước `distil`, `dt` trước `des`. Parser phải đọc theo **vị trí**, không tin nhãn. Ví dụ tính ra cho cấu hình 2.1, pred_len 96 (`label_len 48`, `n_heads 8`, `d_layers 1`, `factor 1` là mặc định):

```
weather_96_96_iTransformer_custom_M_ft96_sl48_ll96_pl512_dm8_nh3_el1_dl512_df1_fctimeF_ebTrue_dtExp_projection_0
```

Cách đọc: trường 1 `weather_96_96` = `model_id` (chứa horizon: `weather_96_<pred_len>`); trường 2 `iTransformer` = `args.model`; trường 3 `custom` = `data`; trường 4 `M` = `features`; `ft96` = seq_len; `sl48` = label_len; `ll96` = **pred_len**; `pl512` = d_model; `dm8` = n_heads; `nh3` = e_layers; `el1` = d_layers; `dl512` = d_ff; `df1` = factor; `fctimeF` = embed; `ebTrue` = distil; `dtExp` = des; `projection` = class_strategy; `0` = chỉ số lần lặp `ii`. Tên mô hình nằm ở trường thứ 2 (và `model_id` chứa tên dataset + seq_len + pred_len). Horizon lấy tin cậy nhất từ phần đuôi của `model_id`, hoặc từ trường sau `sl<label_len>_ll`.

TSLib, `Time-Series-Library/run.py:206-225` (`:247-266` cho test-only):

```python
setting = '{}_{}_{}_{}_ft{}_sl{}_ll{}_pl{}_dm{}_nh{}_el{}_dl{}_df{}_expand{}_dc{}_fc{}_eb{}_dt{}_{}_{}'.format(
    args.task_name,
    args.model_id,
    args.model,
    args.data,
    args.features,
    args.seq_len,
    args.label_len,
    args.pred_len,
    args.d_model,
    args.n_heads,
    args.e_layers,
    args.d_layers,
    args.d_ff,
    args.expand,
    args.d_conv,
    args.factor,
    args.embed,
    args.distil,
    args.des, ii)
```

Ở TSLib nhãn khớp giá trị (20 giá trị cho 20 `{}`). Ví dụ tính ra (không chạy, chỉ ghép chuỗi từ giá trị mặc định/script):

- TSLib iTransformer, Weather, pred_len 96 (`n_heads 8` `run.py:62`, `expand 2` `run.py:50`, `d_conv 4` `run.py:51`):
  `long_term_forecast_weather_96_96_iTransformer_custom_ftM_sl96_ll48_pl96_dm512_nh8_el3_dl1_df512_expand2_dc4_fc3_ebtimeF_dtTrue_Exp_0`
- TSLib DLinear, Weather, pred_len 96, nếu ghép theo mẫu ECL (mục 2.3; giả định, chưa có script thật):
  `long_term_forecast_weather_96_96_DLinear_custom_ftM_sl96_ll48_pl96_dm512_nh8_el2_dl1_df2048_expand2_dc4_fc3_ebtimeF_dtTrue_Exp_0`

Phần định danh mô hình: ở TSLib là trường thứ 3 (sau `long_term_forecast` và `model_id`). `model_id` có thể chứa dấu `_` (ví dụ `weather_96_96`) nên khi parse không tách theo `_` cố định mà dùng regex neo vào `_ft[A-Z]+_sl\d+_ll\d+_pl\d+_` (TSLib) hoặc neo vào `_ft\d+_sl\d+_ll\d+_pl\d+_` (chính thức).

## 4. Log huấn luyện: dòng thời gian mỗi epoch

Cả hai script có dòng này (không có cờ để tắt), in sau mỗi epoch huấn luyện, chưa tính thời gian validation/test của epoch đó (đo từ `epoch_time = time.time()` đầu epoch đến hết vòng lặp batch):

- Chính thức: `iTransformer/experiments/exp_long_term_forecasting.py:165`
  ```python
  print("Epoch: {} cost time: {}".format(epoch + 1, time.time() - epoch_time))
  ```
- TSLib: `Time-Series-Library/exp/exp_long_term_forecasting.py:149`, cùng câu lệnh in.

Dạng dòng log: `Epoch: 3 cost time: 12.3456...` (số giây, float không làm tròn). Dòng loss mỗi epoch ngay sau đó (chính thức `:170`, TSLib `:154`): `Epoch: {0}, Steps: {1} | Train Loss: {2:.7f} Vali Loss: {3:.7f} Test Loss: {4:.7f}`. Dòng dừng sớm: `Early stopping` (chính thức `:174`, TSLib `:158`). Dòng metric cuối cùng: `mse:..., mae:...` (mục 3). Tốc độ theo batch (mỗi 100 iter): `speed: {:.4f}s/iter; left time: {:.4f}s` (chính thức `:153`).

Các log này chỉ ra stdout; chỉ có `result_long_term_forecast.txt` được ghi ra file. Muốn giữ log epoch thì phải tự chuyển hướng stdout (`... 2>&1 | tee <file>`) khi chạy.

## 5. Seed mặc định

| Repo | Seed cố định | `file:dòng` | Ghi chú |
|---|---|---|---|
| iTransformer | `fix_seed = 2023`, áp cho `random`, `torch.manual_seed`, `np.random` | `run.py:9-12` | không có cờ `--seed` |
| TSLib | `fix_seed = 2021`, áp cho `random`, `torch.manual_seed`, `np.random` | `run.py:10-13` | có cờ `--seed` mặc định `2` ở `run.py:118` nhưng tìm trong `run.py`, `exp/`, `data_provider/` không thấy dùng `args.seed`, nên không có tác dụng; seed thực tế là 2021 |

Cả hai chỉ đặt seed một lần ở đầu `run.py`; `--itr` > 1 lặp tiếp cùng một dòng RNG chứ không đặt lại seed mỗi lần lặp. Không có `torch.cuda.manual_seed`/`cudnn.deterministic` trong `run.py` nên kết quả GPU không đảm bảo lặp lại từng bit (kiểm tra bằng `grep` trên `run.py`; chưa kiểm tra cả cây).

## 6. Vị trí class `Model` và thuộc tính `configs.*` (TSLib)

`configs` chính là `args` của `run.py` (`Time-Series-Library/exp/exp_long_term_forecasting.py:23`: `self.model_dict[self.args.model](self.args)`). Model được tìm tự động theo tên file trong `models/` (`exp/exp_basic.py`, `_scan_models_directory`) rồi lấy `module.Model` (`exp_basic.py:103-104`).

**iTransformer**: `Time-Series-Library/models/iTransformer.py:10` (`class Model(nn.Module)`, `__init__` ở dòng 15). Thuộc tính `configs.*` đọc: `task_name` (17), `seq_len` (18, 21, 42, 44), `pred_len` (19, 40), `d_model` (21, 29, 30, 36, 40, 42, 44, 48), `embed` (21), `freq` (21), `dropout` (22, 32, 47), `factor` (28), `n_heads` (29), `d_ff` (31), `activation` (33), `e_layers` (34), `enc_in` (48), `num_class` (48). Hai thuộc tính cuối (`enc_in`, `num_class`) chỉ dùng cho nhánh classification (dòng 47-48). TSLib iTransformer **không đọc `use_norm`**: chuẩn hóa theo instance (trừ mean, chia std) luôn bật trong `forecast()` (dòng 50-58), khác bản chính thức có `configs.use_norm` (`iTransformer/model/iTransformer.py:20`, mặc định `True` ở `run.py:86`).

Bản chính thức: `iTransformer/model/iTransformer.py:10` (`class Model`, `__init__` ở dòng 15). Đọc `configs.seq_len` (17, 22), `pred_len` (18, 40), `output_attention` (19, 31), `use_norm` (20), `d_model`, `embed`, `freq`, `dropout`, `class_strategy` (24), `factor`, `n_heads`, `d_ff`, `activation`, `e_layers`. Bản chính thức không có tham số `task_name`.

**DLinear**: `Time-Series-Library/models/DLinear.py:7` (`class Model(nn.Module)`, `def __init__(self, configs, individual=False)` ở dòng 12). Thuộc tính `configs.*` đọc: `task_name` (17), `seq_len` (18, 20), `pred_len` (22), `moving_avg` (24, mặc định 25 ở `run.py:66`), `enc_in` (26, 53), `num_class` (53, chỉ nhánh classification). Lưu ý: `individual` là tham số của `__init__` với mặc định `False`; `Exp._build_model` gọi `Model(self.args)` không truyền `individual`, nên cờ `--individual` (`run.py:151`) **không có tác dụng** và DLinear luôn chạy chế độ dùng chung tham số giữa các kênh (`individual=False`). Đây là cách TSLib chạy gốc; nếu bài báo DLinear dùng `individual` thì chưa xác định ở đây.

## 7. Dữ liệu Weather: đường dẫn script mong đợi và link tải

- `--root_path ./dataset/weather/`, `--data_path weather.csv`, `--data custom`, `--features M` (cả hai script Weather; dòng ở mục 2.1 và 2.2). `custom` ánh xạ sang `Dataset_Custom` (TSLib: `data_provider/data_factory.py:11`).
- Đường dẫn tương đối `./dataset/weather/weather.csv` tính từ **thư mục chạy `run.py`** (gốc repo). `--features M` nên mọi cột trừ `date` là biến (đủ 21 theo `--enc_in 21`; đã kiểm tra trên file thật bằng assert ở ô "5. Đặt dữ liệu Weather" của `notebooks/kaggle_weather_repro.ipynb`, lần chạy trên Tesla T4 đã qua).
- Chia dữ liệu trong `Dataset_Custom`: train 70%, test 20%, val phần còn lại (10%). Chính thức: `iTransformer/data_provider/data_loader.py:232-234`; TSLib: `Time-Series-Library/data_provider/data_loader.py:272-274`. Chuẩn hóa `StandardScaler` chỉ `fit` trên đoạn train `df_data[border1s[0]:border2s[0]]` (chính thức `data_loader.py:247-248`; TSLib `data_loader.py:287-288`), sau đó `transform` toàn bộ. Cột đích mặc định `--target OT` (`run.py:28` chính thức, `run.py:31` TSLib) phải có trong `weather.csv`, cùng cột `date`; đã kiểm tra file thật bằng cùng assert nói trên (có `OT`, `date` đứng đầu). Lưu ý: nếu `./dataset/weather/weather.csv` không tồn tại, `Dataset_Custom` của TSLib tự tải từ Hugging Face `thuml/Time-Series-Library` (`data_loader.py:19, 255-262`); bản chính thức thì không, chỉ đọc file cục bộ.
- Link tải:
  - iTransformer `README.md:65`: Google Drive https://drive.google.com/file/d/1l51QsKvQPcqILT3DwfjCgx8Dsg2rpjot/view?usp=drive_link hoặc Baidu Cloud https://pan.baidu.com/s/11AWXg1Z6UwjHzmto4hesAA?pwd=9qjr . Thêm: `scripts/multivariate_forecasting/README.md:7` có Google Drive (cùng link) hoặc Tsinghua Cloud https://cloud.tsinghua.edu.cn/f/2ea5ca3d621e4e5ba36a/ .
  - TSLib `README.md:100`: Google Drive folder https://drive.google.com/drive/folders/13Cg1KYOlzM5C7K8gK8NfC-F3EYxkM3D2?usp=sharing , Baidu Drive https://pan.baidu.com/s/1r3KhGd0Q9PJIUZdfEYoymg?pwd=i9iy , hoặc Hugging Face https://huggingface.co/datasets/thuml/Time-Series-Library . Đặt dữ liệu vào `./dataset`.
  - README không nêu kích thước hay checksum, chưa xác định.

## 8. Điểm cần lưu ý khi chạy lại (quirk)

1. Mỗi script bắt đầu bằng `export CUDA_VISIBLE_DEVICES=...` (chính thức dòng 1: `1`; TSLib iTransformer dòng 1: `0`; TSLib ECL DLinear dòng 1: `1`). Trên máy một GPU (Kaggle) giá trị `1` có thể làm không thấy GPU. Trong code, `Exp_Basic._acquire_device` đặt lại `os.environ["CUDA_VISIBLE_DEVICES"] = str(args.gpu)` (chính thức `experiments/exp_basic.py:30-33`, TSLib `exp/exp_basic.py:54`), nhưng nó chạy sau khi `torch.cuda.is_available()` đã được gọi ở `run.py`. Tác dụng của dòng `export` này khi chạy bằng `bash` script: chưa xác định (nhóm không chạy script bằng `bash`, nên không có số liệu). Cách an toàn: gọi `python -u run.py ...` trực tiếp với các tham số chép nguyên văn, không `bash` các script này; cách này đã chạy thật trên Kaggle (Tesla T4, `env.json`) và thấy GPU. **Quyết định của nhóm: notebook không `export CUDA_VISIBLE_DEVICES=1`; ô TSLib chạy `python -u run.py ...`, ô iTransformer chính thức chạy `python -u $WORK/compat_run.py ...` (mục 8.8; launcher này `runpy` nguyên `run.py`).**
2. `--num_workers` mặc định `10` (`run.py:60` bản chính thức, `run.py:88` TSLib), `--use_gpu` mặc định bật; `--gpu` mặc định `0`.
3. `--itr 1` ở cả ba cấu hình: một lần chạy cho mỗi pred_len, suffix `_0` trong `setting`.
4. Scheduler mặc định `--lradj type1`: lr giảm một nửa mỗi epoch (`utils/tools.py`: `TSLib :14-15`, `lr * (0.5 ** ((epoch - 1) // 1))`). Chính thức cùng `--lradj type1` (`run.py:68`).
5. Hàm loss luôn là `nn.MSELoss()` (chính thức `exp_long_term_forecasting.py:35-37`; TSLib `:37-39`).
6. Bản chính thức dùng `outputs[:, -pred_len:, f_dim:]` ngay trước khi tính metric; TSLib lọc `f_dim` sau bước inverse (khác thứ tự nhưng với `--features M` cho cùng kết quả vì `f_dim = 0`).
7. Bản chính thức vẽ file PDF mỗi 20 batch (`i % 20 == 0`, `:243`), TSLib cũng vậy (`:219`): có tạo `./test_results/<setting>/*.pdf`, tốn thời gian một chút, không ảnh hưởng số đo.

8. **NumPy 2 đã xóa `np.Inf`; iTransformer chính thức còn dùng.** Image Kaggle dùng Python 3.13.15 và NumPy 2.1.3 (`env.json`: `python`, `numpy`). Code chính thức `third_party/iTransformer/utils/tools.py:34` viết `self.val_loss_min = np.Inf` (trong `EarlyStopping`), nên cả 4 lần chạy iTransformer chính thức trên Kaggle lỗi `AttributeError: np.Inf was removed in the NumPy 2.0 release` ở lần chạy thật đầu tiên (mô tả trong ô markdown "6. Launcher tương thích NumPy 2" của `notebooks/kaggle_weather_repro.ipynb`). TSLib viết `np.inf` (`third_party/Time-Series-Library/utils/tools.py:39`); `grep -rnE "np\.(Inf|NaN|float_|float|int|bool|object|infty)"` trên `third_party/Time-Series-Library` (`*.py`) không có kết quả, nên đường chạy TSLib không dùng bí danh NumPy đã bị xóa. Cách xử lý (không sửa file thuml nào): ô "6. Launcher tương thích NumPy 2" của notebook ghi file `compat_run.py` (nhóm viết), làm bốn việc theo thứ tự: nếu `np` chưa có `Inf` thì đặt `np.Inf = np.inf`; thêm thư mục làm việc vào đầu `sys.path`; đặt `sys.argv = ["run.py"] + sys.argv[1:]`; rồi `runpy.run_path("run.py", run_name="__main__")`. `run.py` và mọi file thuml giữ nguyên; `np.Inf` và `np.inf` là cùng giá trị nên không ảnh hưởng số đo. Chỉ ô iTransformer chính thức dùng launcher; ô TSLib chạy `run.py` trực tiếp (kiểm tra bởi `tests/experiments/test_compat_launcher.py`).

## 9. Nhắc lại ràng buộc

- Không sửa gì trong `third_party/`. Mọi phần nhóm sửa (loss/metric có mask, dataset Việt Nam, Proposed) nằm ngoài thư mục này.
- `Time-Series-Library` ghim ở commit `4e938a1…` và `iTransformer` ở `c2426e6…`; Task 4 clone đúng hai commit này trên Kaggle.
