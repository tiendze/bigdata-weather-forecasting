# tests/fixtures/

Dữ liệu mẫu nhỏ cho unit test.

- Mỗi fixture tối đa 200 dòng.
- Mỗi file phải được ghi nguồn tại đây (URL hoặc cách tạo, ngày lấy).

| File | Nguồn |
|---|---|
| `thuml/result_long_term_forecast.txt` | Dựng tay theo định dạng `iTransformer/experiments/exp_long_term_forecasting.py:266-271` (`third_party/README.md` mục 3) và `setting` mẫu ở mục 3.1 (nhãn lệch). **Số mse/mae là giả**, không phải kết quả chạy thật. Tạo 2026-10-26. |
| `thuml/result_long_term_forecast_tslib.txt` | Dựng tay theo `Time-Series-Library/exp/exp_long_term_forecasting.py:257-262` (có `, dtw:Not calculated`) và `setting` mẫu mục 3.1 cho iTransformer, DLinear. **Số mse/mae là giả.** Tạo 2026-10-26. |
| `thuml/train_log_excerpt.txt` | Dựng tay theo các dòng in ở `third_party/README.md` mục 4 (`Epoch: N cost time: S`, dòng loss, dòng speed). **Số giây và loss là giả.** Tạo 2026-10-26. |
| `thuml/gpu_mem_a.csv`, `thuml/gpu_mem_b.csv` | Dựng tay theo đầu ra `nvidia-smi --query-gpu=timestamp,memory.used --format=csv` (đỉnh 2048 và 4096 MiB, để test đỉnh theo từng lần chạy). **Số MiB là giả.** Tạo 2026-10-26. |
