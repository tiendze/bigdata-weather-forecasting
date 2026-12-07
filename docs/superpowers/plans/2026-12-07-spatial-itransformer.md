# Kế hoạch triển khai Spatial iTransformer

> Thực hiện lần lượt trong repo đang mở bằng `superpowers:executing-plans`. Mỗi bước dùng ô kiểm để theo dõi.

**Mục tiêu** — Đo tác động riêng của embedding vị trí và attention bias theo khoảng cách trên tập Việt Nam, với P-V1 làm đối chứng.

**Kiến trúc** — Mở rộng đường huấn luyện `P` bằng hai chế độ tuỳ chọn. Cả hai dùng cùng lớp bọc iTransformer, dữ liệu dạng rộng, vòng train và các metric hiện có. Mã bổ sung nằm trong `src/bdwf/ml/`.

**Công nghệ** — Python 3.10+, PyTorch, NumPy, Parquet và pytest. [Thiết kế đã duyệt](../specs/2026-12-07-spatial-itransformer-design.md)

## Điều kiện chung

- Tập VN có lưới 3 giờ, 22 trạm, 8 kênh mỗi trạm và 176 token. Dùng look-back 96, horizon `8`, `16`, `40`, `56` và seed `2021`.
- Giữ train 2010–2021, validation 2022–2023, test 2024–2025, z-score và mask hiện có. Dùng Adam, batch size 32, tối đa 10 epoch, patience 3 và checkpoint tốt nhất theo validation loss.
- Dùng bản xuất train `data/vn_3h` gồm `wide_values.parquet`, `wide_mask.parquet`, `stats.json` và `meta.json`. Dữ liệu làm demo Streamlit không thay thế được bản xuất này. Dùng `data/ghcnh-station-list.csv` làm nguồn metadata NOAA.
- Giữ nguyên submodule TSLib, hành vi của `run_vn` khi không bật chế độ không gian và các checkpoint cũ. Lưu checkpoint mới dưới `checkpoints/` và chỉ lưu JSON/CSV nhỏ trong Git.
- Thực hiện bằng một agent trong thư mục đang mở. Trợ lý chạy các unit test nhỏ trên CPU khi đã có thư viện. Người dùng chuẩn bị dữ liệu và chạy train GPU.

## Điểm cần kiểm tra kỹ

- CSV NOAA bị đổi thứ tự hoặc chứa mã trạm trùng. Ánh xạ theo mã trong tên cột và báo lỗi nếu tọa độ của cùng mã mâu thuẫn. Kiểm tra tại Task 1.
- Hai biến cùng trạm phải cùng nhóm khoảng cách với nhau và với trạm khác. Bias được thêm trước softmax, dùng chung cho cả batch. Kiểm tra tại Task 2.
- Khi bật bản mới, đầu ra vẫn là dạng rộng. Checkpoint phải nạp được và phục vụ batch khác kích thước lúc trace. Kiểm tra tại Task 3.
- Tệp kết quả cũ có cùng horizon nhưng khác dataset, seed hoặc mask. Bảng phải phát hiện thay vì ghép nhầm. Kiểm tra tại Task 4.
- P-V1 và bản mới đo tốc độ trên GPU hoặc batch size khác. Bảng giữ số đo từng lượt và ghi điều kiện đo, tránh tính chênh lệch trực tiếp. Kiểm tra tại Task 4.

### Task 1 — Ghép metadata NOAA với token

**Tệp** — Tạo `src/bdwf/ml/spatial_metadata.py` và `tests/ml/test_spatial_metadata.py`.

**Giao diện** — `load_spatial_metadata(path: Path, columns: Sequence[str]) -> SpatialMetadata`. `SpatialMetadata` chứa `stations`, `token_to_station` (mảng số nguyên), `position_features` (mảng `S×4`), `distance_bins` (mảng số nguyên `S×S`) và `source_sha256`. Các trạm xuất hiện theo lần gặp đầu tiên trong `columns`. `token_to_station` có một phần tử mỗi cột theo đúng thứ tự đầu vào.

- [x] Viết `test_metadata_follows_columns_not_csv_order`. Hai trạm có cột xen kẽ và thứ tự CSV ngược lại. Xác nhận `token_to_station == [0, 1, 0, 1]` và đặc trưng trả về khớp trạm theo tên cột.
- [x] Viết `test_bad_station_metadata` với CSV thiếu mã, tọa độ ngoài miền, sentinel độ cao `-999` và hai hàng mâu thuẫn cho cùng mã. Xác nhận `ValueError` nêu mã hoặc cột lỗi. Hai bản ghi trùng giá trị được gộp.
- [x] Viết `test_distance_groups`. Xác nhận ma trận đối xứng, đường chéo là nhóm `0`, khoảng cách giữa hai trạm khác mã có cùng tọa độ thuộc nhóm gần nhất. Dùng điểm trên xích đạo để kiểm tra từng ngưỡng `100`, `300`, `700`, `1200` km, với điểm nằm hai phía ngưỡng.
- [x] Chạy `python -m pytest -q tests/ml/test_spatial_metadata.py` và thấy test lỗi do module chưa tồn tại.
- [x] Hiện thực bộ đọc cột `GHCN_ID`, `LATITUDE`, `LONGITUDE`, `ELEVATION`. Tạo đặc trưng `(cos φ cos λ, cos φ sin λ, sin φ, độ cao km)`. Dùng Haversine với bán kính Trái Đất `6371.0088` km. Nhóm `0` dành cho cùng mã trạm. Nhóm `1` đến `5` dùng các ngưỡng phân trên khoảng cách tăng dần, ngưỡng thuộc về nhóm gần hơn. Tính SHA-256 trên byte của CSV đã đọc.
- [x] Chạy lại `python -m pytest -q tests/ml/test_spatial_metadata.py`, 9 test đạt. Đọc danh sách trạm từ bản ghi build VN và dùng quy ước tạo cột của pipeline để kiểm tra metadata NOAA thật cho 22 trạm và 176 token. Commit `feat(ml): map NOAA station geography to tokens`.

### Task 2 — Thêm embedding và attention bias

**Tệp** — Tạo `src/bdwf/ml/spatial_models.py` và `tests/ml/test_spatial_models.py`. Dùng lớp bọc [mô hình hiện có](../../../src/bdwf/ml/models.py) và `SpatialMetadata` từ Task 1.

**Giao diện** — `attach_spatial(base: ThumlForecaster, metadata: SpatialMetadata, variant: Literal['position', 'distance']) -> ThumlForecaster` gắn thành phần mới vào mô hình `P` vừa tạo và trả lại lớp bọc có giao diện `forward(x)` hiện tại.

- [x] Viết `test_position_and_distance_match_original_at_zero` với cùng trọng số gốc, `eval()`, batch `2` và dung sai `rtol=1e-5, atol=1e-6`. Tắt phần cộng vị trí hoặc bias bằng cách đặt tham số mới bằng 0. So tất cả giá trị và shape `(2, horizon, channels)` với P-V1.
- [x] Viết `test_position_reuses_station_vector_and_trains` và `test_bias_is_added_before_softmax`. Kiểm tra token cùng trạm lấy cùng vector vị trí, một bias dương làm tăng xác suất attention trong fixture đối xứng, và tham số mới có gradient hữu hạn khác 0 khi backpropagate một loss mẫu.
- [x] Chạy `python -m pytest -q tests/ml/test_spatial_models.py` và xác nhận test lỗi khi module chưa tồn tại.
- [x] Với `position`, bọc `base.model.enc_embedding` và giữ đầu ra embedding chuỗi. Áp dụng `Linear(4, d_model, bias=False)` một lần cho mỗi trạm rồi tra `token_to_station` trước khi cộng vào từng token. Kiểm tra số token khi gắn. Lưu đặc trưng và ánh xạ dưới dạng buffer.
- [x] Với `distance`, thay `inner_attention` trong từng lớp encoder. Giữ phép chiếu Q/K/V, dropout và hợp đồng trả tensor của TSLib. Dùng tham số zero-init theo `[head, 6 nhóm]` cho mỗi lớp. Cộng logit bias sau scale `1/√d_head` rồi softmax. Tra nhóm cấp token một lần và dùng broadcasting qua batch.
- [x] Chạy `python -m pytest -q tests/ml/test_spatial_models.py tests/ml/test_models.py tests/ml/test_spatial_metadata.py`, 30 test đạt. Với metadata NOAA thật và tensor mẫu trên CPU, hai bản đều trả `(1, 8, 176)`. P-V2 thêm 2.048 tham số, P-V3 thêm 144 tham số theo cấu hình VN hiện có.

### Task 3 — Nối vào CLI train và checkpoint

**Tệp** — Sửa `src/bdwf/ml/run_vn.py` và `tests/ml/test_run_vn.py`. Dùng `export_checkpoint` trong `src/bdwf/ml/export.py` và hai giao diện từ Task 1–2.

**Giao diện** — Thêm `--spatial {position,distance}` và `--station-metadata <csv>` cho `--model P`. `position` ghi nhãn `P-V2`, `distance` ghi nhãn `P-V3`. CLI cũ vẫn dùng `--model P` để chạy P-V1.

- [ ] Thêm `test_spatial_cli_validates_model_and_metadata` và `test_spatial_runs_keep_wide_shapes_and_separate_outputs`. Kiểm tra từ chối chế độ không gian khi dùng A/B hoặc thiếu CSV. Dùng fixture nhỏ và mock train để xác nhận hai bản không gọi `station_to_wide`, lưu đúng thứ tự cột và ghi `metadata_sha256`. Kiểm tra đường CLI `P` cũ vẫn ghi kết quả như trước.
- [ ] Thêm `test_spatial_export_preserves_inference` trong `tests/ml/test_spatial_models.py`. Với mỗi bản, trace khi batch 2 rồi nạp trên CPU và so đầu ra batch 1 và 3 với mô hình `eval()` trong dung sai `1e-5`.
- [ ] Chạy `python -m pytest -q tests/ml/test_run_vn.py tests/ml/test_spatial_models.py -k spatial` để xác nhận hành vi mới chưa có.
- [ ] Sau `load_vn_arrays`, gọi `load_spatial_metadata` với `arr.columns` rồi `attach_spatial` trên mô hình mới. Giữ cách dùng `WideWindowDataset`, loss và metric của `P`. Tên thư mục checkpoint chứa `P-V2` hoặc `P-V3` để mỗi bản có đường dẫn riêng.
- [ ] Ghi bản ghi accuracy và cost cùng một `run_id`, dùng `write_result(..., result_dir=...)` để đặt vào `models/vietnam/spatial/runs/accuracy/` và `models/vietnam/spatial/runs/cost/` bên dưới `--results-dir`. Ghi `variant`, `seed`, `horizon`, nhà cung cấp dữ liệu, mã băm CSV, danh sách trạm/cột, `data_meta_commit`, cấu hình train và `n_points`. Ghi metadata đủ để tái tạo và trace hai bản mới bằng luồng export hiện tại.
- [ ] Chạy lại `python -m pytest -q tests/ml/test_run_vn.py tests/ml/test_spatial_models.py`. Commit `feat(ml): wire spatial variants into Vietnam training` khi các kiểm tra đạt.

### Task 4 — Tổng hợp và kiểm tra tính công bằng

**Tệp** — Tạo `src/bdwf/experiments/model_analysis/spatial_vn.py` và `tests/experiments/test_spatial_vn.py`.

**Giao diện** — `write_summary(results_dir: Path) -> Path`. Chạy bằng `python -m bdwf.experiments.model_analysis.spatial_vn --results-dir results`. Đọc các nguồn P-V1 từ bảng VN `accuracy.csv` và `cost.csv` cùng JSON được dẫn chiếu. Đọc P-V2/P-V3 từ đường dẫn bản ghi tại Task 3.

- [ ] Viết `test_summary_matches_three_variants_across_four_horizons` với nguồn giả cho ma trận đủ 12 dòng. Kiểm tra đường dẫn của hai JSON nguồn mỗi dòng và nhãn phiên bản đúng. Dùng `run_id` để ghép accuracy/cost của hai bản mới. Nếu có nhiều cặp hợp lệ, chọn cặp hoàn tất mới nhất theo timestamp thay vì chọn theo sai số.
- [ ] Viết `test_summary_rejects_missing_or_mismatched_evidence`. Kiểm tra horizon thiếu, JSON không tồn tại, dataset hoặc cột khác, seed khác và `n_points` lệch. P-V1 cũ có thể thiếu một số trường mới. Đối chiếu danh sách trạm và thứ tự kênh/cột qua bản ghi hoặc metadata tương ứng và ghi rõ trường nào không đủ bằng chứng.
- [ ] Viết `test_summary_flags_incomparable_speed` với GPU hoặc batch size khác. Bảng giữ số đo gốc và đánh dấu `speed_comparable=false`. Các cột chênh lệch tốc độ để trống trong trường hợp này.
- [ ] Chạy `python -m pytest -q tests/experiments/test_spatial_vn.py` để xác nhận test thất bại trước khi có module.
- [ ] Hiện thực bảng `results/models/vietnam/spatial/summary.csv`. Ghi MSE chuẩn hóa, RMSE nhiệt độ °C, số điểm mask, tham số, số epoch, thời gian train, bộ nhớ GPU đỉnh, throughput cửa sổ toàn mạng và nguồn của từng số đo. Kiểm tra cùng horizon, seed, look-back, dữ liệu, trạm và quy tắc train trước khi tính chênh lệch.
- [ ] Chạy lại `python -m pytest -q tests/experiments/test_spatial_vn.py`. Commit `feat(analysis): compare spatial Vietnam forecasts` khi các kiểm tra đạt.

### Task 5 — Chạy ma trận đã chốt

**Môi trường** — Người dùng chạy Bash ở thư mục gốc checkout trên máy có CUDA hoặc môi trường Kaggle đã chuẩn bị. Cần bản xuất `data/vn_3h`, danh sách trạm `data/ghcnh-station-list.csv`, dependencies ML và TSLib. Việc train này không phụ thuộc cụm California. Bản ghi P-V1 cũ đo bằng Tesla T4. [Bảng chi phí P-V1](../../../results/models/vietnam/summary/cost.csv)

- [ ] Đối chiếu bốn bản ghi P-V1 seed `2021` với bản xuất đang dùng. Nếu điều kiện không khớp, xác định cặp nào cần xác minh lại trước khi tính sai số tương đối.
- [ ] Chạy một epoch thử mỗi bản, kiểm tra VRAM, đường dẫn checkpoint và JSON. Kết quả lưu trong `data/spatial-smoke-results`, ngoài bảng chính thức.

```bash
export PYTHONPATH=src
for variant in position distance; do
  python -m bdwf.ml.run_vn --model P --spatial "$variant" \
    --station-metadata data/ghcnh-station-list.csv --data data/vn_3h \
    --horizon 8 --lookback 96 --seed 2021 --device cuda --epochs 1 \
    --out checkpoints/spatial-smoke --results-dir data/spatial-smoke-results || break
done
```

- [ ] Sau khi lượt thử đạt, chạy tám lượt chính thức. Mỗi lần chạy dùng cấu hình train chuẩn và lưu kết quả riêng theo horizon.

```bash
export PYTHONPATH=src
for variant in position distance; do
  for horizon in 8 16 40 56; do
    python -m bdwf.ml.run_vn --model P --spatial "$variant" \
      --station-metadata data/ghcnh-station-list.csv --data data/vn_3h \
      --horizon "$horizon" --lookback 96 --seed 2021 --device cuda \
      --out checkpoints/spatial --results-dir results || break 2
  done
done
```

- [ ] Chạy `python -m bdwf.experiments.model_analysis.spatial_vn --results-dir results` trong cùng shell. Gửi `results/models/vietnam/spatial/summary.csv` cùng các JSON mới trong `results/models/vietnam/spatial/runs/`. Nếu một lượt thất bại, gửi phiên bản, horizon và lỗi gốc. Chỉ kết luận khi ma trận đủ 12 dòng. Báo cả cải thiện và suy giảm, giới hạn ở một seed và cùng tập VN.
