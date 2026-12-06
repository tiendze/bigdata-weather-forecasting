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
| `noaa/list_page1.xml` | Trang liệt kê **thật** từ NOAA, lấy 2026-10-27: `curl "https://www.ncei.noaa.gov/oa/global-historical-climatology-network/?list-type=2&prefix=hourly/access/by-year/2023/parquet/GHCNh_VM&max-keys=3"` (HTTP 200, `IsTruncated=true`, có `NextContinuationToken`; nguyên văn, không sửa). Đã xác nhận bằng `HEAD` rằng `NOAA_BASE + "/" + Key` là URL tải hợp lệ (200, `content-length` = `Size` = 693048 cho `GHCNh_VMI0000VVCI_2023.parquet`); không tải thân file. |
| `noaa/list_page2.xml` | **Dựng tay** theo đúng cấu trúc `list_page1.xml` (trang kế tiếp, 1 file, `IsTruncated=false`, không có `NextContinuationToken`). Key, `ETag`, `Size` và `LastModified` là giả, không phải số đo của NOAA. Tạo 2026-10-27. |
| `ghcnh/GHCNh_SAMPLE_2023.psv` | **Thật**: 100 dòng dữ liệu đầu (kèm header, 329 cột) của `GHCNh_VMM00048802_2023.psv` (trạm VMM00048802), lấy từ HDFS `/raw/ghcnh/psv/year=2023/` (bản NOAA `hourly/access/by-year/2023/psv/`, ingest ngày 2026-10-29) bằng `hdfs dfs -get` rồi `python tests/fixtures/make_fixtures.py --src <file> --rows 100`. Cắt theo byte, không sửa nội dung; mọi dòng cùng `STATION=VMM00048802`. Tạo 2026-10-29. |
| `ghcnh/station_year_stats.psv` | Dữ liệu giả dựng ngày 2026-12-06 cho E8: hai mã trạm có tiền tố chung, hai năm, khóa thiếu/sai, mã QC hợp lệ/bị loại và nhiệt độ thiếu hoặc không hữu hạn. |
| `ghcnh/GHCNh_SAMPLE_2023.parquet` | **Thật**: 100 dòng đầu (329 cột, schema NOAA giữ nguyên) của `GHCNh_VMM00048802_2023.parquet`, cùng trạm với file PSV ở trên, lấy từ HDFS `/raw/ghcnh/parquet/year=2023/` bằng `hdfs dfs -get` rồi `make_fixtures.py --rows 100` (pyarrow `slice(0, 100)`, ghi lại bằng pyarrow). Tạo 2026-10-29. |
| `hdfs/fsck_vn3h_r1.txt` | **Thật**, không sửa, không cắt: output `docker exec bdwf-tools hdfs fsck /features/vn_3h -files -blocks -locations` trên node-1, 2026-11-20, hệ số nhân bản 1; lúc đó cụm chỉ có 1 DataNode sống (100.71.179.51), nên mỗi block có đúng 1 vị trí. 82 dòng, footer `Total files: 13`, `Total blocks (validated): 10`. |
| `hdfs/fsck_vn3h_r2.txt` | **Thật**, không sửa, không cắt: output `hdfs fsck /features/vn_3h -files -blocks -locations` trên node-1, 2026-11-22 15:13 UTC, sau khi chạy `infra/scripts/set-replication.sh` (hệ số nhân bản 2); cụm có 3 DataNode sống. Cùng 13 file, 10 block với `fsck_vn3h_r1.txt`; mỗi block có 2 vị trí. |
