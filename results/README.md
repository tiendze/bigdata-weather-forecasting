# results/

Kết quả thí nghiệm (JSON/CSV nhỏ, có commit). Tên bản ghi là `<YYYYmmddTHHMMSSZ>_<commit7>[_r<run_index>].json`. Thư mục lưu theo nhóm kết quả dưới đây.

## Benchmark

| Thư mục | Nội dung |
|---|---|
| [`benchmarks/E1/`](benchmarks/E1/), [`benchmarks/E2/`](benchmarks/E2/), [`benchmarks/E3/`](benchmarks/E3/) | So sánh định dạng, Pandas/Spark và hiệu năng theo số node. Bản ghi tải dữ liệu của E2 ở `E2/fetch/`. |
| [`benchmarks/E4/`](benchmarks/E4/) và [`benchmarks/E5/`](benchmarks/E5/) | Chi phí mô hình và dự báo phân tán. E5 gom `prepare/`, `fetch/`, `monitor/` và `history/` cùng thư mục kết quả. |
| [`benchmarks/E7/`](benchmarks/E7/) | **E7a (Single-station).** Kết quả so sánh batch và streaming với Baseline A, bản ghi phát lại trong `stream_runs/` và đối chiếu trong `checks/`. |
| [`benchmarks/E7b/`](benchmarks/E7b/) | **E7b (Multi-station).** Streaming Main Proposed trên toàn mạng 22 trạm: benchmark hai mức tải, kiểm tra lỗi và khôi phục trong `checks/`, bản ghi từng job trong `stream_runs/`. [Hướng dẫn chạy E7b](../docs/e7b-stateful-multi-station-streaming.md) |
| `benchmarks/E5b/` | Suy luận Main Proposed trên cùng các cửa sổ toàn mạng bằng Single Python và Spark 1–3 worker. [Hướng dẫn chạy E5b](../docs/e5b-distributed-multi-station-inference.md) |

Khi có kết quả so sánh MapReduce và Spark, ghi vào `benchmarks/E8/`. Biểu đồ dùng cho báo cáo nằm ở [`figures/`](figures/). Các trình tổng hợp vẫn đọc được JSON từ bố cục cũ. Khi tra cứu đường dẫn lịch sử trong JSON, tra theo nhóm tương ứng ở bảng trên.

## Kết quả mô hình

| Thư mục | Nội dung |
|---|---|
| [`models/vietnam/runs/`](models/vietnam/runs/) | Bản ghi đánh giá `vn_accuracy` |
| [`models/vietnam/climatology/`](models/vietnam/climatology/) | MSE, MAE và sai số từng biến ở bốn mốc dự báo. [Bản ghi Climatology](models/vietnam/climatology/20261215T172805Z_f8ea18d.json) · [Mã chấm](../src/bdwf/ml/climatology.py) |
| [`models/vietnam/checks/`](models/vietnam/checks/) | Kết quả kiểm tra checkpoint `vn_ckpt_check` |
| [`models/vietnam/summary/`](models/vietnam/summary/) | Bảng độ chính xác, chi phí, E6, look-back và số trạm |
| [`model_comparison.csv`](models/vietnam/summary/model_comparison.csv) | 28 lượt của A, B và P-V1–P-V5 ở bốn mốc dự báo. Hai cột cuối trỏ đến JSON gốc tính từ gốc repo |
| [`models/vietnam/spatial/`](models/vietnam/spatial/) | Bảng và JSON gốc của P-V2/P-V3 |
| [`models/vietnam/factorized/sessions/`](models/vietnam/factorized/sessions/) | Phiên ghép cặp P-V1/P-V4 và P-V4/P-V5, gồm manifest, bảng tổng hợp và JSON gốc |
| [`models/weather/`](models/weather/) | Bảng đối chiếu với bài báo và bản ghi `weather_repro` trong `runs/` |

Các trình đọc kết quả vẫn nhận bản ghi JSON tải về theo bố cục cũ. Bản ghi mới được ghi vào các thư mục trên. Chi phí huấn luyện E4 nằm trong `benchmarks/E4/`.

## Kết quả pipeline

| Thư mục | Nội dung |
|---|---|
| [`pipeline/read_check/`](pipeline/read_check/) và [`pipeline/code_survey/`](pipeline/code_survey/) | Kiểm tra đọc NOAA và khảo sát mã chất lượng |
| [`pipeline/clean/`](pipeline/clean/) và [`pipeline/build/`](pipeline/build/) | Bản ghi làm sạch và dựng tập dữ liệu |
| [`pipeline/profile/`](pipeline/profile/) | Thống kê dữ liệu; bản ghi thực thi ở `runs/` |
| [`pipeline/export/`](pipeline/export/) | Bản ghi kiểm tra tập dữ liệu xuất cho huấn luyện |
| [`pipeline/predict/`](pipeline/predict/) | Bản ghi dự báo batch, gồm các job được E7 dùng để so sánh |

Các mã thí nghiệm `p2_read_check`, `p3_*` và `predict` vẫn giữ nguyên trong JSON. Đường dẫn lịch sử `results/predict/` tương ứng với `results/pipeline/predict/`.

## Kết quả hạ tầng

| Thư mục | Nội dung |
|---|---|
| [`cluster/env/`](cluster/env/) | Phiên bản phần mềm, cấu hình node, số đo mạng và log kiểm tra |
| [`cluster/manifests/`](cluster/manifests/) | Danh sách nguồn, kế hoạch phân bổ và kết quả ingest |
| [`cluster/fsck/`](cluster/fsck/) | Kiểm tra trạng thái block và số bản sao HDFS |
| [`cluster/ingest_placement/`](cluster/ingest_placement/) | Bằng chứng phân bổ dữ liệu giữa các node |

Các JSON lịch sử giữ nguyên đường dẫn tại thời điểm chạy. Khi tra cứu tệp trong `results/env/`, `results/manifests/`, `results/fsck/` hoặc `results/ingest_placement/`, thêm `cluster/` sau `results/`.

## Lược đồ bản ghi

Mỗi file JSON do `bdwf.common.results.write_result` ghi, có các khóa bắt buộc:

| Khóa | Ý nghĩa |
|---|---|
| `experiment` | mã thí nghiệm dùng để đọc và đối chiếu bản ghi |
| `timestamp_utc` | thời điểm ghi, UTC |
| `git_commit` | hash đầy đủ của commit đang chạy |
| `git_dirty` | `true` nếu working tree có thay đổi chưa commit |
| `config` | cấu hình chạy (siêu tham số, đường dẫn, ...) |
| `env` | môi trường: hostname, os, cpu, cpu_count, ram_gb, python, packages, gpu |
| `metrics` | số đo |
| `run_index` | thứ tự lần lặp (`null` nếu không lặp); lần 0 là lần đầu, ghi riêng |
| `notes` | ghi chú tự do |

## Ghi chú riêng cho `results/models/weather/runs/*.json`

- **Khóa `env` khác lược đồ chuẩn.** File ở đây do `bdwf.experiments.weather_parse` ghi từ `env.json` của notebook Kaggle (`notebooks/kaggle_weather_repro.ipynb`, ô "4. Ghi `env.json`"), nên `env` có các khóa `gpu`, `nvidia_driver`, `torch`, `cuda`, `numpy`, `pandas`, `scikit_learn`, `python`, `platform`, `timestamp_utc`. Lược đồ chuẩn của `collect_env()` (bảng trên: `hostname`, `os`, `cpu`, `cpu_count`, `ram_gb`, `python`, `packages`, `gpu`) không có mặt ở các file này; chỉ `gpu` và `python` trùng tên. Thí nghiệm khác dùng `collect_env()` sẽ có lược đồ chuẩn.
- **Hai `timestamp_utc` khác nghĩa.** `timestamp_utc` ở cấp ngoài là lúc file JSON được ghi (lúc chạy parser trên máy nhóm, không phải lúc huấn luyện). `env.timestamp_utc` là lúc notebook Kaggle bắt đầu ghi `env.json`, tức lúc bắt đầu lần chạy.
- **`git_commit`/`git_dirty` là trạng thái repo lúc chạy parser**, không phải lúc huấn luyện trên Kaggle (code thuml chạy ở commit ghim trong `config.repo_commit`). `git_dirty` là `true` ở cả 12 file `weather_repro`; xem mục "Hạn chế" 6 trong `results/models/weather/comparison.md`. Quy ước của `git_dirty` (`git status --porcelain` không rỗng, tính cả file chưa theo dõi) chưa đổi; chờ quyết định của người dùng.

## Ghi chú riêng cho `results/pipeline/read_check/*.json`

- **Đo gì.** `bdwf.spark.jobs.read_check` (Phase 2, FR-PRO-1) đọc `hdfs:///raw/ghcnh/<fmt>/year=2023` bằng `read_raw` và chỉ đếm; không làm sạch. Hai file: một cho `psv`, một cho `parquet` (`config.format`), đều `config.cluster: "single-node"`. Khóa `metrics`: `n_rows`, `n_cols`, `n_stations`, `rows_per_station`, `seconds`.
- **Kết quả (VM 2023, giống nhau ở hai định dạng):** `n_rows` = 187715; `n_cols` = 330 (= 329 cột của header NOAA + cột `source_file` do `read_raw` thêm); `n_stations` = 32; tổng `rows_per_station` = 187715.
- **33 file nhưng 32 trạm.** NOAA liệt kê 33 file mỗi định dạng cho VM 2023 (xem `results/cluster/manifests/VM_2023_{psv,parquet}.csv`), nhưng `GHCNh_VMUg_2023.*` và `GHCNh_VMUg_ngai-1_2023.*` là cùng một dữ liệu. Đo trên node-1 (không có trong file nào đã commit): hai file `.psv` trùng từng byte (md5 `768003e5c31cd0c6a52f8456ca74b6c4`, mỗi file 2889 dòng) và cả hai mang `STATION` = `VMUg_ngai-1`, `Station_name` = `QUANGNGAI`. Các con số này đo trên node-1 ngày 2026-10-29 và **chưa được lưu thành file kết quả**; tái tạo bằng `docker exec bdwf-tools bash -c "hdfs dfs -cat /raw/ghcnh/psv/year=2023/GHCNh_VMUg_2023.psv | md5sum"` (và tương tự cho `GHCNh_VMUg_ngai-1_2023.psv`), thay `md5sum` bằng `wc -l` để đếm dòng, hoặc bằng `head -3 | cut -d'|' -f1-4` để xem `STATION`/`Station_name`. Bằng chứng đã commit, truy vết được: `size_bytes` giống nhau của hai file trong `results/cluster/manifests/VM_2023_{psv,parquet}.csv`; `n_stations` = 32 và `rows_per_station['VMUg_ngai-1']` = 5776 trong `results/pipeline/read_check/*.json`. Vì job đếm theo cột `STATION` nên `n_stations` = 32 và `rows_per_station['VMUg_ngai-1']` = 5776 (= 2 × 2888). Đây là đặc điểm của dữ liệu NOAA, không phải lỗi code; Phase 3 phải khử trùng (xem ghi chú trong plan Phase 3).
- **`seconds` là một lần chạy đầu tiên, không phải benchmark** (psv 1.47 s, parquet 2.32 s; mỗi định dạng chỉ chạy một lần, không lặp, không kiểm soát cache). Không dùng để so sánh psv với parquet.
- **`git_dirty: true` ở cả hai file có hai nguyên nhân thật, không phải lỗi.** (a) Git trong container không thấy `core.autocrlf=true` cấp hệ thống của máy chủ; file làm việc trên bind mount Windows là CRLF nên `git status --porcelain` trong container liệt kê gần như mọi file đã theo dõi là đã sửa (kiểm lại bằng `docker exec -w /workspace bdwf-tools git status --porcelain`). Hướng sửa dự kiến, **chưa làm**, để đầu Phase 3: đặt biến môi trường cho service `tools` (`GIT_CONFIG_COUNT=1`, `GIT_CONFIG_KEY_0=core.autocrlf`, `GIT_CONFIG_VALUE_0=true`). (b) Lúc chạy, file kết quả của định dạng kia còn chưa theo dõi, mà `src/bdwf/common/env.py` dùng `git status --porcelain` nên tính cả file chưa theo dõi. **Câu hỏi mở (chờ người dùng quyết):** có tính file chưa theo dõi là "dirty" không (liên quan câu hỏi về quy ước `git_dirty` ở mục `weather_repro` phía trên).

Thí nghiệm hệ thống chạy 1 lần đầu + ít nhất 3 lần đo; báo trung bình ± độ lệch chuẩn của các lần đo (`bdwf.common.stats.summarize_runs`).
