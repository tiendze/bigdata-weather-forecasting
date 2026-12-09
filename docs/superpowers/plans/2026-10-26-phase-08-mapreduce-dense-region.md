# Phase 8 (X2, X3): MapReduce vs Spark (E8) và vùng dày trạm

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Mức chi tiết: task.** Trước khi bắt đầu, bổ sung bước chi tiết dựa trên cụm thật (Phase 5), thang dữ liệu thật và kết quả E4 của Proposed (Phase 4).

**Goal:** (X2) Chạy một job thống kê bằng MapReduce (Hadoop Streaming trên YARN) và bằng Spark trên cùng đầu vào, chứng minh đầu ra giống nhau và so thời gian (E8). (X3) Dựng tập dữ liệu cho một vùng dày trạm đo theo giờ, chạy Proposed khi số token tăng, đo độ chính xác và chi phí.

**Architecture:** X2: thêm role `resourcemanager`/`nodemanager` vào entrypoint và compose (profile `yarn`); Spark vẫn chạy standalone cho các phase khác (AD-11), YARN chỉ dùng cho E8. Mapper/reducer Python đọc PSV qua Hadoop Streaming. X3: dùng lại `build_dataset(scope="region", countries=[…], step_hours=1)` (PD-12) và `run_vn` (đổi `--data`), không viết pipeline mới.

**Tech Stack:** Hadoop YARN + MapReduce (Hadoop Streaming), Python; PySpark; PyTorch.

**Spec:** `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` §2 (X2, X3), §7 (E8). Kế hoạch tổng: [`2026-10-26-weather-forecasting-bigdata-master-plan.md`](2026-10-26-weather-forecasting-bigdata-master-plan.md).

## Global Constraints

Áp dụng toàn bộ mục 2 của kế hoạch tổng. Riêng phase này:

- E8: MapReduce và Spark dùng **cùng** file đầu vào (từ manifest), cùng định nghĩa thống kê; kết quả phải bằng nhau trước khi so thời gian. 1 lần đầu + ≥ 3 lần đo.
- X3: chỉ dùng `step_hours=1` cho vùng mà dữ liệu gốc đã đo theo giờ (kiểm tra bằng `interval_profile` của Phase 3). Không nội suy để tạo mốc giờ cho trạm 3 giờ; trạm không đạt độ phủ theo giờ thì bị lọc như quy tắc ≥ 80%.
- X3: `build_dataset(scope="region", …)` truyền `start`/`end` đúng giai đoạn đã ingest của vùng (không để mặc định 2010–2025 nếu chỉ ingest một phần), nếu không độ phủ sẽ bị tính sai và trạm bị lọc oan.
- X3 là **phân tích khả năng mở rộng** của ý tưởng token = trạm × biến; mọi kết luận dựa trên số đo.

---

### Task 1: YARN cho cụm

**Yêu cầu:** X2

**Files:** `infra/conf/yarn-site.xml.tmpl`, `infra/conf/mapred-site.xml.tmpl`, `infra/docker/entrypoint.sh` (role `resourcemanager`, `nodemanager`), `infra/compose/node1.yaml`, `infra/compose/worker.yaml` (profile `yarn`), `infra/scripts/open-firewall.ps1` và `tests/infra/`.

**Cấu hình:** ResourceManager dùng `NAMENODE_HOST`. Mỗi NodeManager quảng bá `NODE_HOST` trên cổng RPC 8041 và lấy RAM từ `YARN_NODEMANAGER_MEMORY_MB`. Job MapReduce dùng `-Dmapreduce.framework.name=yarn`. Firewall giữ phạm vi Tailscale và chỉ thêm cổng YARN khi dùng `-Yarn`. Dải cổng 10040–10055 phục vụ RPC của ApplicationMaster, cổng 13562 phục vụ shuffle.

**Tiêu chí kiểm tra:**
- [x] Test render: `yarn.resourcemanager.hostname` = `NAMENODE_HOST`, bộ nhớ NodeManager lấy từ biến theo node và template không có IP cứng. **[Claude chạy]**
- [x] Thêm cổng YARN vào `open-firewall.ps1` sau cờ `-Yarn` và cập nhật test cổng, Compose. **[Claude chạy]** `python -m pytest tests/infra -q` báo 76 test qua.
- [x] UI 8088 thấy 3 NodeManager ở trạng thái `RUNNING` và job mẫu `pi` có ứng dụng MapReduce `SUCCEEDED` trên YARN. **[Người dùng chạy]** Xem [lệnh cho từng node](../../../infra/README.md#yarn-cho-mapreduce-phase-8-x2). Người dùng báo đạt ngày 2026-12-09.

### Task 2: Job MapReduce và job Spark tương ứng

**Yêu cầu:** FR-SRV-4, E8

**Files:** `src/bdwf/mapreduce/mapper.py`, `src/bdwf/mapreduce/reducer.py`, `src/bdwf/mapreduce/run_streaming.sh`, `src/bdwf/spark/jobs/station_year_stats.py`, `tests/mapreduce/test_mr_local.py`.

**Interfaces:** thống kê theo (station, year): `n_records`, `n_temperature_valid` (QC đạt theo `config/ghcnh_rules.yaml`), `missing_ratio_temperature`, `sum_temperature` → `mean_temperature`. Định dạng đầu ra cả hai: TSV `station\tyear\tn_records\tn_valid\tmissing_ratio\tmean_temperature`, sắp theo (station, year).
- `mapper.py`: đọc dòng PSV từ stdin, bỏ dòng header, xuất `station|year\t1\tvalid\ttemp`.
- `reducer.py`: cộng dồn theo key đã sắp.
- `spark_station_year_stats(spark, paths, rules) -> DataFrame`.

Giữ mọi dòng có khóa trạm/năm hợp lệ trong mẫu số, kể cả khi nhiệt độ thiếu hoặc không qua QC. Hai job ghi TSV không header, để ô trung bình trống nếu nhóm không có nhiệt độ hợp lệ. Hadoop Streaming giữ một split cho mỗi file PSV để mapper luôn đọc được header. Dùng danh sách file PSV cùng cấu trúc cột cho cả hai job.

**Tiêu chí kiểm tra:**
- [x] Chạy mapper → sort → reducer bằng subprocess trên fixture giả và mẫu NOAA. Đã kiểm trường hợp có QC tùy chỉnh và mapper chạy với các file Hadoop sẽ gửi. **[Claude chạy]** `python -m pytest tests/mapreduce/test_mr_local.py -q`.
- [x] Đối chiếu TSV Spark với MapReduce trên cùng hai fixture, sai số tối đa 1e-9. **[Người dùng đã chạy]** Trong Ubuntu WSL của node-2, từ gốc repo, dùng image sẵn có để chạy Spark cục bộ trên file mẫu:

```bash
docker run --rm --pull never \
  -v "$PWD:/workspace:ro" -w /workspace \
  -e PYTHONPATH=/workspace/src -e SPARK_LOCAL_IP=127.0.0.1 \
  --entrypoint python3 bdwf-node:0.1 +  -m pytest -q -p no:cacheprovider tests/spark/test_station_year_stats.py
```

Kết quả người dùng báo trên node-2: `2 passed in 24.34s`.

### Task 3: E8 — MapReduce vs Spark

**Yêu cầu:** E8

**Files:** `src/bdwf/experiments/e8_mr_vs_spark.py`, `tests/experiments/test_e8.py`, `results/benchmarks/E8/*.json`, `results/benchmarks/E8/summary.csv`, `results/figures/e8.png`.

**Interfaces:** `compare_outputs(mr_tsv_dir: str, spark_tsv_dir: str) -> dict` (số dòng, số dòng khác, sai lệch lớn nhất); `e8_run(level: str, engine: str) -> dict` (seconds; với MR lấy thêm thời gian map/reduce từ job counters).

**Tiêu chí kiểm tra:**
- [x] Kiểm thử bộ so sánh TSV, cách dò manifest và luồng benchmark với các lệnh Hadoop/Spark giả lập. Chạy `python -m pytest -q tests/experiments/test_e8.py`.
- [x] Chạy ở mức E2 1 và 5 GB. Mỗi mức gồm 1 lượt khởi động và 3 lượt đo cho mỗi engine. Chỉ ghi kết quả của mức dữ liệu khi mọi cặp TSV có dữ liệu và 0 dòng khác. **[Người dùng chạy]** Người dùng chạy ngày 2026-12-09 trên cụm 3 máy. Cả 4 lượt của mỗi mức đều có 0 dòng khác (250 và 1.275 dòng). Kết quả ở `results/benchmarks/E8/summary.csv` và `results/figures/e8.png`.

Chạy từ Ubuntu WSL trên node-1 sau khi hoàn thành kiểm tra YARN ở Task 1 và xác nhận HDFS có dữ liệu theo manifest E2 ở hai mức. Các lệnh chạy trong container `bdwf-tools` tại `/workspace`.

```bash
docker exec -w /workspace bdwf-tools bash infra/scripts/package_py.sh
docker exec -w /workspace bdwf-tools python -m bdwf.experiments.e8_mr_vs_spark run --level 1 --level 5 --out-root hdfs:///tmp/bdwf-e8
```

Mỗi lượt ghi hai thư mục TSV riêng trên HDFS. Thời gian mỗi engine tính từ khi gửi job đến khi ghi xong đầu ra. Bộ đếm map/reduce là tổng thời gian của các task, tính bằng mili giây. Sau khi có bản ghi JSON và `summary.csv`, chạy từ thư mục gốc repo trên máy đã cài `requirements-dev.txt` để tạo biểu đồ:

```powershell
$env:PYTHONPATH = 'src'
python -m bdwf.experiments.e8_mr_vs_spark plot
```

### Task 4: Chọn vùng dày trạm và dựng tập dữ liệu theo giờ

**Yêu cầu:** X3

**Files:** `src/bdwf/experiments/x3_region.py`, `tests/experiments/test_x3_region.py`, `results/benchmarks/X3/region_candidates.csv`, `results/benchmarks/X3/build_*.json`.

**Interfaces:** `rank_regions(station_list_csv: Path, listing: list[RemoteFile], years: list[int]) -> pd.DataFrame` (theo quốc gia hoặc bang Mỹ: số trạm có file đủ các năm, mật độ trạm/km² nếu tính được); dữ liệu dựng bằng `build_dataset(scope="region", countries=[…], step_hours=1)`.

Quyết định của plan cho X3 (ghi trong báo cáo): horizon theo **ngày giống tập VN** = {1, 2, 5, 7} ngày = {24, 48, 120, 168} bước 1 giờ; look-back 96 bước (4 ngày); giai đoạn và split giữ nguyên theo năm như VN nếu đủ dữ liệu, nếu không thì ghi rõ giai đoạn dùng.

**Tiêu chí kiểm tra:**
- [x] Kiểm thử `rank_regions` trên danh sách trạm mẫu và danh mục giả. Xác minh CLI đọc manifest cục bộ, lọc định dạng và ghi CSV. `python -m pytest -q tests/experiments/test_x3_region.py tests/ingest/test_noaa.py` báo 28 test qua.
- [x] Chọn California (`US-CA`) từ bảng xếp hạng. Lượt tra NOAA đầu tiên ghi nhận 248 trạm có tệp Parquet đủ giai đoạn 2010–2025.
- [x] Đối chiếu danh sách tệp California với HDFS và nạp phần thiếu. `results/cluster/manifests/ingested_x3_US-CA_2010-2025_parquet.csv` ghi nhận 3.968/3.968 tệp tải thành công.
- [x] Kiểm thử cục bộ cách job làm sạch chọn đường dẫn từ manifest từng năm và cách job dựng tập nhận lưới 1 giờ. Kiểm thử dùng Spark giả lập.
- [ ] Làm sạch và dựng tập trên lưới 1 giờ. Dùng `interval_profile` để xác nhận tần suất quan trắc gốc và đối chiếu số trạm giữ lại sau lọc độ phủ. **[Người dùng chạy trên cụm]**

Để so sánh Anh, Pháp và các bang Mỹ trên cùng giai đoạn với tập VN, lưu [CSV danh sách trạm GHCNh](https://noaa-ghcnh-pds.s3.amazonaws.com/hourly/doc/ghcnh-station-list.csv) ở `data/ghcnh-station-list.csv`. Chạy trong PowerShell tại thư mục gốc repo với `requirements-dev.txt` đã cài:

```powershell
$env:PYTHONPATH = 'src'
python -m bdwf.experiments.x3_region --stations data/ghcnh-station-list.csv --years 2010-2025 --country UK --country FR --country US
```

Lệnh truy vấn danh mục Parquet và ghi `results/benchmarks/X3/region_candidates.csv`. Có thể truyền `--manifest <tệp.csv>` nhiều lần để chạy cục bộ trên danh mục có cột `key,size_bytes`. Kết quả chỉ phản ánh phạm vi tệp trong danh mục đầu vào. Dòng `US` là tổng toàn quốc, đã gồm các trạm trong những dòng như `US-NY`. Phép xếp hạng hiện dùng số trạm có tệp đủ năm. Tần suất đo thực tế cần được xác nhận khi dựng tập dữ liệu.

Để tái tạo manifest California, dùng cùng PowerShell và cùng danh sách trạm:

```powershell
$env:PYTHONPATH = 'src'
python -m bdwf.experiments.x3_region --stations data/ghcnh-station-list.csv --years 2010-2025 --select-region US-CA --out results/cluster/manifests/x3_US-CA_2010-2025_parquet.csv
```

Để kiểm kê Parquet đang có, chạy từ thư mục gốc repo trong Ubuntu WSL trên node-1 với `bdwf-tools` đang chạy. Lệnh dưới đây chỉ lấy đường dẫn và lưu vào một tệp văn bản trên máy gọi lệnh. Gửi lại tệp này nếu lệnh thành công, hoặc gửi thông báo lỗi nếu HDFS báo không tìm thấy đường dẫn.

```bash
docker exec -w /workspace bdwf-tools hdfs dfs -ls -C '/raw/ghcnh/parquet/year=*' > x3_hdfs_parquet_paths.txt
```

Đối chiếu đầu ra với cột `hdfs_path` trong manifest California để biết tệp nào cần nạp. Khi làm sạch, dùng danh sách tệp California và một thư mục curated riêng cho X3 để giới hạn đầu vào theo bang.

Sau khi ingest thành công, đồng bộ mã và manifest `ingested_x3_US-CA_2010-2025_parquet.csv` sang repo node-1. Bật HDFS và Spark trên cụm ba máy, rồi chạy lần lượt trong Ubuntu WSL tại thư mục gốc repo trên node-1. Đợi mỗi lệnh hoàn tất trước khi chạy lệnh tiếp theo.

```bash
docker exec -w /workspace bdwf-tools bash infra/scripts/package_py.sh

docker exec -w /workspace bdwf-tools spark-submit \
  --py-files dist/bdwf.zip src/bdwf/spark/jobs/clean_job.py \
  --manifest-in results/cluster/manifests/ingested_x3_US-CA_2010-2025_parquet.csv \
  --years 2010-2025 --countries US --out hdfs:///curated/ghcnh_x3_us_ca

docker exec -w /workspace bdwf-tools spark-submit \
  --py-files dist/bdwf.zip src/bdwf/spark/jobs/build_job.py \
  --scope region --countries US --curated hdfs:///curated/ghcnh_x3_us_ca \
  --out hdfs:///features/x3_us_ca_1h --step-hours 1 \
  --start '2010-01-01 00:00' --end '2025-12-31 23:00'
```

Hai job ghi bản ghi lần chạy vào `results/pipeline/clean/` và `results/pipeline/build/`. Sau khi dựng tập, ghi nhận `n_stations_kept`, `n_stations_dropped` và `n_steps` từ bản ghi build. Đọc `meta.json` trên HDFS để xác nhận `step_hours` bằng 1. Có thể dùng job mô tả hiện có để đo khoảng cách giữa các quan trắc trong curated California. `raw_profile.json` của lệnh dưới đây mô tả thư mục thô chung năm 2023, còn `interval_profile.json` tính riêng từ curated California.

```bash
docker exec -w /workspace bdwf-tools hdfs dfs -cat /features/x3_us_ca_1h/meta.json

docker exec -w /workspace bdwf-tools spark-submit \
  --py-files dist/bdwf.zip src/bdwf/spark/jobs/describe_job.py \
  --year-raw 2023 --countries US --curated hdfs:///curated/ghcnh_x3_us_ca \
  --features hdfs:///features/x3_us_ca_1h --out-dir results/benchmarks/X3/profile
```

### Task 5: Proposed khi số token tăng

**Yêu cầu:** X3

**Files:** `src/bdwf/experiments/x3_scaling.py`, `tests/experiments/test_x3_scaling.py`, `results/X3/*.json`, `results/X3/summary.csv`, `results/figures/x3_*.png`.

**Interfaces:** dùng `run_vn --data data/<region>_1h --model P --stations N --horizon 24` (và A, B làm mốc so sánh ở cùng N); `token_ladder(n_available: int) -> list[int]` (số trạm, ví dụ {6, 12, 25, 50, 100, …, tất cả}, tức token = N × 8 kênh); tổng hợp mse_norm, sec/epoch, bộ nhớ GPU đỉnh, throughput dự báo theo số token; lần chạy hết bộ nhớ GPU được ghi `oom: true`, không bỏ đi.

**Tiêu chí kiểm tra:**
- [ ] Test `token_ladder` (tăng dần, mức cuối = tất cả, không trùng) và hàm tổng hợp. **[Claude chạy]**
- [ ] Chạy thang trên Kaggle/3070. **[Người dùng chạy]**
- [ ] `summary.csv` + hình MSE và chi phí theo số token; ghi điểm hết bộ nhớ GPU (nếu có).

**Phase 8 xong khi:** E8 có thời gian MR vs Spark ở nhiều mức với đầu ra đã đối chiếu bằng nhau; X3 có bảng độ chính xác + chi phí của Proposed theo số token trên vùng dày trạm.
