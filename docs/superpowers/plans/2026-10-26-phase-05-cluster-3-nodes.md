# Phase 5: Cụm 3 máy thật; E1, E2, E3

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Mức chi tiết: task.** Trước khi bắt đầu phase này, bổ sung bước chi tiết (test + lệnh) vào từng task dựa trên kết quả thật của Phase 2–4: phiên bản trong `results/cluster/env/node-1.json`, IP/hostname Tailscale thật, dung lượng dữ liệu thật.

**Goal:** Mở rộng stack lên 3 laptop thật nối qua Tailscale, chứng minh HDFS phân tán block trên nhiều node (G2), rồi đo E1 (PSV vs Parquet), E2 (Pandas vs Spark khi dữ liệu tăng), E3 (Spark 1/2/3 node). Đây là phần lớn của G5 (E4, E6 ở Phase 4; E5 ở Phase 6).

**Architecture:** Cùng image `bdwf-node` và template cấu hình của Phase 2; chỉ đổi `.env` sang IP/hostname Tailscale. node-1 chạy `infra/compose/node1.yaml` (NameNode, Spark master, history, DataNode, worker, tools, monitor); node-2/3 chạy `infra/compose/worker.yaml` (DataNode, worker, monitor). Ingest phân tán: mỗi node tải phần manifest của mình (FR-ING-2). Đo CPU/RAM bằng service `monitor` trên mỗi node (PD-13).

**Tech Stack:** Tailscale (MagicDNS), WSL mirrored networking, Windows Firewall, Docker Compose, Hadoop 3.4.1, Spark 3.5.3, pandas, psutil.

**Spec:** `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` §6.1, §7. Kế hoạch tổng: [`2026-10-26-weather-forecasting-bigdata-master-plan.md`](2026-10-26-weather-forecasting-bigdata-master-plan.md).

## Global Constraints

Áp dụng toàn bộ mục 2 của kế hoạch tổng. Riêng phase này:

- **Mọi lệnh trên node-2/node-3 là [Người dùng chạy]** (teammate chạy theo `infra/README-teammate.md`). Mọi lệnh firewall, `.wslconfig`, `wsl --shutdown`, `tailscale up` cũng vậy.
- **Không giả cụm.** Nếu phải dùng phương án dự phòng (Tailscale trong WSL; cuối cùng là nhiều container một máy), mọi file kết quả ghi `"cluster": "simulated-single-host"` và báo cáo ghi rõ (FR-INF-5).
- Cấu hình chỉ dùng IP/hostname Tailscale; không IP wifi. `spark.driver.host` = hostname Tailscale của node-1.
- Nhân bản: `/curated`, `/features`, `/models` = 2; dữ liệu thô của thang E2/E3 và `/predictions` = 1.
- Thí nghiệm hệ thống: 1 lần đầu ghi riêng + ≥ 3 lần đo (`summarize_runs`). Mỗi lần chạy ghi điều kiện mạng (ping + băng thông đo được giữa các node) và cấu hình node.
- E2: Pandas chạy trên node-1, đọc đĩa cục bộ; cùng logic job với Spark (test chứng minh kết quả bằng nhau).

---

### Task 1: Mạng Tailscale + WSL mirrored + firewall

**Yêu cầu:** FR-INF-1, FR-INF-5, NFR-3

**Files:** `infra/scripts/setup-node.ps1` (kiểm tra `.wslconfig`, Tailscale, Docker), `infra/scripts/open-firewall.ps1` (mở các cổng ở kiến trúc §2.2 chỉ cho giao diện/dải Tailscale `100.64.0.0/10`), `infra/scripts/check-network.ps1` (ping + kiểm tra cổng giữa các node, ghi JSON), `results/cluster/env/network_<ngày>.json`.

**Interfaces:**
- Produces: hostname Tailscale của 3 node (ghi vào `infra/compose/.env.node1|node2|node3`); `check-network.ps1 -Peers <host…> -Out <json>` → `{peer: {ping_ms, ports_open: {port: bool}, iperf_mbps|null}}`.

**Tiêu chí kiểm tra:**
- [x] Test lint/parse: `tests/infra/test_ports.py` kiểm tra danh sách cổng trong `open-firewall.ps1` khớp đúng với `spark-defaults.conf.tmpl`/`hdfs-site.xml.tmpl` (7077, 7078, 7079, 8020, 9864, 9866, 9867, 9870, 8080, 8081, 18080). **[Claude chạy]**
- [x] Từ node-1 thấy cổng 9866/8081 của node-2, node-3 mở; từ node-2/3 thấy 8020/7077/7078/7079 của node-1 mở. **[Người dùng chạy]** trên cả 3 máy. *(2026-11-20: `results/cluster/env/network_node{1,2,3}_20261120.json`; 7078/7079 chỉ mở khi có driver chạy, đã chứng minh bằng job `pi` có executor trên cả 3 máy.)*
- [x] Nếu bước này thất bại sau khi thử cả hai cách (Tailscale trên Windows rồi trong WSL), dừng lại và hỏi người dùng có chuyển sang phương án mô phỏng không. *(Không cần mô phỏng: Docker Desktop không bind được IP Tailscale; người dùng chọn Docker Engine trong WSL Ubuntu mirrored, chạy được, xem `infra/README.md`.)*

### Task 2: Compose cho node-1 / worker và hướng dẫn teammate

**Yêu cầu:** FR-INF-2, FR-INF-4, NFR-1, NFR-2, NFR-5

**Files:** `infra/compose/node1.yaml`, `infra/compose/worker.yaml`, `infra/compose/.env.node{1,2,3}.example` (`SPARK_WORKER_MEMORY`/`CORES` riêng từng node theo NFR-2: tổng 56 GB RAM, 30 nhân, chừa 4–6 GB cho Windows; node-3 nhiều RAM nhất), `infra/README-teammate.md` (≤ 1 trang: cài Tailscale, chép `.env`, `docker load`/`build`, `compose up`, cách kiểm tra, những gì **không** được làm: không xóa volume `hdfs-dn`), `infra/scripts/save-image.ps1` (`docker save` để chuyển image cho teammate, khỏi build lại).

**Interfaces:**
- Consumes: image + template (Phase 2 Task 1); hostname (Task 1).
- Produces: service `monitor` (role `monitor` của entrypoint) chạy `python -m bdwf.common.monitor --node $NODE_NAME --out /logs/monitor/$NODE_NAME.csv` (Task 5).

**Tiêu chí kiểm tra:**
- [x] `tests/infra/test_compose.py`: cả hai file compose là YAML hợp lệ, mọi service `network_mode: host`, `worker.yaml` không có namenode/spark-master, mọi giá trị host lấy từ biến. **[Claude chạy]**
- [x] NameNode UI (9870) báo **3 Live DataNodes**; Spark master UI (8080) báo **3 workers**, mỗi worker đúng số core/RAM của node. **[Người dùng chạy]**; lưu ảnh chụp vào `results/figures/cluster_ui_*.png`.
- [x] `results/cluster/env/node-{1,2,3}.json` sinh bằng `print_versions.sh` trên từng máy.

### Task 3: Chứng minh lưu trữ phân tán và hệ số nhân bản

**Yêu cầu:** G2, FR-INF-3, NFR-4

**Files:** `infra/scripts/set-replication.sh` (`hdfs dfs -setrep -w 2` cho `/curated /features /models`), `src/bdwf/experiments/fsck_report.py` (parse output `hdfs fsck <path> -files -blocks -locations` → số block theo DataNode), `tests/experiments/test_fsck_report.py` (fixture là output fsck thật, cắt ngắn).

**Interfaces:**
- Produces: `parse_fsck(text: str) -> dict` → `{"n_files", "n_blocks", "replication_hist": {r: n}, "blocks_per_datanode": {host: n}}`; `write_result("fsck", …)`.

**Tiêu chí kiểm tra:**
- [x] Unit test parser trên fixture. **[Claude chạy]** *(fixture thật r=1 `tests/fixtures/hdfs/fsck_vn3h_r1.txt` và r=2 `fsck_vn3h_r2.txt`; `tests/experiments/test_fsck_report.py` 10 passed.)*
- [x] Sau khi đặt nhân bản và chạy `hdfs balancer` (nếu cần), `fsck` của `/features/vn_3h` cho thấy mọi block có 2 bản sao, nằm trên ≥ 2 node khác nhau; `/raw` của thang E2 có block trên cả 3 node. **[Người dùng chạy]** *(2026-11-22: `set-replication.sh` xong 13:44:33→15:10:05 UTC, `results/cluster/env/setrep_20261122.txt`; fsck `/features/vn_3h` 10/10 block có 2 bản sao trên 2 IP khác nhau, `/` HEALTHY 3 DataNode, under-replicated 0, `results/cluster/fsck/`. Không cần `hdfs balancer`: bản sao thứ hai đã chia cho node-2/node-3. Phần `/raw` của thang E2: 2026-11-27 fsck 14.804 file r=1 trên cả 3 node (5057/6585/3129 file theo kế hoạch + 33 file VN cũ trên node-1), `results/cluster/ingest_placement/`.)*
- [ ] (Tùy chọn, NFR-4) Tắt DataNode node-3 trong lúc đọc `/features/vn_3h` → job vẫn đọc đủ; ghi lại kết quả.

### Task 4: Ingest phân tán theo node và thang dữ liệu E2/E3

**Yêu cầu:** FR-ING-2, FR-ING-4, E2, E3

**Files:** `src/bdwf/ingest/plan_ladder.py`, `tests/ingest/test_plan_ladder.py`, `results/cluster/manifests/ladder_<level>_<node>.csv`.

**Interfaces:**
- Consumes: `list_files`, `ingest`, `write_manifest`, `read_manifest` (Phase 2).
- Produces:

```python
def plan_ladder(files: list[RemoteFile], targets_gb: list[float]) -> dict[str, list[RemoteFile]]
#   các mức lồng nhau (mức nhỏ là tập con của mức lớn), chọn tất định (sắp theo key), tổng size gần target nhất mà không vượt
def assign_nodes(files: list[RemoteFile], weights: dict[str, float]) -> dict[str, list[RemoteFile]]
#   chia theo dung lượng tỉ lệ với weights (ổ trống), tất định
```

CLI ingest nhận thêm `--manifest-in results/cluster/manifests/ladder_<level>_<node>.csv --replication 1`.

**Tiêu chí kiểm tra:**
- [x] Test: mức lồng nhau; tổng mỗi mức ≤ target; `assign_nodes` phủ đủ, không trùng, chênh lệch dung lượng giữa các node ≤ dung lượng một file lớn nhất. **[Claude chạy]** *(`tests/ingest/test_plan_ladder.py`; toàn bộ `tests/ingest tests/infra tests/common` 224 passed, 2 skipped.)*
- [x] Thang mặc định (spec §7): ~1 → 5 → 20 → 80 GB PSV (mức lớn được phép dùng Parquet nhiều năm, ghi rõ). Tổng thô ≤ 80–100 GB; danh sách file ghi trong manifest. *(PSV 2023 toàn cầu, không dùng Parquet; mức 1/5/20/80 GB = 250/1275/4728/14771 file, GB = 1e9 byte, tổng 79,98 GB; trọng số node-1/2/3 = 44/56/27; `results/cluster/manifests/ladder_*`, `ladder_summary.json`. Các mức là tiền tố theo mã trạm nên lệch địa lý: mức 1 GB chỉ có mã AC→AR, mức 80 GB không có phần sau `US` và không có VN.)*
- [x] Mỗi node chạy ingest phần của mình. **[Người dùng chạy]** trên node-1/2/3. `fsck` cho thấy bản sao đầu tiên nằm trên node đã tải (FR-ING-2). *(2026-11-23..27: `results/cluster/manifests/ingested_{1,5,80}_node-N.csv`, `results/cluster/env/ingest_80_summary_20261127.txt`; fsck 80 GB: mọi file nằm đúng node đã tải, đúng dung lượng, HEALTHY, 0 missing; `hdfs dfs -du` = 80131568981 B. Lượt 1 GB node-2 ban đầu bị chạy nhầm trên node-3, đã xóa 110 file và tải lại trên node-2.)*

### Task 5: Bộ đo CPU/RAM và tiện ích chạy lặp thí nghiệm

**Yêu cầu:** FR-EXP-2, FR-EXP-3, FR-EXP-4

**Files:** `src/bdwf/common/monitor.py`, `src/bdwf/experiments/runner.py`, `tests/common/test_monitor.py`, `tests/experiments/test_runner.py`.

**Interfaces:**

```python
# monitor.py
def sample_once(node: str) -> dict             # ts_utc, node, cpu_pct, cpu_per_core, mem_used_gb, mem_total_gb, net_sent_mb, net_recv_mb, disk_read_mb, disk_write_mb
def sample_forever(out_csv: str | Path, interval_s: float = 1.0, node: str = "") -> None
def summarize_interval(monitor_csv: Path, start_utc: str, end_utc: str) -> dict     # mean/max cpu_pct, max mem_used_gb, tổng net/disk trong khoảng

# runner.py
def run_repeated(fn: Callable[[], dict], n_measured: int = 3) -> dict
#   chạy 1 lần đầu + n_measured lần; mỗi lần ghi start/end UTC và metrics của fn; trả về runs + summarize_runs cho từng metric số
```

**Tiêu chí kiểm tra:**
- [x] Test: `sample_once` có đủ khóa; `summarize_interval` trên CSV tự tạo cho đúng mean/max; `run_repeated` gọi `fn` đúng `n_measured + 1` lần và lần đầu nằm riêng ở `first_run`. **[Claude chạy]**
- [ ] Service `monitor` trên 3 node ghi CSV liên tục; script `infra/scripts/collect-monitor.ps1` gom CSV về node-1 (`hdfs dfs -put` từ mỗi node, rồi `-get` ở node-1). *(2026-11-22: gom đủ `logs/monitor/collected/node-{1,2,3}.csv`. **Còn mở:** "ghi liên tục" chưa đạt: `node-1.csv` không có mẫu nào từ 20/11 15h đến 22/11 15:25 UTC, gồm cả lúc `setrep`; nguyên nhân chưa xác định. Đã thêm `restart: unless-stopped` (`566fb19`), chưa kiểm chứng trên máy thật. node-3 gọi nhầm bản WSL: có cả `Ubuntu` và `Ubuntu-22.04`.)*

### Task 6: E1 — PSV vs Parquet

**Yêu cầu:** E1

**Files:** `src/bdwf/experiments/e1_formats.py`, `tests/experiments/test_e1.py`, `results/benchmarks/E1/*.json`, `results/benchmarks/E1/summary.csv`.

**Interfaces:** `e1_run(spark, psv_path: str, parquet_path: str) -> dict` → `{"bytes_psv", "bytes_parquet", "full_read_s_psv", "full_read_s_parquet", "filter_query_s_psv", "filter_query_s_parquet", "n_rows_psv", "n_rows_parquet"}`. Truy vấn lọc = chọn `STATION, DATE, temperature` với `STATION` bắt đầu bằng `VM`. "Đọc toàn bộ" = `count()` sau khi ép mọi cột (tránh Parquet chỉ đọc metadata; ghi rõ cách đo).

**Tiêu chí kiểm tra:**
- [x] Test trên fixture PSV/Parquet: hai định dạng cho cùng `n_rows` và cùng kết quả truy vấn lọc. **[Claude chạy nếu được phép]** *(`tests/spark/test_e1_formats.py`, 10 test trong container `bdwf-tools`; kèm test ReadSchema chứng minh truy vấn lọc đọc STATION/DATE/temperature và đọc toàn bộ đọc mọi cột.)*
- [x] Cùng tập trạm/năm ở hai định dạng (năm 2023, mức E2 nhỏ nhất); `run_repeated` 1 + 3 lần; dung lượng bằng `hdfs dfs -du -s`. **[Người dùng chạy]** *(2026-11-28: `results/benchmarks/E1/20261128T051511Z_0c0ebee.json`. Tập = mức 1 GB (250 trạm) + 33 trạm VN, 283 file mỗi định dạng, vì mức 1 GB không có trạm `VM` nên truy vấn lọc sẽ rỗng. Parquet tải thêm cho đúng 250 trạm, đặt cùng node với bản PSV (`e1_parquet_1_*`). Dung lượng = tổng `getContentSummary().getLength()` trên danh sách file, chính là số `hdfs dfs -du` báo; không dùng `du -s` thư mục vì `year=2023` chứa cả 80 GB.)*

### Task 7: E2 — Pandas (1 máy) vs Spark khi dữ liệu tăng

**Yêu cầu:** E2

**Files:** `src/bdwf/experiments/e2_job.py`, `tests/experiments/test_e2_job.py`, `results/benchmarks/E2/*.json`, `results/benchmarks/E2/summary.csv`, `results/figures/e2.png`.

**Interfaces:**

```python
# cùng một job "làm sạch + tổng hợp" ở hai cách cài đặt:
#   đọc PSV → lọc QC theo config/ghcnh_rules.yaml → ép số → đếm bản ghi hợp lệ và trung bình temperature theo (station, year, month)
def pandas_job(local_paths: list[Path], rules: dict) -> pd.DataFrame
#   baseline E2 = cách làm một máy thông thường: đọc và concat MỌI file của mức vào một DataFrame,
#   rồi lọc + groupby. Không đọc theo từng file/chunk (cách đó không bao giờ hết RAM, làm mất ý nghĩa E2).
def spark_job(spark, hdfs_paths: list[str], rules: dict) -> DataFrame
def e2_level(level: str, engine: str) -> dict
#   seconds, peak_rss_gb, status ∈ {"ok", "oom", "skipped_after_oom"}, n_rows_out
```

**Tiêu chí kiểm tra:**
- [x] Test: trên fixture, `pandas_job` và `spark_job` cho kết quả bằng nhau (sắp xếp rồi so, sai số float 1e-9). **[Claude chạy nếu được phép]** *(`tests/spark/test_e2_job.py`: fixture tổng hợp có mã QC 1/4/2/3/rỗng/chữ, nhiệt độ rỗng/không phải số, 2 trạm, 3 tháng; thêm mẫu NOAA thật với rules thật. Trên dữ liệu thật hai engine cho cùng checksum ở mức 1 và 5 GB, `engines_agree=True`.)*
- [x] Pandas chạy trên node-1 với dữ liệu thang copy về đĩa cục bộ **ngoài repo** (ví dụ `D:/bdwf-data/e2/<level>/` hoặc trong WSL, đường dẫn qua biến `BDWF_E2_DIR`), vì repo nằm trong OneDrive sẽ đồng bộ hàng chục GB. Lần chạy hết RAM (MemoryError hoặc bị kill) ghi `status: "oom"` kèm RAM đỉnh, không bỏ đi. Các mức lớn hơn mức đã OOM ghi `status: "skipped_after_oom"`, **không** ghi là đã đo. **[Người dùng chạy]** *(2026-11-28: `BDWF_E2_DIR=/home/tiendze/bdwf-e2` trên ext4 của WSL, mount vào `/e2`. Pandas chỉ đọc 5 cột cần dùng (usecols, dtype=str), chạy trong tiến trình con; "oom" = RSS+swap chạm 7 GB (NameNode/DataNode chung VM 10 GB). Mức 1: 4,6 ± 0,1 s; mức 5: 22,5 ± 1,3 s; mức 20: `oom` ở lần đầu (đỉnh 7,03 GB, sau khoảng 512 s); mức 80: `skipped_after_oom`.)*
- [x] Kiểm tra trước ổ trống của node-1 (~120 GB, phải chia cho phần HDFS của node-1 và image Docker); nếu không đủ chỗ cho mức 80 GB cục bộ thì dừng ở mức lớn nhất vừa ổ và ghi lý do. *(Số ổ trống trong `results/benchmarks/E2/fetch/*.json`: C: còn 61,3 GB trước mức 5, 56,3 GB trước mức 20; sau mức 20 còn khoảng 41 GB, không đủ cho thêm 60 GB của mức 80. Mức 80 không cần chép vì Pandas đã `oom` ở 20.)*
- [x] Spark chạy trên cụm 3 node ở cùng các mức; `run_repeated` 1 + 3 lần mỗi (mức, engine) còn chạy được. *(Mức 1/5/20/80, packing `one-file`: 10,4 ± 2,2 / 70,6 ± 4,0 / 302,6 ± 148,7 / 539,8 ± 20,0 s. Packing mặc định ở mức 1 và 5 để so sánh: 185,2 ± 21,2 / 818,5 ± 45,0 s. Người dùng chọn phương án C. Locality từ history server: `results/cluster/env/e2_l*_spark_locality_*.json`.)*
- [x] Biểu đồ thời gian theo dung lượng, đánh dấu điểm Pandas hết RAM. *(`results/figures/e2.png`, log-log, dấu X đỏ tại điểm Pandas `oom` ở 20 GB, vạch mức 80 bỏ qua sau OOM.)*

### Task 8: E3 — Spark 1 / 2 / 3 node

**Yêu cầu:** E3

**Files:** `src/bdwf/experiments/e3_scaling.py`, `tests/experiments/test_e3.py`, `results/benchmarks/E3/*.json`, `results/benchmarks/E3/summary.csv`, `results/figures/e3_*.png`.

**Interfaces:** `e3_run(level: str, workers: list[str], cores_per_worker: int | None) -> dict` → seconds, speedup so với 1 node, CPU/RAM từng node (`summarize_interval`), network (từ `check-network.ps1` ngay trước khi đo). Đổi số node bằng cách dừng/bật service `spark-worker` trên node tương ứng (DataNode vẫn chạy, nên khi 1 worker thì phần lớn block phải đọc qua mạng; báo cáo phải phân tích điểm này).

**Tiêu chí kiểm tra:**
- [x] Test: hàm tính speedup/efficiency từ bảng kết quả giả. **[Claude chạy]** *(`tests/experiments/test_e3.py`: speedup, efficiency, speedup theo lõi từ bảng giả, thiếu mốc 1 node -> None.)*
- [x] Chạy job `spark_job` của E2 ở các mức E2 × {1, 2, 3} node, `run_repeated` 1 + 3 lần; ghi điều kiện mạng từng lần đo. Nếu có buổi cả nhóm ngồi chung wifi, chạy lại một lượt và ghi riêng (spec §6.1). **[Người dùng chạy]** *(2026-11-29, nhãn `tailscale-internet`: mức 1 và 5 GB × {1 = node-3, 2 = node-2+node-3, 3} node, packing `one-file`, `results/benchmarks/E3/2026112911*..15*.json`; mỗi lần đo có `network_e3_{1,2,3}n_20261129.json`; kiểm worker qua master + executor trước và sau, 0 lần bị loại. 1 GB: 288,0 / 251,2 / 11,2 s; 5 GB: 1.438,5 / 1.212,8 / 32,0 s. Mức 20/80 GB chỉ có 3 node (từ E2). **Còn mở:** lượt chạy lại khi cả nhóm ngồi chung wifi (người dùng đã hẹn), ghi nhãn `same-wifi`.)*
- [x] `summary.csv` có mean ± std; hình speedup và CPU theo node. *(`results/benchmarks/E3/summary.csv`, `results/figures/e3_speedup.png`, `results/figures/e3_cpu.png`; CPU/RAM từng node trong `results/benchmarks/E3/monitor/*.json`; locality theo task trong `results/cluster/env/e3_spark_locality_20261129.json`.)*

**Phase 5 xong khi:** UI cho thấy 3 DataNode + 3 worker trên 3 máy thật; `fsck` chứng minh block phân tán và nhân bản đúng; `results/benchmarks/E1`, `E2`, `E3` có số đo thật (1 lần đầu + ≥ 3 lần), kèm log CPU/RAM và điều kiện mạng.
