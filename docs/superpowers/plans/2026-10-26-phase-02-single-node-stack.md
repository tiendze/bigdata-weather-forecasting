# Phase 2: HDFS + Spark trên một máy, ingest một phần nhỏ NOAA

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Dựng stack HDFS + Spark trong Docker trên node-1, nạp các file GHCNh Việt Nam năm 2023 (PSV và Parquet) vào `/raw/ghcnh/`, và chạy được một job Spark đọc dữ liệu đó.

**Architecture:** Một image `bdwf-node` (PD-1). Mọi vai trò (namenode, datanode, spark-master, spark-worker, tools) là service trong `infra/compose/single-node.yaml`, `network_mode: host`. Cấu hình Hadoop/Spark sinh từ template bằng biến môi trường, nên Phase 5 chỉ cần đổi `.env` sang IP Tailscale. Ingest chạy trong container `bdwf-tools`, tải từ NOAA rồi `hdfs dfs -put`.

**Tech Stack:** Docker Compose, Java 11, Hadoop 3.4.1, Spark 3.5.3, Python 3.10, requests, PySpark.

**Spec:** `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` §4.2, §6.1, §6.2. Kế hoạch tổng: [`2026-10-26-weather-forecasting-bigdata-master-plan.md`](2026-10-26-weather-forecasting-bigdata-master-plan.md).

## Global Constraints

Áp dụng toàn bộ mục 2 của kế hoạch tổng. Riêng phase này:

- Đây là **một máy**. `dfs.replication = 1` vì chỉ có 1 DataNode. Mọi file kết quả của phase này ghi `"cluster": "single-node"`; không trình bày là cụm.
- Cấu hình chỉ dùng biến (`NODE_HOST`, `NAMENODE_HOST`, …), không ghi cứng IP. Ở phase này `NODE_HOST=localhost`; Phase 5 đổi sang IP/hostname Tailscale.
- Cổng (kiến trúc §2.2): NameNode RPC 8020, NameNode UI 9870, DataNode 9866/9864/9867, Spark master 7077, UI 8080/8081, history 18080, **driver 7078 và block manager 7079 đặt cố định**.
- Job Spark luôn được submit kèm `--py-files /workspace/dist/bdwf.zip` (worker ở Phase 5 không có repo).

---

### Task 1: Image `bdwf-node`, stack một máy và ghi phiên bản

**Yêu cầu:** FR-INF-1 (bản một máy), FR-INF-4, FR-EXP-4, NFR-1 (image và cấu hình dựng lại được từ repo; phiên bản ghim trong Dockerfile)

**Files:**
- Create: `infra/docker/Dockerfile`, `infra/docker/entrypoint.sh`, `infra/docker/requirements-node.txt`
- Create: `infra/conf/core-site.xml.tmpl`, `infra/conf/hdfs-site.xml.tmpl`, `infra/conf/spark-defaults.conf.tmpl`, `infra/conf/spark-env.sh.tmpl`
- Create: `infra/scripts/render_conf.py`, `infra/scripts/print_versions.sh`, `infra/scripts/package_py.sh`
- Create: `infra/compose/single-node.yaml`, `infra/compose/.env.example`, `infra/wslconfig.example`, `infra/README.md`
- Create: `tests/infra/test_render_conf.py`
- Create (khi chạy): `results/cluster/env/node-1.json`

**Interfaces:**
- Consumes: `collect_env` (Phase 1 Task 1).
- Produces:

```python
# infra/scripts/render_conf.py
def render(template_dir: Path, out_dir: Path, env: Mapping[str, str]) -> list[Path]
#   mỗi *.tmpl → out_dir/<tên bỏ .tmpl>; dùng string.Template.substitute (thiếu biến → KeyError)
```

  - Biến môi trường (`.env.example`): `NODE_NAME`, `NODE_HOST`, `NAMENODE_HOST`, `NAMENODE_PORT=8020`, `DFS_REPLICATION`, `SPARK_MASTER_HOST`, `SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY`, `SPARK_DRIVER_PORT=7078`, `SPARK_BLOCKMANAGER_PORT=7079`.
  - Entrypoint: `entrypoint.sh <role>` với role ∈ `namenode | datanode | spark-master | spark-worker | history | tools | monitor`. Role `monitor` để dành cho Phase 5.
  - Container `bdwf-tools` mount repo tại `/workspace`, `PYTHONPATH=/workspace/src`.
  - `package_py.sh` → `dist/bdwf.zip` (chứa `src/bdwf`). Thêm `/dist/` vào `.gitignore`.

- [ ] **Step 1: Viết test thất bại cho bộ render cấu hình**

```python
def test_core_site_default_fs(tmp_path):
    render(CONF_DIR, tmp_path, ENV)  # ENV đủ biến, NAMENODE_HOST="nn.test"
    assert xml_prop(tmp_path / "core-site.xml", "fs.defaultFS") == "hdfs://nn.test:8020"

def test_hdfs_site_replication_and_hostname(tmp_path):
    render(CONF_DIR, tmp_path, {**ENV, "DFS_REPLICATION": "1", "NODE_HOST": "n1.test"})
    assert xml_prop(tmp_path / "hdfs-site.xml", "dfs.replication") == "1"
    assert xml_prop(tmp_path / "hdfs-site.xml", "dfs.datanode.hostname") == "n1.test"

def test_spark_defaults_fixed_ports_and_driver_host(tmp_path):
    render(CONF_DIR, tmp_path, ENV)
    conf = spark_conf(tmp_path / "spark-defaults.conf")
    assert conf["spark.driver.port"] == "7078" and conf["spark.blockManager.port"] == "7079"
    assert conf["spark.driver.host"] == ENV["NODE_HOST"]
    assert conf["spark.eventLog.enabled"] == "true"

def test_missing_variable_raises(tmp_path):
    with pytest.raises(KeyError):
        render(CONF_DIR, tmp_path, {k: v for k, v in ENV.items() if k != "NAMENODE_HOST"})

def test_no_hardcoded_ip_in_templates():
    for f in CONF_DIR.glob("*.tmpl"):
        assert not re.search(r"\b\d{1,3}(\.\d{1,3}){3}\b", f.read_text())
```

- [ ] **Step 2: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/infra -q` → FAIL.

- [ ] **Step 3: Viết template, `render_conf.py`, Dockerfile, entrypoint, compose**
  - Dockerfile: base `eclipse-temurin:11-jdk-jammy`; `ARG HADOOP_VERSION=3.4.1`, `ARG SPARK_VERSION=3.5.3`; tải tarball từ `archive.apache.org` vào `/opt/hadoop`, `/opt/spark`; cài `python3.10`, `python3-pip`, `requirements-node.txt` (pandas, pyarrow, numpy, requests, pyyaml, psutil, pytest, pyspark==3.5.3, torch bản CPU qua `--index-url https://download.pytorch.org/whl/cpu`).
  - `entrypoint.sh`: render cấu hình vào `$HADOOP_CONF_DIR` và `$SPARK_CONF_DIR`, rồi chạy dịch vụ theo role ở foreground. Role `namenode` chỉ chạy `hdfs namenode -format -nonInteractive` khi `/hdfs/nn/current/VERSION` **chưa tồn tại** (lần đầu), không bao giờ format lại.
  - Thêm `hdfs-site.xml.tmpl`: `dfs.namenode.datanode.registration.ip-hostname-check=false`.
  - `single-node.yaml`: các service namenode, datanode, spark-master, spark-worker, history, tools; tất cả `network_mode: host`, `env_file: .env`; volume có tên `hdfs-nn`, `hdfs-dn`; `tools` có `container_name: bdwf-tools`, mount `../..:/workspace`, chạy `sleep infinity`.
  - `wslconfig.example`: `memory=`, `processors=`, `networkingMode=mirrored` kèm chú thích chừa 4–6 GB cho Windows.
  - `infra/README.md`: các lệnh dựng một máy (copy được) + mục "Kiểm tra" + ghi chú một máy là `single-node`.

- [ ] **Step 4: Chạy test, xác nhận qua** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/infra -q` → PASS.

- [ ] **Step 5: Kiểm tra điều kiện Docker** — [Người dùng chạy]: `! docker info --format "{{.OperatingSystem}} {{.ServerVersion}}"`. Nếu là Docker Desktop thì `network_mode: host` cần bật *Settings → Resources → Network → Enable host networking*. Ghi kết quả vào `infra/README.md`.

- [ ] **Step 6: Build và dựng stack** — [Người dùng chạy]:

### Lệnh cần bạn chạy: build image và dựng stack một máy

**Chạy ở:** node-1 · PowerShell, thư mục gốc repo
**Lệnh:**
```powershell
Copy-Item infra/compose/.env.example infra/compose/.env
docker build -t bdwf-node:0.1 -f infra/docker/Dockerfile infra/docker 2>&1 | Tee-Object logs/p2_build.log
docker compose -f infra/compose/single-node.yaml up -d
docker compose -f infra/compose/single-node.yaml ps
```
**Lệnh này làm gì:** build image (Hadoop + Spark + Python + torch CPU), chạy NameNode, DataNode, Spark master/worker, history server và container tools.
**Ước tính:** build 10–20 phút, tải ~2–3 GB, image ~4–5 GB; stack chạy chiếm ~4–6 GB RAM · **Rủi ro:** không mất dữ liệu; gỡ bằng `docker compose down` (giữ volume).
**Kiểm tra kết quả:** `ps` thấy 6 service `running`; mở http://localhost:9870 và http://localhost:8080.
**Gửi lại cho Claude:** output của `ps` và dòng cuối `logs/p2_build.log`.

- [ ] **Step 7: Kiểm tra HDFS + Spark chạy thật** — [Người dùng chạy]:

```powershell
docker exec bdwf-tools hdfs dfsadmin -report | Select-String "Live datanodes"
docker exec bdwf-tools spark-submit --master spark://localhost:7077 /opt/spark/examples/src/main/python/pi.py 10 2>&1 | Select-String "Pi is roughly"
docker exec bdwf-tools bash /workspace/infra/scripts/print_versions.sh node-1
```

Kỳ vọng: `Live datanodes (1)`; một dòng `Pi is roughly 3.1…`; file `results/cluster/env/node-1.json` có `hadoop`, `spark`, `java`, `python`, `cpu`, `ram_gb`, `network: "single-node"`.

- [ ] **Step 8: Hỏi quyền chạy test Spark trong container** — hỏi người dùng: "Cho phép Claude tự chạy `docker exec bdwf-tools python -m pytest tests/spark -q` (chỉ fixture nhỏ, < 1 phút, container đã chạy sẵn) không?" Nếu đồng ý thì thêm dòng này vào mục 2 của `.claude/rules/heavy-commands.md`. Từ đây, các bước test Spark ghi nhãn **[Claude chạy nếu được phép]**.

- [ ] **Step 9: Commit (local)** — `infra/ tests/infra .gitignore results/cluster/env/node-1.json` · `feat(infra): single-node HDFS+Spark stack from one image`.

---

### Task 2: Ingest NOAA GHCNh vào HDFS (chạy lại được, có manifest)

**Yêu cầu:** FR-ING-1, FR-ING-3, FR-ING-4 (FR-ING-2 làm ở Phase 5)

**Files:**
- Create: `src/bdwf/ingest/__init__.py`, `noaa.py`, `hdfs.py`, `ghcnh_ingest.py`, `manifest.py`
- Create: `tests/ingest/test_noaa.py`, `tests/ingest/test_ingest.py`, `tests/ingest/test_manifest.py`
- Create: `tests/fixtures/noaa/list_page1.xml`, `tests/fixtures/noaa/list_page2.xml`
- Create (khi chạy): `results/cluster/manifests/VM_2023_parquet.csv`, `results/cluster/manifests/VM_2023_psv.csv`

**Interfaces:**
- Consumes: `write_result` (Phase 1).
- Produces (Phase 5 dùng lại để ingest phân tán và tạo thang dữ liệu):

```python
NOAA_BASE = "https://www.ncei.noaa.gov/oa/global-historical-climatology-network"
@dataclass(frozen=True)
class RemoteFile: key: str; size: int; station: str; year: int; fmt: str
def parse_key(key: str, size: int) -> RemoteFile          # GHCNh_<STATION>_<YYYY>.<psv|parquet>
def parse_list_xml(xml_text: str) -> tuple[list[RemoteFile], str | None]
def list_files(year: int, fmt: str, country: str | None = None,
               fetch: Callable[[str], str] = http_get_text) -> list[RemoteFile]
#   prefix = hourly/access/by-year/<year>/<fmt>/GHCNh_<country>; theo continuation-token tới hết
def hdfs_path_for(f: RemoteFile, raw_root: str = "/raw/ghcnh") -> str

class HdfsClient(Protocol):
    def list_names(self, hdfs_dir: str) -> set[str]: ...       # tên file trong thư mục; thư mục chưa có → set()
    def put(self, local: Path, hdfs_path: str) -> None: ...    # tạo thư mục cha nếu cần
class HdfsCli(HdfsClient): ...                                  # gọi `hdfs dfs -ls -C`, `-mkdir -p`, `-put`

@dataclass
class IngestReport: downloaded: list[RemoteFile]; skipped: list[RemoteFile]; failed: list[tuple[RemoteFile, str]]
def http_download(url: str, dest: Path) -> None
def ingest(files: list[RemoteFile], hdfs: HdfsClient, download: Callable[[str, Path], None],
           tmp_dir: Path, *, raw_root: str = "/raw/ghcnh", retries: int = 3) -> IngestReport
def write_manifest(report: IngestReport, path: Path, node: str, raw_root: str = "/raw/ghcnh") -> None
#   CSV cột: key, hdfs_path, size_bytes, status (downloaded|skipped|failed), fetched_at_utc, node, error
def read_manifest(path: Path) -> list[RemoteFile]
def parse_years(spec: str) -> list[int]       # "2023" | "2010-2025" | "2019,2023" → danh sách năm tăng dần, không trùng
```

CLI: `python -m bdwf.ingest.ghcnh_ingest --years <parse_years> --format parquet|psv --country VM --node node-1 [--max-files N] [--manifest-in file.csv]`; mặc định ghi manifest `results/cluster/manifests/<country|ALL>_<years>_<fmt>.csv`.

- [ ] **Step 1: Tạo fixture XML** — [Claude chạy]: lấy một trang liệt kê thật nhỏ (`<NOAA_BASE>?list-type=2&prefix=hourly/access/by-year/2023/parquet/GHCNh_VM&max-keys=3`), lưu thành `list_page1.xml`. Tự tạo `list_page2.xml` cùng cấu trúc với 1 file, `IsTruncated=false`. Sửa `list_page1.xml` để có `IsTruncated=true` và `NextContinuationToken`. Đồng thời xác nhận dạng `key` và URL tải (`NOAA_BASE + "/" + key`) bằng một request `HEAD`. Ghi nguồn vào `tests/fixtures/README.md`.

- [ ] **Step 2: Viết test thất bại**

```python
# tests/ingest/test_noaa.py
def test_parse_key():
    f = parse_key("hourly/access/by-year/2023/parquet/GHCNh_VMM00048820_2023.parquet", 123)
    assert (f.station, f.year, f.fmt, f.size) == ("VMM00048820", 2023, "parquet", 123)

def test_parse_list_xml_page1_has_token():
    files, token = parse_list_xml(PAGE1)
    assert len(files) == 3 and token is not None

def test_parse_list_xml_last_page_no_token():
    assert parse_list_xml(PAGE2)[1] is None

def test_list_files_follows_continuation():
    calls = []
    def fetch(url): calls.append(url); return PAGE1 if len(calls) == 1 else PAGE2
    files = list_files(2023, "parquet", country="VM", fetch=fetch)
    assert len(files) == 4 and "continuation-token=" in calls[1]
    assert "prefix=hourly/access/by-year/2023/parquet/GHCNh_VM" in calls[0]

@pytest.mark.parametrize("spec,expected", [("2023", [2023]), ("2010-2012", [2010, 2011, 2012]),
                                           ("2023,2019,2023", [2019, 2023])])
def test_parse_years(spec, expected):
    assert parse_years(spec) == expected

def test_parse_years_rejects_reversed_range():
    with pytest.raises(ValueError):
        parse_years("2025-2010")

def test_hdfs_path_for():
    f = parse_key("hourly/access/by-year/2023/psv/GHCNh_VMM00048820_2023.psv", 1)
    assert hdfs_path_for(f) == "/raw/ghcnh/psv/year=2023/GHCNh_VMM00048820_2023.psv"

# tests/ingest/test_ingest.py  (FakeHdfs: dict thư mục → {tên: bytes}; fake download ghi đúng size byte)
def test_skips_files_already_in_hdfs(tmp_path): ...
    assert [f.key for f in r.skipped] == [A.key] and [f.key for f in r.downloaded] == [B.key]

def test_retry_then_success(tmp_path):      # download lỗi 2 lần rồi được, retries=3
    assert r.downloaded == [A] and r.failed == []

def test_failure_after_retries_is_reported_not_raised(tmp_path):
    assert r.failed[0][0] == A and "boom" in r.failed[0][1]

def test_size_mismatch_is_failure(tmp_path):
    assert r.failed and fake_hdfs.list_names(DIR) == set()

def test_interrupted_download_leaves_no_partial_and_resumes(tmp_path):
    # lần 1: file B luôn lỗi giữa chừng (đã ghi một nửa) → HDFS chỉ có A, tmp_dir rỗng
    r1 = ingest([A, B], hdfs, broken_on_B, tmp_path / "tmp", retries=1)
    assert hdfs.list_names(DIR) == {A_NAME} and not any((tmp_path / "tmp").iterdir())
    # lần 2: download bình thường → chỉ tải B
    r2 = ingest([A, B], hdfs, ok_download, tmp_path / "tmp")
    assert [f.key for f in r2.skipped] == [A.key] and [f.key for f in r2.downloaded] == [B.key]

def test_lists_each_hdfs_dir_once(tmp_path):
    ingest(files_same_year, counting_hdfs, ok_download, tmp_path)
    assert counting_hdfs.list_calls == 1

# tests/ingest/test_manifest.py
def test_manifest_roundtrip(tmp_path):
    write_manifest(report, tmp_path / "m.csv", node="node-1")
    rows = list(csv.DictReader(open(tmp_path / "m.csv", encoding="utf-8")))
    assert rows[0].keys() >= {"key", "hdfs_path", "size_bytes", "status", "fetched_at_utc", "node", "error"}
    assert read_manifest(tmp_path / "m.csv") == report.downloaded + report.skipped + [f for f, _ in report.failed]
```

- [ ] **Step 3: Chạy test, xác nhận thất bại** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/ingest -q` → FAIL.

- [ ] **Step 4: Cài đặt `bdwf.ingest`** — `http_download` stream bằng `requests` vào `dest` (timeout 60 s). `ingest` với mỗi file: tải vào `tmp_dir/<tên>.part`, so `size` với `RemoteFile.size`, gọi `hdfs.put`, rồi xóa file tạm trong `finally`. Lỗi thì thử lại tới `retries` lần, chờ `2**i` giây (tham số `sleep` để test tắt được). Quá số lần thì ghi vào `failed`, không raise. `HdfsCli.put` dùng `hdfs dfs -put` (HDFS tự ghi `._COPYING_` rồi đổi tên, nên không có file dở mang tên thật).

- [ ] **Step 5: Chạy test, xác nhận qua** — [Claude chạy]: `.venv/Scripts/python -m pytest tests/ingest -q` → PASS.

- [ ] **Step 6: Ingest thật** — [Người dùng chạy]:

### Lệnh cần bạn chạy: ingest GHCNh Việt Nam 2023

**Chạy ở:** node-1 · trong container `bdwf-tools`
**Lệnh:**
```powershell
docker exec bdwf-tools python -m bdwf.ingest.ghcnh_ingest --years 2023 --format parquet --country VM --node node-1 2>&1 | Tee-Object logs/p2_ingest_parquet.log
docker exec bdwf-tools python -m bdwf.ingest.ghcnh_ingest --years 2023 --format psv --country VM --node node-1 2>&1 | Tee-Object logs/p2_ingest_psv.log
docker exec bdwf-tools python -m bdwf.ingest.ghcnh_ingest --years 2023 --format parquet --country VM --node node-1 2>&1 | Tee-Object logs/p2_ingest_rerun.log
```
**Lệnh này làm gì:** tải ~33 file Parquet và ~33 file PSV của các trạm Việt Nam năm 2023 vào `/raw/ghcnh/`; lệnh thứ ba chạy lại để chứng minh không tải trùng.
**Ước tính:** vài trăm MB, vài phút tùy mạng · **Rủi ro:** chỉ thêm file, không xóa gì.
**Kiểm tra kết quả:** `docker exec bdwf-tools hdfs dfs -count /raw/ghcnh/parquet/year=2023 /raw/ghcnh/psv/year=2023`; log lần chạy lại báo `downloaded=0`.
**Gửi lại cho Claude:** 3 file log và output của `-count`.

- [ ] **Step 7: Kiểm tra kết quả thật** — [Claude chạy]: đọc log và `results/cluster/manifests/VM_2023_*.csv`. Số dòng `downloaded` ở lần đầu = số file `-count` báo; lần chạy lại có toàn bộ là `skipped`.

- [ ] **Step 8: Commit (local)** — `src/bdwf/ingest tests/ingest tests/fixtures/noaa results/cluster/manifests` · `feat(ingest): resumable GHCNh ingest into HDFS with manifests`.

---

### Task 3: Job Spark đọc thử dữ liệu thô

**Yêu cầu:** FR-INF-1 (stack đọc được dữ liệu), chuẩn bị FR-PRO-1

**Files:**
- Create: `src/bdwf/spark/__init__.py`, `src/bdwf/spark/session.py`, `src/bdwf/spark/schema.py`, `src/bdwf/spark/jobs/__init__.py`, `src/bdwf/spark/jobs/read_check.py`
- Create: `tests/spark/conftest.py` (fixture `spark` = `local[2]`), `tests/spark/test_read_check.py`
- Create: `tests/fixtures/make_fixtures.py`, `tests/fixtures/ghcnh/GHCNh_SAMPLE_2023.psv`, `tests/fixtures/ghcnh/GHCNh_SAMPLE_2023.parquet`

**Interfaces:**
- Consumes: `write_result`; dữ liệu `/raw/ghcnh/` (Task 2); `dist/bdwf.zip` (Task 1).
- Produces (Phase 3 dùng):

```python
def get_spark(app_name: str) -> SparkSession              # master từ env SPARK_MASTER_URL, mặc định "local[*]"
def read_raw(spark: SparkSession, path: str, fmt: str) -> DataFrame
#   psv: sep="|", header=True, mọi cột là string (không inferSchema); parquet: đọc nguyên
#   thêm cột "source_file" = input_file_name()
def read_check(spark: SparkSession, raw_root: str, year: int, fmt: str) -> dict
#   {"n_rows", "n_cols", "n_stations", "rows_per_station": {station: n}, "seconds"}
```

- [ ] **Step 1: Tạo fixture** — [Claude chạy]: `tests/fixtures/make_fixtures.py --src <file thật> --rows 100` cắt 100 dòng đầu của một file PSV và một file Parquet thật (tải một file VM nhỏ, hoặc lấy bằng `hdfs dfs -get` sau Task 2). Giữ nguyên nội dung, chỉ đặt tên file mới là `GHCNh_SAMPLE_2023.*`. Ghi nguồn vào `tests/fixtures/README.md`.

- [ ] **Step 2: Viết test thất bại**

```python
def test_read_raw_psv_keeps_all_columns_as_string(spark):
    df = read_raw(spark, str(FIX / "GHCNh_SAMPLE_2023.psv"), "psv")
    header = (FIX / "GHCNh_SAMPLE_2023.psv").read_text(encoding="utf-8").splitlines()[0].split("|")
    assert len(df.columns) == len(header) + 1          # + source_file
    assert all(t == "string" for _, t in df.dtypes)
    assert df.count() == 100

def test_read_raw_parquet(spark):
    assert read_raw(spark, str(FIX / "GHCNh_SAMPLE_2023.parquet"), "parquet").count() == 100

def test_read_check_counts(spark, tmp_path):
    # chép fixture vào tmp_path/psv/year=2023/
    r = read_check(spark, str(tmp_path), 2023, "psv")
    assert r["n_rows"] == 100 and r["n_stations"] == 1
```

- [ ] **Step 3: Chạy test, xác nhận thất bại** — [Claude chạy nếu được phép]: `docker exec bdwf-tools python -m pytest tests/spark/test_read_check.py -q` → FAIL.
- [ ] **Step 4: Cài đặt** `session.py`, `schema.py` (`read_raw`), `jobs/read_check.py` (có `main()` nhận `--raw-root --year --format`, gọi `write_result("p2_read_check", …)` với `config.cluster="single-node"`). `rows_per_station` là kết quả `groupBy("STATION").count()` (~33 dòng), được phép `collect()`.
- [ ] **Step 5: Chạy test, xác nhận qua** — cùng lệnh → PASS.
- [ ] **Step 6: Chạy trên HDFS** — [Người dùng chạy]:

```powershell
docker exec bdwf-tools bash /workspace/infra/scripts/package_py.sh
docker exec bdwf-tools spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip /workspace/src/bdwf/spark/jobs/read_check.py --raw-root hdfs:///raw/ghcnh --year 2023 --format parquet 2>&1 | Tee-Object logs/p2_read_parquet.log
docker exec bdwf-tools spark-submit --master spark://localhost:7077 --py-files /workspace/dist/bdwf.zip /workspace/src/bdwf/spark/jobs/read_check.py --raw-root hdfs:///raw/ghcnh --year 2023 --format psv 2>&1 | Tee-Object logs/p2_read_psv.log
```

Kỳ vọng: 2 file trong `results/pipeline/read_check/`. `n_stations` bằng số file trong manifest; `n_cols` của PSV = 329 + 1 (spec §4.2). Nếu khác 329 thì ghi lại con số thật, không sửa cho khớp.

- [ ] **Step 7: Commit (local)** — `src/bdwf/spark tests/spark tests/fixtures results/pipeline/read_check` · `feat(spark): raw GHCNh reader and read-check job`.

**Phase 2 xong khi:** stack một máy chạy; `/raw/ghcnh/{psv,parquet}/year=2023/` có dữ liệu VM; manifest và kết quả đọc thử nằm trong `results/`; `results/cluster/env/node-1.json` ghi phiên bản thật.
