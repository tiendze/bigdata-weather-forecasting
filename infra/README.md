# Hạ tầng một máy: HDFS + Spark từ một image

Một image `bdwf-node` chạy mọi vai trò (`namenode`, `datanode`, `spark-master`, `spark-worker`, `history`, `tools`, `monitor`) qua đối số của `entrypoint.sh`. Cấu hình Hadoop/Spark được sinh lúc khởi động từ `infra/conf/*.tmpl` và biến trong `infra/compose/.env`. Khi chuyển sang cụm 3 máy (Phase 5) chỉ đổi `.env` sang IP/hostname Tailscale, không sửa template.

> **Một máy là `single-node`, không phải cụm.** Sáu container trên cùng một laptop chỉ là môi trường phát triển; mọi kết quả đo ở đây ghi `network: "single-node"` trong bản ghi môi trường (`results/env/*.json`) và `config.cluster: "single-node"` trong kết quả thí nghiệm. Chỉ cụm 3 laptop (Phase 5) mới được gọi là cụm.

| Thành phần | Phiên bản (ghim trong `infra/docker/Dockerfile`) |
|---|---|
| Hadoop | 3.4.1 |
| Spark | 3.5.3 (`bin-hadoop3`) |
| Java | Temurin 11 (`eclipse-temurin:11-jdk-jammy`) |
| Python / torch | Python 3.10 của Ubuntu jammy, torch 2.5.1 bản CPU |

## Điều kiện

1. Docker Desktop (WSL2 backend). `network_mode: host` trên Docker Desktop cần bật: **Settings → Resources → Network → Enable host networking**, rồi khởi động lại Docker Desktop. Kiểm tra: `docker info --format "{{.OperatingSystem}} {{.ServerVersion}}"`.
2. (Tùy chọn) giới hạn RAM cho WSL2: sao chép `infra/wslconfig.example` thành `%UserProfile%\.wslconfig`, chỉnh `memory=` (chừa 4-6 GB cho Windows), rồi `wsl --shutdown`.
3. Windows: file `.sh` và `.tmpl` phải giữ LF; repo có `.gitattributes` lo việc này.

## Dựng stack một máy

Chạy ở thư mục gốc repo (PowerShell):

```powershell
Copy-Item infra/compose/.env.example infra/compose/.env
New-Item -ItemType Directory -Force logs | Out-Null
docker build -t bdwf-node:0.1 -f infra/docker/Dockerfile infra/docker 2>&1 | Tee-Object logs/p2_build.log
docker compose -f infra/compose/single-node.yaml up -d
docker compose -f infra/compose/single-node.yaml ps
```

Đã đo trên node-1 (lần build đầu, băng thông khoảng 1 MB/s, dùng mirror): khoảng 30 phút; image `bdwf-node:0.1` nặng 6.49 GB (`docker image ls bdwf-node:0.1`, 2026-10-29). Máy khác có thể khác. Lần build đầu tiên dùng thẳng `archive.apache.org` bị treo hơn 2 giờ ở bước tải Hadoop/Spark (đo một mẫu duy nhất ngày 2026-10-28: khoảng 5-7 KB/s), nên nếu dùng kho chính thức đó thì build có thể mất hàng giờ. Stack chiếm khoảng 4-6 GB RAM. Compose mount `infra/conf` và `infra/scripts` từ repo vào container, nên teammate cần có thư mục `infra/` (checkout repo), không chỉ image.

Hadoop và Spark được tải từ mirror `https://repo.huaweicloud.com/apache` (nhanh hơn nhiều so với `archive.apache.org`, vốn chỉ đạt khoảng 5-7 KB/s trong mẫu đo trên) rồi kiểm SHA-512 theo checksum chính thức của Apache (`infra/docker/fetch_apache.sh`); lệch checksum thì build dừng. Hadoop và Spark là hai lớp Docker riêng nên tải xong cái nào được cache. Muốn dùng lại kho chính thức, thêm `--build-arg APACHE_MIRROR=https://archive.apache.org/dist` vào lệnh `docker build`.

Dừng (giữ dữ liệu HDFS trong volume `hdfs-nn`, `hdfs-dn`): `docker compose -f infra/compose/single-node.yaml down`.

## Kiểm tra

```powershell
# 6 service ở trạng thái running
docker compose -f infra/compose/single-node.yaml ps
# Mong đợi: "Live datanodes (1)"
docker exec bdwf-tools hdfs dfsadmin -report | Select-String "Live datanodes"
# Mong đợi: một dòng "Pi is roughly 3.1..."
docker exec bdwf-tools spark-submit --master spark://localhost:7077 /opt/spark/examples/src/main/python/pi.py 10 2>&1 | Select-String "Pi is roughly"
# Ghi phiên bản vào results/env/node-1.json
docker exec -w /workspace bdwf-tools bash infra/scripts/print_versions.sh node-1
```

Job Spark ghi event log vào `hdfs:///spark-logs`; thư mục này do cả role `tools` và `history` tạo (thử lại có giới hạn, không chặn container khi NameNode chưa chạy).

Giao diện web: NameNode http://localhost:9870, Spark Master http://localhost:8080, Spark Worker http://localhost:8081, History Server http://localhost:18080.

`results/env/node-1.json` có các khóa `hadoop`, `spark`, `java`, `python`, `cpu`, `ram_gb`, `network` (= `"single-node"`).

## Cổng

| Dịch vụ | Cổng |
|---|---|
| NameNode RPC / Web UI | 8020 / 9870 |
| DataNode dữ liệu / HTTP / IPC | 9866 / 9864 / 9867 |
| Spark Master / Master UI / Worker UI | 7077 / 8080 / 8081 |
| Spark driver / block manager (cố định) | 7078 / 7079 |
| History Server | 18080 |

## Đóng gói code nhóm cho executor

```powershell
docker exec -w /workspace bdwf-tools bash infra/scripts/package_py.sh
```

Tạo `dist/bdwf.zip` (thư mục `bdwf/` ở gốc zip, `dist/` đã được `.gitignore`). Dùng với `spark-submit --py-files dist/bdwf.zip ...` để executor `import bdwf`.

## Cấu trúc

| Đường dẫn | Vai trò |
|---|---|
| `infra/docker/` | `Dockerfile`, `entrypoint.sh`, `requirements-node.txt` |
| `infra/conf/*.tmpl` | Template `core-site.xml`, `hdfs-site.xml`, `spark-defaults.conf`, `spark-env.sh` (không có IP cố định) |
| `infra/scripts/render_conf.py` | Sinh cấu hình từ template + biến môi trường; thiếu biến thì báo lỗi |
| `infra/scripts/print_versions.sh` | Ghi `results/env/<node>.json` |
| `infra/scripts/package_py.sh` | Tạo `dist/bdwf.zip` |
| `infra/compose/single-node.yaml`, `.env.example` | Stack một máy và biến môi trường mẫu |
| `infra/compose/node1.yaml`, `worker.yaml`, `.env.node{1,2,3}.example` | Cụm 3 máy: node-1 (đủ dịch vụ) và node-2/3 (DataNode, Worker, monitor) |
| `infra/README-teammate.md`, `infra/scripts/save-image.ps1` | Hướng dẫn teammate dựng node; xuất image để chuyển máy |
| `infra/wslconfig.example` | Mẫu `.wslconfig` |

Role `monitor` chạy `python3 -m bdwf.common.monitor --node $NODE_NAME --out /logs/monitor/$NODE_NAME.csv` (code đo ở `src/`, compose mount vào container, không nằm trong image).

## Cụm 3 máy (Phase 5)

Cụm thật dùng cùng image và template, chỉ khác file compose và `.env` (hostname MagicDNS `*.tail61f4d5.ts.net`; compose còn ghi cả 3 node vào `extra_hosts` của mọi container):

| Máy | Compose | `.env` mẫu | Service |
|---|---|---|---|
| node-1 | `infra/compose/node1.yaml` | `.env.node1.example` | namenode, datanode, spark-master, spark-worker, history, tools, monitor |
| node-2, node-3 | `infra/compose/worker.yaml` | `.env.node2.example`, `.env.node3.example` | datanode, spark-worker, monitor |

Mỗi máy sao chép `.env.nodeN.example` thành `infra/compose/.env`. Hướng dẫn cho teammate nằm ở [`README-teammate.md`](README-teammate.md); `save-image.ps1` xuất image thành file `.tar` để `docker load` trên máy kia.

**Chuyển node-1 từ single-node sang cụm (giữ dữ liệu HDFS Phase 2-4).** `node1.yaml` dùng cùng project `bdwf` và cùng volume `hdfs-nn`, `hdfs-dn` với `single-node.yaml`; NameNode chỉ format khi chưa có `/hdfs/nn/current/VERSION`. **Không bao giờ dùng `down -v`.** Làm đúng thứ tự:

1. `.wslconfig` của node-1 cần `memory=11GB` và **`processors=8`** (hiện là 6; worker 6 nhân cần chỗ cho NameNode/DataNode/driver). Sửa `%UserProfile%\.wslconfig`, chạy `wsl --shutdown`, mở lại Docker Desktop.
2. Build lại image **trước khi `up`** (`entrypoint.sh` nằm trong image; image cũ làm `bdwf-monitor` thoát mã 2). Lớp nặng đã cache, chỉ lớp cuối build lại.
3. Dừng stack một máy, chép `.env`, chạy `node1.yaml`.

```powershell
docker build -t bdwf-node:0.1 -f infra/docker/Dockerfile infra/docker 2>&1 | Tee-Object logs/p5_build.log
docker compose -f infra/compose/single-node.yaml down
Copy-Item infra/compose/.env.node1.example infra/compose/.env
docker compose -f infra/compose/node1.yaml up -d
```

Chia sẻ repo và image cho teammate khi chưa push (chạy trên node-1, thư mục gốc repo):

```powershell
git bundle create $env:USERPROFILE\bdwf.bundle phase-05-cluster-3-nodes
powershell -File infra/scripts/save-image.ps1
# gửi từng file: tailscale file cp $env:USERPROFILE\bdwf.bundle <tên-máy>:   (hoặc USB)
```

Máy nhận: `git clone -b phase-05-cluster-3-nodes bdwf.bundle bigdata-weather-forecasting` và `docker load -i bdwf-node_0.1.tar` (chi tiết ở `README-teammate.md`).

Sau `up`, kiểm tra NameNode (8020) và Spark master (7077) không lỗi bind. Image không có `ss`/`netstat` (chỉ có `procps`), nên đọc `/proc/net/tcp` (`1F54` = cổng 8020, `1BA5` = 7077, trạng thái `0A` = LISTEN; địa chỉ `00000000` hoặc IP Tailscale là đúng, `0100007F` = chỉ loopback là sai):

```powershell
docker logs bdwf-namenode --tail 50 2>&1 | Select-String "BindException|Cannot assign"      # mong đợi: không in gì
docker logs bdwf-spark-master --tail 50 2>&1 | Select-String "BindException|Cannot assign"  # mong đợi: không in gì
docker exec bdwf-namenode bash -c 'grep -E ":(1F54|1BA5) [0-9A-F:]+ 0A " /proc/net/tcp /proc/net/tcp6'   # mong đợi: 2 dòng LISTEN
```

Nếu bind lỗi, báo Claude: cách sửa dự kiến là đặt `dfs.namenode.rpc-bind-host=0.0.0.0` / `spark.driver.bindAddress=0.0.0.0` (cần controller quyết, chưa làm).

## Kết quả kiểm tra điều kiện Docker

`docker info --format "{{.OperatingSystem}} {{.ServerVersion}}"` trên node-1, ngày 2026-10-29:

```text
Docker Desktop 29.6.2
```
