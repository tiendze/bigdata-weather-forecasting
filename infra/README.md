# Hạ tầng một máy: HDFS + Spark từ một image

Một image `bdwf-node` chạy mọi vai trò (`namenode`, `datanode`, `spark-master`, `spark-worker`, `history`, `tools`, `monitor`) qua đối số của `entrypoint.sh`. Cấu hình Hadoop/Spark được sinh lúc khởi động từ `infra/conf/*.tmpl` và biến trong `infra/compose/.env`. Khi chuyển sang cụm 3 máy (Phase 5) chỉ đổi `.env` sang IP/hostname Tailscale, không sửa template.

> **Một máy là `single-node`, không phải cụm.** Sáu container trên cùng một laptop chỉ là môi trường phát triển; mọi kết quả đo ở đây ghi `network: "single-node"` trong bản ghi môi trường (`results/cluster/env/*.json`) và `config.cluster: "single-node"` trong kết quả thí nghiệm. Chỉ cụm 3 laptop (Phase 5) mới được gọi là cụm.

| Thành phần | Phiên bản (ghim trong `infra/docker/Dockerfile`) |
|---|---|
| Hadoop | 3.4.1 |
| Spark | 3.5.3 (`bin-hadoop3`) |
| Java | Temurin 11 (`eclipse-temurin:11-jdk-jammy`) |
| Python / torch | Python 3.10 của Ubuntu jammy, torch 2.5.1 bản CPU |

## Điều kiện

1. Docker Desktop (WSL2 backend). `network_mode: host` trên Docker Desktop cần bật: **Settings → Resources → Network → Enable host networking**, rồi khởi động lại Docker Desktop. Kiểm tra: `docker info --format "{{.OperatingSystem}} {{.ServerVersion}}"`. Điều kiện này chỉ áp dụng cho stack một máy trên Docker Desktop; cụm 3 máy dùng Docker Engine trong WSL Ubuntu (mục "Cụm 3 máy" bên dưới).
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
# Ghi phiên bản vào results/cluster/env/node-1.json
docker exec -w /workspace bdwf-tools bash infra/scripts/print_versions.sh node-1
```

Job Spark ghi event log vào `hdfs:///spark-logs`; thư mục này do cả role `tools` và `history` tạo (thử lại có giới hạn, không chặn container khi NameNode chưa chạy).

Giao diện web: NameNode http://localhost:9870, Spark Master http://localhost:8080, Spark Worker http://localhost:8081, History Server http://localhost:18080.

`results/cluster/env/node-1.json` có các khóa `hadoop`, `spark`, `java`, `python`, `cpu`, `ram_gb`, `network` (= `"single-node"`).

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
| `infra/scripts/print_versions.sh` | Ghi `results/cluster/env/<node>.json` |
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

Mỗi máy sao chép `.env.nodeN.example` thành `infra/compose/.env`. Hướng dẫn cho teammate nằm ở [`README-teammate.md`](README-teammate.md).

**Docker Engine chạy trong WSL Ubuntu, không dùng Docker Desktop.** Đo trên node-1 ngày 2026-11-16: với Docker Desktop, `network_mode: host` là mạng của VM Docker Desktop (có `192.168.65.x`, `172.17.0.1`, không có `100.x`), nên NameNode/Spark master báo `BindException: Cannot assign requested address` khi bind vào hostname Tailscale. Trong distro Ubuntu có mirrored networking, `ip -4 addr` thấy `inet 100.71.179.51/32` (interface `eth2`). Vì vậy cả 3 máy chạy Docker Engine trong Ubuntu; Docker Desktop **không được chạy** cùng lúc (tranh cổng). Mọi lệnh `docker`/`docker compose` bên dưới chạy **trong Ubuntu**, từ repo ở `/mnt/c/...`. Ba script PowerShell (`setup-node.ps1`, `collect-monitor.ps1`, `save-image.ps1`) có tham số `-Distro` (mặc định `Ubuntu`) và gọi docker qua `wsl.exe -d <distro> --exec`. **node-3 có cả `Ubuntu` và `Ubuntu-22.04`, Docker nằm ở `Ubuntu-22.04`: trên node-3 luôn thêm `-Distro Ubuntu-22.04`** (vd. `powershell -File infra/scripts/setup-node.ps1 -Distro Ubuntu-22.04`). Chạy nhầm distro thì script báo "không thấy lệnh docker trong distro ..." kèm gợi ý `wsl -l -v`.

**Lưu ý khi chạy lệnh từ Windows** (cả hai gặp thật trong Phase 5):

- Từ **Git Bash**, đường dẫn bắt đầu bằng `/` bị đổi thành đường dẫn Windows: `fsck_report --path /raw/...` (và mọi lệnh `docker exec ... /raw/...`) phải đặt `MSYS_NO_PATHCONV=1` trước lệnh, vd. `MSYS_NO_PATHCONV=1 wsl.exe -d Ubuntu -- docker exec ...`.
- Từ **pwsh 7**, `powershell -File ... | Tee-Object logs/x.log` làm tiếng Việt bị vỡ chữ. Chạy `[Console]::OutputEncoding = [Text.Encoding]::UTF8` trước lệnh đó.

### Chuẩn bị mỗi máy (một lần)

1. **Cài Docker Engine + compose trong Ubuntu bằng gói của chính Ubuntu** (`docker.io` + `docker-compose-v2`). Đây là cách đã dùng cho cụm: `download.docker.com` (kho apt và `get.docker.com` của Docker) không truy cập được từ mạng của nhóm (`curl https://download.docker.com/linux/ubuntu/gpg` báo `(7) could not connect`, node-1, 2026-11-17), còn `archive.ubuntu.com` thì vào được. Đổi lại phiên bản Docker có thể cũ hơn bản của Docker Inc.; `docker compose` (v2) vẫn có.

```bash
sudo apt-get update
sudo apt-get install -y docker.io docker-compose-v2
sudo usermod -aG docker $USER
```

   Nếu mạng của bạn vào được `download.docker.com` thì có thể dùng kho apt của Docker (`docker-ce`, `docker-compose-plugin`) thay thế; cụm này chưa chạy theo cách đó.

2. **Bật systemd** để `dockerd` tự chạy khi distro khởi động: `/etc/wsl.conf` phải có `[boot]` và `systemd=true` (`printf '[boot]\nsystemd=true\n' | sudo tee -a /etc/wsl.conf` nếu chưa có). Rồi ở PowerShell `wsl --shutdown`, mở lại Ubuntu (đóng và mở lại shell cũng áp dụng nhóm `docker`). Kiểm: `docker info` và `docker compose version`. Không có systemd thì tự chạy `sudo service docker start` mỗi lần mở distro.
3. **Thoát Docker Desktop** (khay hệ thống > Quit Docker Desktop), tắt *Settings > General > Start Docker Desktop when you sign in to Windows* và *Settings > Resources > WSL integration* cho Ubuntu (tránh lệnh `docker` trong Ubuntu trỏ nhầm sang Docker Desktop).
4. **Kiểm tra** (PowerShell, gốc repo, không sửa gì): `powershell -File infra/scripts/setup-node.ps1`. Script xác nhận distro là WSL 2, IP `100.x` trong Ubuntu bằng `tailscale ip -4`, `docker info` + compose chạy trong Ubuntu, systemd là PID 1, Docker Desktop không chạy.
5. **Giữ một cửa sổ Ubuntu mở** suốt lúc chạy thí nghiệm: WSL có thể dừng distro (và các container) khi không còn terminal nào mở. Chưa kiểm chứng trên máy thật, sẽ xác nhận khi chạy.

### Chuyển node-1 từ Docker Desktop sang Docker Engine (giữ dữ liệu HDFS Phase 2-4)

Dữ liệu Phase 2-4 nằm trong volume `bdwf_hdfs-nn`, `bdwf_hdfs-dn` của Docker Desktop. Sao lưu rồi khôi phục vào Docker Engine; **không format lại NameNode và không bao giờ dùng `down -v`**. Entrypoint chỉ format khi `/hdfs/nn/current/VERSION` chưa có, nên phải kiểm file này trước khi `up`.

0. `.wslconfig` của node-1: `memory=11GB`, **`processors=8`** (hiện là 6; worker 6 nhân cần chỗ cho NameNode/DataNode/driver), giữ `networkingMode=mirrored`; chạy `wsl --shutdown` sau khi sao lưu xong ở bước i, không phải trước (Docker Desktop cần chạy để sao lưu).
1. **(i) Trên Docker Desktop, trước khi chuyển** (PowerShell, gốc repo). Build lại image với entrypoint mới (lớp nặng đã cache; image cũ làm `bdwf-monitor` thoát mã 2), dừng mọi container bdwf, nén từng volume ở chế độ chỉ đọc vào `C:\bdwf-backup` (ngoài OneDrive), lưu image:

```powershell
Copy-Item -Force infra/compose/.env.node1.example infra/compose/.env
# build đầy đủ (có thể hỏng ở bước tải checksum, xem "Nếu build đầy đủ hỏng" ngay dưới khối lệnh này)
docker build -t bdwf-node:0.1 -f infra/docker/Dockerfile infra/docker 2>&1 | Tee-Object logs/p5_build.log
docker compose -f infra/compose/node1.yaml down
docker ps --filter name=bdwf-          # mong đợi: không còn container
New-Item -ItemType Directory -Force C:\bdwf-backup | Out-Null
docker run --rm -v bdwf_hdfs-nn:/v:ro -v C:\bdwf-backup:/b --entrypoint bash bdwf-node:0.1 -c "tar czf /b/hdfs-nn.tgz -C /v ."
docker run --rm -v bdwf_hdfs-dn:/v:ro -v C:\bdwf-backup:/b --entrypoint bash bdwf-node:0.1 -c "tar czf /b/hdfs-dn.tgz -C /v ."
docker save -o C:\bdwf-backup\bdwf-node_0.1.tar bdwf-node:0.1
Get-ChildItem C:\bdwf-backup | Select-Object Name, @{n='MB'; e={[math]::Round($_.Length / 1MB, 1)}}
```

   **Nếu build đầy đủ hỏng** (đã gặp trên node-1, 2026-11-16: bộ nhớ đệm build đã mất; tarball Hadoop tải được từ mirror nhưng tệp `.sha512` tải từ `archive.apache.org` quá hạn, curl exit 28), dùng **build vá** từ image `bdwf-node:0.1` đang có, chỉ thay entrypoint. Dockerfile vá có đúng 3 bước (đọc từ `logs/p5_build_patch.log`, lần chạy thật trên node-1):

```dockerfile
FROM bdwf-node:0.1
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN sed -i 's/\r$//' /usr/local/bin/entrypoint.sh && chmod +x /usr/local/bin/entrypoint.sh
```

   Build với context là thư mục chứa `entrypoint.sh` mới (`infra/docker/`), gắn lại cùng tag `bdwf-node:0.1`. Dòng lệnh `docker build` chính xác của lần đó không được ghi lại nên **chưa kiểm chứng**; sau khi build, kiểm trong image rằng `/usr/local/bin/entrypoint.sh` đã là bản mới (lần node-1 xác nhận bằng `grep` thấy dòng `exec python3 -m bdwf.common.monitor`). Ý tưởng dự phòng cho build đầy đủ (**chưa làm, chưa kiểm chứng**): lấy checksum từ máy chủ khác thay vì `archive.apache.org` trong `infra/docker/fetch_apache.sh`.

2. **Chuyển sang Ubuntu.** Sửa `.wslconfig` (bước 0), `wsl --shutdown`, thoát Docker Desktop và làm phần "Chuẩn bị mỗi máy" ở trên.
3. **(ii) Trong Ubuntu: nạp image, tạo volume kèm nhãn compose, khôi phục.** Nhãn `com.docker.compose.project` / `com.docker.compose.volume` để compose nhận volume là của mình (volume tạo bằng `docker volume create` trơn có thể làm compose cảnh báo "was not created by Docker Compose"):

```bash
docker load -i /mnt/c/bdwf-backup/bdwf-node_0.1.tar
docker volume create --label com.docker.compose.project=bdwf --label com.docker.compose.volume=hdfs-nn bdwf_hdfs-nn
docker volume create --label com.docker.compose.project=bdwf --label com.docker.compose.volume=hdfs-dn bdwf_hdfs-dn
docker run --rm -v bdwf_hdfs-nn:/v -v /mnt/c/bdwf-backup:/b:ro --entrypoint bash bdwf-node:0.1 -c "tar xzf /b/hdfs-nn.tgz -C /v"
docker run --rm -v bdwf_hdfs-dn:/v -v /mnt/c/bdwf-backup:/b:ro --entrypoint bash bdwf-node:0.1 -c "tar xzf /b/hdfs-dn.tgz -C /v"
```

4. **(iii) Kiểm tra TRƯỚC KHI `up`:** `docker run --rm -v bdwf_hdfs-nn:/v --entrypoint ls bdwf-node:0.1 /v/current/VERSION`. Phải in ra `/v/current/VERSION`; nếu báo lỗi thì **dừng**, không `up` (NameNode sẽ format thành cụm trống). Kiểm nhãn: `docker volume inspect bdwf_hdfs-nn --format '{{json .Labels}}'`. Phương án khác nếu compose vẫn cảnh báo: để compose tạo volume trước bằng `docker compose -f infra/compose/node1.yaml up --no-start` (container chưa chạy nên chưa format), rồi khôi phục như trên. Cả hai cách chưa được chạy thử trên máy thật; nếu có cảnh báo thì báo Claude.
5. **Chạy node-1** (trong Ubuntu; `REPO` là đường dẫn `/mnt/c/...` tới thư mục gốc repo):

```bash
cd "$REPO"
docker compose -f infra/compose/node1.yaml up -d
docker compose -f infra/compose/node1.yaml ps
```

6. **Kiểm tra bind** của NameNode (8020) và Spark master (7077). Hadoop/Spark ghi log ra stderr nên phải có `2>&1`. Trong Ubuntu có `ss`:

```bash
docker logs bdwf-namenode --tail 50 2>&1 | grep -E "BindException|Cannot assign"        # mong đợi: không in gì
docker logs bdwf-spark-master --tail 50 2>&1 | grep -E "BindException|Cannot assign"    # mong đợi: không in gì
ss -ltn | grep -E ':(8020|7077) '    # mong đợi: 2 dòng LISTEN, địa chỉ 100.71.179.51 hoặc 0.0.0.0/*, không phải 127.0.0.1
docker exec bdwf-tools hdfs dfsadmin -report | grep "Live datanodes"
docker exec bdwf-tools hdfs dfs -ls /          # còn dữ liệu cũ
```

Nếu bind lỗi, báo Claude: cách sửa dự kiến là đặt `dfs.namenode.rpc-bind-host=0.0.0.0` / `spark.driver.bindAddress=0.0.0.0` (cần controller quyết, chưa làm). Giữ volume Docker Desktop và thư mục `C:\bdwf-backup` cho đến khi cụm chạy ổn và đã có bản sao dữ liệu khác.

### Chia sẻ repo và image cho teammate

**Repo: GitHub là đường chính.** Nhánh `phase-05-cluster-3-nodes` đã được push lên `https://github.com/tiendze/bigdata-weather-forecasting.git`. Máy mới: `git clone -b phase-05-cluster-3-nodes https://github.com/tiendze/bigdata-weather-forecasting.git`; máy đã có repo: `git pull`.

Dự phòng khi không vào được GitHub: trên node-1 (PowerShell, gốc repo) `git bundle create $env:USERPROFILE\bdwf.bundle phase-05-cluster-3-nodes`, gửi file bằng `tailscale file cp $env:USERPROFILE\bdwf.bundle <tên-máy>:` (hoặc USB), máy nhận `git clone -b phase-05-cluster-3-nodes bdwf.bundle bigdata-weather-forecasting`.

**Image** (~6.5 GB, không nằm trong git): xuất bằng `powershell -File infra/scripts/save-image.ps1` (image phải đang trong Docker Engine của Ubuntu; `-Out` là đường dẫn Windows, script đổi sang `/mnt/c/...` bằng `wslpath`; node-1 lưu sẵn bản sao ở `C:\bdwf-backup\bdwf-node_0.1.tar`), gửi file qua kênh nào có sẵn (đã dùng Google Drive, kiểm SHA-256 sau khi tải) rồi máy nhận `docker load -i /mnt/c/.../bdwf-node_0.1.tar` trong Ubuntu. Hướng dẫn cho máy nhận ở `README-teammate.md`.

### Ghi phiên bản môi trường (print_versions)

Trong Ubuntu, thư mục gốc repo. node-1: `docker exec -w /workspace bdwf-tools bash infra/scripts/print_versions.sh node-1 tailscale-3-node`. node-2/3 (không có container tools): `docker run --rm --network host -v "$PWD:/workspace" -w /workspace -e PYTHONPATH=/workspace/src --entrypoint bash bdwf-node:0.1 infra/scripts/print_versions.sh node-2 tailscale-3-node`.

## Kafka cho streaming (Phase 7, X1)

Chỉ chạy trên node-1 (KRaft một node, `apache/kafka:3.8.1`, profile `streaming` nên `up -d` thường không bật). Kafka chỉ nghe `localhost:9092` vì job streaming chạy master local trên node-1; không mở cổng này ra Tailscale. Image `bdwf-node:0.1` cần build lại để có jar `spark-sql-kafka` và `kafka-python`.

```bash
docker compose -f infra/compose/node1.yaml --profile streaming up -d kafka
docker exec bdwf-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic observations --partitions 4 --replication-factor 1
docker exec bdwf-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic observations
```

Dashboard (FR-SRV-3): chép `/features/vn_3h/stats.json` từ HDFS về `data/vn_3h_stats.json` (`docker exec bdwf-tools hdfs dfs -get /features/vn_3h/stats.json /workspace/data/vn_3h_stats.json`), rồi mở dashboard đọc bản sao cục bộ của sink dự báo (đổi `<run>` thành tên lần chạy job streaming) trong `bdwf-tools`, xem tại http://localhost:8501 trên node-1 (tự cập nhật mỗi 5 giây):

```bash
docker exec -w /workspace bdwf-tools streamlit run src/bdwf/streaming/dashboard.py --server.headless true -- --pred logs/stream/<run>/predictions --grid data/vn_3h_grid --stats data/vn_3h_stats.json
```

## YARN cho MapReduce (Phase 8, X2)

YARN dùng profile `yarn` trên cụm ba máy. Node-1 chạy ResourceManager và NodeManager, node-2/3 chạy NodeManager. Spark vẫn chạy Standalone. Có thể bổ sung `YARN_NODEMANAGER_MEMORY_MB` từ file `.env.node<N>.example` vào `.env` đang dùng. Nếu thiếu biến, NodeManager có 2.048 MiB. Chạy các lượt MapReduce và Spark lần lượt để tránh tranh RAM và CPU. Nếu cần giải phóng bộ nhớ, dừng Spark worker sau khi các job Spark đã kết thúc.

Trên **cả ba máy**, dùng bản repo có cấu hình Phase 8. Trong PowerShell quyền Administrator, chạy `powershell -File infra/scripts/open-firewall.ps1 -Yarn`. Các cổng YARN vẫn chỉ nhận kết nối qua dải Tailscale. Xem [bảng cổng](../docs/architecture.md#22-cổng-mạng-cần-mở-trên-giao-diện-tailscale).

Trong **Ubuntu WSL có Docker Engine** trên từng máy, từ gốc repo, build lại image hiện có để thêm hai role mới. Dùng cùng image trên cả ba node.

```bash
docker build -t bdwf-node:0.1 -f infra/docker/Dockerfile infra/docker
```

Trên **node-1**, giữ HDFS đang chạy và tạo lại container tools để nạp cấu hình mới:

```bash
docker compose -f infra/compose/node1.yaml --profile yarn up -d --no-deps resourcemanager nodemanager
docker compose -f infra/compose/node1.yaml up -d --no-deps --force-recreate tools
```

Trên **node-2 và node-3**:

```bash
docker compose -f infra/compose/worker.yaml --profile yarn up -d nodemanager
```

Trên **node-1**, mở `http://<NODE1_FQDN>:8088/cluster/nodes` và kiểm tra có ba NodeManager `RUNNING`. Chạy thử job MapReduce qua YARN và kiểm tra mã ứng dụng `application_…` trong log:

```bash
docker exec bdwf-tools yarn node -list -states RUNNING
docker exec bdwf-tools hadoop jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar pi -Dmapreduce.framework.name=yarn 2 64
docker exec bdwf-tools yarn application -list -appTypes MAPREDUCE -appStates FINISHED
```

Đối chiếu mã ứng dụng với dòng `SUCCEEDED` trong cột `Final-State`. Các job MapReduce chọn YARN bằng `-Dmapreduce.framework.name=yarn`.

## Kết quả kiểm tra điều kiện Docker

`docker info --format "{{.OperatingSystem}} {{.ServerVersion}}"` trên node-1, ngày 2026-10-29:

```text
Docker Desktop 29.6.2
```
