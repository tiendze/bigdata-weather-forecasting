# Dựng node-2 / node-3 của cụm (hướng dẫn cho teammate)

Máy bạn chạy 3 container: DataNode (lưu dữ liệu HDFS), Spark Worker (tính toán), monitor (đo CPU/RAM). NameNode và Spark master ở node-1. Docker chạy **trực tiếp trong Ubuntu (WSL2)**, không dùng Docker Desktop: "host" của Docker Desktop là một VM riêng, không thấy IP Tailscale nên NameNode/Spark không bind được. Lệnh `bash` chạy trong Ubuntu, lệnh `powershell` chạy ở Windows.

1. **Tailscale.** Cài Tailscale cho Windows, đăng nhập tailnet `tail61f4d5.ts.net` (link mời do node-1 gửi). `tailscale status` phải thấy node-1.
2. **Ubuntu + `.wslconfig`.** Cần distro Ubuntu chạy WSL 2 (`wsl --install -d Ubuntu`). Tạo `%UserProfile%\.wslconfig` (mẫu `infra/wslconfig.example`, giá trị theo bảng dưới, giữ `networkingMode=mirrored`), rồi `wsl --shutdown`.
3. **Thoát Docker Desktop** (khay hệ thống > Quit) và tắt *Settings > General > Start Docker Desktop when you sign in*; tắt luôn *Resources > WSL integration* cho Ubuntu. Docker Desktop không được chạy cùng lúc (tranh cổng).
4. **Docker Engine trong Ubuntu** (gói của chính Ubuntu; `download.docker.com` / `get.docker.com` không vào được từ mạng của nhóm, chi tiết ở `infra/README.md`):
```bash
sudo apt-get update
sudo apt-get install -y docker.io docker-compose-v2
sudo usermod -aG docker $USER
grep -q systemd=true /etc/wsl.conf 2>/dev/null || printf '[boot]\nsystemd=true\n' | sudo tee -a /etc/wsl.conf
```
   Ở PowerShell chạy `wsl --shutdown`, mở lại Ubuntu, kiểm `docker info`.
5. **Repo và image.** Repo lấy từ GitHub (nhánh `phase-05-cluster-3-nodes`); image `bdwf-node_0.1.tar` (~6.5 GB) nhận từ node-1 (Google Drive hoặc `tailscale file cp`/USB), để ở `C:\Users\<tên>`. Trong Ubuntu:
```bash
cd /mnt/c/Users/<tên>
git clone -b phase-05-cluster-3-nodes https://github.com/tiendze/bigdata-weather-forecasting.git   # đã có repo: git pull
docker load -i /mnt/c/Users/<tên>/bdwf-node_0.1.tar
```
   (Dự phòng khi không vào được GitHub: nhận thêm `bdwf.bundle` từ node-1 rồi `git clone -b phase-05-cluster-3-nodes bdwf.bundle bigdata-weather-forecasting`.)
6. **Kiểm tra máy** (PowerShell, trong thư mục repo `C:\Users\<tên>\bigdata-weather-forecasting`): `powershell -File infra/scripts/setup-node.ps1` (không sửa gì, báo PASS/FAIL). **node-3 có cả distro `Ubuntu` và `Ubuntu-22.04` (Docker ở `Ubuntu-22.04`): thêm `-Distro Ubuntu-22.04`** (xem distro bằng `wsl -l -v`); các script `collect-monitor.ps1`, `save-image.ps1` cũng vậy. Rồi **mở cổng** (PowerShell Administrator): `powershell -File infra/scripts/open-firewall.ps1`.
7. **Chạy** sau khi node-1 báo đã lên (trong Ubuntu):
```bash
cd /mnt/c/Users/<tên>/bigdata-weather-forecasting
cp infra/compose/.env.node2.example infra/compose/.env   # node-3: .env.node3.example
docker compose -f infra/compose/worker.yaml up -d
```

| Máy | RAM | `.wslconfig` memory / processors | Worker memory / cores |
|---|---|---|---|
| node-2 (Ryzen 5 7535HS) | 16 GB | 11GB / 10 | 6g / 8 |
| node-3 (i7-13650HX) | 24 GB | 18GB / 16 | 12g / 12 |

Phần RAM còn lại (5-6 GB) dành cho Windows; cách tính nằm ở chú thích đầu file `.env.node*.example`.

**Giữ một cửa sổ Ubuntu mở** suốt lúc chạy thí nghiệm: WSL có thể dừng distro (và các container) khi không còn terminal nào mở (chưa kiểm chứng trên máy thật, sẽ xác nhận khi chạy).

## Kiểm tra

- Trong Ubuntu: `docker ps` thấy `bdwf-datanode`, `bdwf-spark-worker`, `bdwf-monitor` đều `Up`.
- Trình duyệt: NameNode UI `http://laptop-bottb07g.tail61f4d5.ts.net:9870` ghi **3 Live Nodes**; Spark master `http://laptop-bottb07g.tail61f4d5.ts.net:8080` ghi **3 Workers** (đúng cores/memory ở bảng trên).
- Ghi phiên bản máy (trong Ubuntu, thư mục gốc repo; node-3 đổi `node-2` thành `node-3`):

```bash
docker run --rm --network host -v "$PWD:/workspace" -w /workspace -e PYTHONPATH=/workspace/src --entrypoint bash bdwf-node:0.1 infra/scripts/print_versions.sh node-2 tailscale-3-node
```

Gửi file `results/cluster/env/node-2.json` (hoặc `node-3.json`) cho node-1.

## Ingest phần dữ liệu của node (E2/E3)

Node-1 chia file NOAA cho từng node rồi báo bạn `git pull` để có `results/cluster/manifests/ladder_<mức>_node-N.csv` (`<mức>` = mức GB, lớn nhất chứa cả các mức nhỏ). Trong Ubuntu, thư mục gốc repo (node-3 đổi `node-2` thành `node-3`; `<mức>` do node-1 báo):

```bash
docker compose -f infra/compose/worker.yaml --profile tools up -d tools
docker exec -it -w /workspace bdwf-tools python -m bdwf.ingest.ghcnh_ingest --manifest-in results/cluster/manifests/ladder_<mức>_node-2.csv --replication 1 --workers 4 --node node-2 --manifest results/cluster/manifests/ingested_<mức>_node-2.csv
```

Mẫu tên: `ladder_<mức>_node-N.csv` (đầu vào), `ingested_<mức>_node-N.csv` (kết quả, gửi lại node-1). Lệnh chạy lâu; bị ngắt thì chạy lại đúng lệnh đó, file đã có trong HDFS được bỏ qua. Muốn dừng: Ctrl+C **một lần** rồi chờ các file đang dở xong. Báo `ingest khác đang chạy` nghĩa là lần trước còn chạy trong container: chờ nó xong (xem bằng `docker exec bdwf-tools ps aux`).

## KHÔNG được làm

- Không xóa volume `hdfs-dn` (đang giữ dữ liệu HDFS của máy bạn): không `docker compose down -v`, không `docker volume rm`, không `docker system prune --volumes`. Dừng bình thường: `docker compose -f infra/compose/worker.yaml down`.
- Không `hdfs namenode -format` hay bất kỳ lệnh format nào; không chạy `worker.yaml` trên node-1.
- Không bật lại Docker Desktop khi cụm đang chạy. Không đổi cổng, không mở firewall rộng hơn dải Tailscale. Không commit file `.env`.
