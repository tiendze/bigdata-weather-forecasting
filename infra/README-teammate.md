# Dựng node-2 / node-3 của cụm (hướng dẫn cho teammate)

Máy của bạn chạy 3 container: DataNode (lưu dữ liệu HDFS), Spark Worker (tính toán), monitor (đo CPU/RAM). NameNode và Spark master ở node-1. Mỗi bước dưới đây chạy trong PowerShell, ở thư mục gốc repo.

1. **Tailscale.** Cài Tailscale, đăng nhập vào tailnet `tail61f4d5.ts.net` (link mời do node-1 gửi). Kiểm tra `tailscale status` thấy node-1.
2. **Docker Desktop** (WSL2) với *Settings → Resources → Network → Enable host networking* đã bật, rồi khởi động lại Docker Desktop.
3. **`.wslconfig`**: tạo `%UserProfile%\.wslconfig` (mẫu `infra/wslconfig.example`, giá trị theo bảng dưới), rồi `wsl --shutdown` và mở lại Docker Desktop.
4. **Kiểm tra máy**: `powershell -File infra/scripts/setup-node.ps1` (không sửa gì, báo PASS/FAIL).
5. **Mở cổng** (PowerShell quyền Administrator): `powershell -File infra/scripts/open-firewall.ps1`. Chỉ mở cho dải Tailscale.
6. **Lấy repo và image.** Repo chưa push lên GitHub, nên nhận file `bdwf.bundle` từ node-1 (gửi bằng `tailscale file cp` hoặc USB) rồi: `git clone -b phase-05-cluster-3-nodes bdwf.bundle bigdata-weather-forecasting` (cần cả `infra/` và `src/`). Nếu sau này nhóm push nhánh này lên GitHub thì dùng `git clone`/`git pull` từ đó. Image: nhận file `bdwf-node_0.1.tar` từ node-1 rồi `docker load -i bdwf-node_0.1.tar` (hoặc tự build: `docker build -t bdwf-node:0.1 -f infra/docker/Dockerfile infra/docker`, có thể mất hàng giờ).
7. **Cấu hình**: `Copy-Item infra/compose/.env.node2.example infra/compose/.env` (node-3 thì `.env.node3.example`). Mở `.env` xem hostname/IP có khớp `tailscale status` không.
8. **Chạy**, sau khi node-1 báo đã lên: `docker compose -f infra/compose/worker.yaml up -d`

| Máy | RAM | `.wslconfig` memory / processors | Worker memory / cores |
|---|---|---|---|
| node-2 (Ryzen 5 7535HS) | 16 GB | 11GB / 10 | 6g / 8 |
| node-3 (i7-13650HX) | 24 GB | 18GB / 16 | 12g / 12 |

Phần RAM còn lại (5-6 GB) dành cho Windows; cách tính nằm trong chú thích đầu file `.env.node*.example`.

## Kiểm tra

- `docker ps` thấy `bdwf-datanode`, `bdwf-spark-worker`, `bdwf-monitor` đều `Up`.
- Từ trình duyệt: NameNode UI `http://laptop-bottb07g.tail61f4d5.ts.net:9870` ghi **3 Live Nodes**; Spark master `http://laptop-bottb07g.tail61f4d5.ts.net:8080` ghi **3 Workers** (mỗi worker đúng cores/memory ở bảng trên).
- Ghi phiên bản máy (đổi `node-2` thành `node-3` nếu cần), lệnh dùng container tạm, không cần container tools:

```powershell
docker run --rm --network host -v "${PWD}:/workspace" -w /workspace -e PYTHONPATH=/workspace/src --entrypoint bash bdwf-node:0.1 infra/scripts/print_versions.sh node-2 tailscale-3-node
```

Gửi file `results/env/node-2.json` (hoặc `node-3.json`) cho node-1.

## KHÔNG được làm

- Không xóa volume `hdfs-dn` (đang giữ dữ liệu HDFS của máy bạn): không `docker compose down -v`, không `docker volume rm`, không `docker system prune --volumes`. Dừng bình thường: `docker compose -f infra/compose/worker.yaml down`.
- Không `hdfs namenode -format` hay bất kỳ lệnh format nào; không chạy `worker.yaml` trên node-1.
- Không đổi cổng, không mở firewall rộng hơn dải Tailscale. Không commit file `.env`.
