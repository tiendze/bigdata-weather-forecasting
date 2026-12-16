# BDWF · Weather Intelligence & Big Data Operations

Dashboard demo IE405 dựng bằng React + Vite. Frontend và bộ đọc API cục bộ dùng chung ứng dụng Vite. Các endpoint đọc dữ liệu, chỉ lắng nghe trên loopback.

## Mở dashboard

Từ gốc repo trên node-1, dùng Node.js 22.12 trở lên và chạy trong Ubuntu WSL. Trong PowerShell, thay `npm` bằng `npm.cmd`. Lần đầu `npm install` tải thư viện frontend. Địa chỉ mặc định là `http://127.0.0.1:5173`.

```bash
cd demo
npm install
npm run dev
```

Để mở bản dự phòng chỉ dùng artifact, chạy `npm run build` rồi `npm run preview`. Vite in địa chỉ truy cập. Build tĩnh chứa bản đồ và bộ dự báo X1 đã ghi, đọc được khi ngắt mạng. Các nút live cần `npm run dev`.

| Chế độ | Nguồn và hành vi |
|---|---|
| **Live** | Cluster đọc JMX NameNode, Spark Master và trạng thái YARN trên node-1. |
| **Historical Data Replay** | Producer thật phát lại quan trắc lịch sử qua Kafka. Dashboard đọc sink Parquet và `progress.jsonl` của job Structured Streaming đã chạy trên node-1. Nút dừng theo dõi chỉ dừng việc đọc dashboard. |
| **Recorded Run Replay** | Cluster hiển thị các bản ghi hạ tầng. X1 phát từng cửa sổ đã ghi theo mốc đích. Chế độ này chỉ đọc artifact. |

## Demo Weather Forecast

Trang **Weather Forecast** chạy TorchScript trên CPU của máy mở Vite. Có thể chạy trên Windows hoặc Ubuntu WSL tại máy trình chiếu. Cần bản xuất Việt Nam tại `data/vn_3h` với `meta.json`, `stats.json`, `wide_values.parquet` và `wide_mask.parquet`. Giữ `coverage.json` để đối chiếu fingerprint với các checkpoint Kaggle có khai báo SHA-256.

Vite mặc định đọc checkpoint từ `checkpoints/` ở gốc repo. Để lưu cấu hình Python trên máy trình chiếu, đặt `BDWF_PYTHON` trong `demo/.env` rồi chạy `npm run dev` như bình thường. Nếu dùng chung checkout giữa Windows và WSL, đặt `BDWF_PYTHON_WINDOWS` trong file này cho đường dẫn tuyệt đối của Python Windows và `BDWF_PYTHON` cho Python bên WSL. Biến `BDWF_PYTHON` đặt trong terminal ưu tiên hơn file. `demo/.env` nằm ngoài Git.

Giải nén `checkpoints.zip` ở gốc repo để các thư mục như `checkpoints/A_h16_l96/`, `checkpoints/B_h16_l96/` và `checkpoints/P_h16_l96/` nằm cùng cấp với P‑V2 đến P‑V5. Giữ `model.ts` và `config.json` cùng thư mục. Nếu dùng vị trí khác, đặt `BDWF_FORECAST_CHECKPOINTS` tới thư mục chứa các checkpoint. Thư mục `checkpoints/` nằm ngoài Git.

Với đầy đủ checkpoint, giao diện cung cấp Main Proposed, Baseline A, Baseline B, P‑V1 và P‑V2 ở các khoảng dự báo 1, 2, 5 và 7 ngày. Đây là tên trình bày: **Main Proposed** là checkpoint `P-V5_*`, **P‑V2** trên giao diện là checkpoint `P-V4_*`. Giao diện ẩn `P-V2_*` và `P-V3_*` gốc. Checkpoint ID trong **Chi tiết dự báo** và bảng kết quả giữ mã gốc. Demo dùng 96 bước đầu vào và bộ đủ 22 trạm. Thư mục mang tiền tố `P_` cung cấp P‑V1. [Bảng kết quả 28 lượt đo](../results/models/vietnam/summary/model_comparison.csv)

Trên máy trình chiếu, chọn Python đã có PyTorch CPU, NumPy, pandas và PyArrow. Nếu máy chưa có môi trường, người chạy demo có thể tạo venv rồi cài các gói bên dưới từ thư mục gốc repo. Bước cài đặt cần Internet và có thể mất vài phút.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install numpy pandas pyarrow
.venv/bin/python -m pip install torch --index-url https://download.pytorch.org/whl/cpu
export BDWF_PYTHON="$PWD/.venv/bin/python"
```

Trong PowerShell, dùng `python -m venv .venv`, `.\.venv\Scripts\python.exe` cho hai lệnh pip và đặt `$env:BDWF_PYTHON = (Resolve-Path '.venv/Scripts/python.exe').Path`. Có thể cấu hình `BDWF_FORECAST_DATA` và `BDWF_FORECAST_METADATA` cho vị trí khác. Chỉ đặt worker đọc checkpoint do nhóm xuất và khởi động lại Vite sau khi đổi bộ file.

Chạy một cửa sổ để đối chiếu đầu vào với quy tắc của [script kiểm checkpoint](../scripts/check_checkpoints.py) từ gốc repo. Lệnh dùng mặc định `data/vn_3h`, `checkpoints/` và metadata NOAA trong `data/`. Có thể truyền `--data`, `--checkpoints` và `--metadata` tương ứng với cấu hình ngoài repo.

```bash
"$BDWF_PYTHON" demo/weather_inference.py --check P-V5 --horizon 16 --station VMI0000VVNB --grid-at 2024-01-06T06:00:00Z
```

Trong PowerShell, dùng `& $env:BDWF_PYTHON` thay cho `"$BDWF_PYTHON"`. JSON in `inputShape`, `outputShape`, `forwardMs` và `parity`. Khi `sameInput` là true, đầu ra chuẩn hóa phải khớp trong dung sai `1e-4`. Khi false, `cutoffCells` cho biết số giá trị nội suy bị loại ở biên thời gian và hai cách tiền xử lý có thể cho kết quả khác nhau.

Sau đó chạy `npm run dev` trong `demo/`. Mở **Ứng dụng → Weather Forecast** rồi bấm **Tạo dự báo** với thiết lập mặc định Nội Bài, Main Proposed (P‑V5), 2 ngày, ngày 06/01/2024 lúc 06:30 UTC. Demo chọn thêm Baseline A khi có checkpoint cùng khoảng dự báo. Có thể đổi hoặc bỏ lựa chọn trong **So sánh mô hình**. Mở **Hiển thị quan trắc thực tế** để đánh giá trên các đích có mask hợp lệ và **Chi tiết dự báo** để xem thời gian CPU, hình tensor và nguồn dữ liệu.

Mốc phát và toàn bộ target phải nằm trong tập test. Backend giữ đủ token khi chạy Proposed, chỉ trích trạm sau forward. Các ô thiếu ở cuối mỗi kênh dùng giá trị trung bình train trong không gian chuẩn hóa nếu điểm neo bên phải nằm sau mốc lưới cuối. Giờ phát mô phỏng chậm hơn mốc lưới cuối 30 phút vì Spark ghép quan trắc trong khoảng ±30 phút quanh mỗi mốc. Horizon được tính theo số ô lưới 3 giờ, theo đúng cấu hình checkpoint. Bộ trạm và mô hình đã được chọn từ dữ liệu lịch sử. Bản xuất không chứa độ trễ truyền quan trắc của từng trạm. Bản preview tĩnh hỗ trợ xem các trang dashboard đã lưu và hiển thị trạng thái cần backend ở Weather Forecast. [Quy tắc ghép mốc lưới](../src/bdwf/spark/grid.py)

## Nguồn dữ liệu và phạm vi chỉ số

- **Overview và bản đồ.** Số liệu HDFS từ [đối chiếu phân bố](../results/cluster/ingest_placement/20261127T072012Z_fda2b08.json). Số trạm và token đến từ `data/vn_3h/meta.json`. Tọa độ trạm được đối chiếu theo mã trong `data/ghcnh-station-list.csv`. Ảnh ISS, bản đồ Natural Earth và logo có trong [nguồn asset](ASSET_CREDITS.md).
- **Cluster.** Dung lượng và DFS Used lấy từ [snapshot toàn cụm ngày 20/11](../results/cluster/env/cluster_hdfs_report_20261120.txt). Phân bố 79,98 GB ngày 27/11 chỉ tính tệp benchmark đã đối chiếu vị trí và kích thước. Mỗi block benchmark có một bản sao. Mở từng laptop để xem dịch vụ theo Compose. Tài nguyên [E3 ngày 29/11](../results/benchmarks/E3/monitor/20261129T110542Z_a5ccab6.json) có chuỗi thời gian của node-2 và số tổng hợp cho cả ba node. Live giữ các mẫu hợp lệ nhận trong phiên theo dõi qua `BDWF_MONITOR_DIR` (mặc định `logs/monitor`). Agent ghi CSV trên từng máy, nên node không có mẫu mới trong thư mục này được đọc CPU/RAM từ JMX của DataNode (cổng 9864). RAM từ JMX gồm cả page cache, RAM từ agent thì không; JMX không có Network I/O. Nếu nguồn mẫu ngừng trả lời, biểu đồ ghi rõ mốc mẫu cuối.
- **Thực nghiệm Batch.** [E5](../results/benchmarks/E5/summary.csv) cung cấp cấu hình Baseline A/B và tham chiếu một tiến trình với cùng mô hình, tập trạm, số cửa sổ, batch size, look-back và horizon. Một tiến trình đọc và ghi Parquet cục bộ. Spark đọc và ghi trên HDFS. [Spark History](../results/benchmarks/E5/history/) cung cấp tổng task và executor cấp ứng dụng. [Cách tạo cửa sổ](../src/bdwf/experiments/e5_predict.py)
- **Streaming.** Bản ghi phát lại lấy từ `logs/stream/stream_p7t3_r1`. Mỗi dự báo trước 3 giờ được nối với quan trắc hợp lệ ở đúng target timestamp. Dashboard phân biệt mốc cuối đầu vào, lúc gửi Kafka, lúc xử lý và mốc đích. Mốc quan trắc và mốc đích thuộc dữ liệu NOAA; giờ gửi/xử lý thuộc đồng hồ của lượt demo thực. [Mã X1](../src/bdwf/streaming/stream_job.py) · [E7](../results/benchmarks/E7/summary.csv)

Tái tạo snapshot bằng `python demo/export_archive.py` từ gốc repo khi đã có PyArrow, metadata Việt Nam, grid và sink X1. Tập dự báo chi tiết nằm ở một asset riêng và được tải khi mở Streaming.

## Chạy một lượt thật trên node-1

### Batch nhỏ, theo dõi Spark Application UI

Điều kiện đầu vào: cụm đã chạy, checkpoint `A_h8_l96` và `/features/vn_3h` trên HDFS, `dist/bdwf.zip` đã đóng gói. Chạy các lệnh dưới đây ở gốc repo trong Ubuntu WSL trên node-1. Job xử lý 6 trạm × tối đa 12 cửa sổ theo cấu hình hiện có và ghi vào đường dẫn HDFS mới. Mở Spark Application UI tại `http://localhost:4040` trên node-1 trong khi chạy. Nếu cổng 4040 đã được dùng, xem cổng Spark thông báo trong log. Lượt demo này dùng dữ liệu Việt Nam. E5 dùng tập toàn cầu.

```bash
batch_run="dashboard_batch_$(date -u +%Y%m%dT%H%M%SZ)"
docker exec -w /workspace bdwf-tools spark-submit \
  --py-files dist/bdwf.zip src/bdwf/spark/jobs/predict_job.py \
  --features hdfs:///features/vn_3h --model hdfs:///models/A_h8_l96 \
  --out "hdfs:///predictions/${batch_run}" --stations 6 --last-n 12
```

Đầu ra cần kiểm tra là App/Job ID trong Spark Application UI và đường dẫn Parquet từ job.

### Theo dõi phát lại lịch sử qua Kafka

Trên node-1, trước buổi demo bật Kafka và chuẩn bị topic `observations` theo [hướng dẫn hạ tầng](../infra/README.md#kafka-cho-streaming-phase-7-x1). Dùng phiên Python có PyArrow cho tiến trình Vite. Chạy job trước producer. Ba terminal làm việc trong gốc repo, dùng chung giá trị `demo_stream_1`. Chọn tên mới mỗi lượt để tách checkpoint/HDFS output. Tốc độ `3600` dùng một mốc lưới 3 giờ mỗi 3 giây, sau khi producer gửi dữ liệu warm-up.

```bash
# Terminal 1 · Ubuntu WSL trên node-1
docker exec -w /workspace bdwf-tools spark-submit --master 'local[4]' \
  --py-files dist/bdwf.zip src/bdwf/streaming/stream_job.py run \
  --bootstrap localhost:9092 --topic observations \
  --features hdfs:///features/vn_3h --model hdfs:///models/A_h8_l96 \
  --out hdfs:///predictions/demo_stream_1 --idle-stop 90

# Terminal 2 · cùng node, sau khi job ghi started.json
docker exec -w /workspace bdwf-tools python -m bdwf.streaming.producer \
  --grid data/vn_3h_grid --bootstrap localhost:9092 --topic observations \
  --start '2024-01-06 00:00' --end '2024-01-08 00:00' --speedup 3600

# Terminal 3 · Ubuntu WSL, hoặc đặt biến tương đương trong PowerShell
export BDWF_STREAM_RUN=logs/stream/demo_stream_1
cd demo
npm run dev
```

Để phát lại bằng Main Proposed trên toàn mạng 22 trạm (E7b), thay lệnh ở Terminal 1 và 2 theo [hướng dẫn E7b](../docs/e7b-stateful-multi-station-streaming.md#dashboard).

Chọn **Dự báo theo luồng → Kafka Replay**. Terminal producer in số bản tin. Mở **Hiệu năng và nhật ký** để xem micro-batch khi job đã ghi bản sao sink trong `logs/stream/demo_stream_1/predictions`. Có thể chỉ định `BDWF_PYTHON` nếu Node cần gọi một môi trường Python khác. Khi chỉ có tệp Parquet thu được từ node-1, bản sao đó được đọc đúng theo thời điểm ghi, không báo rằng job vẫn đang chạy.

## Kịch bản chiếu 3 phút

| Thời lượng | Thao tác |
|---:|---|
| 15 giây | Tổng quan. Chỉ sơ đồ kiến trúc, phân biệt 80 GB benchmark với tập dự báo Việt Nam rồi chọn Bắt đầu demo. |
| 30 giây | Cụm máy. Xem ba node và phân bố 14.771 tệp. Có thể mở chi tiết một node hoặc menu Hạ tầng. |
| 45 giây | Dự báo theo lô. Chọn A, 100 trạm và 3 node, phát bản ghi rồi đối chiếu thông lượng. Nếu đã chạy job thật, chuyển Theo dõi live. |
| 90 giây | Dự báo theo luồng. Chọn marker trạm, phát, đổi biến và hover biểu đồ để đọc mốc đích và lead time. Có thể mở Hiệu năng và nhật ký ở cuối trang. Chuyển sang Kafka Replay khi sink thật đã được chuẩn bị. |

Các link cổng Hadoop/Spark mở theo localhost của thiết bị trình chiếu. Khi cụm không sẵn sàng, chọn Recorded Run Replay bằng nút chuyển chế độ.
