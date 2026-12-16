# Chương 3. Thiết kế và triển khai hệ thống

## 3.1. Kiến trúc tổng thể

Hệ thống có ba tầng chức năng. HDFS nhận dữ liệu và lưu các tập dẫn xuất. Spark đọc dữ liệu từ HDFS, thực hiện biến đổi và dùng checkpoint để suy luận. PyTorch huấn luyện từ tập đã xuất trên môi trường GPU. Sau huấn luyện, checkpoint tương thích CPU được đưa về HDFS để executor dùng cho dự báo theo lô. Luồng Kafka dùng lại mô hình theo trạm và ghi dự báo ra HDFS cùng bản sao cục bộ cho Streamlit. [Kiến trúc đồ án](../docs/architecture.md) · [Bằng chứng kiểm tra checkpoint CPU](../results/models/vietnam/checks/20261109T090332Z_9750cce.json)

```mermaid
flowchart LR
    NOAA["NOAA GHCNh"] --> ING["Ingest theo manifest"]
    ING --> HDFS[("HDFS trên ba DataNode")]
    subgraph CLUSTER["Cụm ba máy qua Tailscale"]
        HDFS
        NN["NameNode trên node-1"] -. "quản lý block" .-> HDFS
        SP["Spark Standalone trên ba worker"]
        SP <--> HDFS
        YARN["YARN và MapReduce cho E8"]
        YARN <--> HDFS
    end
    SP --> EXP["Tập huấn luyện đã xuất"]
    EXP --> GPU["PyTorch trên GPU Kaggle"]
    GPU --> CKPT["Checkpoint TorchScript và cấu hình"]
    CKPT --> HDFS
    SP --> BATCH["Dự báo theo lô"]
    HDFS --> K["Phát lại quan trắc qua Kafka"]
    K --> SS["Structured Streaming trên node-1"]
    CKPT --> SS
    SS --> HDFS
    SS --> DASH["Parquet cục bộ và Streamlit"]
```

*Hình 3.1. System Architecture. Cụm chạy batch và luồng X1 chạy cục bộ trên node-1 là hai đường triển khai trong cùng hệ thống.* [Sơ đồ kiến trúc chi tiết](../docs/architecture.md) · [Cấu hình Kafka và dashboard](../infra/README.md#kafka-cho-streaming-phase-7-x1)

## 3.2. Cụm ba máy và bố cục lưu trữ

Ba laptop chạy Docker Engine trong Ubuntu WSL. Các máy liên lạc qua Tailscale. Node-1 chạy NameNode, Spark Master, Spark Driver, DataNode và Spark Worker. Node-2 và node-3 chạy DataNode và Spark Worker. Spark dùng chế độ Standalone với driver ở node-1. Khi đo E8, node-1 chạy thêm YARN ResourceManager và mỗi máy chạy một NodeManager. Kafka của X1 chạy trên node-1. Các bản ghi môi trường xác nhận Hadoop 3.4.1, Spark 3.5.3, Java 11 và Python 3.10.12 trên cụm. [Môi trường node-1](../results/cluster/env/node-1.json) · [Node-2](../results/cluster/env/node-2.json) · [Node-3](../results/cluster/env/node-3.json) · [Cấu hình triển khai](../infra/README.md)

| Vùng HDFS | Nội dung và cách truy cập |
|---|---|
| `/raw/ghcnh/{psv,parquet}/` | Tệp NOAA nguyên bản theo định dạng và năm. Manifest ghi đường dẫn đích của từng tệp. |
| `/curated/ghcnh/` | Bản ghi đã qua kiểm tra và khử trùng, lưu Parquet theo quốc gia và năm. California có vùng curated riêng. |
| `/features/vn_3h/` | `grid/` phục vụ Spark. `wide_values/`, `wide_mask/` và metadata phục vụ xuất tập cho PyTorch. |
| `/features/global_3h/` | Tập dạng dài cho suy luận với mô hình theo trạm trong E5. |
| `/models/` | Checkpoint TorchScript và cấu hình của từng mô hình và mốc dự báo. |
| `/predictions/` | Kết quả dự báo batch và streaming dưới dạng Parquet, tổ chức theo lượt chạy. |

Đồ án phân công tải các tệp lớn cho từng node, sau đó nạp trực tiếp vào HDFS từ máy được phân công. Dữ liệu thô của thang E2/E3 dùng một bản sao để tiết kiệm ổ đĩa và băng thông. Các block của tập đặc trưng Việt Nam được kiểm tra với hai bản sao. Kiểm chứng vị trí block dùng `fsck` vì manifest mô tả nơi dự kiến ghi và đường dẫn tệp. [Bố cục HDFS, AD-3 và AD-4](../docs/architecture.md) · [Kiểm tra nhân bản và vị trí block](../results/cluster/fsck/) · [Bản ghi 80 GB](../results/cluster/ingest_placement/20261127T072012Z_fda2b08.json)

## 3.3. Pipeline dữ liệu

```mermaid
flowchart TD
    A["NOAA GHCNh theo trạm và năm"] --> B["Tải theo manifest và ghi vùng raw"]
    B --> C["Spark đọc schema và quy thời gian về UTC"]
    C --> D["Lọc chất lượng từng biến và xử lý trùng"]
    D --> E["Parquet curated theo quốc gia và năm"]
    E --> F["Gán quan trắc vào mốc lưới gần nhất"]
    F --> G["Tạo kênh áp suất và sin/cos hướng gió"]
    G --> H["Tạo lưới đầy đủ và chọn trạm đủ độ phủ"]
    H --> I["Lưu mask rồi điền khoảng thiếu ngắn"]
    I --> J["Tính thống kê chuẩn hóa từ quan trắc train"]
    J --> L["Ma trận wide, mask và metadata"]
    J --> R["Grid dạng dài và thống kê chuẩn hóa"]
    L --> P["Export và tạo cửa sổ trong PyTorch"]
    R --> S["Tạo cửa sổ dự báo trong Spark"]
```

*Hình 3.2. Data Processing Pipeline từ dữ liệu NOAA đến tập huấn luyện và đầu vào suy luận.* [Job làm sạch](../src/bdwf/spark/jobs/clean_job.py) · [Mã dựng tập](../src/bdwf/spark/build_dataset.py) · [Mã xuất và kiểm tra tập](../src/bdwf/spark/export.py)

### 3.3.1. Nạp và làm sạch

Mỗi bản ghi tải có metadata để truy nguồn tệp và đối chiếu đường dẫn trên HDFS. Spark đọc dữ liệu thô, xác nhận thời gian và dùng múi giờ UTC. Quy tắc làm sạch chuyển giá trị sang kiểu số, kiểm tra mã chất lượng theo từng biến và chọn bản ghi ưu tiên khi trùng khóa trạm–thời điểm–biến. Nếu một nguồn báo cáo nằm ngoài danh sách ưu tiên, giá trị hợp lệ từ nguồn đó vẫn có thể được giữ khi đó là bản duy nhất. Việc khai báo quy tắc trong YAML giúp đối chiếu kết quả với cấu hình của lần chạy. [Mã ingest theo manifest](../src/bdwf/ingest/ghcnh_ingest.py) · [Cấu hình quy tắc](../config/ghcnh_rules.yaml) · [Diễn giải quy tắc](../docs/notes/ghcnh-rules.md)

### 3.3.2. Tạo lưới, mặt nạ và thống kê chuẩn hóa

Tập Việt Nam dùng lưới 3 giờ. Job chọn giá trị gần mốc lưới trong dung sai 30 phút, rồi tạo đầy đủ các mốc cho từng trạm. Độ phủ trạm được tính từ tỷ lệ mốc có nhiệt độ trước nội suy. Ngưỡng giữ trạm là 80%. Hướng gió được đổi sang sin và cos để biểu diễn tính tuần hoàn. Áp suất mực biển được ưu tiên và altimeter là giá trị dự phòng. [Ánh xạ lên lưới](../src/bdwf/spark/grid.py) · [Tính độ phủ và nội suy](../src/bdwf/spark/fill.py) · [Tạo kênh](../src/bdwf/spark/features.py)

Job nội suy các khoảng thiếu ngắn tối đa hai mốc. Mặt nạ giữ giá trị 0 ở các điểm nội suy và điểm thiếu. Mỗi cặp trạm–kênh có thống kê chuẩn hóa riêng, tính trên quan trắc thật của train. Khi một kênh có độ lệch chuẩn bằng 0 hoặc thiếu dữ liệu, mã lưu độ lệch chuẩn thay thế và cờ tương ứng. Tập Việt Nam đã xuất có 22 trạm, 176 cột, 46.752 mốc và tỷ lệ ô có quan trắc gốc khoảng 95,60%. Bản ghi build không có trạm dùng thống kê dự phòng toàn giai đoạn. [Chuẩn hóa theo trạm và kênh](../src/bdwf/spark/normalize.py) · [Bản ghi build](../results/pipeline/build/20261031T072001Z_112990b.json) · [Bản ghi export](../results/pipeline/export/20261031T090808Z_a898fc2.json)

| Tập | Train | Validation | Test | Bước thời gian |
|---|---|---|---|---:|
| Việt Nam | 2010–2021 | 2022–2023 | 2024–2025 | 3 giờ |
| California X3 | 01/2010–06/2011 | 07/2011–12/2011 | 01/2012–12/2012 | 1 giờ |

X3 truyền các mốc chia riêng cho build job, lưu chúng vào metadata và giới hạn nội suy trong từng tập. Tập Việt Nam dùng kết quả export lịch sử theo cấu hình lưới 3 giờ. Cửa sổ huấn luyện được tạo khi DataLoader đọc ma trận. Cửa sổ được gán vào tập chứa toàn bộ phần đích, còn phần lịch sử có thể lấy từ tập thời gian ngay trước đó. Sau khi chuẩn hóa, các giá trị đầu vào vẫn thiếu được điền bằng 0. [Mốc chia mặc định](../src/bdwf/common/splits.py) · [Quy tắc cắt cửa sổ](../src/bdwf/ml/windows.py) · [Bộ nạp dữ liệu](../src/bdwf/ml/vn_data.py) · [Thiết lập X3](../docs/superpowers/plans/2026-10-26-phase-08-mapreduce-dense-region.md)

## 3.4. Huấn luyện và xuất mô hình

Huấn luyện sử dụng dữ liệu dạng ma trận, mặt nạ và thống kê đã xuất từ pipeline Spark. Lớp bọc của nhóm gọi mô hình gốc iTransformer và DLinear trong Time-Series-Library. Nhóm tự triển khai cách tổ chức mẫu theo trạm hoặc gộp trạm, vòng huấn luyện có mask, đánh giá, embedding vị trí và lớp attention hai trục. Điểm dừng dựa trên sai số validation, còn tập test chỉ dùng để báo cáo. Cấu hình huấn luyện và file kết quả lưu seed, mốc dự báo, danh sách cột và thông tin môi trường để truy lại lượt chạy. [Mã huấn luyện](../src/bdwf/ml/run_vn.py) · [Cấu hình mô hình](../config/vn_models.yaml) · [Nguồn mã của bên thứ ba](../third_party/README.md)

Checkpoint được lưu cùng cấu hình đầu vào, thứ tự kênh, look-back và horizon. Bản TorchScript cho phép tiến trình suy luận nạp mô hình trên CPU. Bản ghi kiểm tra checkpoint bao gồm kiểm tra hình dạng đầu ra, nhiều cửa sổ test và phép đối chiếu với dự báo GPU cho các checkpoint có đủ dữ liệu đối chiếu. [Bản ghi xuất và kiểm tra checkpoint](../results/models/vietnam/checks/20261109T090332Z_9750cce.json)

## 3.5. Dự báo theo lô, theo luồng và giao diện

**Dự báo theo lô.** Spark đọc `grid/`, metadata, thống kê và checkpoint. Cửa sổ được chuẩn bị từ dữ liệu theo trạm, sau đó executor suy luận theo lô và ghi Parquet vào HDFS. Tiến trình lưu thông lượng theo cửa sổ và số dòng dự báo. E5 dùng các mô hình theo trạm A/B để mở rộng tập đầu vào lên quy mô toàn cầu. Đánh giá độ chính xác mô hình Việt Nam sử dụng giao thức riêng trong Chương 4. [Job dự báo Spark](../src/bdwf/spark/jobs/predict_job.py) · [Thiết lập và kết quả E5](../results/benchmarks/E5/summary.csv)

**Dự báo theo luồng.** Producer đọc lưới từ dữ liệu lịch sử, gửi bản tin theo trạm với `sent_at` vào Kafka. Structured Streaming giữ các mốc gần nhất cho mỗi trạm, bỏ bản tin trùng và bản tin có mốc cũ hơn mốc đã xử lý. Job dùng Baseline A để dự báo và gắn `processed_at`. X1 thực thi cục bộ trên node-1. Dashboard Streamlit đọc bản sao Parquet tại máy này, cho phép chọn trạm, so nhiệt độ thực tế với dự báo và xem độ trễ. [Mã job X1](../src/bdwf/streaming/stream_job.py) · [Mã trạng thái](../src/bdwf/streaming/state.py) · [Bản ghi streaming](../results/benchmarks/E7/stream_runs/20261203T082215Z_364c2f4.json) · [Ảnh Streamlit](../results/figures/x1_dashboard.png)

Phần mở rộng E7b dùng cùng producer và Kafka nhưng ghép 22 trạm theo mốc thời gian trong một trạng thái chung để chạy P-V5 cho cả mạng. Trạng thái và offset lưu trong checkpoint, còn kết quả ghi đè theo mã micro-batch, nên khôi phục sau sự cố không tạo dự báo trùng. Vì cả mạng dùng một khóa trạng thái, phần ghép và suy luận chạy trong một task. [Mã job E7b](../src/bdwf/streaming/network_stream_job.py) · [Hướng dẫn E7b](../docs/e7b-stateful-multi-station-streaming.md)

**Đối chứng MapReduce.** Job X2 dùng mapper và reducer viết bằng Python, do Hadoop Streaming chạy trên YARN. Cả MapReduce và Spark nhận cùng danh sách tệp PSV và tạo bảng theo trạm–năm với tổng số bản ghi, số nhiệt độ hợp lệ, tỷ lệ thiếu và nhiệt độ trung bình. Bộ so sánh kiểm tra đầu ra trước khi công bố thời gian E8. [Quy ước E8](../src/bdwf/mapreduce/station_year.py) · [Kết quả E8](../results/benchmarks/E8/summary.csv)

## 3.6. Truy vết và kiểm tra khi vận hành

Mỗi lớp lưu bằng chứng phù hợp với câu hỏi cần kiểm tra. Manifest ghi tệp nào thuộc đầu vào. `fsck` ghi nhận bản sao và nơi lưu block. Spark lưu cấu hình job, đầu ra và số dòng. Bản ghi huấn luyện mô tả dữ liệu, môi trường và kết quả. Khi trình bày benchmark, nhóm ghi rõ chế độ cục bộ hoặc số máy tham gia, nguồn đo và điều kiện mạng của phiên chạy. Các liên kết từ bảng và hình dẫn đến thư mục kết quả tương ứng. [Quy ước ghi kết quả](../results/README.md) · [Bảng truy vết báo cáo](traceability.md)
