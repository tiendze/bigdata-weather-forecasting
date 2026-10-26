# Tài liệu tham khảo

Danh sách nguồn cho đồ án, tổng hợp từ `docs/PRD.md` và `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md`.

**Cách dùng hai cột link:**

- **Cho Claude đọc:** bản Markdown/văn bản thuần (`llms.txt`, trang `.md`, README thô trên GitHub). Nhẹ hơn trang HTML nhiều lần nên tốn ít token hơn. Ghi `—` khi trang không có bản nhẹ.
- **Link chuẩn:** dùng để trích dẫn trong báo cáo và mở bằng trình duyệt.

Tất cả link đã được kiểm tra ngày 2026-10-26. Chỉ những trang trả về Markdown thật (không phải HTML) mới được đưa vào cột "Cho Claude đọc".

| Trang | Có `llms.txt`? |
|---|---|
| Docker Docs | Có: https://docs.docker.com/llms.txt (mỗi trang có bản `.md`) |
| PyTorch Docs | Có: https://docs.pytorch.org/docs/stable/llms.txt (mỗi trang có bản `.md`) |
| Tailscale | Có: https://tailscale.com/llms.txt → https://tailscale.com/docs/llms.txt (thêm `.md` vào cuối URL bài viết) |
| Kaggle | Có: https://www.kaggle.com/llms.txt (chỉ là trang mục lục, các trang docs vẫn là HTML) |
| GitHub | Không dùng `llms.txt` của GitHub (đó là tài liệu về GitHub); thay bằng README thô qua `raw.githubusercontent.com` |
| arXiv, Apache Hadoop/Spark/Parquet/Kafka, Microsoft Learn (WSL), NOAA, pandas, psutil, Max Planck | Không có → dùng link chuẩn |

---

## 1. Bài báo khoa học

### 1.1. Mô hình (Baseline và nền tảng)

| # | Trích dẫn | Vai trò | Cho Claude đọc | Link chuẩn |
|---|---|---|---|---|
| P1 | Liu, Y., Hu, T., Zhang, H., Wu, H., Wang, S., Ma, L., & Long, M. (2024). *iTransformer: Inverted Transformers Are Effective for Time Series Forecasting.* ICLR 2024. | Baseline A | — | https://arxiv.org/abs/2310.06625 |
| P2 | Zeng, A., Chen, M., Zhang, L., & Xu, Q. (2023). *Are Transformers Effective for Time Series Forecasting?* AAAI 2023. | Baseline B (DLinear) | — | https://arxiv.org/abs/2205.13504 |
| P3 | Wu, H., Xu, J., Wang, J., & Long, M. (2021). *Autoformer: Decomposition Transformers with Auto-Correlation for Long-Term Series Forecasting.* NeurIPS 2021. | Nguồn gốc bộ Weather benchmark và giao thức đánh giá | — | https://arxiv.org/abs/2106.13008 |
| P4 | Vaswani, A., et al. (2017). *Attention Is All You Need.* NeurIPS 2017. | Cơ sở lý thuyết Transformer (chương 2) | — | https://arxiv.org/abs/1706.03762 |

Ghi chú: arXiv có bản HTML (`https://arxiv.org/html/<id>`) nhưng rất nặng (iTransformer ~1,7 MB HTML). Khi cần Claude đọc nội dung bài báo, đọc bản PDF (`https://arxiv.org/pdf/<id>`) hoặc README của repo (mục 2) sẽ rẻ hơn.

### 1.2. Nền tảng Big Data (cơ sở lý thuyết chương 2)

| # | Trích dẫn | Vai trò | Link chuẩn |
|---|---|---|---|
| P5 | Dean, J., & Ghemawat, S. (2008). *MapReduce: Simplified Data Processing on Large Clusters.* Communications of the ACM, 51(1). | MapReduce | https://doi.org/10.1145/1327452.1327492 |
| P6 | Shvachko, K., Kuang, H., Radia, S., & Chansler, R. (2010). *The Hadoop Distributed File System.* IEEE MSST 2010. | HDFS | https://doi.org/10.1109/MSST.2010.5496972 |
| P7 | Zaharia, M., et al. (2012). *Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing.* NSDI 2012. | Spark / RDD | https://www.usenix.org/conference/nsdi12/technical-sessions/presentation/zaharia |
| P8 | Armbrust, M., et al. (2018). *Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark.* SIGMOD 2018. | Spark Structured Streaming (X1) | https://doi.org/10.1145/3183713.3190664 |

## 2. Mã nguồn

| # | Repo | Dùng cho | Cho Claude đọc (README thô) | Link chuẩn |
|---|---|---|---|---|
| C1 | thuml/iTransformer (code chính thức) | Tái hiện Baseline A trên Weather | https://raw.githubusercontent.com/thuml/iTransformer/main/README.md | https://github.com/thuml/iTransformer |
| C2 | thuml/Time-Series-Library (TSLib) | DLinear + iTransformer chung data loader/metric | https://raw.githubusercontent.com/thuml/Time-Series-Library/main/README.md | https://github.com/thuml/Time-Series-Library |
| C3 | cure-lab/LTSF-Linear (code chính thức DLinear) | Đối chiếu cài đặt DLinear | https://raw.githubusercontent.com/cure-lab/LTSF-Linear/main/README.md | https://github.com/cure-lab/LTSF-Linear |
| C4 | thuml/Autoformer | Link tải bộ dataset benchmark (có Weather) | https://raw.githubusercontent.com/thuml/Autoformer/main/README.md | https://github.com/thuml/Autoformer |

## 3. Dữ liệu

### 3.1. Weather benchmark

| # | Nguồn | Cho Claude đọc | Link chuẩn |
|---|---|---|---|
| D1 | Trạm khí tượng Max Planck Institute for Biogeochemistry (Jena), nguồn gốc dữ liệu Weather | — | https://www.bgc-jena.mpg.de/wetter/ |
| D2 | Bản đã đóng gói dùng trong paper: theo link dataset trong README của iTransformer/Autoformer (C1, C4) | C1, C4 | — |

### 3.2. NOAA GHCNh

| # | Nguồn | Ghi chú | Link chuẩn |
|---|---|---|---|
| D3 | Trang sản phẩm GHCNh | Giới thiệu, biến, cách truy cập | https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly |
| D4 | Trình duyệt tải hàng loạt (S3) | Thư mục `hourly/access/by-year/<YYYY>/{psv,parquet}/` | https://www.ncei.noaa.gov/oa/global-historical-climatology-network/index.html#hourly/ |
| D5 | API liệt kê file (S3-compatible) | Dùng cho script ingest: `?list-type=2&prefix=hourly/access/by-year/2023/parquet/` | https://www.ncei.noaa.gov/oa/global-historical-climatology-network?list-type=2&prefix=hourly/ |
| D6 | Tài liệu GHCNh (PDF) | Mô tả dataset, QC | https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly/doc/ghcnh_DOCUMENTATION.pdf |
| D7 | Mô tả cột (PDF) | Ý nghĩa 329 cột, mã chất lượng, mã nguồn | https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly/doc/ghcnh-columns.pdf |
| D8 | Danh sách trạm (CSV, ~6,6 MB) | ID, tọa độ, độ cao, quốc gia | https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly/doc/ghcnh-station-list.csv |

Ghi chú cho Claude: D5 trả về XML gọn, rẻ hơn nhiều so với trang D4 (trang D4 là ứng dụng JavaScript, đọc trực tiếp không thấy danh sách file). D6, D7 là PDF; D8 nặng, chỉ nên tải về rồi lọc chứ không đọc toàn bộ.

## 4. Nền tảng Big Data

### 4.1. Apache Hadoop (HDFS, YARN, MapReduce)

| # | Trang | Dùng cho | Link chuẩn |
|---|---|---|---|
| H1 | Trang tài liệu Hadoop (stable) | Mục lục | https://hadoop.apache.org/docs/stable/ |
| H2 | HDFS Architecture | Chương 2; nhân bản, đặt block | https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html |
| H3 | HDFS Users Guide | Vận hành HDFS | https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html |
| H4 | HDFS Commands (`fsck`, `dfsadmin`, `setrep`) | Kiểm tra block phân tán, hệ số nhân bản | https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HDFSCommands.html |
| H5 | Cluster Setup | Cấu hình cụm nhiều node | https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/ClusterSetup.html |
| H6 | YARN Architecture | Nếu chạy MapReduce/Spark trên YARN | https://hadoop.apache.org/docs/stable/hadoop-yarn/hadoop-yarn-site/YARN.html |
| H7 | MapReduce Tutorial | X2 | https://hadoop.apache.org/docs/stable/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html |
| H8 | Hadoop Streaming | X2: viết job MapReduce bằng Python | https://hadoop.apache.org/docs/stable/hadoop-streaming/HadoopStreaming.html |

### 4.2. Apache Spark

| # | Trang | Dùng cho | Link chuẩn |
|---|---|---|---|
| S1 | Spark Documentation (latest) | Mục lục | https://spark.apache.org/docs/latest/ |
| S2 | Cluster Mode Overview | Chương 2: driver, executor, cluster manager | https://spark.apache.org/docs/latest/cluster-overview.html |
| S3 | Spark Standalone Mode | Chế độ chạy cụm mặc định | https://spark.apache.org/docs/latest/spark-standalone.html |
| S4 | Running Spark on YARN | Nếu chuyển sang YARN | https://spark.apache.org/docs/latest/running-on-yarn.html |
| S5 | Spark SQL, DataFrames and Datasets Guide | Pipeline làm sạch | https://spark.apache.org/docs/latest/sql-programming-guide.html |
| S6 | Parquet Files (Spark SQL) | Đọc/ghi Parquet, phân vùng | https://spark.apache.org/docs/latest/sql-data-sources-parquet.html |
| S7 | Apache Arrow in PySpark (pandas UDF, `mapInPandas`) | Dự báo phân tán | https://spark.apache.org/docs/latest/api/python/tutorial/sql/arrow_pandas.html |
| S8 | `DataFrame.mapInPandas` (API) | Dự báo phân tán | https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.mapInPandas.html |
| S9 | Structured Streaming Programming Guide | X1 | https://spark.apache.org/docs/latest/streaming/index.html |
| S10 | Structured Streaming + Kafka Integration | X1 | https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html |
| S11 | Tuning Spark | Bộ nhớ executor, data locality, shuffle | https://spark.apache.org/docs/latest/tuning.html |
| S12 | Configuration | Thông số cụm | https://spark.apache.org/docs/latest/configuration.html |
| S13 | Monitoring and Instrumentation | Event log, Spark UI, đo hiệu năng | https://spark.apache.org/docs/latest/monitoring.html |
| S14 | PySpark API | Tra cứu API Python | https://spark.apache.org/docs/latest/api/python/index.html |

### 4.3. Apache Parquet và Apache Kafka

| # | Trang | Dùng cho | Link chuẩn |
|---|---|---|---|
| F1 | Parquet Documentation | Chương 2; E1 | https://parquet.apache.org/docs/ |
| F2 | Parquet File Format | Lưu trữ dạng cột, row group | https://parquet.apache.org/docs/file-format/ |
| K1 | Kafka Documentation | X1 | https://kafka.apache.org/documentation/ |
| K2 | Kafka Quickstart | X1: dựng broker, topic | https://kafka.apache.org/quickstart |

## 5. Môi trường triển khai

### 5.1. Docker

| # | Trang | Dùng cho | Cho Claude đọc | Link chuẩn |
|---|---|---|---|---|
| DK1 | Docker Docs (mục lục) | — | https://docs.docker.com/llms.txt | https://docs.docker.com/ |
| DK2 | Docker Desktop WSL 2 backend | Chạy Docker trên Windows | https://docs.docker.com/desktop/features/wsl.md | https://docs.docker.com/desktop/features/wsl/ |
| DK3 | Networking overview | Mạng container | https://docs.docker.com/engine/network.md | https://docs.docker.com/engine/network/ |
| DK4 | Host network driver | `network_mode: host` cho Hadoop/Spark | https://docs.docker.com/engine/network/drivers/host.md | https://docs.docker.com/engine/network/drivers/host/ |
| DK5 | Docker Compose | Đóng gói node | https://docs.docker.com/compose.md | https://docs.docker.com/compose/ |
| DK6 | Compose file: services | Viết `compose.yaml` | https://docs.docker.com/reference/compose-file/services.md | https://docs.docker.com/reference/compose-file/services/ |
| DK7 | `docker container stats` | Đo CPU/RAM container | https://docs.docker.com/reference/cli/docker/container/stats.md | https://docs.docker.com/reference/cli/docker/container/stats/ |

### 5.2. WSL (Microsoft Learn)

| # | Trang | Dùng cho | Link chuẩn |
|---|---|---|---|
| W1 | Accessing network applications with WSL (có mirrored mode) | Mạng giữa các node | https://learn.microsoft.com/en-us/windows/wsl/networking |
| W2 | Advanced settings configuration in WSL (`.wslconfig`) | Giới hạn RAM/CPU, bật mirrored networking | https://learn.microsoft.com/en-us/windows/wsl/wsl-config |
| W3 | Get started with Docker remote containers on WSL 2 | Docker + WSL | https://learn.microsoft.com/en-us/windows/wsl/tutorials/wsl-containers |

### 5.3. Tailscale

| # | Trang | Dùng cho | Cho Claude đọc | Link chuẩn |
|---|---|---|---|---|
| T1 | Tailscale Docs (mục lục) | — | https://tailscale.com/docs/llms.txt | https://tailscale.com/docs |
| T2 | What is Tailscale? | Chương 3/4: mô tả mạng cụm | https://tailscale.com/docs/concepts/what-is-tailscale.md | https://tailscale.com/docs/concepts/what-is-tailscale |
| T3 | Tailscale quickstart | Dựng mạng cho 3 máy | https://tailscale.com/docs/how-to/quickstart.md | https://tailscale.com/docs/how-to/quickstart |
| T4 | Install Tailscale on Windows | Cài trên Windows | https://tailscale.com/docs/install/windows.md | https://tailscale.com/docs/install/windows |
| T5 | Install Tailscale on Linux | Phương án dự phòng: cài trong WSL | https://tailscale.com/docs/install/linux.md | https://tailscale.com/docs/install/linux |
| T6 | MagicDNS | Hostname cố định cho các node | https://tailscale.com/docs/features/magicdns.md | https://tailscale.com/docs/features/magicdns |
| T7 | Using Tailscale with your firewall | Mở cổng Hadoop/Spark | https://tailscale.com/docs/integrations/firewalls.md | https://tailscale.com/docs/integrations/firewalls |

### 5.4. Kaggle

| # | Trang | Dùng cho | Cho Claude đọc | Link chuẩn |
|---|---|---|---|---|
| KG1 | Kaggle (mục lục) | — | https://www.kaggle.com/llms.txt | https://www.kaggle.com/ |
| KG2 | Datasets documentation | Đưa `/features/vn_3h/` lên Kaggle | — | https://www.kaggle.com/docs/datasets |
| KG3 | Notebooks documentation | Huấn luyện trên Kaggle | — | https://www.kaggle.com/docs/notebooks |
| KG4 | Efficient GPU usage | Hạn mức và cách dùng GPU | — | https://www.kaggle.com/docs/efficient-gpu-usage |
| KG5 | Kaggle API (CLI) | Tự động upload dataset, tải kết quả | https://raw.githubusercontent.com/Kaggle/kaggle-api/main/README.md | https://github.com/Kaggle/kaggle-api |

## 6. Machine Learning và đo lường

### 6.1. PyTorch

| # | Trang | Dùng cho | Cho Claude đọc | Link chuẩn |
|---|---|---|---|---|
| PT1 | PyTorch Docs (mục lục, ~390 KB) | Tra cứu | https://docs.pytorch.org/docs/stable/llms.txt | https://docs.pytorch.org/docs/stable/ |
| PT2 | `torch.utils.data` | DataLoader tạo cửa sổ trượt | https://docs.pytorch.org/docs/stable/data.md | https://docs.pytorch.org/docs/stable/data.html |
| PT3 | Serialization semantics | Lưu/nạp checkpoint | https://docs.pytorch.org/docs/stable/notes/serialization.md | https://docs.pytorch.org/docs/stable/notes/serialization.html |
| PT4 | `torch.save` | Lưu checkpoint | https://docs.pytorch.org/docs/stable/generated/torch.save.md | https://docs.pytorch.org/docs/stable/generated/torch.save.html |
| PT5 | `torch.export` | Xuất mô hình để nạp trên CPU trong Spark executor | https://docs.pytorch.org/docs/stable/user_guide/torch_compiler/export.md | https://docs.pytorch.org/docs/stable/user_guide/torch_compiler/export.html |
| PT6 | Reproducibility | Cố định seed | https://docs.pytorch.org/docs/stable/notes/randomness.md | https://docs.pytorch.org/docs/stable/notes/randomness.html |
| PT7 | CUDA semantics | Đo bộ nhớ GPU, đồng bộ khi đo thời gian | https://docs.pytorch.org/docs/stable/notes/cuda.md | https://docs.pytorch.org/docs/stable/notes/cuda.html |

Ghi chú: PT1 nặng (~390 KB); khi cần tra một chủ đề, đọc thẳng trang `.md` tương ứng thay vì đọc cả mục lục.

### 6.2. pandas và psutil

| # | Trang | Dùng cho | Link chuẩn |
|---|---|---|---|
| PD1 | pandas documentation | Baseline xử lý một máy (E2) | https://pandas.pydata.org/docs/ |
| PD2 | Scaling to large datasets | Chương 4: giải thích giới hạn RAM của Pandas | https://pandas.pydata.org/docs/user_guide/scale.html |
| PS1 | psutil documentation | Đo CPU/RAM từng node | https://psutil.readthedocs.io/en/latest/ |

## 7. Tài liệu nội bộ của dự án

| Tài liệu | Đường dẫn |
|---|---|
| PRD | `docs/PRD.md` |
| Thiết kế chi tiết | `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` |
| Kiến trúc hệ thống | `docs/architecture.md` |
| Yêu cầu đồ án IE405 | `Yêu cầu đồ án Công nghệ dữ liệu lớn IE405.pdf` (chỉ lưu local, không đưa lên repo) |
