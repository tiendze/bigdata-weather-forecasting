# Project summary — Hệ thống dự báo thời tiết trên dữ liệu lớn

> Bản đọc nhanh bằng tiếng Việt, dành cho người mới tìm hiểu đồ án. Cập nhật ngày 11/12/2026 với kết quả dự báo trên tập Việt Nam, benchmark E8 trên cụm ba máy và kết quả thí nghiệm California. Bổ sung E7b ngày 16/12/2026.

## 1. Project này làm gì?

Đây là đồ án cuối kỳ môn **Công nghệ Dữ liệu lớn (IE405)**. Nhóm xây một pipeline lấy dữ liệu quan trắc khí tượng, lưu trữ bằng Hadoop HDFS, xử lý bằng Apache Spark, rồi dùng mô hình học sâu để dự báo thời tiết tại các trạm Việt Nam.

Ví dụ: đưa cho mô hình chuỗi nhiệt độ, độ ẩm, áp suất, gió… của **12 ngày vừa qua**, mô hình trả về chuỗi dự báo **1, 2, 5 hoặc 7 ngày tiếp theo**, mỗi điểm cách nhau 3 giờ. Đây là dự báo các đại lượng đo tại trạm; các kênh hiện tại không có lượng mưa.

Đồ án cần chứng minh hai điều: mô hình dự báo có chất lượng như thế nào, và hệ thống lưu trữ/xử lý hoạt động ra sao khi dữ liệu lớn và được phân tán trên nhiều máy. Vì vậy, ngoài độ chính xác còn phải đo thời gian, bộ nhớ và tốc độ xử lý (G1–G6 trong [PRD](PRD.md)).

## 2. Luồng hoạt động

```mermaid
flowchart TD
    A[NOAA GHCNh: dữ liệu quan trắc] --> B[Ingest: tải và ghi vào HDFS]
    B --> C[Spark: làm sạch, lọc chất lượng, xử lý trùng]
    C --> D[Tập Việt Nam: lưới 3 giờ, đặc trưng và mask]
    D --> E[Export tập nhỏ phục vụ huấn luyện]
    E --> F[PyTorch: train A, B và Proposed trên GPU]
    F --> G[Checkpoint chạy được trên CPU]
    F --> H[Bảng độ chính xác, chi phí và biểu đồ]
    G --> I[Spark: dự báo theo lô trên cụm]
```

| Thành phần | Vai trò dễ hiểu | Phần tương ứng trong repo |
|---|---|---|
| HDFS | Lưu dữ liệu thô và dữ liệu đã xử lý trên các DataNode | `infra/`, `src/bdwf/ingest/hdfs.py` |
| Ingest | Tải dữ liệu NOAA, ghi manifest để theo dõi và hỗ trợ chạy lại | `src/bdwf/ingest/` |
| Spark | Làm sạch, tạo chuỗi thời gian và chạy dự báo theo lô | `src/bdwf/spark/` |
| PyTorch | Học quy luật từ dữ liệu quá khứ và tạo mô hình dự báo | `src/bdwf/ml/` |
| Kafka và Structured Streaming | Phát lại quan trắc và cập nhật dự báo theo luồng | `src/bdwf/streaming/` |
| YARN và Hadoop Streaming | Phân việc MapReduce cho cụm để so sánh với Spark trong E8 | `infra/compose/`, `src/bdwf/mapreduce/` |
| Experiments | Tổng hợp kết quả, so sánh mô hình và vẽ biểu đồ | `src/bdwf/experiments/`, `results/` |

**Huấn luyện chạy ngoài cụm bằng PyTorch.** Cụm ba laptop dùng Docker trong WSL2 và kết nối qua Tailscale. Spark Standalone chạy các job dữ liệu và dự báo theo lô. YARN quản lý các job MapReduce của E8. [Hướng dẫn hạ tầng](../infra/README.md)

## 3. Dữ liệu được biến đổi như thế nào?

Nguồn chính là **NOAA GHCNh**, hỗ trợ định dạng PSV và Parquet. Tập Việt Nam được xây cho giai đoạn **2010–2025**.

Pipeline chính gồm:

1. **Tải dữ liệu:** chọn năm, quốc gia và định dạng; đưa vào vùng `/raw/ghcnh/` trên HDFS.
2. **Làm sạch:** đọc mã chất lượng, giá trị thiếu và quy tắc lựa chọn bản ghi trong [ghcnh_rules.yaml](../config/ghcnh_rules.yaml); tạo bảng `/curated/ghcnh/`.
3. **Đưa về lưới 3 giờ:** đồng bộ các trạm về cùng trục thời gian, lọc trạm đạt độ phủ tối thiểu 80%.
4. **Tạo đặc trưng:** nhiệt độ, nhiệt độ điểm sương, độ ẩm tương đối, áp suất, tốc độ gió, sin hướng gió, cos hướng gió và tầm nhìn — tổng cộng **8 kênh/trạm**. Áp suất dùng số đo mực biển, thiếu thì lấy altimeter dự phòng.
5. **Xử lý thiếu:** chỉ nội suy khoảng thiếu ngắn tối đa 2 mốc; khoảng dài được biểu diễn bằng mask. Mask cho biết điểm nào đủ điều kiện dùng để tính loss/metric, tránh coi giá trị điền vào là quan trắc thật.
6. **Chuẩn hóa và xuất dữ liệu:** tính thống kê z-score trên train; xuất giá trị, mask, thống kê và metadata. Đầu vào còn thiếu dài được điền 0 sau chuẩn hóa khi nạp vào PyTorch.

Hướng gió được đổi sang sin/cos vì góc 359° và 1° thực tế rất gần nhau. Tập Việt Nam giữ bước 3 giờ. Thử nghiệm California tạo lưới 1 giờ trực tiếp từ dữ liệu quan trắc đã làm sạch.

Kết quả build đã lưu ghi nhận **22 trạm**, **46.752 mốc thời gian**, tương ứng **176 cột đặc trưng** khi gộp trạm. Dạng dài có **1.028.544 dòng trạm × thời điểm**. Đây là lưới đầu ra có cả vị trí thiếu, không phải số quan trắc thật đầy đủ.

Nguồn: [build_dataset.py](../src/bdwf/spark/build_dataset.py), [features.py](../src/bdwf/spark/features.py), [kết quả build](../results/pipeline/build/20261031T072001Z_112990b.json).

### Bộ dữ liệu 80 GB trên cụm ba máy

Mức benchmark **80 GB** dùng **14.771 tệp PSV** chứa quan trắc thời tiết **năm 2023**, mỗi tệp ứng với một trạm trong năm đó. Nhóm lấy các tệp theo thứ tự mã trạm từ danh sách trạm toàn cầu của NOAA GHCNh đến sát mốc 80 GB. Vì vậy, độ phủ địa lý không đều và tập benchmark này không có trạm Việt Nam. [Nguồn NOAA](https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly) · [Tổng hợp danh sách tệp](../results/cluster/manifests/ladder_summary.json)

Script phân công từng tệp cho một máy để tổng dung lượng gần với tỷ lệ ổ trống **44 : 56 : 27**. Mỗi máy tải phần được giao và ghi vào HDFS tại `/raw/ghcnh/psv/year=2023` với hệ số nhân bản **1**. [Script phân công tệp](../src/bdwf/ingest/plan_ladder.py)

| Máy | Số tệp benchmark | Dung lượng |
|---|---:|---:|
| `node-1` | 5.057 | 27,71 GB |
| `node-2` | 6.585 | 35,27 GB |
| `node-3` | 3.129 | 17,00 GB |
| **Tổng** | **14.771** | **79,98 GB** |

Kết quả `hdfs fsck` ngày 27/11/2026 xác nhận cả 14.771 tệp đều nằm đúng máy được giao. `hdfs dfs -du` ghi nhận **80,13 GB** cho cả thư mục vì `node-1` còn giữ **33 tệp trạm Việt Nam năm 2023** đã nạp trước đó. [Kết quả kiểm tra HDFS](../results/cluster/ingest_placement/20261127T072012Z_fda2b08.json)

### California lưới 1 giờ cho thử nghiệm X3

Nhóm đã làm sạch **3.968 tệp Parquet** của California giai đoạn 2010–2025, thu được khoảng **39,36 triệu dòng**. Ở ngưỡng độ phủ 80%, báo cáo lưới 1 giờ ghi nhận **23 trạm (184 token)** cho toàn bộ giai đoạn. **2010–2012** là khoảng dài nhất đạt mục tiêu ít nhất 63 trạm, với **66 trạm (528 token)**. [Bản ghi làm sạch](../results/pipeline/clean/20261207T101347Z_e9bc5ee.json) · [Báo cáo độ phủ](../results/benchmarks/X3/annual_coverage_1h.json)

Task 5 dùng khoảng **2010–2012**, với train từ **01/2010 đến 06/2011**, validation từ **07/2011 đến 12/2011** và test trong **cả năm 2012** để đánh giá đủ bốn mùa. Job Spark tính chuẩn hóa trên train, nội suy riêng trong mỗi tập và lưu mốc chia trong `meta.json` để PyTorch chọn cửa sổ dự báo. [Job dựng tập](../src/bdwf/spark/jobs/build_job.py) · [CLI X3](../src/bdwf/experiments/x3_scaling.py) · [Notebook Kaggle](../notebooks/kaggle_x3_scaling.ipynb)

Đã dựng và xuất tập **26.304 mốc giờ, 66 trạm và 528 token**. Bản ghi ngày 10/12/2026 xác nhận export đạt kiểm tra, với **78,25%** ô có quan trắc gốc. [Bản ghi export](../results/pipeline/export/20261210T161136Z_18ed638.json)

## 4. Các baseline và biến thể Proposed

| Tên | Mô hình | Một mẫu đầu vào | Ý tưởng |
|---|---|---|---|
| Climatology | Trung bình lịch sử | Trạm, kênh và mốc cần dự báo | Tra trung bình quan trắc thật cùng tháng và giờ UTC trong tập train |
| Baseline A | iTransformer | Chuỗi 8 kênh của một trạm | Học quan hệ giữa các biến trong trạm |
| Baseline B | DLinear | Chuỗi 8 kênh của một trạm | Mốc so sánh đơn giản, ít tham số và chi phí thấp |
| P-V1 | iTransformer gộp trạm | 22 trạm × 8 biến = 176 token | Attention toàn bộ giữa các token |
| P-V2 | P-V1 với thông tin vị trí | 176 token | Thêm embedding từ vĩ độ, kinh độ và độ cao |
| P-V3 | P-V1 với bias khoảng cách | 176 token | Học độ lệch điểm attention theo khoảng cách giữa trạm |
| P-V4 | Station–Variable Factorized iTransformer | 176 token | Tách attention theo biến và theo trạm |
| P-V5 | P-V4 với thông tin vị trí | 176 token | Cộng embedding vị trí của P-V2 trước encoder factorized |

**A và B dùng chung một mô hình trên các mẫu của nhiều trạm**, mỗi mẫu chỉ chứa một trạm; không phải huấn luyện một mạng riêng cho từng trạm. P nhận toàn bộ các trạm trong cùng một mẫu.

Với iTransformer, token biểu diễn một chuỗi biến. Ở P, token là một cặp **trạm × biến**: chẳng hạn nhiệt độ trạm X và áp suất trạm Y là hai token. Giả thuyết là thông tin giữa các trạm có thể hỗ trợ dự báo.

Các bản Proposed nhận cùng bố cục đầu vào. Các phần mở rộng thay đổi cách mô hình dùng thông tin giữa các token.

- **P-V2 (`position`)** biến đổi vĩ độ, kinh độ và độ cao thành một vector rồi cộng vào biểu diễn của từng token. Các biến cùng trạm nhận cùng thông tin vị trí.
- **P-V3 (`distance`)** chia khoảng cách giữa hai trạm thành các nhóm rồi học điểm cộng hoặc trừ vào attention cho từng nhóm. Mô hình có thể học mức độ chú ý tới các trạm gần và xa.
- **P-V4 (`--factorized`)** cho các biến trong một trạm trao đổi thông tin trước, rồi cho cùng một biến trao đổi giữa các trạm. Hai lượt dùng chung bộ chiếu attention trong mỗi lớp encoder, nên số tham số bằng P-V1 ở cùng horizon.
- **P-V5 (`--factorized --spatial position`)** gắn embedding của P-V2 trước hai lượt attention của P-V4. Lớp chiếu thêm 2.048 tham số với `d_model=512`. Nhóm đã đo đủ bốn horizon trong phiên so sánh với P-V4 trên Kaggle. [CLI P-V5](../src/bdwf/ml/run_vn.py) · [Notebook Kaggle](../notebooks/kaggle_vn_factorized.ipynb) · [Kết quả P-V4/P-V5](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/summary.csv)

Kiến trúc gốc iTransformer/DLinear lấy từ `third_party/Time-Series-Library`. Nhóm viết lớp bọc, bộ nạp dữ liệu Việt Nam, cách xử lý mask, vòng huấn luyện và đánh giá, cùng các phần mở rộng Proposed. [Mã mô hình](../src/bdwf/ml/models.py) · [P-V2 và P-V3](../src/bdwf/ml/spatial_models.py) · [P-V4](../src/bdwf/ml/factorized_models.py)

## 5. Cách huấn luyện và đánh giá

Các mô hình trên tập Việt Nam dùng cùng cách chia thời gian để so sánh công bằng:

| Tập | Giai đoạn | Mục đích |
|---|---|---|
| Train | 2010–2021 | Học trọng số, tính thống kê chuẩn hóa |
| Validation | 2022–2023 | Chọn checkpoint tốt và dừng sớm |
| Test | 2024–2025 | Đánh giá trên dữ liệu tương lai chưa dùng để học |

Look-back mặc định **96 mốc = 12 ngày**. Horizon **8/16/40/56 mốc = 1/2/5/7 ngày**. Một lần dự báo trả về cả chuỗi horizon, chứ không chỉ giá trị ở ngày cuối.

Repo báo MSE/MAE trên dữ liệu chuẩn hóa và MAE/RMSE theo đơn vị vật lý. Sai số càng thấp càng tốt. Các mô hình được chấm trên cùng tập điểm đích có mask hợp lệ. Chỉ số tổng hợp qua nhiều kênh không thể đọc trực tiếp thành “sai bao nhiêu độ C”; cần xem cột metric riêng của nhiệt độ.

## 6. Kết quả hiện có nói gì?

### Độ chính xác trên tập Việt Nam

**Báo cáo chính** chỉ dùng Baseline A (iTransformer), Baseline B (DLinear), P-V1, P-V4 và P-V5 trong phần so sánh mô hình dự báo trên tập Việt Nam.

Bảy mô hình dùng 22 trạm, look-back 96 và seed `2021`. Cả 28 lượt chuẩn khớp commit tập xuất và số điểm chấm tại từng mốc. Bảng dùng kết quả lịch sử cho A, B, P-V2 và P-V3, kết quả P-V1 từ phiên ghép cặp P-V1/P-V4, và kết quả P-V4, P-V5 từ phiên ghép cặp mới nhất. Hai phiên ghép cặp có cùng SHA-256 dữ liệu. Mỗi dòng trong CSV dẫn đến cặp JSON độ chính xác và chi phí. [Bảng đủ 28 lượt](../results/models/vietnam/summary/model_comparison.csv) · [Kết quả P-V2/P-V3](../results/models/vietnam/spatial/comparison.csv)

Climatology dùng quan trắc thật giai đoạn **2010–2021**. Khi thiếu dữ liệu ở một tháng và giờ, phương pháp dùng trung bình cùng giờ qua các tháng, rồi dùng trung bình toàn tập train của cột trạm và kênh nếu cần. Kết quả trên tập test **2024–2025** khớp với P-V5 về commit tập xuất, thứ tự 22 trạm, các khoảng chia và số điểm chấm theo từng biến ở mỗi mốc. [Mã Climatology](../src/bdwf/ml/climatology.py) · [Bản ghi đối chiếu](../results/models/vietnam/climatology/20261215T172805Z_f8ea18d.json)

**MSE chuẩn hóa trên 8 biến**

| Phương pháp | 1 ngày | 2 ngày | 5 ngày | 7 ngày |
|---|---:|---:|---:|---:|
| Climatology | 0,615957 | 0,615833 | 0,616083 | 0,616356 |
| Baseline A | 0,412446 | 0,479453 | 0,572172 | 0,594069 |
| Baseline B | 0,448344 | 0,503930 | 0,574320 | 0,593239 |
| P-V1 | 0,412811 | 0,472662 | 0,563099 | 0,590846 |
| P-V2 | 0,410494 | 0,469580 | 0,563072 | 0,585586 |
| P-V3 | 0,411392 | 0,471686 | 0,562802 | 0,590712 |
| P-V4 | 0,410165 | 0,470012 | 0,564712 | 0,585765 |
| P-V5 | **0,405587** | **0,465234** | **0,560935** | **0,583290** |

**RMSE nhiệt độ (°C)**

| Phương pháp | 1 ngày | 2 ngày | 5 ngày | 7 ngày |
|---|---:|---:|---:|---:|
| Climatology | 2,554 | 2,552 | 2,551 | 2,551 |
| Baseline A | 1,541 | 1,893 | 2,352 | 2,460 |
| Baseline B | 1,761 | 2,044 | 2,405 | 2,501 |
| P-V1 | 1,533 | 1,833 | 2,303 | 2,436 |
| P-V2 | 1,523 | 1,821 | **2,291** | **2,401** |
| P-V3 | 1,527 | 1,830 | 2,302 | 2,436 |
| P-V4 | 1,538 | 1,829 | 2,315 | 2,418 |
| P-V5 | **1,506** | **1,803** | 2,300 | 2,407 |

P-V5 có MSE thấp nhất ở cả bốn mốc. RMSE nhiệt độ thấp nhất thuộc về P-V5 ở mốc 1–2 ngày và P-V2 ở mốc 5–7 ngày. Trong phiên ghép cặp, P-V5 giảm MSE **0,42–1,12%** và giảm RMSE nhiệt độ **0,010–0,032 °C** so với P-V4. Các mức chênh lệch này được quan sát với một seed. [Phiên P-V4/P-V5](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/summary.csv)

So với Climatology, P-V5 giảm MSE chuẩn hóa **34,15%**, **24,45%**, **8,95%** và **5,36%** lần lượt ở mốc **1, 2, 5 và 7 ngày**. Ở cùng bốn mốc, RMSE nhiệt độ giảm lần lượt **41,03%**, **29,36%**, **9,85%** và **5,64%**. [Bản ghi Climatology](../results/models/vietnam/climatology/20261215T172805Z_f8ea18d.json) · [Bảng kết quả P-V5](../results/models/vietnam/summary/model_comparison.csv)

### Chi phí của P-V4 và P-V5 trên Tesla T4

So với P-V1 cùng phiên và cùng cỡ batch, P-V4 giữ số tham số bằng nhau tại từng mốc. Thời gian vòng huấn luyện tăng từ khoảng **88 lên 125 giây/epoch**, bộ nhớ GPU đỉnh tăng **14–21 MiB**, và thông lượng dự báo theo cửa sổ toàn mạng giảm **30–31%**. Đây là đánh đổi quan sát được trên tập Việt Nam **176 token**. [Bản ghi độ chính xác và chi phí P-V1/P-V4](../results/models/vietnam/factorized/sessions/8a94f61cc157485e8300a165817e94c4/summary.csv)

So với P-V4 trong phiên tiếp theo, P-V5 thêm **2.048 tham số**. Chênh lệch tuyệt đối dưới **0,72 giây/epoch**, **0,56 MiB VRAM đỉnh** và **0,69% thông lượng dự báo** ở cả bốn mốc. Ở mốc 1 ngày, P-V5 chạy 10 epoch và P-V4 chạy 9 epoch. [Chi phí P-V4/P-V5](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/summary.csv)

E6 đối chiếu A, B và bốn biến thể P-V1, P-V2, P-V4, P-V5. So với P-V2 trong bảng tổng hợp, P-V5 giảm MSE chuẩn hóa **0,38–1,20%** qua bốn mốc dự báo, kèm thông lượng thấp hơn khoảng **31–32%**. Các số này lấy từ nhiều phiên Kaggle với cùng seed. [Bảng E6](../results/models/vietnam/summary/e6_tradeoff.csv) · [MSE theo thời gian huấn luyện](../results/figures/e6_mse_vs_train_time.png) · [MSE theo thông lượng dự báo](../results/figures/e6_mse_vs_throughput.png)

Ngoài dữ liệu Việt Nam, repo có nhánh **tái hiện Weather benchmark** để kiểm tra việc sử dụng mô hình so với paper. Các lần chạy này có bảng đối chiếu riêng tại [weather/comparison.md](../results/models/weather/comparison.md); không trộn số của Weather benchmark với tập Việt Nam vì dữ liệu và giao thức khác nhau.

### E5b trên cụm ba máy

E5b mở rộng E5 với Main Proposed P‑V5 trên 5.841 cửa sổ test của mạng 22 trạm Việt Nam. Spark chia theo cửa sổ thời gian và giữ đủ 176 token trong mỗi mẫu. Thiết lập đối chiếu Single Python với Spark 1–3 worker, đo thời gian và thông lượng theo cửa sổ mạng, rồi kiểm tra toàn bộ đầu ra. Phiên đo chạy ngày 15/12/2026 (UTC), mỗi cấu hình ba lượt. [Hướng dẫn E5b](e5b-distributed-multi-station-inference.md)

| Cấu hình | Thời gian (giây) | Cửa sổ mạng/giây | Speedup so với Single Python |
|---|---:|---:|---:|
| [Single Python](../results/benchmarks/E5b/20261215T161050Z_f8ea18d.json) | 118,9 ± 2,2 | 49,2 | 1,000× |
| [Spark 1 worker](../results/benchmarks/E5b/20261215T170505Z_f8ea18d.json) | 343,9 ± 76,9 | 17,5 | 0,346× |
| [Spark 2 worker](../results/benchmarks/E5b/20261215T172102Z_f8ea18d.json) | 179,8 ± 32,6 | 33,3 | 0,661× |
| [Spark 3 worker](../results/benchmarks/E5b/20261215T173249Z_f8ea18d.json) | 80,6 ± 22,1 | 75,8 | 1,475× |

Bảng ghi thời gian trung bình ± độ lệch chuẩn của ba lượt, gồm cả lượt đầu có chi phí nạp hoặc phân phối mô hình. Chỉ cấu hình 3 worker nhanh hơn Single Python, ở cả ba lượt. Độ lệch dự báo lớn nhất giữa Spark và Single Python là **2,9 × 10⁻⁶** trên giá trị z-score, dưới dung sai 10⁻⁴.

Single Python đọc ổ cục bộ, còn Spark đọc HDFS với dữ liệu nhân bản 1. Số task không có dữ liệu tại chỗ giảm từ **21/48** mỗi lượt với 1 worker xuống **13/48** với 2 worker và **1–3/48** với 3 worker. Vì vậy mức tăng tốc giữa các cấu hình Spark phản ánh cả vị trí dữ liệu lẫn số worker. Thời gian task đọc tại chỗ trên node-1 cũng thay đổi trong phiên đo, và các lượt Spark dao động lớn. [Số liệu từng task](../results/benchmarks/E5b/history/)

### E7b, streaming Main Proposed trên toàn mạng trạm

E7 gồm **E7a (Single-station)** với Baseline A và **E7b (Multi-station)** với Main Proposed P‑V5. E7b nhận bản tin Kafka theo từng trạm, ghép đủ 22 trạm theo mốc 3 giờ trong Spark, giữ 96 mốc liên tiếp rồi dự báo 8 mốc cho cả mạng. Một **cửa sổ mạng** ứng với 22 bản tin. Phiên đo chạy `local[4]` trên node‑1 ngày 16/12/2026. [Hướng dẫn và cách đo E7b](e7b-stateful-multi-station-streaming.md)

| Mức tải | Gửi vào (bản tin/s · cửa sổ mạng/s) | Hoàn thành (bản tin/s · cửa sổ mạng/s) | p50 (s) | p95 (s) | Tồn đọng lớn nhất (cửa sổ) | Dự báo hoàn thành | Theo kịp |
|---:|---:|---:|---:|---:|---:|---:|:---:|
| 3.600× | 7,33 · 0,333 | 7,32 ± 0,08 · 0,333 ± 0,003 | 3,76 ± 0,53 | 5,92 ± 0,42 | 2,7 ± 0,6 | 56/56 | Có |
| 360.000× | 733,4 · 33,33 | 709,4 ± 1,1 · 32,24 ± 0,05 | 6,28 ± 0,34 | 8,55 ± 0,36 | 308 ± 24 | 5.600/5.600 | Có |

Bảng ghi trung bình ± độ lệch chuẩn của ba lượt đo sau lượt đầu, không tính warm-up. Trên toàn bộ dự báo, streaming lệch batch tối đa **1,4 × 10⁻⁶**, trung bình khoảng **6 × 10⁻⁸** (thang z-score). [Bảng E7b](../results/benchmarks/E7b/summary.csv)

Bốn luồng có bản tin trùng, sai thứ tự, thiếu và trễ đều cho đủ 40/40 dự báo và khớp batch dựng từ cùng các bản tin nhận được. Khi job bị `kill -9` giữa luồng, lần chạy lại tiếp tục từ checkpoint, có dự báo mới sau 14,5 giây, không trùng và không thiếu mốc. [Bảng kiểm tra](../results/benchmarks/E7b/checks.csv)

### E8 trên cụm ba máy

Ngày 09/12/2026, cả ba NodeManager ở trạng thái `RUNNING` và job mẫu `pi` báo `SUCCEEDED`. Nhóm chạy Hadoop MapReduce và Spark trên cùng các tệp PSV năm 2023 ở hai mức E2. Ở mỗi mức, cả lượt khởi động và ba lượt đo đều có **0 dòng khác** theo phép đối chiếu của E8. [Kế hoạch và xác nhận YARN](superpowers/plans/2026-10-26-phase-08-mapreduce-dense-region.md) · [Bản ghi 1 GB](../results/benchmarks/E8/20261209T053321Z_a9e7c9a.json) · [Bản ghi 5 GB](../results/benchmarks/E8/20261209T101442Z_a9e7c9a.json)

| Mức dữ liệu | Dòng đầu ra mỗi lượt | MapReduce (giây) | Spark (giây) |
|---|---:|---:|---:|
| 1 GB | 250 | 398,4 ± 40,7 | 305,8 ± 141,1 |
| 5 GB | 1.275 | 1.914,5 ± 177,5 | 665,9 ± 88,4 |

Bảng ghi thời gian trung bình ± độ lệch chuẩn của ba lượt đo. Ở mức 5 GB, thời gian trung bình của MapReduce gấp **2,88 lần** Spark. Ở mức 1 GB, thời gian Spark dao động lớn giữa các lượt. [Bảng kết quả E8](../results/benchmarks/E8/summary.csv) · [Biểu đồ E8](../results/figures/e8.png)

### Khả năng mở rộng của Proposed trên California (X3)

Proposed chạy đủ **48, 96, 200, 400 và 528 token** trên Kaggle Tesla T4 với mốc dự báo **24 giờ** và seed **2021**. Cả năm mức đều chấm trên cùng sáu trạm và không hết bộ nhớ GPU. [Bảng kết quả X3](../results/benchmarks/X3/summary.csv) · [Bản ghi từng mức](../results/benchmarks/X3/runs/)

Khi tăng từ 48 lên 528 token, thời gian trung bình mỗi epoch tăng từ **9,0 lên 135,5 giây**, bộ nhớ CUDA cấp phát đỉnh tăng từ **229 lên 3.288 MiB** và thông lượng giảm từ **4.826 xuống 298 cửa sổ dự báo/giây**. MSE chuẩn hóa thấp nhất ở 48 token (**0,14658**). Tại 528 token, MSE là **0,14965**, cao hơn **2,1%** trên cùng nhóm trạm trong phiên này. [Biểu đồ MSE](../results/figures/x3_accuracy.png) · [Biểu đồ chi phí](../results/figures/x3_cost.png)

## 7. Hiện đã làm đến đâu?

| Hạng mục | Bằng chứng hiện có |
|---|---|
| Tái hiện Weather | Có notebook, kết quả JSON và bảng so sánh với paper |
| HDFS + Spark một máy | Có Docker Compose, script, manifest và kết quả đọc dữ liệu |
| Pipeline Việt Nam | Có code làm sạch, build, export và kết quả chạy trên HDFS một máy |
| Train A/B/P | Có đủ bảng 3 mô hình × 4 horizon, chi phí và phân tích look-back/số trạm |
| Proposed có thông tin địa lý | Có 8 lượt P-V2/P-V3 trên Kaggle, mỗi lượt có JSON độ chính xác và chi phí |
| Proposed theo hai trục (P-V4) | Đã chạy đủ 8 lượt P-V1/P-V4 trên Kaggle, tạo bảng so sánh độ chính xác, thời gian và bộ nhớ cho bốn mốc |
| Proposed theo hai trục có embedding vị trí (P-V5) | Đã chạy đủ 8 lượt P-V4/P-V5. Bảng tổng hợp có 28 lượt của 7 mô hình và đường dẫn đến bản ghi gốc |
| Climatology trên tập Việt Nam | Có MSE, MAE và RMSE nhiệt độ ở bốn mốc dự báo. [Bản ghi đối chiếu](../results/models/vietnam/climatology/20261215T172805Z_f8ea18d.json) |
| Checkpoint CPU | Log ngày 09/11/2026 ghi 23/23 checkpoint nạp và forward được trên 3 cửa sổ test mỗi checkpoint |
| Cụm 3 máy thật | `hdfs fsck` ngày 27/11/2026 xác nhận 14.771 tệp benchmark 80 GB nằm đúng máy trên cả ba DataNode |
| Dự báo phân tán Spark (E5) | Có [job dự báo theo lô](../src/bdwf/spark/jobs/predict_job.py) và [kết quả đo E5](../results/benchmarks/E5/summary.csv) theo số trạm và số node |
| Kafka và streaming (X1/E7) | E7a có [bản ghi độ trễ và throughput](../results/benchmarks/E7/summary.csv) cùng [ảnh dashboard](../results/figures/x1_dashboard.png). E7b có [benchmark hai mức tải](../results/benchmarks/E7b/summary.csv) và [kiểm tra lỗi, khôi phục](../results/benchmarks/E7b/checks.csv) |
| YARN và MapReduce vs Spark (X2/E8) | Phase 8 Task 1–3 đã có bằng chứng kiểm tra. E8 có kết quả đối chiếu đầu ra và đo thời gian ở cả hai mức 1 GB và 5 GB |
| California (X3) | Đã xuất tập lưới 1 giờ giai đoạn 2010–2012 và đo đủ năm mức đến 528 token ở mốc dự báo 24 giờ. Có bảng MSE, thời gian, bộ nhớ và thông lượng |

Bản ghi kiểm tra checkpoint xác nhận khả năng nạp và chạy mô hình trên CPU. Các phép đối chiếu CPU/GPU trong bản ghi áp dụng cho những checkpoint có file dự báo GPU. Kết quả chạy dự báo trên cụm nằm trong E5. [Bản ghi kiểm tra checkpoint](../results/models/vietnam/checks/20261109T090332Z_9750cce.json)

## 8. Nên đọc file nào để hiểu tiếp?

| Muốn hiểu | Đọc |
|---|---|
| Yêu cầu đồ án và tiêu chí đạt | [PRD.md](PRD.md) |
| Kiến trúc đích và luồng dữ liệu | [architecture.md](architecture.md) |
| Cách dựng hạ tầng một máy | [infra/README.md](../infra/README.md) |
| Luật làm sạch dữ liệu NOAA | [ghcnh-rules.md](notes/ghcnh-rules.md) |
| Các bước tạo tập Việt Nam | [build_dataset.py](../src/bdwf/spark/build_dataset.py) |
| Cách chạy một cấu hình train | [run_vn.py](../src/bdwf/ml/run_vn.py), [vn_models.yaml](../config/vn_models.yaml) |
| Kết quả mô hình | [Bảng 7 mô hình](../results/models/vietnam/summary/model_comparison.csv), [độ chính xác baseline](../results/models/vietnam/summary/accuracy.csv), [chi phí baseline](../results/models/vietnam/summary/cost.csv) |
| Thực hành trên Kaggle | [kaggle_vn_train.ipynb](../notebooks/kaggle_vn_train.ipynb), [kaggle_vn_analysis.ipynb](../notebooks/kaggle_vn_analysis.ipynb) |
| Huấn luyện P-V2 và P-V3 | [Kế hoạch Spatial](superpowers/plans/2026-12-07-spatial-itransformer.md) |
| So P-V1/P-V4 và P-V4/P-V5 trên tập Việt Nam | [Notebook Kaggle](../notebooks/kaggle_vn_factorized.ipynb) · [Kế hoạch P-V4](superpowers/plans/2026-12-09-p-v4-factorized-itransformer.md) |
| Tiến độ YARN, E8 và California | [Kế hoạch Phase 8](superpowers/plans/2026-10-26-phase-08-mapreduce-dense-region.md) |

Để giới thiệu ngắn với người khác, nhóm dùng HDFS và Spark trên cụm ba máy để xử lý dữ liệu khí tượng NOAA, rồi so sánh iTransformer, DLinear và các biến thể gộp trạm trên tập Việt Nam lưới 3 giờ. Nhóm đã đo dự báo theo lô, dự báo theo luồng và hiệu năng MapReduce so với Spark. Thử nghiệm California tiếp tục đo chi phí và độ chính xác khi tăng số trạm đầu vào.
