# PRD: Hệ thống dự báo thời tiết trên dữ liệu lớn (Hadoop + Spark + iTransformer)

| Mục | Nội dung |
|---|---|
| Môn học | Công nghệ Dữ liệu lớn (IE405), đồ án cuối kỳ theo nhóm |
| Phiên bản | 1.0 (2026-10-26) |
| Trạng thái | Đã duyệt |
| Nguồn | `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` (thiết kế chi tiết), `project_brief.md`, file yêu cầu đồ án IE405 |
| Mốc | Báo cáo giữa kỳ: tuần 7 (không ưu tiên demo). Báo cáo cuối kỳ: tuần 10 |

> PRD này mô tả **cần làm gì và thế nào là đạt**. Lý do của từng lựa chọn kỹ thuật và chi tiết triển khai nằm trong tài liệu thiết kế.

---

## 1. Tổng quan

### 1.1. Bối cảnh

Dữ liệu quan trắc khí tượng toàn cầu rất lớn (NOAA GHCNh: ~116 GB PSV cho một năm, ~4,1 TB cho toàn bộ kho), bẩn và không đều theo thời gian. Xử lý quy mô này trên một máy bằng Pandas không khả thi. Đồng thời, các mô hình dự báo chuỗi thời gian hiện đại như iTransformer cho kết quả tốt trên benchmark nhỏ, nhưng ít được đánh giá trong một pipeline dữ liệu lớn thật.

### 1.2. Bài toán

Xây dựng hệ thống **lưu trữ, xử lý và dự báo** dữ liệu khí tượng quy mô lớn:

- **Hadoop HDFS** lưu trữ phân tán trên cụm 3 máy thật.
- **Apache Spark** làm sạch, chuẩn hóa, tạo tập dữ liệu và chạy dự báo phân tán.
- **iTransformer** (Baseline A) và **DLinear** (Baseline B) dự báo chuỗi thời gian đa biến; nhóm đề xuất một phiên bản cải tiến.
- Dự báo tập trung vào **các trạm khí tượng Việt Nam**.

### 1.3. Giá trị cần chứng minh

Theo yêu cầu môn học, hệ thống không chỉ phải chính xác hơn, mà phải chứng minh được: **pipeline/mô hình đề xuất phù hợp hơn khi dữ liệu tăng, xử lý phân tán tốt hơn, latency thấp hơn hoặc throughput cao hơn**, kèm giải thích vì sao.

## 2. Người liên quan

| Vai trò | Ai | Nhu cầu |
|---|---|---|
| Người chấm | Giảng viên IE405 | Thấy rõ vai trò của Hadoop và Spark; tái hiện được paper; có cải tiến và so sánh với hai baseline; số liệu thật, có giải thích |
| Người thực hiện chính | Trưởng nhóm | Làm toàn bộ phần kỹ thuật và báo cáo |
| Người hỗ trợ lưu trữ | 2 thành viên còn lại | Máy của mình làm node lưu trữ/tính toán; chỉ cần chạy script có sẵn và giữ máy bật khi cần |

## 3. Mục tiêu và tiêu chí thành công

| Mã | Mục tiêu | Thế nào là đạt |
|---|---|---|
| G1 | Tái hiện iTransformer và DLinear trên Weather benchmark | Chạy đủ 4 horizon (96/192/336/720) với look-back 96; bảng MSE/MAE đặt cạnh số của paper; chênh lệch được giải thích |
| G2 | Cụm Big Data 3 máy thật | HDFS + Spark chạy trên 3 laptop khác nhau; `hdfs fsck` cho thấy block nằm trên nhiều node |
| G3 | Pipeline Spark cho dữ liệu NOAA | Từ PSV/Parquet thô trên HDFS ra tập sạch dạng Parquet trên HDFS, không cần xử lý tay |
| G4 | So sánh ba mô hình trên dữ liệu Việt Nam | Bảng độ chính xác + chi phí cho Baseline A, Baseline B, Proposed trên cùng tập test |
| G5 | Thí nghiệm hệ thống có số liệu thật | E1–E6 (mục 8) đều có file kết quả và log |
| G6 | Dự báo phân tán trên Spark | Chạy được dự báo theo lô trên cụm; đo throughput/latency và chỉ ra điểm hòa vốn so với một máy |
| X1 | Dự báo gần thời gian thực | Kafka → Spark Structured Streaming → mô hình → lưu kết quả/dashboard; đo latency đầu-cuối |
| X2 | MapReduce | Một job MapReduce thống kê/lọc cơ bản, so thời gian với Spark |
| X3 | Vùng dày trạm | Chạy Proposed trên một vùng có hàng trăm trạm theo giờ, đo độ chính xác và chi phí khi số token tăng |

- **G1–G6 là phần lõi**, bắt buộc để đáp ứng yêu cầu môn học.
- **X1–X3 nằm trong phạm vi**, làm sau phần lõi. Thiết kế phần lõi phải dùng lại được cho chúng.

## 4. Phạm vi

### 4.1. Trong phạm vi

- Tái hiện paper trên Weather benchmark.
- Nạp dữ liệu NOAA GHCNh (một phần toàn cầu, nhiều mức dung lượng) vào HDFS.
- Pipeline làm sạch, chuẩn hóa, đưa về lưới thời gian, tạo tập dữ liệu Việt Nam.
- Huấn luyện ba mô hình bằng PyTorch trên GPU (Kaggle hoặc laptop RTX 3070).
- Dự báo phân tán trên Spark, thí nghiệm hệ thống, các phần mở rộng X1–X3.
- Báo cáo ≥ 45 trang, 5 chương, có sơ đồ System Architecture và Data Processing Pipeline.

### 4.2. Ngoài phạm vi

- Dịch vụ dự báo vận hành thật; cạnh tranh với mô hình dự báo số (NWP).
- Huấn luyện deep learning bằng Spark MLlib hoặc phân tán nhiều GPU.
- Huấn luyện mô hình trên dữ liệu toàn cầu (dữ liệu toàn cầu chỉ dùng cho thí nghiệm hệ thống).
- Demo giữa kỳ (nhóm quyết định không ưu tiên).

### 4.3. Những điều tuyệt đối tránh

- Số liệu trong báo cáo không có log hoặc file kết quả đi kèm.
- Nội suy dữ liệu 3 giờ thành 1 giờ rồi coi như dữ liệu thật.
- Trình bày nhiều container trên một máy như một cụm nhiều node thật.
- Dùng Spark chỉ để gom dữ liệu về một máy rồi xử lý bằng Pandas.
- So sánh mô hình với split, chuẩn hóa hoặc look-back khác nhau mà không ghi rõ.
- Gọi việc chỉnh look-back/siêu tham số là đóng góp cải tiến.

## 5. Dữ liệu

### 5.1. Weather benchmark

- 21 biến, 52.696 mốc, 10 phút/mốc (Max Planck Institute, Jena, 2020).
- Chỉ dùng để tái hiện paper; không dùng để chứng minh Big Data.
- Giao thức: look-back 96, horizon {96, 192, 336, 720}, chia 7:1:2 theo thời gian, chuẩn hóa z-score trên train, MSE/MAE trên dữ liệu đã chuẩn hóa.

### 5.2. NOAA GHCNh (nguồn dữ liệu lớn)

- Mỗi năm ~17.400–18.400 file (một trạm × một năm), có cả PSV và Parquet.
- Năm 2023: 115,7 GB PSV / 6,3 GB Parquet. 329 cột/file (mỗi biến kèm 5 cột mã chất lượng, nguồn, loại bản tin).
- Dữ liệu thô dùng trên HDFS: tối đa ~80–100 GB (giới hạn bởi ổ cứng của cụm).

### 5.3. Tập dữ liệu Việt Nam (dùng cho mô hình)

| Thuộc tính | Giá trị |
|---|---|
| Trạm | ~30 trạm Việt Nam (~7 sân bay đo 30 phút, ~26 trạm synop đo 3 giờ), giữ trạm có ≥ 80% số mốc hợp lệ |
| Bước thời gian | 3 giờ (không nội suy lên 1 giờ) |
| Giai đoạn | 2010–2025 (~46–47 nghìn mốc/trạm) |
| Biến/trạm | nhiệt độ, điểm sương, độ ẩm, áp suất (sân bay dùng altimeter), tốc độ gió, hướng gió (sin/cos), tầm nhìn; ~7–8 kênh/trạm, ~200–240 kênh tổng |
| Dữ liệu thiếu | Thiếu ngắn (≤ 2 mốc) nội suy tuyến tính; thiếu dài đánh dấu bằng mask, loss và metric chỉ tính trên điểm có quan trắc thật |
| Chia tập | Train 2010–2021, val 2022–2023, test 2024–2025 |

## 6. Yêu cầu chức năng

### 6.1. Hạ tầng cụm (FR-INF)

| Mã | Yêu cầu | Tiêu chí chấp nhận |
|---|---|---|
| FR-INF-1 | Dựng HDFS + Spark trên 3 laptop Windows 11 (WSL2 + Docker), nối qua mạng riêng ảo (Tailscale) vì 3 máy ở 3 mạng wifi khác nhau | 3 DataNode và 3 Spark worker cùng hiện trong giao diện quản trị |
| FR-INF-2 | Node-1 (máy trưởng nhóm) làm master: NameNode, Spark master, Kafka (X1); đồng thời là DataNode + worker. Node-2, node-3 làm DataNode + worker | Đúng vai trò như mô tả, cấu hình lưu trong repo |
| FR-INF-3 | Hệ số nhân bản HDFS: 2 cho dữ liệu đã xử lý và tập Việt Nam; 1 cho dữ liệu thô dùng riêng cho thí nghiệm mở rộng | Kiểm tra được bằng `hdfs fsck` |
| FR-INF-4 | Dựng mỗi node chỉ bằng vài lệnh, kèm hướng dẫn ngắn cho thành viên hỗ trợ | Thành viên hỗ trợ tự dựng được node của mình theo hướng dẫn |
| FR-INF-5 | Có phương án dự phòng khi không nối được cụm nhiều máy | Nếu dùng dự phòng một máy, báo cáo ghi rõ là mô phỏng |

### 6.2. Nạp dữ liệu (FR-ING)

| Mã | Yêu cầu | Tiêu chí chấp nhận |
|---|---|---|
| FR-ING-1 | Tải dữ liệu GHCNh theo năm/trạm, ở cả PSV và Parquet, ghi thẳng vào HDFS | File nằm đúng vùng `/raw/ghcnh/{psv,parquet}/year=YYYY/` |
| FR-ING-2 | Mỗi node tự tải phần dữ liệu của mình (giảm dữ liệu đi qua mạng giữa các máy) | Bản sao đầu tiên của block nằm trên node đã tải |
| FR-ING-3 | Chịu lỗi mạng: thử lại, chạy tiếp được từ chỗ dừng | Chạy lại job không tải trùng file đã có |
| FR-ING-4 | Ghi lại danh sách file của từng mức dữ liệu dùng cho thí nghiệm | Có file manifest cho mỗi mức |

### 6.3. Xử lý dữ liệu (FR-PRO)

| Mã | Yêu cầu | Tiêu chí chấp nhận |
|---|---|---|
| FR-PRO-1 | Làm sạch bằng Spark: lọc theo cờ chất lượng, chọn bản ghi theo thứ tự ưu tiên nguồn, xử lý mã đặc biệt (ví dụ hướng gió 999), chuẩn hóa đơn vị và thời gian (UTC), loại trùng | Ra `/curated/ghcnh/` dạng Parquet, phân vùng theo quốc gia/năm |
| FR-PRO-2 | Tạo tập Việt Nam: đưa về lưới 3 giờ, lọc trạm theo độ đầy đủ, nội suy khoảng thiếu ngắn, tạo mask, tính thống kê chuẩn hóa trên train | Ra `/features/vn_3h/`: ma trận thời gian × kênh + mask + thống kê chuẩn hóa |
| FR-PRO-3 | Cùng pipeline chạy được cho toàn cầu (bỏ bộ lọc quốc gia) để phục vụ thí nghiệm dự báo phân tán | Một tham số chọn phạm vi, không phải code riêng |
| FR-PRO-4 | Thống kê mô tả dataset: số trạm, số bản ghi, dung lượng, tỷ lệ thiếu, trùng lặp, độ không đều theo thời gian | Bảng/biểu đồ dùng được cho báo cáo |
| FR-PRO-5 | Xuất tập Việt Nam ra để huấn luyện (Kaggle Dataset hoặc máy local) | Notebook huấn luyện đọc được trực tiếp |

### 6.4. Mô hình (FR-ML)

| Mã | Yêu cầu | Tiêu chí chấp nhận |
|---|---|---|
| FR-ML-1 | Tái hiện iTransformer bằng code chính thức `thuml/iTransformer` trên Weather | Đủ 4 horizon, có log và file kết quả |
| FR-ML-2 | Chạy DLinear từ `thuml/Time-Series-Library` trên Weather với cùng giao thức | Như trên |
| FR-ML-3 | Baseline A trên Việt Nam: iTransformer theo từng trạm (token = các biến của một trạm, không nhìn thấy trạm khác) | Có kết quả trên tập test Việt Nam |
| FR-ML-4 | Baseline B trên Việt Nam: DLinear | Như trên |
| FR-ML-5 | **Proposed:** iTransformer gộp tất cả trạm, mỗi cặp trạm × biến là một token, để attention học tương quan giữa các trạm | Như trên |
| FR-ML-6 | Giao thức Việt Nam: look-back 96 bước (12 ngày), horizon {8, 16, 40, 56} bước = {1, 2, 5, 7} ngày; cả ba mô hình dùng cùng split, chuẩn hóa, cách điền đầu vào và cùng tập điểm đích được chấm | Cấu hình ghi trong file kết quả |
| FR-ML-7 | Loss và metric có mask (chỉ tính trên điểm quan trắc thật); phần sửa so với code gốc được tách và ghi rõ là của nhóm | Trên Weather giữ nguyên code gốc |
| FR-ML-8 | Phân tích thêm: look-back ∈ {48, 96, 192, 336}; số trạm đưa vào Proposed (ví dụ 10 / 20 / tất cả) | Có bảng/biểu đồ |
| FR-ML-9 | Checkpoint xuất ra định dạng nạp được trên CPU trong Spark executor và dùng lại được cho streaming | Spark nạp được checkpoint để dự báo |

### 6.5. Dự báo phân tán và streaming (FR-SRV)

| Mã | Yêu cầu | Tiêu chí chấp nhận |
|---|---|---|
| FR-SRV-1 | Dự báo theo lô trên Spark: mỗi executor nạp checkpoint một lần, xử lý theo lô | Kết quả ghi vào `/predictions/` trên HDFS |
| FR-SRV-2 | Dự báo cho hàng nghìn trạm toàn cầu bằng mô hình theo từng trạm (Baseline A, DLinear) để đo khả năng mở rộng | Chỉ đo throughput/latency, không đánh giá độ chính xác ngoài Việt Nam |
| FR-SRV-3 (X1) | Phát lại dữ liệu test qua Kafka; Spark Structured Streaming giữ 96 mốc gần nhất mỗi trạm và phát dự báo | Có kết quả dự báo liên tục + dashboard hoặc bảng kết quả |
| FR-SRV-4 (X2) | Job MapReduce cho thống kê/lọc cơ bản | Cùng đầu vào và đầu ra với job Spark tương ứng |

### 6.6. Đo lường và kết quả (FR-EXP)

| Mã | Yêu cầu | Tiêu chí chấp nhận |
|---|---|---|
| FR-EXP-1 | Mỗi lần chạy sinh một file kết quả gồm: thời điểm, commit hash, cấu hình, môi trường, số đo | Mọi bảng trong báo cáo truy ngược được về file |
| FR-EXP-2 | Thu CPU/RAM từng node bằng công cụ có log | Có log cho mỗi thí nghiệm hệ thống |
| FR-EXP-3 | Mỗi cấu hình thí nghiệm hệ thống chạy ≥ 3 lần; báo cáo trung bình ± độ lệch chuẩn; lần chạy đầu ghi riêng | Có trong file kết quả |
| FR-EXP-4 | Ghi môi trường: CPU, RAM, OS, GPU, phiên bản Hadoop, Spark, Java, Python, thư viện; điều kiện mạng giữa các node | Có trong chương 4 |

## 7. Yêu cầu phi chức năng

| Mã | Yêu cầu |
|---|---|
| NFR-1 Tái lập | Toàn bộ pipeline và thí nghiệm chạy lại được từ repo + dữ liệu NOAA công khai |
| NFR-2 Tài nguyên | Chạy được trong giới hạn: tổng 56 GB RAM, 30 nhân CPU, ~320 GB ổ trống trên 3 laptop; GPU 8 GB VRAM hoặc Kaggle |
| NFR-3 Mạng | Chịu được băng thông internet gia đình giữa các node: ưu tiên đọc dữ liệu cục bộ, hạn chế shuffle |
| NFR-4 Chịu lỗi | Dữ liệu quan trọng không mất khi một node tắt (nhân bản 2) |
| NFR-5 Dễ vận hành | Thành viên hỗ trợ dựng node và chạy ingest bằng vài lệnh theo hướng dẫn |
| NFR-6 Repo | Không commit dữ liệu, checkpoint, log lớn; `.gitignore` chặn các thư mục này |
| NFR-7 Minh bạch | Phân biệt rõ code gốc (iTransformer, Time-Series-Library) và phần nhóm tự viết |

## 8. Đánh giá và thí nghiệm

### 8.1. Độ chính xác

- MSE, MAE trên dữ liệu chuẩn hóa (để so với paper).
- MAE, RMSE theo đơn vị vật lý cho từng biến chính (°C, %, hPa, m/s).
- Không dùng MAPE cho nhiệt độ và hướng gió (giá trị gần 0 làm MAPE mất ý nghĩa); giải thích trong báo cáo.

### 8.2. Thí nghiệm hệ thống

| Mã | Thí nghiệm | Thay đổi | Đo |
|---|---|---|---|
| E1 | PSV vs Parquet | Cùng tập trạm/năm, hai định dạng | Dung lượng, thời gian đọc, thời gian truy vấn lọc |
| E2 | Pandas (1 máy) vs Spark khi dữ liệu tăng | ~1 → 5 → 20 → 80 GB | Thời gian xử lý, điểm Pandas hết RAM |
| E3 | Mở rộng Spark | 1 / 2 / 3 node, số executor/core | Thời gian, speedup, CPU/RAM từng node; ảnh hưởng của mạng |
| E4 | Chi phí huấn luyện | Ba mô hình; số trạm/token | Thời gian/epoch, bộ nhớ GPU, số tham số |
| E5 | Dự báo phân tán | 1 tiến trình vs Spark 1/2/3 node; số trạm tăng dần | Throughput, latency/lô, điểm hòa vốn |
| E6 | Đánh đổi độ chính xác ↔ tốc độ | Ba mô hình | MSE theo thời gian huấn luyện/dự báo |
| E7 (X1) | Batch vs streaming | Tốc độ phát lại Kafka | Latency đầu-cuối, throughput |
| E8 (X2) | MapReduce vs Spark | Cùng job thống kê | Thời gian |

### 8.3. Câu hỏi báo cáo phải trả lời

- Vì sao phương pháp đề xuất nhanh hơn hoặc chậm hơn? Vì sao latency thay đổi?
- Khi dữ liệu tăng, hệ thống thay đổi thế nào? Điểm hòa vốn giữa một máy và Spark nằm ở đâu?
- Hadoop đóng góp gì, Spark đóng góp gì?
- Có đánh đổi giữa độ chính xác và tốc độ không?
- Kết quả tái hiện có gần paper không? Nếu khác, nguyên nhân là gì?

## 9. Kiến trúc tổng quan

```
NOAA GHCNh ──ingest──► HDFS /raw ──Spark làm sạch──► HDFS /curated ──Spark tạo tập──► HDFS /features/vn_3h
                                                                                   │
                                          ┌────────────────────────────────────────┤
                                          ▼                                        ▼
                               Huấn luyện PyTorch (Kaggle/3070)        Dự báo phân tán trên Spark ──► HDFS /predictions
                                          │ checkpoint                             ▲
                                          └────────────────────────────────────────┘
(X1) Kafka ──► Spark Structured Streaming ──► mô hình ──► kết quả + dashboard
```

| Node | Máy | Vai trò |
|---|---|---|
| node-1 | i7-12650H, 16 GB RAM, RTX 3070 8 GB, ~120 GB trống | Master (NameNode, Spark master, Kafka) + DataNode + worker; huấn luyện local |
| node-2 | Ryzen 5 7535HS, 16 GB RAM, ~100 GB trống | DataNode + worker |
| node-3 | i7-13650HX, 24 GB RAM, ~100 GB trống | DataNode + worker |

Huấn luyện nằm ngoài cụm (Kaggle/laptop); báo cáo phải nêu rõ: Hadoop/Spark lo lưu trữ, xử lý, tạo tập dữ liệu và dự báo; GPU lo huấn luyện.

## 10. Lộ trình

| Giai đoạn | Nội dung | Kết quả |
|---|---|---|
| 1 | Tái hiện iTransformer + DLinear trên Weather | G1 |
| 2 | HDFS + Spark trên một máy; nạp một phần nhỏ NOAA | Stack chạy được |
| 3 | Pipeline làm sạch; tập Việt Nam 3 giờ; thống kê mô tả | G3 |
| 4 | Baseline A / B / Proposed trên Việt Nam; E4, E6 | G4 |
| 5 | Mở rộng lên cụm 3 máy; E1, E2, E3 | G2, một phần G5 |
| 6 | Dự báo phân tán; E5 | G6, đủ G5 |
| 7 | (X1) Streaming; E7 | X1 |
| 8 | (X2) MapReduce; E8. (X3) Vùng dày trạm | X2, X3 |
| 9 | Báo cáo ≥ 45 trang + sơ đồ kiến trúc và pipeline | Báo cáo cuối kỳ |

## 11. Rủi ro và cách xử lý

| Rủi ro | Ảnh hưởng | Cách xử lý |
|---|---|---|
| Thời gian gấp (~4 tuần đến cuối kỳ, một người làm kỹ thuật) | Không kịp phần mở rộng | Làm đúng thứ tự lộ trình; phần lõi xong trước |
| Không nối được cụm qua mạng giữa 3 wifi | Không có cụm nhiều máy thật | Tailscale trên Windows → Tailscale trong WSL → dự phòng một máy (ghi rõ trong báo cáo) |
| Băng thông giữa các node thấp | Ingest và nhân bản chậm; speedup E3 thấp | Mỗi node tự tải dữ liệu; nhân bản 1 cho dữ liệu thô thí nghiệm; dồn đo E3 vào buổi ngồi chung wifi nếu có; phân tích ảnh hưởng của mạng |
| RAM laptop hạn chế (16 GB) | Spark executor nhỏ, Pandas hết RAM sớm | Chỉnh `.wslconfig`; đặt bộ nhớ executor theo từng node; điểm Pandas hết RAM là một kết quả của E2 |
| Dữ liệu Việt Nam thiếu nhiều | Mô hình gộp trạm mất dữ liệu | Mask thay vì loại cửa sổ; lọc trạm ≥ 80% |
| Kết quả tái hiện lệch paper | Mất điểm phần tái hiện | Dùng script và siêu tham số gốc; ghi seed, môi trường; giải thích chênh lệch |
| Hạn mức GPU Kaggle | Chậm huấn luyện | Chia giữa Kaggle và laptop RTX 3070 |

## 12. Giả định và phụ thuộc

- Dữ liệu NOAA GHCNh và Weather benchmark vẫn tải được công khai.
- Ba laptop bật cùng lúc được nhiều giờ liền, đã có WSL2 và Docker.
- Code chính thức `thuml/iTransformer` và `thuml/Time-Series-Library` chạy được với phiên bản PyTorch hiện tại.
- Số liệu tham chiếu iTransformer/DLinear trên Weather phải đối chiếu lại với bản PDF của paper trước khi đưa vào báo cáo.

## 13. Tài liệu tham khảo

1. Liu, Y. et al. (2024). *iTransformer: Inverted Transformers Are Effective for Time Series Forecasting.* ICLR 2024. https://arxiv.org/abs/2310.06625 — code: https://github.com/thuml/iTransformer
2. Zeng, A. et al. (2023). *Are Transformers Effective for Time Series Forecasting?* AAAI 2023 (DLinear). https://arxiv.org/abs/2205.13504
3. Time-Series-Library (thuml). https://github.com/thuml/Time-Series-Library
4. NOAA Global Historical Climatology Network Hourly (GHCNh). https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly
5. Weather Dataset — Max Planck Institute for Biogeochemistry (bộ benchmark dùng trong iTransformer).
