# Thiết kế: Hệ thống dự báo thời tiết trên dữ liệu lớn (Hadoop + Spark + iTransformer)

- **Ngày:** 2026-10-25
- **Môn học:** Công nghệ Dữ liệu lớn (IE405), đồ án cuối kỳ
- **Tài liệu gốc:** `project_brief.md`, `Yêu cầu đồ án Công nghệ dữ liệu lớn IE405.pdf`, mô tả project của nhóm (mục 1–5, đã thống nhất trong buổi trao đổi).
- **Quy ước:** những chỗ ghi **[quyết định của Claude]** là lựa chọn của người viết thiết kế, chưa được nhóm xác nhận riêng; nhóm có thể đổi. Phần còn lại là nhóm đã chốt.

---

## 1. Mục đích và lý do

Nhóm cần một đồ án chứng minh được **hai thứ cùng lúc**:

1. Một nền tảng Big Data chạy thật: Hadoop HDFS lưu trữ phân tán trên nhiều máy, Spark xử lý phân tán nhanh.
2. Một bài toán Machine Learning chạy trên nền tảng đó, theo cấu trúc giảng viên yêu cầu: **Baseline A (paper) → tái hiện → cải tiến → so sánh với A và B**.

Bài toán chọn là **dự báo chuỗi thời gian khí tượng đa biến**. Baseline A là **iTransformer** (ICLR 2024), Baseline B là **DLinear**. Dữ liệu lớn chính là **NOAA GHCNh**; mô hình chạy trên **các trạm khí tượng Việt Nam** để đề tài gắn với thực tế trong nước.

Điều giảng viên muốn thấy (trích ý từ file yêu cầu): không chỉ "model A chính xác hơn model B", mà phải chứng minh **pipeline/mô hình đề xuất phù hợp hơn khi dữ liệu tăng, xử lý phân tán tốt hơn, latency thấp hơn hoặc throughput cao hơn**, và giải thích được *vì sao*.

## 2. Mục tiêu, phi mục tiêu, phản mục tiêu

### Mục tiêu (phải đạt)

- G1. Tái hiện iTransformer và DLinear trên **Weather benchmark** đúng giao thức paper, kết quả gần paper hoặc giải thích được chênh lệch.
- G2. Cụm **3 máy thật** chạy HDFS + Spark; dữ liệu NOAA thô nằm trên HDFS, block phân tán trên nhiều node.
- G3. Pipeline Spark biến dữ liệu GHCNh thô (bẩn, không đều, 329 cột) thành tập dữ liệu sạch cho mô hình, lưu Parquet trên HDFS.
- G4. Trên dữ liệu Việt Nam: so sánh **Baseline A, Baseline B và Proposed** về độ chính xác *và* chi phí tính toán.
- G5. Bộ thí nghiệm hệ thống có số liệu thật: PSV vs Parquet, Pandas vs Spark khi dữ liệu tăng, Spark 1/2/3 node, thời gian huấn luyện, latency/throughput dự báo, CPU/RAM.
- G6. Dự báo (inference) phân tán trên Spark.

### Mở rộng (trong phạm vi, làm sau phần lõi, theo thứ tự ưu tiên)

- X1. Luồng dự báo gần thời gian thực: Kafka → Spark Structured Streaming → mô hình → lưu kết quả/dashboard.
- X2. Job MapReduce cho thống kê/lọc cơ bản để so sánh với Spark (file yêu cầu ghi MapReduce là *có thể dùng*, không bắt buộc).
- X3. Vùng dày trạm (phương án C: ví dụ Anh/Pháp/một bang của Mỹ, theo giờ) để đo khả năng mở rộng của ý tưởng "mỗi trạm là một token" khi số token tăng từ ~50 lên ~500+.

### Phi mục tiêu

- Không xây dịch vụ dự báo vận hành thật, không cạnh tranh với mô hình dự báo số (NWP).
- Không huấn luyện mô hình deep learning *bằng* Spark MLlib / phân tán đa GPU. Huấn luyện chạy bằng PyTorch trên một GPU (Kaggle hoặc laptop); Spark lo dữ liệu và dự báo.
- Không train mô hình trên dữ liệu toàn cầu. Dữ liệu toàn cầu chỉ dùng cho thí nghiệm hệ thống.
- Không ưu tiên demo/báo cáo giữa kỳ (nhóm đã quyết định để sau).

### Phản mục tiêu (dù chạy được vẫn coi là thất bại)

- Bất kỳ con số nào trong báo cáo không có log hoặc file kết quả đi kèm.
- Nội suy dữ liệu 3 giờ thành 1 giờ rồi coi như dữ liệu thật (2/3 điểm là bịa).
- "Cluster" thực chất là nhiều container trên một máy mà báo cáo vẫn trình bày như nhiều node thật. Nếu buộc phải dùng phương án dự phòng một máy, báo cáo phải nói rõ.
- Spark chỉ được dùng như Pandas chậm hơn (ví dụ `.toPandas()` toàn bộ dữ liệu rồi xử lý một máy).
- So sánh không công bằng: các mô hình dùng split, chuẩn hóa hoặc look-back khác nhau mà không ghi rõ.
- Gọi việc chỉnh look-back/siêu tham số là "đóng góp cải tiến" (paper đã tự phân tích look-back; phần này chỉ là phân tích thực nghiệm).

## 3. Ràng buộc

| Hạng mục | Giá trị |
|---|---|
| Nhân lực | 3 người (bạn làm chính, 2 teammate phụ trách một phần) |
| Thời gian | Giữa kỳ tuần 7 (còn ~1 tuần, không ưu tiên), cuối kỳ tuần 10 (còn ~4 tuần). Báo cáo ≥ 45 trang, 5 chương |
| Máy | 3 laptop Windows 11, đã có WSL2 và Docker, **ở 3 mạng wifi khác nhau**, bật cùng lúc được nhiều giờ liền |
| node-1 (bạn) | i7-12650H (10 nhân / 16 luồng), 16 GB RAM, RTX 3070 8 GB VRAM, ~120 GB trống |
| node-2 | Ryzen 5 7535HS (6 nhân / 12 luồng), 16 GB RAM, ~100 GB trống |
| node-3 | i7-13650HX (14 nhân / 20 luồng), 24 GB RAM, ~100 GB trống |
| GPU huấn luyện | Laptop RTX 3070 và Kaggle (GPU miễn phí, có hạn mức giờ/tuần) |
| Ổ cứng tổng | ~320 GB trống → dữ liệu thô dùng được trên HDFS ~80–100 GB (nhân bản 2, chừa chỗ cho Docker, dữ liệu đã xử lý, checkpoint) |
| Repo | Không commit dữ liệu lớn, checkpoint. Mọi số liệu phải có log/file kết quả |

**Rủi ro thời gian:** ~4 tuần cho toàn bộ hệ thống + thực nghiệm + 45 trang là gấp. Thứ tự ưu tiên ở mục 10 là để cắt từ dưới lên nếu trễ.

## 4. Dữ liệu

### 4.1. Weather benchmark (tái hiện paper)

- 21 biến khí tượng, 52.696 mốc, 10 phút/mốc (trạm Max Planck, Jena, 2020). Tải từ link dataset của repo iTransformer/Autoformer.
- Giao thức paper: look-back 96, horizon {96, 192, 336, 720}, chia train/val/test theo thời gian 7:1:2, chuẩn hóa z-score theo train, MSE/MAE tính trên dữ liệu đã chuẩn hóa.
- Số liệu tham chiếu (theo Table kết quả đầy đủ trong paper iTransformer; **cần đối chiếu lại với bản PDF trước khi đưa vào báo cáo**):

| Horizon | iTransformer MSE / MAE | DLinear MSE / MAE |
|---|---|---|
| 96 | 0.174 / 0.214 | 0.196 / 0.255 |
| 192 | 0.221 / 0.254 | 0.237 / 0.296 |
| 336 | 0.278 / 0.296 | 0.283 / 0.335 |
| 720 | 0.358 / 0.349 | 0.345 / 0.381 |

- Dataset này nhỏ (vài MB), **không** dùng để chứng minh Big Data; vai trò duy nhất là tái hiện.

### 4.2. NOAA GHCNh (nguồn dữ liệu lớn) — đã khảo sát thực tế ngày 2026-10-24

- Truy cập: `https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly/access/by-year/<YYYY>/{psv,parquet}/GHCNh_<STATION>_<YYYY>.{psv,parquet}` (kho S3-compatible, liệt kê được bằng `?list-type=2&prefix=...`). Danh sách trạm: `.../hourly/doc/ghcnh-station-list.csv`. Tài liệu cột: `.../hourly/doc/ghcnh-columns.pdf`, `ghcnh_DOCUMENTATION.pdf`.
- Mỗi năm ~17.400–18.400 file (mỗi file = một trạm × một năm).
- Dung lượng toàn cầu một năm: **2023: 115,7 GB PSV / 6,3 GB Parquet** (Parquet nhỏ hơn ~18 lần). Parquet các năm 2010/2015/2020: 5,65 / 6,03 / 6,35 GB. Toàn bộ kho theo trạm: ~4,1 TB PSV.
- Mỗi file PSV có 329 cột: `STATION, Station_name, DATE, Year, Month, Day, Hour, Minute, LATITUDE, LONGITUDE, ELEVATION`, sau đó mỗi biến có 6 cột (giá trị + `_Measurement_Code`, `_Quality_Code`, `_Report_Type`, `_Source_Code`, `_Source_Station_ID`).
- Đặc điểm cần xử lý: quan trắc không đều, nhiều nguồn/loại bản tin trong cùng một trạm, cờ chất lượng, mã đặc biệt (ví dụ `wind_direction = 999` cho gió lặng/thay đổi), cột trống tùy trạm.

### 4.3. Tập dữ liệu Việt Nam cho mô hình (phương án A — nhóm đã chọn)

Khảo sát năm 2023 (mã quốc gia `VM`): 33 trạm. Từ 2010 đến nay mỗi năm có 29–33 trạm.

| Nhóm trạm | Số lượng | Tần suất | Ghi chú |
|---|---|---|---|
| Sân bay (METAR), ví dụ Nội Bài, Tân Sơn Nhất, Cát Bi, Phú Bài, Cam Ranh, Cần Thơ | ~7 | 30 phút, phủ ~99% số giờ | Không có `station_level_pressure`/`sea_level_pressure`, có `altimeter` |
| Trạm synop (WMO 488xx, ví dụ Lào Cai) | ~26 | 3 giờ (00, 03, …, 21 UTC), phủ ~33% số giờ | Có áp suất, có `wet_bulb_temperature` |

Cả hai file mẫu đều không có `precipitation`.

**Quyết định của nhóm:** ~30 trạm Việt Nam, **bước thời gian 3 giờ**, không nội suy lên 1 giờ.

**[quyết định của Claude]** — chi tiết tập dữ liệu:

- Giai đoạn **2010–2025** (~16 năm, ~46–47 nghìn mốc 3 giờ/trạm, tương đương quy mô thời gian của Weather).
- Biến mỗi trạm: `temperature`, `dew_point_temperature`, `relative_humidity`, áp suất (synop: `sea_level_pressure`; sân bay: `altimeter` thay thế — hai đại lượng gần nhau vì altimeter ≈ QNH), `wind_speed`, hướng gió đổi thành `sin/cos` (mã 999 → gió lặng: sin = cos = 0), `visibility`. Khoảng 7–8 kênh/trạm, tổng ~200–240 kênh.
- Trạm sân bay: lấy giá trị tại đúng mốc 3 giờ (hoặc gần nhất trong ±30 phút), **không** lấy trung bình, để cùng bản chất "quan trắc tức thời" với synop.
- Lọc trạm: giữ trạm có tỷ lệ mốc 3 giờ hợp lệ ≥ 80% trong giai đoạn. Mốc thiếu ngắn (≤ 2 mốc liên tiếp) nội suy tuyến tính. Ngưỡng cụ thể ghi lại trong báo cáo.
- **Khoảng thiếu dài — dùng mặt nạ (mask), không loại cửa sổ.** Với ~30 trạm × 16 năm, gần như cửa sổ nào cũng có ít nhất một trạm thiếu dài, nên "loại cửa sổ có chỗ thiếu" sẽ làm mất gần hết dữ liệu của Proposed. Thay vào đó:
  - Lưu kèm ma trận mask (1 = quan trắc thật, 0 = thiếu) trong `/features/vn_3h/`.
  - Đầu vào: chỗ thiếu dài điền 0 sau chuẩn hóa (tức giá trị trung bình của train).
  - Loss và metric **chỉ tính trên các điểm đích có quan trắc thật** (mask = 1).
  - Cả ba mô hình (A, B, Proposed) dùng cùng cách điền đầu vào và cùng tập điểm đích được chấm, nên so sánh vẫn công bằng. Cách này đòi hỏi sửa nhẹ hàm loss/metric trong code gốc; phần sửa phải ghi rõ là của nhóm.
  - Trên Weather (không có thiếu) giữ nguyên code gốc.
- Chỉ dùng bản ghi có cờ chất lượng đạt (theo `_Quality_Code` trong tài liệu GHCNh); khi một mốc có nhiều bản ghi từ nhiều nguồn/loại bản tin, chọn theo thứ tự ưu tiên nguồn cố định và ghi lại quy tắc.
- Chia theo thời gian: **train 2010–2021, val 2022–2023, test 2024–2025**. Chuẩn hóa z-score theo từng kênh, tính trên train.

## 5. Mô hình và giao thức thực nghiệm

### 5.1. Tái hiện trên Weather

- Chạy iTransformer bằng code chính thức `thuml/iTransformer` với script và siêu tham số gốc cho Weather.
- DLinear lấy từ `thuml/Time-Series-Library` (có cả iTransformer và DLinear, cùng data loader và cách tính metric) để so sánh công bằng. **[quyết định của Claude]**: nếu kết quả iTransformer giữa hai repo khác nhau đáng kể, ghi cả hai và dùng repo chính thức làm số "tái hiện".
- Ghi seed, phiên bản thư viện, GPU (Kaggle hoặc 3070), thời gian/epoch, bộ nhớ GPU.

### 5.2. Trên dữ liệu Việt Nam

| Vai trò | Cấu hình | Token / kênh |
|---|---|---|
| Baseline A | iTransformer **riêng cho từng trạm** | token = các biến của một trạm (~7–8 token) |
| Baseline B | DLinear (channel-independent, như paper) | — |
| **Proposed** | iTransformer **gộp tất cả trạm**: mỗi cặp *trạm × biến* là một token | ~200–240 token; attention học tương quan giữa các trạm |

**[quyết định của Claude]** — giao thức:

- Look-back **96 bước (12 ngày)**, horizon **{8, 16, 40, 56} bước = {1, 2, 5, 7} ngày**. Giao thức 96→{96…720} của paper chỉ dùng cho Weather (720 bước × 3 giờ = 90 ngày là vô nghĩa với thời tiết).
- Baseline A có thể huấn luyện một mô hình dùng chung cho mọi trạm (mỗi mẫu là một trạm) thay vì 30 mô hình riêng; quan trọng là mô hình *không nhìn thấy trạm khác*. Builder chọn cách nào gọn hơn, ghi rõ trong báo cáo.
- Đánh giá trên cùng tập test, cùng chuẩn hóa, cùng các cửa sổ hợp lệ cho cả ba mô hình.
- Phân tích thêm (không phải đóng góp): look-back ∈ {48, 96, 192, 336}; số trạm đưa vào Proposed (ví dụ 10 / 20 / tất cả) để xem độ chính xác và chi phí thay đổi thế nào.

### 5.3. Metric

- Độ chính xác: **MSE, MAE trên dữ liệu chuẩn hóa** (so được với paper) và **MAE, RMSE theo đơn vị vật lý** cho từng biến chính (°C, %, hPa, m/s) để dễ diễn giải.
- **Không dùng MAPE cho nhiệt độ/hướng gió** (nhiệt độ °C có thể gần 0 làm MAPE bùng nổ); giải thích lý do trong báo cáo.
- Chi phí mô hình: số tham số, thời gian/epoch, bộ nhớ GPU đỉnh, latency dự báo/batch, throughput (cửa sổ/giây).

## 6. Kiến trúc hệ thống

### 6.1. Cụm máy

- 3 node, mỗi node là một máy Windows 11 chạy dịch vụ trong Docker (backend WSL2).

| Node | Máy | Vai trò |
|---|---|---|
| node-1 (master) | Laptop của bạn | NameNode, Spark master (và ResourceManager nếu dùng YARN), Kafka (khi làm X1), đồng thời là DataNode + Spark worker |
| node-2 | Máy teammate 1 | DataNode + Spark worker |
| node-3 | Máy teammate 2 | DataNode + Spark worker |

- HDFS **hệ số nhân bản 2** cho dữ liệu quan trọng (mỗi block trên 2 trong 3 node; chịu được mất 1 node); xem ngoại lệ cho dữ liệu thô E2/E3 ở dưới.
- **[quyết định của Claude]** Mạng: 3 máy ở 3 mạng wifi khác nhau nên không có LAN chung. Dùng **mạng riêng ảo kiểu Tailscale** (WireGuard, xuyên NAT, mỗi máy có IP cố định dạng 100.x.y.z):
  - Bật **WSL mirrored networking** để WSL/Docker dùng chung giao diện mạng với Windows, kể cả giao diện Tailscale.
  - Container chạy `network_mode: host`. Cấu hình Hadoop/Spark dùng IP/hostname Tailscale cố định, mở cổng trên Windows Firewall cho giao diện Tailscale.
  - Phương án dự phòng: (1) Tailscale cài trong WSL thay vì trên Windows; (2) cuối cùng mới chạy nhiều container trên một máy, khi đó báo cáo phải ghi rõ là mô phỏng.
- **Hệ quả của việc nối qua internet** (báo cáo phải nêu trong phần môi trường và hạn chế):
  - Băng thông giữa các node bằng tốc độ upload internet gia đình (thường vài chục Mbps), chậm hơn LAN hàng chục lần. Mỗi GB nhân bản qua mạng mất vài phút.
  - **Ingest phân tán:** mỗi node tự tải phần dữ liệu của mình từ NOAA và ghi vào HDFS *từ chính node đó*. HDFS đặt bản sao đầu tiên trên DataNode cục bộ, nên chỉ bản sao thứ hai phải đi qua mạng.
  - **[quyết định của Claude]** Hệ số nhân bản 2 cho dữ liệu đã xử lý và tập Việt Nam (cần chịu lỗi). Hệ số nhân bản **1** cho các mức lớn của thang dữ liệu thô chỉ dùng cho E2/E3. Block vẫn phân tán trên 3 node nên vẫn chứng minh được lưu trữ phân tán, nhưng tốn ổ và mạng ít hơn một nửa.
  - Job Spark ưu tiên đọc dữ liệu cục bộ (data locality) và giảm shuffle. Kết quả E3 sẽ bị ảnh hưởng bởi mạng chậm. Đây là điểm cần phân tích thật trong chương 4: speedup đạt được, chỗ nào bị mạng chặn.
  - Nếu nhóm có buổi ngồi chung một mạng wifi, nên dồn các lần đo E3 vào buổi đó và ghi rõ điều kiện mạng của từng lần đo.
- **Tài nguyên:** tổng 56 GB RAM, 30 nhân. Mỗi máy cần chỉnh `.wslconfig` (mặc định WSL chỉ lấy 50% RAM), chừa ~4–6 GB cho Windows. Bộ nhớ executor Spark đặt theo từng node (node-3 nhiều hơn). Máy 16 GB là giới hạn cho baseline Pandas ở E2.
- **[quyết định của Claude]** Spark chạy chế độ standalone cho đơn giản; nếu làm X2 (MapReduce) thì cần YARN, lúc đó cân nhắc chạy Spark trên YARN luôn cho thống nhất. Builder quyết.
- Mỗi lần chạy thí nghiệm hệ thống, ghi cấu hình node (CPU, RAM, ổ, phiên bản Hadoop/Spark/Java/Python).

### 6.2. Luồng dữ liệu

```
NOAA GHCNh (HTTPS)
   │  ingest: tải theo năm/trạm → đẩy thẳng vào HDFS
   ▼
HDFS /raw/ghcnh/{psv,parquet}/year=YYYY/        ← dữ liệu thô, nhân bản 2
   │  Spark: đọc, lọc QC, chọn bản ghi theo nguồn, xử lý mã đặc biệt,
   │         chuẩn hóa đơn vị/thời gian (UTC), loại trùng
   ▼
HDFS /curated/ghcnh/ (Parquet, phân vùng theo country/year)
   │  Spark: chọn trạm Việt Nam, đưa về lưới 3 giờ, lọc trạm theo độ đầy đủ,
   │         nội suy khoảng thiếu ngắn, tính thống kê chuẩn hóa trên train
   ▼
HDFS /features/vn_3h/  ← ma trận thời gian × kênh (Parquet) + file thống kê chuẩn hóa
   │                                   │
   │ export (Kaggle Dataset / local)   │ Spark: tạo cửa sổ trượt cho dự báo
   ▼                                   ▼
Huấn luyện PyTorch (Kaggle / 3070)   Dự báo phân tán trên Spark (batch) ──► HDFS /predictions/
   │ checkpoint (ngoài git)              ▲
   └─────────────────────────────────────┘
(X1) Kafka (phát lại dữ liệu test) → Spark Structured Streaming (giữ 96 mốc gần nhất/trạm) → mô hình → kết quả + dashboard
```

- **[quyết định của Claude]** Phân vùng theo `country/year` thay vì `station/year` như mô tả project, vì ~18.000 trạm/năm × nhiều năm sẽ tạo quá nhiều file nhỏ trên HDFS (vấn đề small-files của NameNode). Nếu nhóm vẫn muốn `station/year` thì chỉ áp dụng cho tập Việt Nam (~30 trạm).
- **[quyết định của Claude]** Cửa sổ trượt cho *huấn luyện* được tạo trong DataLoader của PyTorch từ ma trận thời gian × kênh, không materialize sẵn bằng Spark (materialize làm dữ liệu phình ~96 lần mà không thêm thông tin). Spark tạo cửa sổ cho *dự báo phân tán* và streaming. Báo cáo cần giải thích lựa chọn này.
- Dự báo phân tán: mỗi Spark executor nạp checkpoint (CPU, có thể TorchScript) một lần, xử lý theo lô qua `mapInPandas`/`pandas_udf`. Đây là phần cải tiến về hệ thống.
- **[quyết định của Claude]** Khối lượng cho dự báo phân tán (E5): tập test Việt Nam quá nhỏ (~30 trạm × ~5.800 cửa sổ), ở quy mô đó một tiến trình Python gần như chắc chắn nhanh hơn Spark. Vì vậy E5 đo trên **dữ liệu toàn cầu**:
  - Chạy pipeline làm sạch + lưới 3 giờ cho *tất cả* quốc gia ở các mức của thang dữ liệu. Cùng code với tập Việt Nam, chỉ bỏ bộ lọc quốc gia.
  - Dùng mô hình **theo từng trạm** đã train trên Việt Nam (Baseline A, DLinear) để dự báo cho hàng nghìn trạm toàn cầu. E5 chỉ đo throughput/latency, không đánh giá độ chính xác ngoài Việt Nam.
  - Báo cáo nêu thẳng: ở quy mô nhỏ Spark chậm hơn do chi phí khởi tạo/lập lịch, và chỉ ra điểm hòa vốn khi số trạm/cửa sổ tăng. Đây chính là luận điểm "phù hợp hơn khi dữ liệu tăng" mà đề yêu cầu.
  - Proposed (gộp các trạm Việt Nam) không áp dụng được cho trạm ngoài Việt Nam; chi phí dự báo của nó được so trong E4/E6 trên tập Việt Nam.

### 6.3. Huấn luyện ngoài cụm

Huấn luyện nằm ngoài cụm Big Data (Kaggle/laptop). Báo cáo phải ghi rõ: Hadoop/Spark đảm nhận lưu trữ, xử lý, tạo tập dữ liệu và dự báo; GPU đảm nhận huấn luyện. Tập `/features/vn_3h/` được export từ HDFS sang Kaggle Dataset; checkpoint đưa ngược về HDFS/local để Spark dùng.

## 7. Thí nghiệm hệ thống

| Mã | Thí nghiệm | Biến thay đổi | Đo |
|---|---|---|---|
| E1 | PSV vs Parquet | cùng một tập trạm/năm, hai định dạng | dung lượng trên HDFS, thời gian đọc toàn bộ, thời gian truy vấn lọc theo cột/quốc gia |
| E2 | Pandas (1 máy) vs Spark khi dữ liệu tăng | thang dữ liệu ~1 → 5 → 20 → 80 GB | thời gian xử lý của cùng một job làm sạch/tổng hợp; ghi điểm Pandas hết RAM. Pandas chạy trên node-1 (16 GB), đọc từ đĩa cục bộ, ghi rõ trong báo cáo |
| E3 | Mở rộng Spark | 1 / 2 / 3 node (và số executor/core) ở các mức dữ liệu của E2 | thời gian, speedup, CPU/RAM từng node |
| E4 | Chi phí huấn luyện | iTransformer vs DLinear vs Proposed; số trạm/token | thời gian/epoch, bộ nhớ GPU, số tham số |
| E5 | Dự báo phân tán | 1 tiến trình Python vs Spark 1/2/3 node; số trạm toàn cầu tăng dần (xem 6.2) | throughput (cửa sổ/giây), latency/lô, điểm hòa vốn |
| E6 | Đánh đổi độ chính xác ↔ tốc độ | ba mô hình | biểu đồ MSE vs thời gian huấn luyện/dự báo |
| E7 (X1) | Batch vs streaming | tốc độ phát lại Kafka | latency đầu-cuối, throughput, độ trễ xử lý micro-batch |
| E8 (X2) | MapReduce vs Spark | cùng một job thống kê | thời gian |

- Thang dữ liệu E2/E3: các mức nhỏ lấy một phần trạm của một năm PSV; mức lớn dùng PSV một phần năm hoặc Parquet nhiều năm, miễn tổng thô ≤ ~80–100 GB. Builder chọn tổ hợp cụ thể, ghi lại danh sách file.
- **[quyết định của Claude]** Mỗi cấu hình chạy ≥ 3 lần, báo cáo trung bình ± độ lệch chuẩn; lần chạy đầu (khởi động JVM/cache) ghi riêng.
- CPU/RAM thu bằng công cụ có log (ví dụ `docker stats`/psutil ghi ra file, Spark event log); builder chọn công cụ.

## 8. Repo và khả năng tái lập

- Repo chứa: mã ingest, job Spark, mã mô hình (phần nhóm viết tách khỏi code gốc vendored/submodule), cấu hình Docker/cluster, script chạy thí nghiệm, file kết quả (CSV/JSON nhỏ) và log tóm tắt, notebook vẽ biểu đồ.
- Không commit: dữ liệu thô/đã xử lý, checkpoint, log lớn. `.gitignore` phải chặn các thư mục này.
- Mỗi thí nghiệm sinh một file kết quả có: thời điểm, commit hash, cấu hình, môi trường, số đo.
- Phân biệt rõ trong repo và báo cáo: phần dùng nguyên code gốc (iTransformer, TSLib) và phần nhóm tự viết (pipeline, Proposed, dự báo phân tán, streaming).

## 9. Phân công gợi ý

Nhóm đã chốt:

- **Bạn:** làm toàn bộ phần kỹ thuật và báo cáo: tái hiện, cụm, pipeline, mô hình, thí nghiệm, streaming.
- **2 teammate:** chỉ lo phần lưu trữ, tức là máy của mình làm node-2/node-3:
  - Giữ máy bật và nối mạng (Tailscale) trong các buổi ingest và thí nghiệm.
  - Chạy các script dựng node và ingest do bạn chuẩn bị sẵn trên máy của mình.
  - Không xóa ổ dành cho HDFS.

**Hệ quả:** vì một người làm toàn bộ kỹ thuật, mọi bước dựng node phải được đóng gói thành script/compose chạy được chỉ bằng một vài lệnh, kèm hướng dẫn ngắn cho teammate. Các phần mở rộng X1–X3 **vẫn giữ trong phạm vi** (nhóm đã chốt), làm sau khi xong bước 1–6 ở mục 10.

## 10. Thứ tự làm và ưu tiên

1. Tái hiện iTransformer + DLinear trên Weather (độc lập với cụm, làm ngay).
2. Stack HDFS + Spark trên **một máy** bằng Docker; ingest một phần nhỏ NOAA; job Spark đọc được.
3. Pipeline làm sạch + tập Việt Nam 3 giờ; thống kê mô tả dataset.
4. Baseline A / B / Proposed trên Việt Nam; E4, E6.
5. Mở rộng lên **cụm 3 máy**; E1, E2, E3 với thang dữ liệu.
6. Dự báo phân tán trên Spark; E5.
7. (X1) Streaming Kafka + Structured Streaming; E7.
8. (X2) MapReduce; E8. (X3) vùng dày trạm.
9. Báo cáo 45 trang và sơ đồ System Architecture + Data Processing Pipeline (chương 3).

Bước 1–6 là phần lõi để đáp ứng yêu cầu môn học. Bước 7–8 (X1–X3) vẫn nằm trong phạm vi và được làm sau phần lõi; thiết kế phần lõi không được chặn đường cho chúng (ví dụ: checkpoint và cách tạo cửa sổ dự báo phải dùng lại được cho streaming).

## 11. Để builder tự quyết

- Image Docker và phiên bản Hadoop/Spark/Java/Python cụ thể (miễn tương thích và ghi lại).
- Cách viết job ingest (song song, thử lại khi lỗi mạng NOAA).
- Siêu tham số mô hình trên dữ liệu Việt Nam (xuất phát từ cấu hình Weather/Traffic của paper), early stopping.
- Công cụ đo CPU/RAM, cách vẽ biểu đồ, dashboard cho X1.
- Cấu trúc thư mục repo.
