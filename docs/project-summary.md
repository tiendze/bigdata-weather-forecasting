# Project summary — Hệ thống dự báo thời tiết trên dữ liệu lớn

> Bản đọc nhanh bằng tiếng Việt, dành cho người mới tìm hiểu project. Đối chiếu mã nguồn và kết quả có trong repo ngày 11/11/2026. Trạng thái bên dưới phản ánh bằng chứng lưu trong repo, không phải kiểm tra các dịch vụ đang chạy.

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
    G -. Bước dự kiến tiếp theo .-> I[Spark: dự báo phân tán trên cụm thật]
```

| Thành phần | Vai trò dễ hiểu | Phần tương ứng trong repo |
|---|---|---|
| HDFS | Kho chứa dữ liệu thô và đã xử lý; thiết kế cuối cùng lưu trên nhiều máy | `infra/`, `src/bdwf/ingest/hdfs.py` |
| Ingest | Tải dữ liệu NOAA, ghi manifest để theo dõi và hỗ trợ chạy lại | `src/bdwf/ingest/` |
| Spark | Dọn dữ liệu và biến các bản ghi rời rạc thành chuỗi thời gian dùng được | `src/bdwf/spark/` |
| PyTorch | Học quy luật từ dữ liệu quá khứ và tạo mô hình dự báo | `src/bdwf/ml/` |
| Experiments | Tổng hợp kết quả, so sánh mô hình và vẽ biểu đồ | `src/bdwf/experiments/`, `results/` |

**Huấn luyện hiện chạy ngoài cụm bằng PyTorch.** Spark phụ trách pipeline dữ liệu; thiết kế còn có bước dùng checkpoint để dự báo phân tán. Hạ tầng một máy hiện có là Docker trên WSL2. Kiến trúc đích là 3 laptop nối qua Tailscale; cần phân biệt kiến trúc này với triển khai một máy đã có kết quả.

## 3. Dữ liệu được biến đổi như thế nào?

Nguồn chính là **NOAA GHCNh**, hỗ trợ định dạng PSV và Parquet. Tập Việt Nam được xây cho giai đoạn **2010–2025**.

Pipeline chính gồm:

1. **Tải dữ liệu:** chọn năm, quốc gia và định dạng; đưa vào vùng `/raw/ghcnh/` trên HDFS.
2. **Làm sạch:** đọc mã chất lượng, giá trị thiếu và quy tắc lựa chọn bản ghi trong [ghcnh_rules.yaml](../config/ghcnh_rules.yaml); tạo bảng `/curated/ghcnh/`.
3. **Đưa về lưới 3 giờ:** đồng bộ các trạm về cùng trục thời gian, lọc trạm đạt độ phủ tối thiểu 80%.
4. **Tạo đặc trưng:** nhiệt độ, nhiệt độ điểm sương, độ ẩm tương đối, áp suất, tốc độ gió, sin hướng gió, cos hướng gió và tầm nhìn — tổng cộng **8 kênh/trạm**. Áp suất dùng số đo mực biển, thiếu thì lấy altimeter dự phòng.
5. **Xử lý thiếu:** chỉ nội suy khoảng thiếu ngắn tối đa 2 mốc; khoảng dài được biểu diễn bằng mask. Mask cho biết điểm nào đủ điều kiện dùng để tính loss/metric, tránh coi giá trị điền vào là quan trắc thật.
6. **Chuẩn hóa và xuất dữ liệu:** tính thống kê z-score trên train; xuất giá trị, mask, thống kê và metadata. Đầu vào còn thiếu dài được điền 0 sau chuẩn hóa khi nạp vào PyTorch.

Hướng gió được đổi sang sin/cos vì góc 359° và 1° thực tế rất gần nhau. Pipeline giữ bước 3 giờ, không nội suy thành chuỗi 1 giờ.

Kết quả build đã lưu ghi nhận **22 trạm**, **46.752 mốc thời gian**, tương ứng **176 cột đặc trưng** khi gộp trạm. Dạng dài có **1.028.544 dòng trạm × thời điểm**. Đây là lưới đầu ra có cả vị trí thiếu, không phải số quan trắc thật đầy đủ.

Nguồn: [build_dataset.py](../src/bdwf/spark/build_dataset.py), [features.py](../src/bdwf/spark/features.py), [kết quả build](../results/pipeline/build/20261031T072001Z_112990b.json).

## 4. Ba mô hình đang được so sánh

| Tên | Mô hình | Một mẫu đầu vào | Ý tưởng |
|---|---|---|---|
| Baseline A | iTransformer | Chuỗi 8 kênh của một trạm | Học quan hệ giữa các biến trong trạm |
| Baseline B | DLinear | Chuỗi 8 kênh của một trạm | Mốc so sánh đơn giản, ít tham số và chi phí thấp |
| Proposed / P | iTransformer gộp trạm | Chuỗi 176 kênh của toàn bộ 22 trạm | Cho phép học quan hệ cả giữa biến lẫn giữa các trạm |

**A và B dùng chung một mô hình trên các mẫu của nhiều trạm**, mỗi mẫu chỉ chứa một trạm; không phải huấn luyện một mạng riêng cho từng trạm. P nhận toàn bộ các trạm trong cùng một mẫu.

Với iTransformer, token biểu diễn một chuỗi biến. Ở P, token là một cặp **trạm × biến**: chẳng hạn nhiệt độ trạm X và áp suất trạm Y là hai token. Giả thuyết là thông tin giữa các trạm có thể hỗ trợ dự báo.

Phần đề xuất hiện nằm ở cách tổ chức dữ liệu và dùng iTransformer gộp trạm. Code kiến trúc iTransformer/DLinear lấy từ `third_party/Time-Series-Library`; nhóm viết lớp bọc, dataset Việt Nam, xử lý mask, vòng train và đánh giá riêng. Thay look-back hay siêu tham số được coi là phân tích thực nghiệm.

Nguồn: [run_vn.py](../src/bdwf/ml/run_vn.py), [vn_data.py](../src/bdwf/ml/vn_data.py), [models.py](../src/bdwf/ml/models.py).

## 5. Cách huấn luyện và đánh giá

Các mô hình dùng cùng cách chia thời gian để so sánh công bằng:

| Tập | Giai đoạn | Mục đích |
|---|---|---|
| Train | 2010–2021 | Học trọng số, tính thống kê chuẩn hóa |
| Validation | 2022–2023 | Chọn checkpoint tốt và dừng sớm |
| Test | 2024–2025 | Đánh giá trên dữ liệu tương lai chưa dùng để học |

Look-back mặc định **96 mốc = 12 ngày**. Horizon **8/16/40/56 mốc = 1/2/5/7 ngày**. Một lần dự báo trả về cả chuỗi horizon, chứ không chỉ giá trị ở ngày cuối.

Repo báo MSE/MAE trên dữ liệu chuẩn hóa và MAE/RMSE theo đơn vị vật lý. Sai số càng thấp càng tốt. Các mô hình được chấm trên cùng tập điểm đích có mask hợp lệ. Chỉ số tổng hợp qua nhiều kênh không thể đọc trực tiếp thành “sai bao nhiêu độ C”; cần xem cột metric riêng của nhiệt độ.

## 6. Kết quả hiện có nói gì?

Bảng dưới lấy từ [accuracy.csv](../results/models/vietnam/summary/accuracy.csv), làm tròn 4 chữ số, với look-back 96:

| Khoảng dự báo | A: MSE | B: MSE | P: MSE | MSE thấp nhất |
|---|---:|---:|---:|---|
| 1 ngày | 0,4124 | 0,4483 | 0,4128 | A |
| 2 ngày | 0,4795 | 0,5039 | 0,4727 | P |
| 5 ngày | 0,5722 | 0,5743 | 0,5631 | P |
| 7 ngày | 0,5941 | 0,5932 | 0,5908 | P |

Trong các lần chạy đã lưu, P có MSE tốt nhất ở 3/4 horizon, mức cải thiện so với A còn nhỏ. P không thắng mọi metric: ví dụ MAE chuẩn hóa ở horizon 7 ngày của A thấp hơn P. Ở horizon 2 ngày, MAE nhiệt độ của P khoảng **1,29°C**, A khoảng **1,32°C**, B khoảng **1,47°C**, tính trên chuỗi dự báo và các điểm hợp lệ.

[e6_tradeoff.csv](../results/models/vietnam/summary/e6_tradeoff.csv) cho thấy thời gian vòng train được ghi nhận của P thấp hơn A ở cả bốn horizon. Cần đọc cùng số epoch và định nghĩa phép đo: số mẫu của A/P khác nhau, nên `network_windows_per_s` không đại diện cho cùng lượng đầu ra vật lý. Đây chưa phải số đo tăng tốc trên cụm nhiều máy, cũng chưa đủ để kết luận ưu thế có ý nghĩa thống kê qua nhiều seed.

Ngoài dữ liệu Việt Nam, repo có nhánh **tái hiện Weather benchmark** để kiểm tra việc sử dụng mô hình so với paper. Các lần chạy này có bảng đối chiếu riêng tại [weather/comparison.md](../results/models/weather/comparison.md); không trộn số của Weather benchmark với tập Việt Nam vì dữ liệu và giao thức khác nhau.

## 7. Hiện đã làm đến đâu?

| Hạng mục | Bằng chứng hiện có |
|---|---|
| Tái hiện Weather | Có notebook, kết quả JSON và bảng so sánh với paper |
| HDFS + Spark một máy | Có Docker Compose, script, manifest và kết quả đọc dữ liệu |
| Pipeline Việt Nam | Có code làm sạch, build, export và kết quả chạy trên HDFS một máy |
| Train A/B/P | Có đủ bảng 3 mô hình × 4 horizon, chi phí và phân tích look-back/số trạm |
| Checkpoint CPU | Log ngày 09/11/2026 ghi 23/23 checkpoint nạp và forward được trên 3 cửa sổ test mỗi checkpoint |
| Cụm 3 máy thật | Có thiết kế và kế hoạch; chưa thấy cấu hình triển khai nhiều node và kết quả chứng minh trong các file được kiểm tra |
| Dự báo phân tán Spark | Có kế hoạch phase 6; chưa thấy module inference phân tán và kết quả E5 trong source/results hiện tại |
| Kafka/streaming, MapReduce, vùng dày trạm | Là các hướng mở rộng X1–X3 trong kế hoạch |

Kiểm tra checkpoint CPU là bước chuẩn bị để đưa mô hình vào Spark executor, chưa chứng minh bước dự báo phân tán đã hoàn thành. Log chỉ đối chiếu CPU/GPU ở những checkpoint có file dự báo GPU để so sánh. Nguồn: [vn_ckpt_check](../results/models/vietnam/checks/20261109T090332Z_9750cce.json).

## 8. Nên đọc file nào để hiểu tiếp?

| Muốn hiểu | Đọc |
|---|---|
| Yêu cầu đồ án và tiêu chí đạt | [PRD.md](PRD.md) |
| Kiến trúc đích và luồng dữ liệu | [architecture.md](architecture.md) |
| Cách dựng hạ tầng một máy | [infra/README.md](../infra/README.md) |
| Luật làm sạch dữ liệu NOAA | [ghcnh-rules.md](notes/ghcnh-rules.md) |
| Các bước tạo tập Việt Nam | [build_dataset.py](../src/bdwf/spark/build_dataset.py) |
| Cách chạy một cấu hình train | [run_vn.py](../src/bdwf/ml/run_vn.py), [vn_models.yaml](../config/vn_models.yaml) |
| Kết quả mô hình | [accuracy.csv](../results/models/vietnam/summary/accuracy.csv), [cost.csv](../results/models/vietnam/summary/cost.csv) |
| Thực hành trên Kaggle | [kaggle_vn_train.ipynb](../notebooks/kaggle_vn_train.ipynb), [kaggle_vn_analysis.ipynb](../notebooks/kaggle_vn_analysis.ipynb) |

Để giới thiệu ngắn với người khác: “Nhóm xây pipeline HDFS và Spark để xử lý dữ liệu khí tượng NOAA thành chuỗi Việt Nam 3 giờ, rồi so sánh iTransformer, DLinear và iTransformer gộp trạm. Hiện đã có tập dữ liệu và kết quả mô hình; phần cụm nhiều máy và dự báo phân tán cần tiếp tục triển khai, đo kiểm.”
