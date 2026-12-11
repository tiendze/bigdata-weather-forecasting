# Chương 2. Cơ sở lý thuyết

## 2.1. Quan trắc khí tượng và chuỗi thời gian đa biến

Một quan trắc có mã trạm, thời điểm đo và các trường khí tượng. Các trường đi kèm mã chất lượng có thể bị thiếu riêng lẻ, dù bản ghi trạm–thời điểm tồn tại. Nhiều nguồn báo cáo có thể cung cấp giá trị cho cùng một trạm, thời điểm và biến. Quy tắc làm sạch vì vậy cần xử lý theo khóa ở cấp biến, trước khi tái lập bảng rộng cho dự báo. GHCNh được dùng làm nguồn quan trắc lịch sử. Mã trạm và metadata vị trí được dùng để liên kết tọa độ với thứ tự token của mô hình. [NOAA NCEI GHCNh](https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly) · [Quy tắc GHCNh](../docs/notes/ghcnh-rules.md) · [Đọc metadata trạm](../src/bdwf/ml/spatial_metadata.py)

Gọi $L$ là số mốc đầu vào, $H$ là số mốc dự báo và $C$ là số kênh. Một cửa sổ rộng có dạng $X\in\mathbb{R}^{L\times C}$, còn đích có dạng $Y\in\mathbb{R}^{H\times C}$. Với mẫu theo trạm, $C$ là số kênh khí tượng của trạm. Với Proposed, $C=S\times V$, trong đó $S$ là số trạm và $V$ là số biến. Cửa sổ trượt tạo nhiều bài toán dự báo từ cùng một chuỗi. Do hai cửa sổ kề nhau có thể cùng sử dụng một mốc đích, số điểm chấm trong báo cáo đếm từng vị trí trong từng cửa sổ. [Bộ nạp và cửa sổ Việt Nam](../src/bdwf/ml/vn_data.py) · [Mã đánh giá](../src/bdwf/ml/evaluate.py)

## 2.2. Lưu trữ và xử lý phân tán

**HDFS.** Tệp được chia thành các block. NameNode quản lý namespace và metadata vị trí block. DataNode lưu block và phục vụ thao tác đọc, ghi. Hệ số nhân bản quyết định số bản sao của mỗi block. Phân bố block là một yếu tố ảnh hưởng đến thời gian xử lý, vì executor có thể đọc từ đĩa gần nó hoặc truyền dữ liệu qua mạng tùy vị trí dữ liệu. Đồ án dùng `fsck` để xác nhận vị trí và số bản sao của dữ liệu đã nạp. [Tài liệu kiến trúc HDFS](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html) · [Kiểm tra vị trí dữ liệu](../results/cluster/ingest_placement/20261127T072012Z_fda2b08.json)

**Spark.** Driver tạo kế hoạch thực thi và phân lịch task. Executor thực thi task trên các phân vùng dữ liệu. RDD là biểu diễn tập dữ liệu phân tán ở tầng thấp, còn pipeline của nhóm sử dụng chủ yếu Spark DataFrame để lọc, nhóm, biến đổi kiểu dữ liệu và tính các hàm cửa sổ. Các phép gộp theo khóa hoặc sắp xếp lại dữ liệu có thể cần shuffle, tức truyền dữ liệu giữa các phân vùng. Khi tác vụ hoàn tất nhanh, thời gian khởi tạo và lập lịch chiếm tỷ trọng đáng kể. Khi dữ liệu tăng, khả năng xử lý theo phân vùng và bộ nhớ của nhiều máy trở nên quan trọng hơn. [Tài liệu Spark SQL và DataFrame](https://spark.apache.org/docs/3.5.3/sql-programming-guide.html) · [Thiết kế benchmark E2/E3](../docs/superpowers/plans/2026-10-26-phase-05-cluster-3-nodes.md)

**PSV và Parquet.** PSV lưu mỗi bản ghi thành một dòng văn bản với dấu `|` phân tách trường. Parquet tổ chức dữ liệu theo cột, hỗ trợ mã hóa, nén và đọc phần cột mà truy vấn cần. Do hai định dạng có cách biểu diễn khác nhau, E1 kiểm tra số dòng và kết quả truy vấn rồi mới đối chiếu thời gian. Tỷ lệ dung lượng đo được phụ thuộc vào tập tệp cụ thể. [Tài liệu Apache Parquet](https://parquet.apache.org/docs/overview/) · [Bảng E1](../results/benchmarks/E1/summary.csv)

**YARN và Hadoop MapReduce.** YARN phân bổ tài nguyên cho ứng dụng trên cụm. Hadoop Streaming cho phép mapper và reducer trao đổi dữ liệu dạng văn bản với framework, nên có thể viết bằng Python. Mapper của E8 sinh khóa trạm–năm và các bộ đếm. Sau bước shuffle và sort, reducer cộng các giá trị theo khóa. Đối chứng Spark thực hiện phép gộp tương đương bằng DataFrame. [Mã thống kê MapReduce](../src/bdwf/mapreduce/station_year.py) · [Kế hoạch E8](../docs/superpowers/plans/2026-10-26-phase-08-mapreduce-dense-region.md)

## 2.3. Kafka và Structured Streaming

Kafka lưu các bản tin theo topic và phân vùng. Consumer đọc từ offset đã biết. Trong đồ án, producer phát lại quan trắc lịch sử theo thứ tự thời gian vào topic `observations`. Spark Structured Streaming đọc dữ liệu theo micro-batch và duy trì trạng thái riêng theo trạm. Sau khi có đủ dữ liệu lịch sử, trạng thái tạo một cửa sổ dự báo mới. Chu kỳ trigger quy định thời gian kiểm tra dữ liệu mới, còn thời gian xử lý từng micro-batch phụ thuộc lượng dữ liệu và công việc phải thực hiện. Khi lượng đến vượt khả năng xử lý trong một khoảng đủ dài, hàng đợi có thể tăng và làm độ trễ đầu-cuối tăng. [Tài liệu Structured Streaming 3.5.3](https://archive.apache.org/dist/spark/docs/3.5.3/structured-streaming-programming-guide.html) · [Producer của nhóm](../src/bdwf/streaming/producer.py) · [Trạng thái theo trạm](../src/bdwf/streaming/state.py)

## 2.4. Mô hình dự báo và các biến thể Proposed

### 2.4.1. iTransformer và DLinear

iTransformer chiếu toàn bộ lịch sử của một biến thành một token. Self-attention trao đổi thông tin giữa các token biến trong cùng một mẫu. Mạng feed-forward học biểu diễn phi tuyến cho từng token và đầu dự báo ánh xạ biểu diễn sang chuỗi tương lai. Trong Baseline A, một mẫu chứa các biến của một trạm. Nhóm dùng chung trọng số của một mô hình cho các mẫu từ nhiều trạm. [Bài báo iTransformer](https://arxiv.org/abs/2310.06625) · [Lớp bọc trong đồ án](../src/bdwf/ml/models.py)

DLinear phân rã chuỗi thành thành phần xu hướng bằng trung bình trượt và phần dư. Các phép chiếu tuyến tính dự báo hai thành phần rồi cộng chúng thành đầu ra. DLinear được chọn làm Baseline B vì kiến trúc gọn và có thể kiểm tra mức chi phí của một mô hình tuyến tính trong cùng giao thức dự báo theo trạm. [Bài báo LTSF-Linear và DLinear](https://arxiv.org/abs/2205.13504) · [Cấu hình DLinear](../config/vn_models.yaml)

### 2.4.2. Token trạm–biến và embedding vị trí

P-V1 mở rộng đầu vào của iTransformer để một mẫu chứa các chuỗi đồng thời của nhiều trạm. Mỗi cặp trạm–biến là một token. Một token nhiệt độ tại trạm có thể trao đổi thông tin với cả biến khác cùng trạm và biến tại trạm khác. Bố cục này giữ các cặp trong thứ tự trạm rồi đến biến, nhất quán giữa dữ liệu, mô hình và đánh giá. [Lớp bọc mô hình](../src/bdwf/ml/models.py) · [Bộ nạp dữ liệu](../src/bdwf/ml/vn_data.py)

P-V2 bổ sung một vector vị trí cho mỗi trạm. Với vĩ độ $\varphi$, kinh độ $\lambda$ và độ cao $h$ tính bằng mét, nhóm biểu diễn vị trí bằng $(\cos\varphi\cos\lambda,\ \cos\varphi\sin\lambda,\ \sin\varphi,\ h/1000)$. Ba thành phần đầu là tọa độ trên mặt cầu đơn vị. Lớp chiếu tuyến tính biến vector bốn chiều thành embedding rồi cộng vào biểu diễn thời gian của các token thuộc cùng trạm. Với chiều ẩn 512, lớp chiếu không bias bổ sung 2.048 tham số. [Mã tạo đặc trưng vị trí](../src/bdwf/ml/spatial_metadata.py) · [Mã embedding](../src/bdwf/ml/spatial_models.py) · [Bảng số tham số](../results/models/vietnam/summary/model_comparison.csv)

### 2.4.3. Attention hai trục và P-V5

P-V4 tổ chức các token thành một lưới $S\times V$. Lượt đầu áp dụng attention giữa các biến trong từng trạm. Lượt sau dùng biểu diễn đã cập nhật để áp dụng attention giữa các trạm cho từng biến. Hai lượt dùng chung bộ chiếu attention của mỗi lớp encoder. P-V5 cộng embedding vị trí của P-V2 trước khi dữ liệu vào encoder của P-V4. Cách ghép này cho phép dùng P-V4 làm đối chứng trực tiếp khi đánh giá embedding vị trí. [Mã P-V4](../src/bdwf/ml/factorized_models.py) · [Ghép biến thể trong CLI](../src/bdwf/ml/run_vn.py)

Nếu chỉ đếm số phần tử điểm attention theo một head trong một mẫu, attention toàn bộ có $(SV)^2$ phần tử. Hai lượt attention của P-V4 có $SV^2+VS^2$ phần tử. Với 22 trạm và 8 kênh, hai biểu thức cho 30.976 và 5.280 phần tử. Phép đếm này mô tả ma trận điểm. Thời gian mỗi epoch còn bao gồm các bộ chiếu, đổi bố cục tensor, kích hoạt kernel, cập nhật gradient và đọc dữ liệu. E4 đo trực tiếp các chi phí đó trong thiết lập của nhóm. [Mã attention hai trục](../src/bdwf/ml/factorized_models.py) · [Bảng số đo E4/E6](../results/models/vietnam/summary/model_comparison.csv)

## 2.5. Chuẩn hóa, mặt nạ và chỉ số đánh giá

Với từng cặp trạm–biến, giá trị quan trắc $x$ được chuẩn hóa thành $z=(x-\mu)/\sigma$, với thống kê được tính từ các quan trắc hợp lệ của tập train. Mặt nạ $m_i$ ghi vị trí nào có quan trắc dùng làm đích. Đặt $e_i=\hat z_i-z_i$, các chỉ số chuẩn hóa là $\mathrm{MSE}=\sum_i m_i e_i^2/\sum_i m_i$ và $\mathrm{MAE}=\sum_i m_i|e_i|/\sum_i m_i$. MSE phạt mạnh các sai số lớn vì dùng bình phương. Khi đọc RMSE nhiệt độ theo °C, các giá trị của kênh nhiệt độ được chuyển về đơn vị gốc theo từng trạm trước khi tính căn bậc hai của sai số bình phương trung bình. [Chuẩn hóa trên Spark](../src/bdwf/spark/normalize.py) · [Hàm đánh giá](../src/bdwf/ml/evaluate.py)

E4 đo số tham số, thời gian mỗi epoch và bộ nhớ CUDA đỉnh. E6 ghép MSE với tổng thời gian vòng batch huấn luyện và số cửa sổ toàn mạng dự báo mỗi giây. Với A/B, thông lượng theo mẫu trạm được chia cho số trạm để quy về cửa sổ toàn mạng. Với Proposed, mỗi mẫu đã chứa đủ trạm. E7 dùng chênh lệch thời điểm xử lý và thời điểm gửi trên cùng máy để tính các phân vị độ trễ. [Đo chi phí huấn luyện](../src/bdwf/ml/run_vn.py) · [Cách xây bảng E6](../src/bdwf/experiments/model_analysis/e6_tradeoff.py) · [Quy ước đo E7](../docs/superpowers/plans/2026-10-26-phase-07-streaming-x1.md)
