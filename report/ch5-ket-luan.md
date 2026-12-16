# Chương 5. Kết luận và hướng phát triển

## 5.1. Kết luận về hệ thống

Đồ án triển khai được pipeline từ dữ liệu quan trắc NOAA đến dự báo trên cụm ba máy. HDFS lưu dữ liệu theo các tầng raw, curated và features, đồng thời cung cấp vị trí block để kiểm tra dữ liệu nằm trên các máy đã phân công. Spark làm sạch và dựng tập theo quy tắc cấu hình, tạo đầu vào cho PyTorch, chạy dự báo theo lô và ghi kết quả. Pipeline Việt Nam dùng lưới 3 giờ, 22 trạm và mặt nạ quan trắc để huấn luyện và kiểm tra theo thời gian. [Kiểm chứng phân bố dữ liệu](../results/cluster/ingest_placement/20261127T072012Z_fda2b08.json) · [Tập Việt Nam đã xuất](../results/pipeline/export/20261031T090808Z_a898fc2.json) · [Kiến trúc](../docs/architecture.md)

Kết quả hệ thống cho thấy lợi ích phân tán phụ thuộc quy mô và tác vụ. Pandas nhanh hơn với hai mức đầu vào nhỏ đã đo trong E2. Spark hoàn thành mức 80 GB, trong khi lượt Pandas 20 GB chạm ngưỡng bộ nhớ của thí nghiệm. Ở E3, số worker, lõi, mạng và vị trí block cùng thay đổi giữa các cấu hình. Với E5, Baseline A có cấu hình Spark hai node vượt một tiến trình từ vùng giữa 100 và 500 trạm. Cấu hình ba node của A và các cấu hình của B chưa vượt một tiến trình trong thang đã đo. Các kết quả này cho phép chọn cấu hình theo công việc cụ thể. [E2](../results/benchmarks/E2/summary.csv) · [E3](../results/benchmarks/E3/summary.csv) · [E5 và điểm hòa vốn](../results/benchmarks/E5/break_even.json)

Hadoop MapReduce và Spark cho đầu ra khớp ở hai mức E8, với lợi thế thời gian rõ hơn cho Spark ở 5 GB. Luồng X1 chứng minh có thể phát lại quan trắc qua Kafka, suy luận và cập nhật dashboard. E7a cho thấy độ trễ tăng khi tốc độ gửi vượt khả năng xử lý của luồng local trên node-1. E7b đưa P-V5 vào luồng cho cả 22 trạm, theo kịp khoảng 33 cửa sổ mạng mỗi giây với p95 8,55 giây và khớp dự báo batch. [E8](../results/benchmarks/E8/summary.csv) · [E7a](../results/benchmarks/E7/summary.csv) · [E7b](../results/benchmarks/E7b/summary.csv) · [Dashboard X1](../results/figures/x1_dashboard.png)

## 5.2. Kết luận về mô hình

Trên Weather, MSE tái hiện nằm gần giá trị bài báo trong các cấu hình đã đo. Trên tập Việt Nam, P-V1 là đối chứng gộp trạm, P-V2 bổ sung vị trí, P-V4 tách attention theo hai trục và P-V5 kết hợp hai cải tiến. Trong các lượt chạy đã lưu, P-V5 có MSE chuẩn hóa thấp nhất ở 1, 2, 5 và 7 ngày. P-V2 có RMSE nhiệt độ thấp nhất ở 5 và 7 ngày, đồng thời giữ được thông lượng gần P-V1. [Đối chiếu Weather](../results/models/weather/comparison.md) · [Kết quả dự báo Việt Nam](../results/models/vietnam/summary/model_comparison.csv) · [Bảng E6](../results/models/vietnam/summary/e6_tradeoff.csv)

P-V5 phù hợp với mục tiêu giảm MSE đa biến trong thiết lập đã đo. P-V2 là lựa chọn có chi phí thấp hơn khi tốc độ suy luận có vai trò lớn, đồng thời đạt RMSE nhiệt độ tốt ở hai mốc dài. Phiên ghép cặp cho thấy thêm embedding vị trí vào P-V4 giảm MSE 0,42–1,12% trong khi thông lượng chênh dưới 0,69%. Kết luận dựa trên một seed và các điều kiện đo được ghi lại. [Phiên P-V4/P-V5](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/summary.csv) · [Đánh đổi E6](../results/figures/e6_mse_vs_throughput.png)

X3 đưa Proposed gốc từ 48 đến 528 token tại mốc dự báo 24 giờ. Tất cả năm mức hoàn thành trên Tesla T4, với chi phí huấn luyện và bộ nhớ tăng khi số token tăng. Thêm trạm đầu vào không cải thiện MSE trên nhóm sáu trạm chấm điểm trong lượt chạy này. Kết quả X3 thiết lập mốc tham chiếu để đo tiếp các biến thể không gian khi số trạm tăng. [Bảng X3](../results/benchmarks/X3/summary.csv) · [Chi phí X3](../results/figures/x3_cost.png)

## 5.3. Giới hạn của kết quả

| Phạm vi | Giới hạn cần giữ khi diễn giải |
|---|---|
| Dữ liệu Việt Nam | 22 trạm đạt ngưỡng độ phủ và bước lưới 3 giờ. Sai số gộp phản ánh nhóm trạm, tám kênh và giai đoạn test được chọn. [Bản ghi build](../results/pipeline/build/20261031T072001Z_112990b.json) |
| So sánh mô hình | Mỗi cấu hình chính có một seed. Một số dòng đến từ các phiên Kaggle khác nhau. So sánh ghép cặp P-V4/P-V5 có cùng phiên và đầu vào. [Bảng mô hình](../results/models/vietnam/summary/model_comparison.csv) |
| Hiệu năng cụm | Máy có cấu hình khác nhau. Mạng Tailscale và vị trí block thay đổi điều kiện đọc. Kết quả E3 và E5 gắn với phiên và topology đã ghi. [E3](../results/benchmarks/E3/summary.csv) · [E5](../results/benchmarks/E5/summary.csv) |
| Dự báo theo luồng | X1 dùng dữ liệu lịch sử phát lại và chạy local trên node-1. E7a nhận cả các giá trị đã nội suy sẵn từ quan trắc của mốc sau, còn E7b loại chúng. E7b xử lý mạng trạm trong một task nên không nhanh hơn khi thêm worker. Các ca lỗi do nhóm tạo có kiểm soát, chưa bao phủ việc trạm mất kết nối dài ngày. [Bản ghi luồng](../results/benchmarks/E7/stream_runs/20261203T082215Z_364c2f4.json) · [Kiểm tra E7b](../results/benchmarks/E7b/checks.csv) |
| Khả năng mở rộng mô hình | X3 đo Proposed gốc ở mốc 24 giờ với cùng sáu trạm chấm điểm. Kết quả chưa bao phủ các biến thể P-V2, P-V4, P-V5 ở các mức lớn. [Bảng X3](../results/benchmarks/X3/summary.csv) |

## 5.4. Hướng phát triển

1. Lặp huấn luyện các biến thể theo nhiều seed và báo cáo độ biến động trong từng mốc. Ưu tiên cặp P-V4/P-V5 vì mức cải thiện MSE trong phiên hiện tại nhỏ và đồng nhất về dấu. [Bảng so sánh ghép cặp](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/summary.csv)
2. Đo P-V2, P-V4 và P-V5 trên cùng thang X3 để kiểm tra lợi ích của embedding và attention hai trục khi số token tăng. Giữ nhóm chấm điểm, cách chia và giao thức đo chi phí như lượt X3 hiện tại. [Thiết kế X3](../docs/superpowers/plans/2026-10-26-phase-08-mapreduce-dense-region.md) · [CLI X3](../src/bdwf/experiments/x3_scaling.py)
3. Đo lại E3 trên cùng mạng cục bộ và kiểm soát vị trí block để tách tác động của băng thông khỏi số worker. Đối với E5, tách thời gian chuẩn bị, lập lịch, suy luận và ghi đầu ra để giải thích rõ hơn điểm hòa vốn. [Thiết kế E3](../docs/superpowers/plans/2026-10-26-phase-05-cluster-3-nodes.md) · [Thiết kế E5](../docs/superpowers/plans/2026-10-26-phase-06-distributed-inference.md)
4. Mở rộng các ca lỗi của E7b sang trạm mất kết nối dài ngày và đo sai số dự báo so với quan trắc khi thiếu trạm. Tìm mức tải làm E7b quá tải. [Trạng thái E7b](../src/bdwf/streaming/network_state.py) · [Kiểm tra E7b](../results/benchmarks/E7b/checks.csv)
