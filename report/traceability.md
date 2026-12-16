# Truy vết số liệu báo cáo

| Hạng mục | Số đo và cách đọc | Bảng hoặc bản ghi nguồn |
|---|---|---|
| Môi trường cụm | Số CPU logic và RAM mà WSL nhìn thấy, phiên bản Hadoop, Spark, Java, Python | [Node-1](../results/cluster/env/node-1.json) · [Node-2](../results/cluster/env/node-2.json) · [Node-3](../results/cluster/env/node-3.json) |
| Cụm và dữ liệu HDFS | DataNode thực, vị trí block benchmark, kiểm tra nhân bản | [HDFS report](../results/cluster/env/cluster_hdfs_report_20261120.txt) · [Vị trí tệp thang 80 GB](../results/cluster/ingest_placement/20261127T072012Z_fda2b08.json) · [Bản ghi fsck](../results/cluster/fsck/) |
| Tập Việt Nam | Số trạm giữ lại, số mốc và cột, tỷ lệ ô có quan trắc gốc | [Build](../results/pipeline/build/20261031T072001Z_112990b.json) · [Export](../results/pipeline/export/20261031T090808Z_a898fc2.json) |
| Tái hiện Weather | MSE và MAE theo mốc, chênh lệch so với bảng tham chiếu | [Đối chiếu CSV](../results/models/weather/comparison.csv) · [Tham chiếu paper](../results/models/weather/paper_reference.csv) · [Giải thích chênh lệch](../results/models/weather/comparison.md) |
| E1 | Dung lượng và thời gian cho hai định dạng, số dòng đọc toàn bộ và truy vấn lọc | [Bảng E1](../results/benchmarks/E1/summary.csv) · [Bản ghi E1](../results/benchmarks/E1/20261128T051511Z_0c0ebee.json) |
| E2 | Thời gian theo engine và mức dữ liệu, trạng thái bộ nhớ của Pandas | [Bảng E2](../results/benchmarks/E2/summary.csv) · [Biểu đồ E2](../results/figures/e2.png) |
| E3 | Thời gian, tổng lõi và số worker, điều kiện mạng và tài nguyên theo máy | [Bảng E3](../results/benchmarks/E3/summary.csv) · [Tài nguyên theo node](../results/benchmarks/E3/monitor/20261129T110542Z_a5ccab6.json) · [Speedup](../results/figures/e3_speedup.png) |
| Mô hình Việt Nam | MSE đa biến, RMSE nhiệt độ và đường dẫn từng cặp bản ghi độ chính xác–chi phí | [Bảng mô hình](../results/models/vietnam/summary/model_comparison.csv) · [Phiên P-V1/P-V4](../results/models/vietnam/factorized/sessions/8a94f61cc157485e8300a165817e94c4/summary.csv) · [Phiên P-V4/P-V5](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/summary.csv) |
| E4 | Thời gian mỗi epoch, bộ nhớ CUDA cấp phát đỉnh, số tham số | [Bảng mô hình](../results/models/vietnam/summary/model_comparison.csv) · [Các JSON gốc dẫn ở mục E4](ch4-thuc-nghiem.md) |
| E5 | Thông lượng theo cửa sổ trạm và điểm hòa vốn nội suy của A/B | [Bảng E5](../results/benchmarks/E5/summary.csv) · [Bản ghi nội suy](../results/benchmarks/E5/break_even.json) |
| E6 | MSE đa biến theo tổng thời gian huấn luyện và thông lượng cửa sổ toàn mạng | [Bảng E6](../results/models/vietnam/summary/e6_tradeoff.csv) · [Thời gian huấn luyện](../results/figures/e6_mse_vs_train_time.png) · [Thông lượng dự báo](../results/figures/e6_mse_vs_throughput.png) |
| E7b | Latency, thông lượng theo bản tin và cửa sổ mạng, tồn đọng ở hai mức tải; đối chiếu batch, ca lỗi và khôi phục | [Bảng E7b](../results/benchmarks/E7b/summary.csv) · [Bảng kiểm tra](../results/benchmarks/E7b/checks.csv) · [Các JSON gốc](../results/benchmarks/E7b/) |
| E7a / X1 | Latency theo tốc độ phát lại, thông lượng bản tin, đối chiếu dự báo batch và streaming | [Bảng E7](../results/benchmarks/E7/summary.csv) · [Kiểm tra dự báo](../results/benchmarks/E7/checks/20261202T134531Z_f9a76e5.json) · [Ảnh dashboard](../results/figures/x1_dashboard.png) |
| E8 / X2 | Thời gian MapReduce và Spark, kiểm tra số dòng sai khác ở 1 và 5 GB | [Bảng E8](../results/benchmarks/E8/summary.csv) · [Bản ghi 1 GB](../results/benchmarks/E8/20261209T053321Z_a9e7c9a.json) · [Bản ghi 5 GB](../results/benchmarks/E8/20261209T101442Z_a9e7c9a.json) |
| X3 | Độ phủ California và chi phí theo số token với cùng nhóm trạm chấm điểm | [Báo cáo độ phủ giờ](../results/benchmarks/X3/annual_coverage_1h.json) · [Export California](../results/pipeline/export/20261210T161136Z_18ed638.json) · [Bảng X3](../results/benchmarks/X3/summary.csv) |

Các đường dẫn lịch sử trong trường cấu hình của một số JSON được ghi ở môi trường cụm hoặc Kaggle. Khi tra cứu trong repo, dùng tên bản ghi và thư mục nhóm trong bảng này. [Quy ước thư mục kết quả](../results/README.md)
