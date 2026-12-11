# Checklist nội dung báo cáo

| Câu hỏi trong PRD | Trả lời theo kết quả đã đo |
|---|---|
| Vì sao nhanh hoặc chậm hơn? | E1 quan sát lợi thế của Parquet trên cùng cặp đầu vào. E2 và E5 ghi ảnh hưởng của quy mô và chi phí điều phối. E3 thay đổi đồng thời worker, lõi và vị trí đọc, nên báo cáo tách kết quả quan sát khỏi giả thuyết về nguyên nhân. [E1](../results/benchmarks/E1/summary.csv) · [E2](../results/benchmarks/E2/summary.csv) · [E3](../results/benchmarks/E3/summary.csv) |
| Vì sao độ trễ đổi khi phát lại nhanh hơn? | E7 cho thấy mức đưa vào cao nhất vượt khả năng xử lý và p95 tăng. Dự báo theo luồng còn có thời gian chờ micro-batch. [E7](../results/benchmarks/E7/summary.csv) |
| Khi dữ liệu tăng thì sao và điểm hòa vốn nằm ở đâu? | E2 cho thấy Spark hoàn thành mức 80 GB, còn Pandas chạm giới hạn của phép đo ở mức 20 GB. Điểm hòa vốn của Baseline A trong E5 là ước lượng nội suy cho những cấu hình có giao điểm trong thang đo. [E2](../results/benchmarks/E2/summary.csv) · [Hòa vốn E5](../results/benchmarks/E5/break_even.json) |
| Hadoop và Spark đóng góp gì? | Hadoop HDFS cung cấp lưu trữ, phân bố block và bản sao dữ liệu. Spark thực hiện làm sạch, tạo tập và suy luận. YARN/MapReduce dùng trong đối chứng E8. [Kiến trúc](ch3-thiet-ke-he-thong.md) · [Bản ghi phân bố HDFS](../results/cluster/ingest_placement/20261127T072012Z_fda2b08.json) |
| Đánh đổi giữa độ chính xác và tốc độ là gì? | P-V5 dẫn về MSE đa biến. P-V2 có thông lượng cao hơn P-V5 và RMSE nhiệt độ thấp hơn tại các mốc dài đã đo. Nhóm so hai chỉ số trong từng mốc và giữ như nhau tập điểm chấm. [MSE và RMSE](../results/models/vietnam/summary/model_comparison.csv) · [E6](../results/models/vietnam/summary/e6_tradeoff.csv) |
| Tái hiện có gần bài báo không? | MSE tái hiện lệch tối đa 1,69% tương đối trong các cấu hình đã đo. Môi trường chạy và seed là các yếu tố cần khảo sát thêm để giải thích chênh lệch. [Đối chiếu Weather](../results/models/weather/comparison.md) |

## Phạm vi của các kết luận

- [x] Phân biệt số đo trên cụm ba máy với luồng X1 chạy local trên node-1. [E3](../results/benchmarks/E3/summary.csv) · [Bản ghi luồng X1](../results/benchmarks/E7/stream_runs/20261203T082215Z_364c2f4.json)
- [x] Giữ bước 3 giờ cho Việt Nam và dành lưới 1 giờ cho California. [Build Việt Nam](../results/pipeline/build/20261031T072001Z_112990b.json) · [X3](../results/benchmarks/X3/summary.csv)
- [x] Chấm các mô hình Việt Nam trên cùng số điểm có mask theo từng mốc. [Bảng mô hình](../results/models/vietnam/summary/model_comparison.csv)
- [x] Ghi rõ A/B chạy E5 trên trạm toàn cầu, còn X3 đo Proposed gốc với nhóm sáu trạm chấm điểm cố định. [E5](../results/benchmarks/E5/summary.csv) · [X3](../results/benchmarks/X3/summary.csv)
- [x] Tách các thử nghiệm look-back và số trạm khỏi phần đóng góp kiến trúc. [Look-back](../results/models/vietnam/summary/lookback.csv) · [Số trạm](../results/models/vietnam/summary/stations.csv)
- [ ] Bổ sung thông tin nhóm và rà lại tên chương, mẫu trình bày, số trang sau khi dàn bản nộp chính thức. [PRD](../docs/PRD.md) · [Kế hoạch báo cáo](../docs/superpowers/plans/2026-10-26-phase-09-report-notes.md)
