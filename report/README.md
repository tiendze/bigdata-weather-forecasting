# Hệ thống dự báo thời tiết trên dữ liệu lớn với Hadoop, Spark và iTransformer

**Báo cáo đồ án Công nghệ Dữ liệu lớn (IE405)**

## Tóm tắt

Đồ án xây dựng pipeline xử lý quan trắc NOAA GHCNh trên cụm ba máy. Hadoop HDFS lưu và phân bố dữ liệu. Apache Spark làm sạch, dựng lưới thời gian và chạy dự báo. PyTorch huấn luyện mô hình trên dữ liệu đã xuất. Tập Việt Nam có 22 trạm trên lưới 3 giờ. Thực nghiệm so sánh iTransformer, DLinear và bốn biến thể Proposed. P-V5 đạt MSE chuẩn hóa thấp nhất ở các mốc dự báo 1, 2, 5 và 7 ngày trong những lượt đã đo. So với P-V2, mức giảm MSE đi cùng thông lượng dự báo thấp hơn. Các benchmark hệ thống đo định dạng lưu trữ, khả năng xử lý khi dữ liệu tăng, dự báo theo lô, dự báo theo luồng và hiệu năng MapReduce so với Spark. Trên California, Proposed gốc hoàn thành phép đo đến 528 token ở mốc dự báo 24 giờ. [Bản ghi xuất tập Việt Nam](../results/pipeline/export/20261031T090808Z_a898fc2.json) · [Kết quả mô hình](../results/models/vietnam/summary/model_comparison.csv) · [Bảng X3](../results/benchmarks/X3/summary.csv)

**Từ khóa** Hadoop HDFS, Apache Spark, NOAA GHCNh, iTransformer, dự báo chuỗi thời gian, Kafka.

## Mục lục

| Chương | Nội dung |
|---|---|
| [1. Giới thiệu](ch1-gioi-thieu.md) | Bài toán, câu hỏi nghiên cứu, mục tiêu và phạm vi. |
| [2. Cơ sở lý thuyết](ch2-co-so-ly-thuyet.md) | GHCNh, HDFS, Spark, Kafka, mô hình và chỉ số. |
| [3. Thiết kế và triển khai hệ thống](ch3-thiet-ke-he-thong.md) | Sơ đồ kiến trúc, sơ đồ pipeline, hạ tầng, lưu trữ và suy luận. |
| [4. Thực nghiệm](ch4-thuc-nghiem.md) | Tái hiện Weather, tập Việt Nam, E1–E8 và X1–X3. |
| [5. Kết luận và hướng phát triển](ch5-ket-luan.md) | Phát hiện chính, giới hạn và các phép đo tiếp theo. |

## Phụ lục và tài liệu tham khảo

- [Bảng truy vết số liệu theo chương và thí nghiệm](traceability.md)
- [Checklist nội dung và giới hạn diễn giải](checklist.md)
- Liu và cộng sự. *iTransformer: Inverted Transformers Are Effective for Time Series Forecasting*. [Bài báo](https://arxiv.org/abs/2310.06625v4)
- Zeng và cộng sự. *Are Transformers Effective for Time Series Forecasting?* [Bài báo](https://arxiv.org/abs/2205.13504)
- NOAA NCEI. *Global Historical Climatology Network Hourly*. [Bộ dữ liệu và tài liệu](https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly)
- Apache Software Foundation. [Kiến trúc HDFS](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html) · [Apache Parquet](https://parquet.apache.org/docs/overview/) · [Spark Structured Streaming](https://archive.apache.org/dist/spark/docs/3.5.3/structured-streaming-programming-guide.html)
- [Danh mục nguồn kỹ thuật và dữ liệu của đồ án](../docs/references.md)

Các chương là bản thảo Markdown theo cấu trúc Phase 9. Khi dàn trang bản nộp, nhóm bổ sung thông tin trang bìa, kết xuất hai sơ đồ Mermaid của Chương 3, chèn các biểu đồ được dẫn trong Chương 4 và kiểm tra yêu cầu tối thiểu 45 trang theo PRD. [Kế hoạch Phase 9](../docs/superpowers/plans/2026-10-26-phase-09-report-notes.md) · [Yêu cầu bản nộp](../docs/PRD.md)
