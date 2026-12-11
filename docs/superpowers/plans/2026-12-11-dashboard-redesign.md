# BDWF demo dashboard

**Mục tiêu** — Bốn trang React + Vite phục vụ trình chiếu, dùng số liệu truy được về artifact hoặc API thật.

## Audit và phạm vi

- `demo/vite.config.js` hiện chỉ đọc HDFS/Spark. Các nút phát cũ hoạt động trên bản ghi, chưa có dịch vụ quản lý vòng đời job. E5 chọn N trạm thật đầu tiên theo độ phủ trong `global_3h`. `history/` có thống kê executor cấp ứng dụng, CSV có thông lượng theo cấu hình. Nguồn `pred_path` chỉ là địa chỉ HDFS. [Mã E5](../../../src/bdwf/experiments/e5_predict.py) · [Artifacts E5](../../../results/benchmarks/E5/)
- Snapshot HDFS ngày 20/11 có tiêu đề toàn cụm rồi mới đến từng DataNode. Parser cũ ghi đè số liệu đầu bằng các dòng trùng tên của DataNode. Đối chiếu số liệu 80 GB từ `ingest_placement` ngày 27/11, với phạm vi khác tổng HDFS. [Snapshot](../../../results/cluster/env/cluster_hdfs_report_20261120.txt) · [Bản ghi phân bố](../../../results/cluster/ingest_placement/20261127T072012Z_fda2b08.json)
- X1 có sink Parquet cục bộ, `started.json`, `progress.jsonl` và stats theo trạm. Có thể đọc sink của lượt Kafka thực đang chạy hoặc phát lại snapshot X1 ngoại tuyến. Việc bật dịch vụ, submit Spark và điều khiển producer do người vận hành chạy theo hướng dẫn repo. [Job streaming](../../../src/bdwf/streaming/stream_job.py) · [Hạ tầng](../../../infra/README.md)

## Thực hiện

1. **Data adapters.** Chuẩn hóa đầu vào HDFS/E3/E5/E7/E8/X3, metadata GHCNh của đúng 22 trạm và forecast sink X1. Ghi timestamp, đơn vị và nguồn. Kiểm tra snapshot toàn cụm, phạm vi benchmark và khóa thời gian forecast. Mở các endpoint chỉ đọc cho dịch vụ local đã có và bản sao Parquet được cấu hình.
2. **Overview và Cluster.** Dùng palette dark, sơ đồ kiến trúc tương tác và bản đồ offline. Hiển thị topology, trạng thái được xác minh, tài nguyên tổng hợp hoặc thời gian, phân bố tệp và các link UI.
3. **Batch và Streaming.** E5 chọn tổ hợp thực đo, theo dõi màn hình Spark hoặc phát lại thời gian đo có nhãn. X1 phát bản ghi thật theo trạm/biến, hoặc theo dõi bản sao sink của lượt Kafka chạy từ terminal. Lỗi kết nối giữ nguyên chế độ đang chọn.
4. **Xác minh demo.** Kiểm tra build, nguồn số liệu, API có/thiếu dữ liệu, control và bố cục ở 1920×1080 và 1366×768. Ghi kịch bản 3 phút và giới hạn chưa kiểm chứng trên cụm trong README.
