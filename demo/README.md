# Bản thử giao diện demo IE405

React + Vite hiển thị luồng xử lý thời tiết bằng các bản ghi đã lưu. Ba tab mở được ngay cả khi cụm tắt.

## Mở trên node-1

Dùng Node.js 22.12 trở lên. Chạy trong Ubuntu WSL từ thư mục gốc repo. `npm install` tải thư viện giao diện trong lần đầu. `npm run dev` mở máy chủ cục bộ và in địa chỉ để mở trong trình duyệt. Trong PowerShell, dùng `npm.cmd` thay cho `npm`.

```bash
cd demo
npm install
npm run dev
```

Địa chỉ mặc định là `http://127.0.0.1:5173`. Có thể dùng `npm run build` để xuất bản tĩnh. Chế độ Trực tiếp cần máy chủ `npm run dev` vì API đọc cụm chạy trong Vite.

## Kịch bản thử

1. **Cluster Monitoring.** Xem các worker đã đăng ký, dung lượng HDFS và CPU/RAM của từng node trong bản ghi. Bật **Trực tiếp** để đọc NameNode trên `127.0.0.1:9870` và Spark Master trên `127.0.0.1:8080` từ cùng môi trường chạy Vite. CPU và RAM của các máy lấy từ lần đo E3 ngày 29/11/2026. [Hướng dẫn cụm](../infra/README.md) · [Bản ghi E3](../results/benchmarks/E3/monitor/20261129T110542Z_a5ccab6.json)
2. **Batch Inference.** Chọn quy mô và bấm **Phát lại job đã lưu**. Tiến trình được rút ngắn để trình bày. Số cửa sổ, thời gian và thông lượng lấy từ các lượt E5 trên ba worker. [Bảng E5](../results/benchmarks/E5/summary.csv) · [Job Spark](../src/bdwf/spark/jobs/predict_job.py)
3. **Streaming Forecast.** Chọn trạm, bấm **Phát bản ghi** và xem nhiệt độ quan trắc, dự báo trước 3 giờ và độ trễ đã ghi của Baseline A. Luồng đọc dữ liệu đã xuất từ `stream_p7t3_r1`. Chạy Kafka và dự báo mới theo hướng dẫn X1 để xem bằng Streamlit. [Hướng dẫn X1](../infra/README.md#kafka-cho-streaming-phase-7-x1)

Tệp `src/archive.json` chứa dữ liệu cần cho bản thử. Khi đã có bản ghi Parquet cục bộ và PyArrow, có thể dựng lại bằng `python demo/export_archive.py` từ gốc repo. Tệp xuất lấy số liệu tài nguyên từ JSON E3, chi phí batch từ JSON E5 và nhiệt độ từ bản sao cục bộ của dự báo streaming đã ghi.
