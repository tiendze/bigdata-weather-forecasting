# Phase 7 (X1): Kafka → Spark Structured Streaming → mô hình; E7

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Mức chi tiết: task.** Trước khi bắt đầu, bổ sung bước chi tiết dựa trên `predict_windows`/`model.ts` thật (Phase 4, 6) và tài nguyên còn trống của node-1.

**Goal:** Phát lại dữ liệu test VN 2024–2025 qua Kafka như quan trắc mới đến; Structured Streaming giữ 96 mốc gần nhất mỗi trạm, dự báo mỗi khi có mốc mới, ghi kết quả và hiển thị dashboard; đo latency đầu-cuối và throughput theo tốc độ phát lại (X1, E7).

**Architecture:** Kafka 3.8 (KRaft, một broker) chạy trên node-1 trong `infra/compose/node1.yaml` (profile `streaming`), cổng 9092. Producer đọc `grid/` của tập test, gửi JSON mỗi mốc 3 giờ theo hệ số tăng tốc, gắn `sent_at`. Job streaming dùng `applyInPandasWithState` theo trạm: state = 96 mốc gần nhất (đã chuẩn hóa, cùng quy tắc `slice_window`); đủ 96 mốc thì dự báo bằng `model.ts` (nạp một lần mỗi worker, dùng lại code của `bdwf.spark.predict`), gắn `processed_at`. Sink: Parquet trên HDFS + bảng nhỏ cho dashboard.

**Tech Stack:** Kafka 3.8 (image `apache/kafka`), `spark-sql-kafka-0-10_2.12:3.5.3` (đóng sẵn vào image), kafka-python, Spark Structured Streaming, Streamlit (dashboard, chạy trong `bdwf-tools`).

**Spec:** `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` §6.2 (luồng X1), §7 (E7). Kế hoạch tổng: [`2026-10-26-weather-forecasting-bigdata-master-plan.md`](2026-10-26-weather-forecasting-bigdata-master-plan.md).

## Global Constraints

Áp dụng toàn bộ mục 2 của kế hoạch tổng. Riêng phase này:

- Dùng lại checkpoint Phase 4 (Baseline A hoặc Proposed, horizon 8) **không train lại**; cửa sổ trong state phải giống hệt cửa sổ của `make_windows` (Phase 6) cho cùng trạm và thời điểm.
- Latency đầu-cuối = `processed_at − sent_at` (cả hai lấy theo đồng hồ node-1 để tránh lệch đồng hồ giữa máy; ghi rõ).
- Mỗi tốc độ phát lại: 1 lần đầu + ≥ 3 lần đo.

---

### Task 1: Kafka trên node-1 và producer phát lại

**Yêu cầu:** FR-SRV-3

**Files:** `infra/compose/node1.yaml` (thêm service `kafka`, profile `streaming`), `src/bdwf/streaming/producer.py`, `tests/streaming/test_producer.py`.

**Interfaces:** `iter_messages(grid_df: pd.DataFrame, start: str, end: str) -> Iterator[dict]` (theo thứ tự thời gian, rồi theo trạm; mỗi message: station, ts, 8 kênh, 8 mask); `replay(bootstrap: str, topic: str, messages, speedup: float, clock=time) -> dict` (1 mốc 3 giờ = `10800 / speedup` giây; ghi `sent_at`; trả về số message, thời gian thật).

**Tiêu chí kiểm tra:**
- [x] Test: thứ tự message; khoảng nghỉ đúng theo `speedup` (đồng hồ giả); message JSON có đủ khóa. **[Claude chạy]**
- [x] `kafka-topics.sh --describe --topic observations` thấy topic; producer gửi được 1 ngày dữ liệu. **[Người dùng chạy]**

### Task 2: Job Structured Streaming giữ 96 mốc/trạm và dự báo

**Yêu cầu:** FR-SRV-3

**Files:** `src/bdwf/streaming/stream_job.py`, `src/bdwf/streaming/state.py`, `tests/streaming/test_state.py`.

**Interfaces:** `update_station_state(key, pdf_iter, state) -> Iterator[pd.DataFrame]` (hàm cho `applyInPandasWithState`; giữ tối đa `LOOKBACK` mốc, sắp theo ts, bỏ message trùng/đến muộn hơn mốc cuối; khi đủ 96 thì xuất một cửa sổ); `stream_job.py --bootstrap … --topic observations --model hdfs:///models/<run> --out hdfs:///predictions/stream_<run_id> --trigger 5s`.

**Tiêu chí kiểm tra:**
- [x] Test hàm state thuần Python: chưa đủ 96 → không xuất; đủ 96 → cửa sổ trùng `slice_window` trên chuỗi gốc; message trùng không làm lệch cửa sổ; message đến trễ (ts cũ hơn) bị bỏ và được đếm. **[Claude chạy]**
- [x] Chạy job + producer 1 ngày dữ liệu → `/predictions/stream_*` có dự báo, mỗi dòng có `sent_at`, `processed_at`; đối chiếu một dự báo với kết quả batch của Phase 6 cho cùng cửa sổ (atol 1e-5). **[Người dùng chạy]**

### Task 3: Dashboard / bảng kết quả

**Yêu cầu:** FR-SRV-3

**Files:** `src/bdwf/streaming/dashboard.py`, `tests/streaming/test_dashboard_data.py`.

**Interfaces:** `latest_predictions(pred_path: str, n: int) -> pd.DataFrame` (đọc phần cuối của sink, chỉ vài nghìn dòng); Streamlit vẽ nhiệt độ thật vs dự báo cho một trạm chọn được, latency gần nhất.

**Tiêu chí kiểm tra:**
- [x] Test hàm đọc dữ liệu trên Parquet giả. **[Claude chạy]**
- [x] Mở dashboard thấy dữ liệu cập nhật khi producer chạy; ảnh chụp lưu `results/figures/x1_dashboard.png`. **[Người dùng chạy]**

### Task 4: E7 — batch vs streaming

**Yêu cầu:** E7

**Files:** `src/bdwf/experiments/e7_stream.py`, `tests/experiments/test_e7.py`, `results/benchmarks/E7/*.json`, `results/benchmarks/E7/summary.csv`, `results/figures/e7_*.png`.

**Interfaces:** `latency_stats(pred_df: pd.DataFrame) -> dict` (p50, p95, p99, max của latency đầu-cuối; throughput message/giây; thời gian xử lý micro-batch lấy từ `StreamingQueryProgress` đã ghi log); so với batch = thời gian `predict_windows` cho cùng số cửa sổ (Phase 6).

**Tiêu chí kiểm tra:**
- [x] Test `latency_stats` trên dữ liệu giả có phân phối biết trước. **[Claude chạy]**
- [x] Đo ở các hệ số phát lại (chốt khi bổ sung bước, ví dụ 360× / 3 600× / 36 000×, tức 1 mốc mỗi 30 s / 3 s / 0,3 s) tới khi hệ thống không theo kịp (backlog tăng); ghi điểm đó. **[Người dùng chạy]**
- [x] `summary.csv` + hình latency theo tốc độ phát lại, so với batch.

**Phase 7 xong khi:** luồng Kafka → Streaming → dự báo → dashboard chạy được; `results/benchmarks/E7/` có latency p50/p95/p99 và throughput thật ở nhiều tốc độ phát lại.
