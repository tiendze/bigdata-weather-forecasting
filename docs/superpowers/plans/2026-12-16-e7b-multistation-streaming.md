# Kế hoạch E7b — Stateful Multi-station Streaming Inference

> Nhánh `feat/e7b-multistation-streaming`. Yêu cầu từ teammate ngày 16/12/2026, mở rộng X1/E7 (FR-SRV-3).

**Mục tiêu** — Dự báo theo luồng cho cả 22 trạm bằng Main Proposed trên node-1, có state khôi phục được, đo hai mức tải và đối chiếu với batch. Hướng dẫn và định nghĩa số đo: [tài liệu E7b](../../e7b-stateful-multi-station-streaming.md).

**Quyết định thiết kế**

| Quyết định | Lý do |
|---|---|
| Một khóa state "network" giữ cả bản tin đang chờ lẫn 96 mốc đã chốt | Mô hình cần đủ trạm trong một mẫu; tách thành hai tầng state sẽ phải đồng bộ hai lần |
| Chốt mốc thiếu chỉ theo thời gian chờ, không theo số mốc đã vượt qua | Ở 360.000× mỗi mốc cách 30 ms, bốn partition Kafka lệch nhau vài mốc sẽ bị chốt nhầm là thiếu |
| Bỏ giá trị `mask = 0` khi đọc, nội suy lại khi quan trắc phía sau tới | Giá trị nội suy sẵn trong lưới chứa thông tin của mốc sau |
| Ghi đè theo `batch_id` ở cả hai sink | `foreachBatch` có thể chạy lại một batch sau sự cố |
| Bản sao cục bộ theo từng trạm, cùng lược đồ E7a | Hai dashboard hiện có đọc được mà không phải sửa |
| Mức tải 3.600× và 360.000× | Trùng mức của E7a; mức cao cần 33,3 cửa sổ/s, gần mức 49,2 cửa sổ/s của [Single Python trong E5b](../../../results/benchmarks/E5b/20261215T161050Z_f8ea18d.json) với hai luồng |

## Task 1 — Mã, test, tài liệu

- [x] State, bộ tạo lỗi, job Spark, bộ chạy thí nghiệm; producer thêm tùy chọn, hành vi mặc định không đổi.
- [x] Test host: cửa sổ khớp batch với mọi cách chia micro-batch, bốn loại lỗi, timeout, đổi tương lai không đổi cửa sổ đã phát.
- [x] Test Spark trong `bdwf-tools`: khớp batch, sự cố sau khi ghi sink rồi chạy lại, timeout khi không có dữ liệu mới, hai dashboard đọc được sink.

## Task 2 — Chạy trên node-1

- [ ] `smoke`, `faults`, `recovery` đạt. **[Người dùng chạy]**
- [ ] `bench` hai mức tải, mỗi mức 1 lần đầu + 3 lần đo. **[Người dùng chạy]**
- [ ] Đưa kết quả vào `docs/project-summary.md` và báo cáo chương 4, ghi rõ E7a/E7b.
