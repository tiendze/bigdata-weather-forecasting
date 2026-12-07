# Thiết kế iTransformer có thông tin không gian cho tập Việt Nam

## Mục tiêu và phạm vi

Kiểm tra riêng tác động của vị trí từng trạm và khoảng cách giữa các trạm lên dự báo. Dùng tập Việt Nam hiện có với lưới 3 giờ, 22 trạm, 8 kênh mỗi trạm và 176 token. Giữ look-back 96 mốc. Chạy đủ horizon 8, 16, 40 và 56 bước, tương ứng 1, 2, 5 và 7 ngày. Dùng seed `2021` cho cả ba phiên bản trong đợt đầu.

Phạm vi đợt đầu là huấn luyện và đánh giá ngoại tuyến trên tập Việt Nam. Phần mở rộng California, triển khai lên Spark hoặc Kafka, và phiên bản kết hợp hai cơ chế không nằm trong đợt này. Mô hình gốc và submodule Time-Series-Library vẫn là nguồn đối chứng. [Mô tả Proposed hiện có](../../project-summary.md) · [Bài báo iTransformer](https://proceedings.iclr.cc/paper_files/paper/2024/hash/2ea18fdc667e0ef2ad82b2b4d65147ad-Abstract-Conference.html)

## Các phương án đã cân nhắc

| Phương án | Chi phí và giá trị |
|---|---|
| Ba phiên bản, một seed **(đã chọn)** | So từng cơ chế với P-V1. Dùng lại bốn bản ghi P-V1 khi đủ điều kiện, còn tám lượt train mới. |
| Ba phiên bản, nhiều seed | Đo được độ biến động giữa các lần train. Với ba seed và bốn lượt P-V1 có sẵn, cần 32 lượt train mới. |
| Thêm phiên bản kết hợp | Kiểm tra tương tác giữa embedding và bias. Tăng thêm bốn lượt train cho mỗi seed. |

## Dữ liệu địa lý và thứ tự token

Đọc danh sách trạm NOAA có `GHCN_ID`, `LATITUDE`, `LONGITUDE` và `ELEVATION`. Đã đối chiếu và tìm thấy giá trị hợp lệ cho 22 trạm trong tập VN đã dựng. Ghép đúng mã trạm theo `VNArrays.columns`, lấy phần trước `__` làm mã trạm. Dựng ánh xạ token → trạm từ tên cột thực tế, giữ đúng thứ tự, kiểm tra thiếu mã, tọa độ ngoài miền và bản ghi trùng có giá trị mâu thuẫn trước khi train. Mỗi lượt ghi mã băm của tệp metadata cùng danh sách trạm và cột để có thể truy lại đầu vào. [Bản ghi dựng tập VN](../../../results/pipeline/build/20261031T072001Z_112990b.json) · [Bộ nạp dữ liệu VN](../../../src/bdwf/ml/vn_data.py)

## Ba phiên bản mô hình

- **P-V1** chạy đường `P` hiện tại, dùng iTransformer từ TSLib. Giữ giao diện tensor `(batch, lookback, 176) → (batch, horizon, 176)` và dùng giao diện đó cho cả hai bản mới.
- **P-V2** cộng embedding vị trí vào embedding chuỗi ngay trước encoder. Dùng một lớp tuyến tính từ bốn đặc trưng sang `d_model`, gồm ba tọa độ trên mặt cầu đơn vị tính từ vĩ độ và kinh độ, cùng độ cao tính bằng km. Tám token của một trạm nhận cùng vector vị trí. Cách biểu diễn tọa độ này là đề xuất triển khai.
- **P-V3** cộng bias vào logits attention sau hệ số scale và trước softmax. Dùng khoảng cách Haversine theo km giữa hai trạm. Đề xuất nhóm riêng cho token cùng trạm và các khoảng `(0,100]`, `(100,300]`, `(300,700]`, `(700,1200]` và trên `1200` km. Mỗi lớp và mỗi head học một hệ số cho từng nhóm, khởi tạo bằng 0 và cho phép cả giá trị âm lẫn dương. Tính nhóm khoảng cách ở cấp trạm rồi ánh xạ sang cặp token. Tám biến của cùng một trạm chia sẻ nhóm khoảng cách tới một trạm khác.

Mã mới nằm trong `src/bdwf/ml/`. Giữ chuẩn hóa theo mẫu, cấu trúc encoder, lớp chiếu dự báo, mask và phép đổi đơn vị của đường `P`. Lưu metadata token và các tensor vị trí cần thiết cùng cấu hình checkpoint để tái tạo dự báo. [Lớp bọc mô hình hiện tại](../../../src/bdwf/ml/models.py)

## Giao thức đối chứng và bản ghi

Giữ train 2010–2021, validation 2022–2023 và test 2024–2025. Dùng cùng các cửa sổ, thống kê chuẩn hóa từ train, mặt nạ điểm đích và cấu hình train của P-V1. Giữ Adam, batch size 32, tối đa 10 epoch, patience 3 và quy tắc chọn checkpoint theo validation loss. Đối chiếu `data_meta_commit`, thứ tự trạm/cột, `n_points` ở từng horizon và thiết lập đánh giá trước khi dùng bảng P-V1 cũ. Nếu có khác biệt ảnh hưởng đến so sánh, ghi rõ và xác minh lại đối chứng trước khi kết luận. [Cấu hình huấn luyện VN](../../../config/vn_models.yaml) · [Bảng kết quả P-V1](../../../results/models/vietnam/summary/accuracy.csv)

Lưu một bảng tổng hợp dưới `results/models/vietnam/spatial/` với phiên bản, horizon, seed, MSE chuẩn hóa, RMSE nhiệt độ theo °C, số tham số, số epoch thực chạy, thời gian train theo epoch và tổng, bộ nhớ GPU đỉnh và throughput theo số cửa sổ toàn mạng mỗi giây. Ghi rõ GPU, môi trường, batch size khi đo, commit và đường dẫn bản ghi từng lượt. Chỉ so tốc độ trực tiếp khi điều kiện đo khớp. Có thể đo lại throughput P-V1 từ checkpoint nếu dùng GPU khác.

## Điều kiện nghiệm thu

- Kiểm thử ghép đúng tọa độ với thứ tự token, lỗi metadata thiếu, khoảng cách đối xứng, nhóm cùng trạm, shape đầu ra và gradient của thành phần mới. Kiểm tra đường P-V1 giữ hành vi cũ. Khi chép cùng trọng số gốc và tắt phần cộng vị trí hoặc bias, đầu ra của đường mới phải khớp P-V1 trong dung sai số học trên dữ liệu mẫu.
- Chạy thử một cấu hình để kiểm tra bộ nhớ và bản ghi kết quả. Sau đó hoàn tất ma trận tám lượt mới gồm hai phiên bản và bốn horizon. Người dùng thực hiện các lượt train GPU.
- Bảng cuối có đủ 12 dòng theo phiên bản và horizon, dẫn tới bốn bản ghi P-V1 và tám bản ghi mới nếu tái sử dụng được đối chứng. Báo cả horizon tăng và giảm độ chính xác. Kết luận giới hạn ở tập Việt Nam và seed `2021`. Chỉ mô tả mức cải thiện do thành phần bổ sung quan sát được trong thí nghiệm này.
