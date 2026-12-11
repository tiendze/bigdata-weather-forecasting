# Chương 1. Giới thiệu

## 1.1. Bối cảnh và động cơ

Mạng quan trắc khí tượng cung cấp chuỗi đo về nhiệt độ, độ ẩm, áp suất, gió và tầm nhìn. Dữ liệu được thu tại nhiều trạm, qua nhiều năm và từ nhiều nguồn báo cáo. NOAA NCEI cung cấp tập Global Historical Climatology Network Hourly (GHCNh), cho phép truy xuất quan trắc của các trạm trên đất liền. Khi sử dụng tập này cho dự báo, các bản ghi cần được kiểm tra chất lượng, xử lý trùng và quy về lưới thời gian trước khi tạo đầu vào cho mô hình. Một ô trống trên lưới cần giữ thông tin về nguồn gốc để tránh dùng giá trị nội suy như một quan trắc thật. [NOAA NCEI GHCNh](https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly) · [Quy tắc xử lý dữ liệu của đồ án](../docs/notes/ghcnh-rules.md)

Đồ án kết hợp hai bài toán có yêu cầu khác nhau. Bài toán hệ thống cần lưu trữ dữ liệu và thực thi các phép biến đổi trên nhiều máy. Bài toán dự báo cần tổ chức dữ liệu theo cửa sổ, học từ quá khứ và đánh giá trên một giai đoạn tương lai. HDFS đảm nhiệm lưu trữ, Spark xử lý dữ liệu và chạy dự báo phân tán, còn PyTorch đảm nhiệm huấn luyện. Việc tách vai trò cho phép đánh giá chi phí của từng tầng. Một mô hình có sai số thấp vẫn có thể tốn bộ nhớ hơn hoặc đưa ra ít dự báo hơn trong cùng một đơn vị thời gian. [Yêu cầu đồ án](../docs/PRD.md) · [Kiến trúc hệ thống](../docs/architecture.md)

## 1.2. Phát biểu bài toán

Tại thời điểm dự báo, hệ thống nhận chuỗi quan trắc gần nhất của một hoặc nhiều trạm và trả về một chuỗi giá trị tương lai cho từng kênh khí tượng. Trên tập Việt Nam, bước thời gian là 3 giờ. Cửa sổ đầu vào 96 mốc tương ứng 12 ngày liên tiếp. Bốn cấu hình trả về lần lượt 8, 16, 40 và 56 mốc, tương ứng các khoảng dự báo 1, 2, 5 và 7 ngày. Mỗi cấu hình dự báo toàn bộ các mốc trong khoảng của nó. [Quy ước cửa sổ và mốc chia](../src/bdwf/common/splits.py)

Đầu vào gồm các nhóm biến nhiệt độ, nhiệt độ điểm sương, độ ẩm tương đối, áp suất, tốc độ gió, hướng gió và tầm nhìn. Hướng gió được mã hóa bằng hai thành phần sin và cos, tạo thành tám kênh trên mỗi trạm. Tập Việt Nam đã xuất có 22 trạm và 46.752 mốc thời gian, tương ứng 176 cột trạm–biến khi biểu diễn dưới dạng ma trận rộng. Dữ liệu trạm chỉ gồm các kênh đã nêu. Phạm vi của kết quả là dự báo các đại lượng đo tại trạm. [Định nghĩa kênh](../src/bdwf/common/channels.py) · [Bản ghi dựng tập Việt Nam](../results/pipeline/build/20261031T072001Z_112990b.json)

## 1.3. Mục tiêu nghiên cứu

| Câu hỏi | Cách kiểm tra |
|---|---|
| Kết quả iTransformer và DLinear đo lại trên Weather gần kết quả tham chiếu đến mức nào? | Dùng bảng MSE và MAE theo từng mốc dự báo, ghi chênh lệch và cấu hình thực thi. |
| HDFS và Spark giúp ích ở bước nào khi lượng dữ liệu tăng? | Đối chiếu kết quả giữa các định dạng, giữa Pandas và Spark, giữa các cấu hình số worker, và giữa Hadoop MapReduce với Spark. |
| Việc gộp trạm, bổ sung vị trí và tách attention ảnh hưởng ra sao đến sai số? | So sánh hai baseline với P-V1, P-V2, P-V4 và P-V5 trên cùng các điểm đích của tập test Việt Nam. |
| Độ chính xác thay đổi thế nào khi xét đồng thời chi phí? | Dùng MSE cùng thời gian huấn luyện, bộ nhớ GPU và thông lượng dự báo trong E4 và E6. |
| Dự báo theo lô và theo luồng vận hành được ở quy mô nào? | Đo thông lượng và điểm hòa vốn của E5, độ trễ của E7 và mức tăng chi phí theo số token trong X3. |

Các câu hỏi trên cụ thể hóa các mục tiêu G1–G5 và nội dung cần giải thích trong báo cáo. [PRD và kế hoạch thực nghiệm](../docs/PRD.md) · [Mục lục kết quả](../results/README.md)

## 1.4. Đóng góp và phạm vi của đồ án

Đóng góp về hệ thống là pipeline có thể truy vết từ manifest tải tệp đến dữ liệu đầu ra, gồm lưu trữ phân tán, làm sạch theo quy tắc có cấu hình, tạo lưới thời gian, xuất tập huấn luyện và chạy suy luận phân tán. Bản ghi `fsck` và các phép đối chiếu đầu ra là bằng chứng về vị trí dữ liệu và tính nhất quán giữa các cách xử lý. [Manifest thang dữ liệu](../results/cluster/manifests/ladder_summary.json) · [Bản ghi phân bố dữ liệu trên cụm](../results/cluster/ingest_placement/20261127T072012Z_fda2b08.json)

Đóng góp về mô hình là khảo sát bốn biến thể Proposed có quan hệ rõ ràng. P-V1 dùng token trạm–biến và attention toàn bộ. P-V2 bổ sung embedding vị trí trạm. P-V4 tổ chức attention lần lượt theo biến và theo trạm. P-V5 kết hợp embedding vị trí với attention của P-V4. Hai baseline A và B lần lượt dựa trên iTransformer và DLinear, dùng mẫu của từng trạm. Tái hiện Weather phục vụ đối chiếu bài báo. Tập Việt Nam phục vụ đánh giá mô hình. Tập toàn cầu trong E5 phục vụ đo hiệu năng suy luận bằng mô hình theo trạm, còn California trong X3 phục vụ đo chi phí và độ chính xác của Proposed khi số token tăng. [Mã lớp bọc mô hình](../src/bdwf/ml/models.py) · [Mã embedding vị trí](../src/bdwf/ml/spatial_models.py) · [Mã attention hai trục](../src/bdwf/ml/factorized_models.py) · [Thiết kế đánh giá](../docs/PRD.md)

## 1.5. Bố cục báo cáo

Chương 2 trình bày dữ liệu khí tượng, công nghệ xử lý phân tán, kiến trúc mô hình và cách đo sai số. Chương 3 mô tả kiến trúc cụm, pipeline dữ liệu và cách triển khai dự báo theo lô và theo luồng. Chương 4 trình bày thiết lập và kết quả thực nghiệm. Chương 5 tổng hợp các phát hiện, phạm vi áp dụng và hướng phát triển. [Mục lục báo cáo](README.md)
