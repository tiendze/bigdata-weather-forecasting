# Chương 4. Thực nghiệm

## Thiết lập chung

Thực nghiệm sử dụng hai môi trường. Các job hệ thống chạy trên một máy hoặc trên cụm ba laptop kết nối qua Tailscale. Huấn luyện các biến thể trên tập Việt Nam và X3 chạy bằng PyTorch trên Tesla T4 của Kaggle. Môi trường Spark trên cụm dùng Hadoop 3.4.1, Spark 3.5.3, Java 11 và Python 3.10.12. Số CPU logic và RAM thấy trong WSL được ghi riêng theo máy. [Node-1](../results/cluster/env/node-1.json) · [Node-2](../results/cluster/env/node-2.json) · [Node-3](../results/cluster/env/node-3.json) · [Môi trường Kaggle và kết quả mô hình](../results/models/vietnam/summary/model_comparison.csv)

| Máy | CPU logic trong WSL | RAM WSL (GB) | Vai trò chính |
|---|---:|---:|---|
| node-1 | 8 | 10,70 | Điều phối HDFS và Spark, DataNode, Worker |
| node-2 | 10 | 10,70 | DataNode, Worker |
| node-3 | 16 | 17,56 | DataNode, Worker |

Các phép đo hệ thống ghi lượt đầu riêng để theo dõi chi phí khởi tạo. Các bảng trung bình ± độ lệch chuẩn lấy ba lượt đo sau lượt đầu nếu cấu hình hoàn tất. Các phép đo mô hình trong E4, E6 và X3 tóm tắt một lần huấn luyện cho mỗi cấu hình với seed `2021`. Sai số mô hình được đánh giá trên phần test với mask, còn thời gian hệ thống được đối chiếu với đầu vào, cấu hình và đầu ra của chính job đó. [Giao thức thực nghiệm](../docs/PRD.md#8-đánh-giá-và-thí-nghiệm) · [Quy ước bản ghi](../results/README.md)

## Tái hiện iTransformer và DLinear trên Weather

Nhóm chạy iTransformer từ repo chính thức, iTransformer từ Time-Series-Library (TSLib) và DLinear từ TSLib. Các mốc dự báo là 96, 192, 336 và 720 bước của benchmark Weather. Số tham chiếu dùng chung lấy từ Bảng 10 của bài báo iTransformer, gồm cả dãy DLinear. Mỗi ô dưới đây ghi MSE tái hiện và MSE tham chiếu theo thứ tự. [Bảng tham chiếu đã chép](../results/models/weather/paper_reference.csv) · [So sánh MSE và MAE đầy đủ](../results/models/weather/comparison.csv) · [Bài báo iTransformer, bản v4](https://arxiv.org/abs/2310.06625v4)

| Cấu hình | 96 bước | 192 bước | 336 bước | 720 bước |
|---|---:|---:|---:|---:|
| iTransformer chính thức | 0,1755 / 0,174 | 0,2243 / 0,221 | 0,2819 / 0,278 | 0,3593 / 0,358 |
| iTransformer TSLib | 0,1753 / 0,174 | 0,2236 / 0,221 | 0,2827 / 0,278 | 0,3603 / 0,358 |
| DLinear TSLib | 0,1962 / 0,196 | 0,2389 / 0,237 | 0,2811 / 0,283 | 0,3454 / 0,345 |

Chênh lệch MSE tương đối tuyệt đối lớn nhất giữa lượt tái hiện và bài báo là 1,69%. Giữa hai triển khai iTransformer, chênh lệch MSE tương đối tuyệt đối lớn nhất là 0,37%. Ở mốc 336, thứ tự MSE của iTransformer và DLinear đảo so với bài báo, với khoảng cách nhỏ so với chênh lệch tái hiện ở từng cấu hình. Kết quả cho thấy các lượt đo gần mốc tham chiếu trong thiết lập đã chạy. Phiên này chưa tách được ảnh hưởng của seed, môi trường GPU, phiên bản thư viện và khác biệt cấu hình. [Phân tích chênh lệch và giới hạn của Weather](../results/models/weather/comparison.md)

## E1. Định dạng PSV và Parquet

E1 dùng 283 tệp năm 2023 cho mỗi định dạng, gồm 250 tệp của mức 1 GB và 33 tệp Việt Nam để truy vấn lọc theo tiền tố `VM` có dữ liệu. Truy vấn đọc toàn bộ và truy vấn lọc được đối chiếu theo số dòng và thống kê trước khi so thời gian. Số dòng khi đọc toàn bộ là 1.549.841 ở cả hai định dạng. Truy vấn lọc trả 187.715 dòng ở mỗi bên. Giá trị dung lượng dùng đơn vị thập phân và tính trên danh sách tệp thử nghiệm. [Bản ghi E1 gốc](../results/benchmarks/E1/20261128T051511Z_0c0ebee.json) · [Bảng E1](../results/benchmarks/E1/summary.csv) · [Manifest dùng cho E1](../docs/superpowers/plans/2026-10-26-phase-05-cluster-3-nodes.md)

| Chỉ số | PSV | Parquet |
|---|---:|---:|
| Dung lượng | 1.148,0 MB | 97,5 MB |
| Đọc toàn bộ, lượt đầu | 334,8 s | 35,8 s |
| Đọc toàn bộ, trung bình ± độ lệch chuẩn | 341,2 ± 63,8 s | 37,8 ± 7,6 s |
| Truy vấn lọc, lượt đầu | 247,5 s | 18,8 s |
| Truy vấn lọc, trung bình ± độ lệch chuẩn | 291,4 ± 74,4 s | 17,7 ± 1,9 s |

Parquet chiếm khoảng 8,5% dung lượng PSV trong cặp dữ liệu này. Thời gian đọc toàn bộ trung bình giảm khoảng 9 lần và truy vấn lọc giảm khoảng 16,4 lần. Bố cục theo cột, nén và lượng dữ liệu phải đọc là các yếu tố phù hợp với kết quả quan sát. Thí nghiệm không đo riêng đóng góp của từng yếu tố. [Bảng E1](../results/benchmarks/E1/summary.csv) · [Tài liệu Parquet](https://parquet.apache.org/docs/overview/)

## E2. Pandas và Spark theo quy mô dữ liệu

Hai triển khai dùng cùng danh sách tệp PSV của mỗi mức. Job lọc nhiệt độ theo mã chất lượng, ép kiểu và tổng hợp số giá trị hợp lệ cùng nhiệt độ trung bình theo trạm–năm–tháng. Pandas đọc bản sao cục bộ trên node-1. Spark đọc từ HDFS trên cụm ba máy. Bảng dùng chế độ chia tệp `one-file` của Spark, đồng thời giữ riêng kết quả chế độ mặc định trong CSV. Hai triển khai đối chiếu đầu ra thành công ở mức 1 và 5 GB. [Mã E2](../src/bdwf/experiments/e2_job.py) · [Bảng E2 đầy đủ](../results/benchmarks/E2/summary.csv)

| Mức dữ liệu | Pandas lượt đầu (s) | Pandas trung bình ± độ lệch chuẩn (s) | Spark lượt đầu (s) | Spark trung bình ± độ lệch chuẩn (s) |
|---:|---:|---:|---:|---:|
| 1 GB | 6,9 | 4,6 ± 0,1 | 29,7 | 10,4 ± 2,2 |
| 5 GB | 26,8 | 22,5 ± 1,3 | 84,1 | 70,6 ± 4,0 |
| 20 GB | Chạm giới hạn bộ nhớ | — | 179,6 | 302,6 ± 148,7 |
| 80 GB | Bỏ qua sau mức 20 GB | — | 577,4 | 539,8 ± 20,0 |

Pandas hoàn thành nhanh hơn ở hai mức còn đủ bộ nhớ. Lượt 20 GB đạt khoảng 7,03 GB theo thước đo RSS cộng swap của tiến trình và bị dừng theo ngưỡng của thí nghiệm. Spark hoàn thành tới mức 80 GB. E2 chứng minh khác biệt về khả năng xử lý tại các mức đã đo. Với các mức lớn, không có thời gian Pandas hoàn thành để tính hệ số tăng tốc. [Bảng E2](../results/benchmarks/E2/summary.csv) · [Biểu đồ E2](../results/figures/e2.png)

## E3. Ảnh hưởng của số Spark Worker và mạng

E3 dùng tác vụ E2 với cấu hình một worker trên node-3, hai worker trên node-2 và node-3, hoặc ba worker trên cả cụm. Tổng số lõi cấu hình lần lượt là 12, 20 và 26. Mỗi lượt dùng cùng cấu hình chia tệp `one-file` tại mức tương ứng, kiểm tra kết quả và ghi mạng `tailscale-internet`. Bảng trình bày ba lượt đo sau lượt đầu. [Bảng E3](../results/benchmarks/E3/summary.csv)

| Mức dữ liệu | 1 worker (s) | 2 worker (s) | 3 worker (s) | Hệ số thời gian 1 worker / 3 worker |
|---:|---:|---:|---:|---:|
| 1 GB | 288,0 ± 8,4 | 251,2 ± 11,7 | 11,2 ± 2,3 | 25,77× |
| 5 GB | 1.438,5 ± 83,4 | 1.212,8 ± 34,1 | 32,0 ± 1,7 | 44,96× |

Số worker thay đổi đồng thời với tập máy chạy task, số lõi và vị trí tương đối giữa executor với block HDFS. Việc bổ sung worker trên máy giữ dữ liệu có thể giảm lượng đọc qua Tailscale. Đây là một giả thuyết giải thích mức chênh lệch lớn hơn tỷ lệ số lõi. Lượt đo hiện có phản ánh cấu hình cụm và mạng của phiên đó. Để tách riêng hiệu ứng đọc cục bộ, cần kiểm soát vị trí block, tập worker và mạng. Dữ liệu CPU/RAM theo từng máy được lưu theo cửa sổ thời gian chạy, cùng với bản ghi điều kiện mạng. [Bảng E3](../results/benchmarks/E3/summary.csv) · [Biểu đồ speedup](../results/figures/e3_speedup.png) · [Biểu đồ CPU](../results/figures/e3_cpu.png) · [Điều kiện đo và giới hạn](../docs/superpowers/plans/2026-10-26-phase-05-cluster-3-nodes.md)

| Máy | CPU trung bình (%) | RAM đỉnh (GB) |
|---|---:|---:|
| node-1 | 25,21 | 4,00 |
| node-2 | 26,53 | 2,22 |
| node-3 | 8,18 | 2,13 |

Bảng tài nguyên trên lấy từ lượt đầu của cấu hình ba worker ở mức 1 GB. CPU và RAM là số đo toàn máy trong khoảng thời gian chạy, gồm cả dịch vụ nền. [Bản ghi tài nguyên theo node](../results/benchmarks/E3/monitor/20261129T110542Z_a5ccab6.json)

## Độ chính xác trên tập Việt Nam

**Climatology** là mốc so sánh thống kê. Với mỗi trạm và kênh, dự báo tại một mốc đích bằng trung bình quan trắc thật của cùng tháng và giờ UTC trong tập train 2010–2021. Khi ô lịch thiếu quan trắc train, dùng trung bình cùng giờ qua các tháng, sau đó dùng trung bình toàn tập train của cột nếu cần. Phép chấm dùng cùng cửa sổ test 2024–2025, mask quan trắc và bốn mốc 1, 2, 5, 7 ngày như các mô hình dưới đây. Chạy `python -m bdwf.ml.climatology --data data/vn_3h` trong môi trường Python của repo để ghi kết quả. [Mã Climatology](../src/bdwf/ml/climatology.py) · [Mục lục kết quả](../results/README.md#kết-quả-mô-hình)

Hai baseline và bốn biến thể Proposed dùng cùng 22 trạm, cửa sổ đầu vào 96 bước và các điểm đích có quan trắc thật. Mỗi mốc dự báo có checkpoint riêng. Bảng tổng hợp lưu kết quả từ nhiều phiên Kaggle với cùng seed và metadata tập dữ liệu. Cặp P-V4/P-V5 được đo trực tiếp trong cùng phiên. [Bảng mô hình và đường dẫn tới JSON gốc](../results/models/vietnam/summary/model_comparison.csv) · [Phiên P-V4/P-V5](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/summary.csv)

| Mô hình | MSE 1 ngày | MSE 2 ngày | MSE 5 ngày | MSE 7 ngày |
|---|---:|---:|---:|---:|
| Climatology | 0,61596 | 0,61583 | 0,61608 | 0,61636 |
| Baseline A | 0,41245 | 0,47945 | 0,57217 | 0,59407 |
| Baseline B | 0,44834 | 0,50393 | 0,57432 | 0,59324 |
| P-V1 | 0,41281 | 0,47266 | 0,56310 | 0,59085 |
| P-V2 | 0,41049 | 0,46958 | 0,56307 | 0,58559 |
| P-V4 | 0,41016 | 0,47001 | 0,56471 | 0,58576 |
| P-V5 | **0,40559** | **0,46523** | **0,56093** | **0,58329** |

| Mô hình | RMSE nhiệt độ 1 ngày (°C) | 2 ngày (°C) | 5 ngày (°C) | 7 ngày (°C) |
|---|---:|---:|---:|---:|
| Climatology | 2,554 | 2,552 | 2,551 | 2,551 |
| Baseline A | 1,541 | 1,893 | 2,352 | 2,460 |
| Baseline B | 1,761 | 2,044 | 2,405 | 2,501 |
| P-V1 | 1,533 | 1,833 | 2,303 | 2,436 |
| P-V2 | 1,523 | 1,821 | **2,291** | **2,401** |
| P-V4 | 1,538 | 1,829 | 2,315 | 2,418 |
| P-V5 | **1,506** | **1,803** | 2,300 | 2,407 |

P-V5 đạt MSE đa biến thấp nhất ở cả bốn mốc. So với Climatology, P-V5 giảm MSE lần lượt **34,15%, 24,45%, 8,95% và 5,36%** ở mốc 1, 2, 5 và 7 ngày. Hai phương pháp khớp bản dữ liệu, thứ tự 22 trạm, phân chia theo thời gian và số điểm chấm của từng biến ở mỗi mốc. [Bản ghi Climatology](../results/models/vietnam/climatology/20261215T172805Z_f8ea18d.json) · [Kết quả P-V5](../results/models/vietnam/summary/model_comparison.csv)

Khi chỉ xét RMSE nhiệt độ, P-V5 dẫn đầu ở 1 và 2 ngày, còn P-V2 dẫn đầu ở 5 và 7 ngày. P-V4 và P-V2 đổi thứ tự theo mốc đối với MSE. Cặp P-V4/P-V5 cho thấy embedding vị trí giảm MSE ở bốn mốc trong cùng phiên. Kết quả của các mô hình học được ghi nhận với một seed. [Kết quả gốc và điều kiện so sánh](../results/models/vietnam/summary/model_comparison.csv) · [So sánh P-V4/P-V5 trong cùng phiên](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/summary.csv)

Thử nghiệm bổ sung về look-back dùng các cửa sổ 48, 96, 192 và 336 bước ở mốc dự báo 2 ngày trên cùng điểm đích. Với Proposed gốc, MSE thấp nhất trong thang này ở 192 bước. Cấu hình chính giữ 96 bước để so các phương pháp theo giao thức đã chọn. Thử nghiệm số trạm ghi riêng chấm lại dự báo trên tập con và huấn luyện trên tập con. MSE giữa các nhóm có số trạm khác nhau đi kèm thay đổi nhóm đích, nên kết quả này không thay thế phép chấm với cùng sáu trạm trong X3. [Kết quả look-back](../results/models/vietnam/summary/lookback.csv) · [Thử nghiệm số trạm](../results/models/vietnam/summary/stations.csv)

## E4. Chi phí huấn luyện của các biến thể Proposed

P-V1, P-V2, P-V4 và P-V5 được đo trên tập Việt Nam với 22 trạm (176 token), cửa sổ đầu vào 96 bước, seed `2021` và GPU Tesla T4 trên Kaggle. Thời gian trong bảng là trung bình mỗi epoch của từng lượt huấn luyện. Bộ nhớ GPU đỉnh là bộ nhớ CUDA được PyTorch cấp phát cao nhất, tính bằng MiB. Số liệu được tổng hợp từ nhiều phiên Kaggle. P-V4 và P-V5 được đo trong cùng phiên ở cả bốn mốc dự báo. [Bảng tổng hợp](../results/models/vietnam/summary/model_comparison.csv) · [Phiên so sánh P-V4/P-V5](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/summary.csv)

| Mốc dự báo (ngày) | Biến thể | Giây/epoch | Bộ nhớ GPU đỉnh (MiB) | Số tham số | Bản ghi gốc |
|---:|:---|---:|---:|---:|:---|
| 1 | P-V1 | 87,82 | 725,58 | 4.788.744 | [JSON](../results/models/vietnam/factorized/sessions/8a94f61cc157485e8300a165817e94c4/runs/cost/20261209T165614Z_d574480.json) |
| 1 | P-V2 | 87,10 | 724,60 | 4.790.792 | [JSON](../results/models/vietnam/spatial/runs/cost/20261208T080316Z_18ca822.json) |
| 1 | P-V4 | 126,43 | 739,21 | 4.788.744 | [JSON](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/runs/cost/20261210T085341Z_d574480.json) |
| 1 | P-V5 | 127,06 | 739,23 | 4.790.792 | [JSON](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/runs/cost/20261210T091627Z_d574480.json) |
| 2 | P-V1 | 88,17 | 725,98 | 4.792.848 | [JSON](../results/models/vietnam/factorized/sessions/8a94f61cc157485e8300a165817e94c4/runs/cost/20261209T173216Z_d574480.json) |
| 2 | P-V2 | 87,48 | 725,01 | 4.794.896 | [JSON](../results/models/vietnam/spatial/runs/cost/20261208T081903Z_18ca822.json) |
| 2 | P-V4 | 127,05 | 739,57 | 4.792.848 | [JSON](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/runs/cost/20261210T093909Z_d574480.json) |
| 2 | P-V5 | 126,84 | 739,59 | 4.794.896 | [JSON](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/runs/cost/20261210T100149Z_d574480.json) |
| 5 | P-V1 | 88,19 | 727,20 | 4.805.160 | [JSON](../results/models/vietnam/factorized/sessions/8a94f61cc157485e8300a165817e94c4/runs/cost/20261209T180236Z_d574480.json) |
| 5 | P-V2 | 87,74 | 725,23 | 4.807.208 | [JSON](../results/models/vietnam/spatial/runs/cost/20261208T082837Z_18ca822.json) |
| 5 | P-V4 | 126,95 | 741,44 | 4.805.160 | [JSON](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/runs/cost/20261210T101533Z_d574480.json) |
| 5 | P-V5 | 127,67 | 742,00 | 4.807.208 | [JSON](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/runs/cost/20261210T102922Z_d574480.json) |
| 7 | P-V1 | 88,20 | 723,76 | 4.813.368 | [JSON](../results/models/vietnam/factorized/sessions/8a94f61cc157485e8300a165817e94c4/runs/cost/20261209T182239Z_d574480.json) |
| 7 | P-V2 | 88,18 | 727,84 | 4.815.416 | [JSON](../results/models/vietnam/spatial/runs/cost/20261208T083641Z_18ca822.json) |
| 7 | P-V4 | 127,03 | 744,91 | 4.813.368 | [JSON](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/runs/cost/20261210T104308Z_d574480.json) |
| 7 | P-V5 | 127,34 | 744,94 | 4.815.416 | [JSON](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/runs/cost/20261210T105656Z_d574480.json) |

P-V1 và P-V2 mất khoảng 87–88 giây/epoch. P-V4 và P-V5 mất khoảng 126–128 giây/epoch. Ở mỗi mốc dự báo, P-V4 có cùng số tham số với P-V1. Trong phiên đo chung, P-V5 thêm 2.048 tham số so với P-V4 và chênh dưới 0,72 giây/epoch và 0,56 MiB bộ nhớ GPU đỉnh. [Bảng tổng hợp](../results/models/vietnam/summary/model_comparison.csv) · [Phiên so sánh P-V4/P-V5](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/summary.csv)

## E5. Dự báo theo lô và điểm hòa vốn

E5 dùng cùng các cửa sổ đã chuẩn bị cho một tiến trình Python và cho Spark. Đầu vào lấy từ tập toàn cầu, đo các mức 100, 500, 1.000, 2.000 và 2.796 trạm. Mô hình là Baseline A hoặc Baseline B tại mốc dự báo 1 ngày. Một cửa sổ trong E5 thuộc một trạm. Bảng minh họa thông lượng trung bình của Baseline A tại ba mức, tính theo cửa sổ trạm mỗi giây. [Bảng E5 đầy đủ](../results/benchmarks/E5/summary.csv) · [Thiết kế phép đo](../docs/superpowers/plans/2026-10-26-phase-06-distributed-inference.md)

| Số trạm | Một tiến trình | Spark 1 node | Spark 2 node | Spark 3 node |
|---:|---:|---:|---:|---:|
| 100 | 3.549 | 2.274 | 1.815 | 2.224 |
| 500 | 3.642 | 3.883 | 4.979 | 3.176 |
| 2.796 | 3.542 | 3.037 | 5.860 | 3.259 |

Ở mức 100 trạm, một tiến trình có thông lượng cao hơn ba cấu hình Spark. Điểm hòa vốn đầu tiên của Baseline A ước lượng bằng nội suy giữa 100 và 500 trạm, khoảng 436 trạm với Spark một node và 326 trạm với Spark hai node. Đây là điểm nội suy giữa các phép đo. Trong thang đã đo, Spark ba node chưa vượt một tiến trình đối với A, và Spark một đến ba node chưa vượt một tiến trình đối với B. [Bản ghi nội suy hòa vốn](../results/benchmarks/E5/break_even.json) · [Biểu đồ Baseline A](../results/figures/e5_throughput_A_h8_l96.png) · [Biểu đồ Baseline B](../results/figures/e5_throughput_B_h8_l96.png)

Kết quả cho thấy độ phức tạp của mô hình và cấu hình cụm ảnh hưởng đến lợi ích phân tán. Với DLinear, chi phí tính toán trên một cửa sổ nhỏ nên phần lập lịch, truyền và gom dữ liệu có thể chiếm tỷ trọng lớn hơn. Đây là một cách giải thích cần được kiểm tra bằng phép đo tách riêng từng thành phần. E5 báo thời gian và thông lượng của A/B trên trạm toàn cầu. Kết quả độ chính xác và chi phí GPU của các biến thể Proposed trên Việt Nam nằm ở các mục liền kề. [Bảng E5 và điều kiện chạy](../results/benchmarks/E5/summary.csv) · [Bảng đo trên Việt Nam](../results/models/vietnam/summary/model_comparison.csv)

## E6. Đánh đổi giữa độ chính xác và tốc độ

E6 ghép MSE chuẩn hóa trên tập test Việt Nam với tổng thời gian huấn luyện và thông lượng suy luận của cùng lượt chạy. So sánh trong từng mốc dự báo trên cùng 22 trạm, với cửa sổ đầu vào 96 bước và seed `2021`. Thông lượng tính theo cửa sổ toàn mạng mỗi giây, tức mỗi cửa sổ bao gồm đủ các trạm. Tổng thời gian huấn luyện là tổng thời gian các epoch đã chạy và phụ thuộc vào thời điểm dừng sớm. Bảng và hình E6 đầy đủ có thêm Baseline A và Baseline B. [Bảng E6](../results/models/vietnam/summary/e6_tradeoff.csv) · [Nguồn độ chính xác và chi phí](../results/models/vietnam/summary/model_comparison.csv)

| Mốc dự báo (ngày) | Biến thể | MSE chuẩn hóa ↓ | Tổng thời gian huấn luyện (giây) ↓ | Cửa sổ toàn mạng/giây ↑ |
|---:|:---|---:|---:|---:|
| 1 | P-V1 | 0,41281 | 790,4 | 1.188 |
| 1 | P-V2 | 0,41049 | 783,9 | 1.189 |
| 1 | P-V4 | 0,41016 | 1.137,9 | 811 |
| 1 | P-V5 | **0,40559** | 1.270,6 | 808 |
| 2 | P-V1 | 0,47266 | 881,7 | 1.192 |
| 2 | P-V2 | 0,46958 | 874,8 | 1.194 |
| 2 | P-V4 | 0,47001 | 1.270,5 | 812 |
| 2 | P-V5 | **0,46523** | 1.268,4 | 810 |
| 5 | P-V1 | 0,56310 | 441,0 | 1.197 |
| 5 | P-V2 | 0,56307 | 526,4 | 1.184 |
| 5 | P-V4 | 0,56471 | 761,7 | 824 |
| 5 | P-V5 | **0,56093** | 766,0 | 818 |
| 7 | P-V1 | 0,59085 | 352,8 | 1.209 |
| 7 | P-V2 | 0,58559 | 440,9 | 1.199 |
| 7 | P-V4 | 0,58576 | 762,2 | 823 |
| 7 | P-V5 | **0,58329** | 764,0 | 826 |

P-V5 có MSE thấp nhất ở cả bốn mốc. So với P-V2, P-V5 giảm MSE **0,38–1,20%**, với thông lượng dự báo thấp hơn khoảng **31–32%**. P-V2 giữ được tốc độ gần P-V1 và có MSE thấp hơn P-V1 ở cả bốn mốc trong bảng tổng hợp. Các kết quả của P-V1, P-V2 và P-V5 đến từ nhiều phiên Kaggle với một seed. [Bảng E6](../results/models/vietnam/summary/e6_tradeoff.csv) · [Biểu đồ MSE theo thông lượng](../results/figures/e6_mse_vs_throughput.png)

Trong phiên ghép cặp P-V4/P-V5, P-V5 giảm MSE **0,42–1,12%** và thông lượng chênh dưới **0,69%**. Ở mốc 1 ngày, P-V5 huấn luyện 10 epoch, P-V4 huấn luyện 9 epoch. Số epoch khác nhau góp phần làm tổng thời gian huấn luyện của P-V5 cao hơn ở mốc này. [Phiên so sánh P-V4/P-V5](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/summary.csv) · [Biểu đồ MSE theo thời gian huấn luyện](../results/figures/e6_mse_vs_train_time.png)

![E6. MSE theo thông lượng dự báo của hai baseline và bốn biến thể Proposed](../results/figures/e6_mse_vs_throughput.png)

*Hình 4.1. Đánh đổi giữa MSE chuẩn hóa và thông lượng. Mỗi ô ứng với một mốc dự báo và dùng thang MSE riêng.* [Số liệu dùng để vẽ](../results/models/vietnam/summary/e6_tradeoff.csv)

## E7 và X1. Dự báo gần thời gian thực

Phần này gồm **E7a (Single-station)** dùng Baseline A và **E7b (Multi-station)** dùng Main Proposed P-V5.

### E7a. Dự báo theo từng trạm

Kafka phát lại tập quan trắc lịch sử, còn Structured Streaming giữ 96 mốc gần nhất cho mỗi trạm và chạy Baseline A để dự báo 8 mốc tiếp theo. Job chạy local trên node-1. Nhóm đối chiếu 198 dự báo với batch trên cùng cửa sổ. Toàn bộ 198 dòng khớp khóa và sai lệch tuyệt đối lớn nhất khoảng $8,34\times10^{-7}$, dưới ngưỡng $10^{-5}$. [Đối chiếu streaming và batch](../results/benchmarks/E7/checks/20261202T134531Z_f9a76e5.json) · [Bản ghi môi trường X1](../results/benchmarks/E7/stream_runs/20261203T082215Z_364c2f4.json)

Thí nghiệm E7a tăng hệ số phát lại để xem hệ thống theo kịp nguồn vào đến đâu. Độ trễ được tính từ thời điểm bản tin được gửi đến thời điểm dự báo được xử lý. Bảng dùng thông lượng trung bình và trung bình các phân vị của ba lượt đo sau lượt đầu. Các cửa sổ làm ấm không dùng để tính độ trễ công bố. [Bảng E7](../results/benchmarks/E7/summary.csv) · [Mã đo E7](../src/bdwf/experiments/e7_stream.py)

| Hệ số phát lại | Tốc độ đưa vào (bản tin/s) | Thông lượng đo (bản tin/s) | p50 (s) | p95 (s) | p99 (s) | Theo kịp |
|---:|---:|---:|---:|---:|---:|:---:|
| 360× | 0,73 | 0,88 | 4,15 | 5,27 | 5,27 | Có |
| 3.600× | 7,33 | 7,35 | 3,53 | 5,78 | 5,91 | Có |
| 36.000× | 73,33 | 72,63 | 3,41 | 6,85 | 8,40 | Có |
| 360.000× | 733,33 | 704,50 | 4,44 | 10,38 | 13,02 | Có |
| 3.600.000× | 7.333,33 | 1.516,06 | 39,49 | 59,94 | 61,72 | Không |

Ở mức cao nhất, thông lượng xử lý không bắt kịp tốc độ gửi và p95 tăng lên gần 60 giây. Mức 360.000× là mức cao nhất theo kịp trong thang đã đo. Với 123.200 cửa sổ, lượt batch cùng nhóm thực nghiệm đạt khoảng 2.547 cửa sổ/giây. Con số đó mô tả tốc độ xử lý dữ liệu đã có sẵn. Độ trễ streaming mô tả thời gian từ khi bản tin đến cho tới khi có dự báo, bao gồm thời gian chờ trigger và xử lý trạng thái. [Bảng E7](../results/benchmarks/E7/summary.csv) · [Biểu đồ độ trễ](../results/figures/e7_latency.png) · [Biểu đồ batch và streaming](../results/figures/e7_batch_vs_stream.png)

### E7b. Dự báo toàn mạng trạm

P-V5 cần đủ 22 trạm trong mỗi mẫu. E7b vì vậy ghép các bản tin theo mốc thời gian ngay trong trạng thái của Structured Streaming, giữ 96 mốc liên tiếp có kích thước $96\times176$ và trả dự báo $8\times176$ cho mỗi mốc mới. Mốc thiếu trạm được chốt ở trigger đầu tiên sau khi chờ đủ 15 giây, với ô thiếu nhận giá trị trung bình của tập huấn luyện. Khoảng thiếu ngắn chỉ được nội suy khi quan trắc phía sau đã tới, nên dự báo không dùng dữ liệu tương lai. [Mã trạng thái E7b](../src/bdwf/streaming/network_state.py) · [Cách đo](../docs/e7b-stateful-multi-station-streaming.md)

Một cửa sổ mạng ứng với 22 bản tin. Bảng ghi trung bình ± độ lệch chuẩn của ba lượt đo sau lượt đầu. [Bảng E7b](../results/benchmarks/E7b/summary.csv)

| Mức tải | Gửi vào (bản tin/s · cửa sổ mạng/s) | Hoàn thành (bản tin/s · cửa sổ mạng/s) | p50 (s) | p95 (s) | Tồn đọng lớn nhất (cửa sổ) | Dự báo hoàn thành | Theo kịp |
|---:|---:|---:|---:|---:|---:|---:|:---:|
| 3.600× | 7,33 · 0,333 | 7,32 ± 0,08 · 0,333 ± 0,003 | 3,76 ± 0,53 | 5,92 ± 0,42 | 2,7 ± 0,6 | 56/56 | Có |
| 360.000× | 733,4 · 33,33 | 709,4 ± 1,1 · 32,24 ± 0,05 | 6,28 ± 0,34 | 8,55 ± 0,36 | 308 ± 24 | 5.600/5.600 | Có |

Cả hai mức đều theo kịp nguồn vào. Ở mức 360.000×, trung vị thời gian xử lý mỗi micro-batch trong ba lượt đo là 4,0–4,7 giây trên chu kỳ 5 giây, nên hệ thống gần chạm giới hạn. Phần tồn đọng ở mức này tương ứng khoảng 9 giây dữ liệu gửi vào, gồm thời gian chờ trigger và suy luận. Nhóm chưa đo mức tải làm E7b quá tải.

Toàn bộ dự báo của các lượt đo được so với batch dựng độc lập trên cùng cửa sổ. Sai lệch tuyệt đối lớn nhất là $1,43\times10^{-6}$ và trung bình khoảng $6\times10^{-8}$ trên thang z-score, dưới dung sai $10^{-4}$.

| Kiểm tra | Dự báo | Bản tin trùng bị bỏ | Bản tin trễ bị bỏ | Mốc chốt thiếu trạm | Sai lệch lớn nhất so với batch |
|---|---:|---:|---:|---:|---:|
| Trùng | 40/40 | 10 | 0 | 0 | $9,5\times10^{-7}$ |
| Sai thứ tự | 40/40 | 0 | 0 | 0 | $7,2\times10^{-7}$ |
| Thiếu | 40/40 | 0 | 0 | 5 | $9,5\times10^{-7}$ |
| Trễ quá hạn chờ | 40/40 | 0 | 5 | 5 | $9,5\times10^{-7}$ |
| Dừng đột ngột rồi khôi phục | 40/40 | 0 | 0 | 0 | $9,5\times10^{-7}$ |

Số bản tin bị bỏ và số mốc thiếu khớp số lỗi được tạo ra. Ở hai ca thiếu và trễ, batch đối chiếu cũng không có các bản tin đó. Sau khi tiến trình bị dừng đột ngột, lần chạy lại tiếp tục từ checkpoint và có dự báo mới sau 14,5 giây, gồm thời gian khởi động Spark. [Bảng kiểm tra](../results/benchmarks/E7b/checks.csv)

## E8 và X2. Hadoop MapReduce so với Spark

E8 so cùng tác vụ thống kê theo trạm–năm trên hai tập PSV năm 2023. Hadoop MapReduce chạy qua Hadoop Streaming trên YARN, còn Spark dùng DataFrame. Cả ba NodeManager đã được ghi nhận hoạt động trước khi chạy. Qua lượt đầu và ba lượt đo ở mỗi mức, đối chiếu đầu ra ghi 0 dòng khác. [Bản ghi 1 GB](../results/benchmarks/E8/20261209T053321Z_a9e7c9a.json) · [Bản ghi 5 GB](../results/benchmarks/E8/20261209T101442Z_a9e7c9a.json) · [Xác nhận YARN](../docs/superpowers/plans/2026-10-26-phase-08-mapreduce-dense-region.md)

| Mức dữ liệu | Dòng đầu ra | MapReduce lượt đầu (s) | MapReduce trung bình ± độ lệch chuẩn (s) | Spark lượt đầu (s) | Spark trung bình ± độ lệch chuẩn (s) |
|---:|---:|---:|---:|---:|---:|
| 1 GB | 250 | 335,8 | 398,4 ± 40,7 | 364,4 | 305,8 ± 141,1 |
| 5 GB | 1.275 | 1.806,3 | 1.914,5 ± 177,5 | 645,4 | 665,9 ± 88,4 |

Ở 5 GB, tổng thời gian trung bình của MapReduce gấp khoảng 2,88 lần Spark. Ở 1 GB, Spark có giá trị trung bình thấp hơn nhưng độ biến động giữa các lượt lớn. Hai triển khai có đường thực thi, cách lập lịch và chi phí chuyển dữ liệu riêng. Benchmark đo thời gian của từng job hoàn chỉnh trong cấu hình đã ghi. [Bảng E8](../results/benchmarks/E8/summary.csv) · [Biểu đồ E8](../results/figures/e8.png)

## X3. Mở rộng số token trên tập California

Nhóm dựng dữ liệu lưới 1 giờ cho California giai đoạn 2010–2012. Export xác nhận 26.304 mốc giờ, 66 trạm, 528 cột và khoảng 78,25% ô có quan trắc gốc. X3 tăng số trạm đầu vào cho Proposed gốc, với mốc dự báo 24 giờ và look-back 96 giờ. Mọi mức đều chấm trên cùng sáu trạm, cùng 1.260.840 vị trí quan trắc trong các cửa sổ test. Bộ nhớ đỉnh và thông lượng tính trên đầu vào đầy đủ của từng mức. [Bản ghi export](../results/pipeline/export/20261210T161136Z_18ed638.json) · [Bản ghi và bảng X3](../results/benchmarks/X3/summary.csv)

| Trạm đầu vào | Token | MSE chuẩn hóa | Giây/epoch | Bộ nhớ GPU đỉnh (MiB) | Cửa sổ toàn mạng/s |
|---:|---:|---:|---:|---:|---:|
| 6 | 48 | **0,14658** | 9,00 | 229,36 | 4.826 |
| 12 | 96 | 0,15227 | 17,12 | 386,88 | 2.355 |
| 25 | 200 | 0,14981 | 39,41 | 823,73 | 988 |
| 50 | 400 | 0,14920 | 91,19 | 2.090,92 | 439 |
| 66 | 528 | 0,14965 | 135,53 | 3.288,07 | 298 |

Cả năm mức hoàn thành trên Tesla T4. Từ 48 lên 528 token, thời gian mỗi epoch tăng khoảng 15,1 lần, bộ nhớ cấp phát đỉnh tăng khoảng 14,3 lần và thông lượng giảm khoảng 93,8%. MSE thấp nhất ở mức 48 token. MSE tại mức lớn nhất cao hơn mức này khoảng 2,1%. Kết quả xác nhận khả năng xử lý 528 token trong thiết lập đã đo và mô tả chi phí của Proposed gốc trên cùng sáu trạm chấm điểm. [Biểu đồ sai số X3](../results/figures/x3_accuracy.png) · [Biểu đồ chi phí X3](../results/figures/x3_cost.png)
