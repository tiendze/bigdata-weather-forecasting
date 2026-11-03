# CLAUDE.md

Hướng dẫn cho Claude khi làm việc trong repo này. Luôn trả lời bằng **tiếng Việt**.

## 1. Dự án

Đồ án cuối kỳ môn Công nghệ Dữ liệu lớn (IE405): **hệ thống dự báo thời tiết trên dữ liệu lớn**.

- **HDFS** (cụm 3 laptop thật, nối qua Tailscale) lưu dữ liệu NOAA GHCNh.
- **Spark** làm sạch, tạo tập dữ liệu Việt Nam (lưới 3 giờ), dự báo phân tán.
- **PyTorch** (Kaggle / RTX 3070) huấn luyện: Baseline A = iTransformer theo trạm, Baseline B = DLinear, **Proposed** = iTransformer gộp trạm (token = trạm × biến).

Tài liệu gốc, đọc khi cần chi tiết (không chép lại vào đây):

| File | Nội dung |
|---|---|
| `docs/PRD.md` | Yêu cầu, tiêu chí đạt (mã G*, X*, FR-*, NFR-*, E*) |
| `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` | Thiết kế chi tiết và lý do |
| `docs/architecture.md` | Kiến trúc, luồng dữ liệu, cổng mạng, quyết định AD-1…AD-11 |
| `docs/references.md` | Link tài liệu; ưu tiên cột "Cho Claude đọc" (bản `.md`/README thô) để tiết kiệm token |

Khi viết code hay báo cáo, trích mã yêu cầu tương ứng (ví dụ `FR-PRO-2`, `E3`).

## 2. Nguyên tắc làm việc

Dựa theo [andrej-karpathy-skills](https://github.com/multica-ai/andrej-karpathy-skills/blob/main/CLAUDE.md).

1. **Nghĩ trước khi code.** Nói rõ giả định. Nếu yêu cầu có nhiều cách hiểu, liệt kê ra thay vì tự chọn ngầm. Có cách đơn giản hơn thì đề xuất. Chỗ nào chưa rõ thì hỏi trước khi làm.
2. **Đơn giản trước.** Viết lượng code tối thiểu giải quyết đúng vấn đề. Không thêm tính năng "để sau dùng", không trừu tượng hóa khi chỉ dùng một lần, không thêm cấu hình không ai yêu cầu, không xử lý lỗi cho trường hợp không thể xảy ra.
3. **Sửa đúng chỗ.** Chỉ chạm vào phần task cần. Không format lại hay refactor code bên cạnh. Theo đúng style đang có. Chỉ xóa phần thừa do chính mình tạo ra; thấy code chết không liên quan thì báo, không tự xóa.
4. **Làm theo mục tiêu kiểm chứng được.** Biến task thành tiêu chí kiểm tra được (test, lệnh chạy, file đầu ra). Task nhiều bước: nêu kế hoạch, mỗi bước kèm cách kiểm tra. Chưa chạy kiểm tra thì không được nói "xong".

Người dùng muốn **kiểm soát theo task**: thực thi bằng skill subagent-driven, nhưng **không** chạy liên tục các task trong phase (quy định này thay cho mặc định của skill).

- **Mỗi task làm trọn rồi mới dừng:** implement → review → sửa đến khi đạt → commit **local trên nhánh feature** → đánh dấu `- [x]` trong file phase. Không dừng giữa chừng một task.
- **Sau mỗi task:** báo ngắn (task vừa xong làm gì, đã kiểm tra gì + kết quả thật, commit hash), nêu tên task kế tiếp, rồi **hỏi người dùng có làm tiếp không**. Chỉ làm task kế khi người dùng xác nhận.
- **Sau task cuối của phase:** viết báo cáo phase đầy đủ (mục 6), chờ xác nhận rồi mới sang phase tiếp.
- Trong lúc làm một task chỉ dừng khi cần người dùng chạy lệnh (`.claude/rules/heavy-commands.md`), cần người dùng chốt quyết định, hoặc gặp lỗi không tự sửa được.
- Không push/merge khi chưa được yêu cầu.

## 3. Luật cứng của dự án

Vi phạm một trong các điều sau thì kết quả coi như hỏng, dù code chạy được:

- **Mọi con số phải có log hoặc file kết quả.** Không bịa, không ước lượng rồi ghi như số đo.
- **Không nội suy 3 giờ → 1 giờ.** Tập Việt Nam giữ bước 3 giờ. Chỉ nội suy tuyến tính khoảng thiếu ngắn ≤ 2 mốc; thiếu dài dùng mask.
- **Không giả cụm.** Nhiều container trên một máy phải ghi rõ là mô phỏng.
- **Không dùng Spark như Pandas chậm.** Cấm `.toPandas()` / `collect()` toàn bộ dữ liệu lớn rồi xử lý một máy.
- **So sánh công bằng.** A, B, Proposed dùng cùng split (train 2010–2021, val 2022–2023, test 2024–2025), cùng z-score tính trên train, cùng look-back, cùng cách điền đầu vào, cùng tập điểm đích có mask = 1.
- **Chỉnh look-back/siêu tham số không phải là cải tiến.** Đó chỉ là phân tích thực nghiệm.
- **Tách code gốc và code nhóm.** Code `thuml/iTransformer`, `thuml/Time-Series-Library` để nguyên (submodule/vendored); phần nhóm sửa (loss/metric có mask, dataset VN, Proposed) nằm riêng và ghi rõ. Trên Weather benchmark giữ nguyên code gốc.
- **Không commit** dữ liệu thô/đã xử lý, checkpoint, log lớn. Thư mục mới chứa những thứ này phải được thêm vào `.gitignore`.

## 4. Quy ước kỹ thuật

| Mục | Quy ước |
|---|---|
| Weather (tái hiện) | look-back 96, horizon {96, 192, 336, 720}, chia 7:1:2, MSE/MAE trên dữ liệu chuẩn hóa |
| Việt Nam | ~30 trạm, 2010–2025, look-back 96 (12 ngày), horizon {8, 16, 40, 56} = {1, 2, 5, 7} ngày; ~7–8 kênh/trạm; hướng gió → sin/cos (999 → 0, 0) |
| Metric | MSE/MAE chuẩn hóa + MAE/RMSE đơn vị vật lý. Không dùng MAPE cho nhiệt độ, hướng gió |
| HDFS | `/raw/ghcnh/{psv,parquet}/year=YYYY/` → `/curated/ghcnh/` (country/year) → `/features/vn_3h/`, `/features/global_3h/` → `/models/` → `/predictions/` |
| Nhân bản | 2 cho dữ liệu đã xử lý và tập VN; 1 cho dữ liệu thô chỉ dùng cho E2/E3 |
| Cửa sổ trượt | Huấn luyện: tạo trong DataLoader PyTorch. Dự báo/streaming: tạo bằng Spark. Hai nơi dùng chung quy tắc |
| Checkpoint | Nạp được trên CPU trong Spark executor; dùng lại được cho streaming (X1) |
| Kết quả thí nghiệm | File CSV/JSON trong repo, có: thời điểm, commit hash, cấu hình, môi trường, số đo. Thí nghiệm hệ thống chạy ≥ 3 lần, báo trung bình ± độ lệch chuẩn, lần đầu ghi riêng |
| Hạ tầng | Node dựng bằng vài lệnh (script/compose) + hướng dẫn ngắn cho teammate. Cấu hình dùng IP/hostname Tailscale, không dùng IP wifi |

**Môi trường:** Windows 11 + WSL2 + Docker (`network_mode: host`). Shell chính là PowerShell; script chạy trong container/WSL viết cho bash. Đường dẫn trong code dùng `/`.

## 5. Thứ tự làm

Làm đúng thứ tự, phần lõi (1–6) xong trước phần mở rộng:

1. Tái hiện iTransformer + DLinear trên Weather (G1)
2. HDFS + Spark một máy, ingest một phần nhỏ NOAA
3. Pipeline làm sạch + tập Việt Nam 3 giờ + thống kê mô tả (G3)
4. Baseline A / B / Proposed trên Việt Nam; E4, E6 (G4)
5. Cụm 3 máy; E1, E2, E3 (G2)
6. Dự báo phân tán; E5 (G6)
7. (X1) Kafka + Structured Streaming; E7
8. (X2) MapReduce; E8. (X3) vùng dày trạm
9. Báo cáo ≥ 45 trang

## 6. Báo cáo sau mỗi phase (bắt buộc)

Sau **mỗi** phase hoàn thành, kết thúc câu trả lời bằng báo cáo theo đúng mẫu dưới. Viết ngắn, dễ hiểu với người không đọc code. Phase có nhiều module thì lặp phần "Module làm gì / Input / Output / Ví dụ" cho từng module chính; thêm dòng **Commit:** liệt kê các commit local của phase.

**Lưu báo cáo thành file** để đọc lại sau:

- Đường dẫn: `docs/phase-reports/YYYY-MM-DD-phase-XX-<tên>.md`, trong đó ngày là ngày phase xong và `<tên>` trùng tên file plan của phase. Ví dụ: `docs/phase-reports/2026-10-29-phase-02-single-node-stack.md`.
- Nội dung: báo cáo đầy đủ theo mẫu dưới. Thêm các mục sau nếu có: "Phát hiện từ dữ liệu thật", "Quyết định Claude tự chốt trong phase" (mỗi quyết định kèm lý do), "Việc cần người dùng quyết".
- **Không commit**: `docs/phase-reports/` nằm trong `.gitignore`, chỉ lưu trên máy người dùng (không push).
- Câu trả lời trong chat vẫn kèm báo cáo, có thể rút gọn, và ghi đường dẫn file.
- Số liệu trong báo cáo chỉ lấy từ file kết quả hoặc log (mục 3). Số đo bằng lệnh mà không lưu thành file thì phải ghi kèm lệnh để chạy lại.

```markdown
## Báo cáo: <tên phase>

**Giai đoạn:** <số và tên giai đoạn ở mục 5> · **Yêu cầu đáp ứng:** <mã FR-*/E*/G*>
**File:** <đường dẫn các file tạo/sửa>

**Module làm gì:** <1–2 câu>

**Input:**
| Tên | Kiểu / định dạng | Ví dụ |
|---|---|---|

**Output:**
| Tên | Kiểu / định dạng | Ví dụ |
|---|---|---|

**Ví dụ dễ hiểu:** <một ví dụ nhỏ, cụ thể: đưa vào cái gì → nhận ra cái gì>

**Đã kiểm tra:** <lệnh đã chạy + kết quả thật. Chưa kiểm tra được gì thì ghi rõ lý do>
**Chưa làm / hạn chế:** <nếu có>
**Commit:** <hash ngắn + message của các commit local trong phase>
**Tiến độ:** <x/9 phase xong> · **Bước tiếp theo:** <phase kế tiếp đề xuất>
```

Ví dụ phần báo cáo cho một module trong phase (số liệu chỉ để minh họa):

```markdown
## Báo cáo: Phase 2 · HDFS + Spark một máy (trích phần module Ingest NOAA GHCNh)

**Giai đoạn:** 2 · HDFS + Spark một máy · **Yêu cầu đáp ứng:** FR-ING-1, FR-ING-3, FR-ING-4
**File:** `ingest/ghcnh_ingest.py`, `ingest/README.md`

**Module làm gì:** Tải file GHCNh của các trạm và năm được chọn từ NOAA rồi ghi thẳng vào HDFS; chạy lại không tải trùng.

**Input:**
| Tên | Kiểu / định dạng | Ví dụ |
|---|---|---|
| `--years` | danh sách năm | `2023` |
| `--format` | `psv` hoặc `parquet` | `parquet` |
| `--country` | mã quốc gia (tùy chọn) | `VM` |

**Output:**
| Tên | Kiểu / định dạng | Ví dụ |
|---|---|---|
| File trên HDFS | Parquet gốc NOAA | `/raw/ghcnh/parquet/year=2023/GHCNh_VMM00048820_2023.parquet` |
| Manifest | CSV: file, kích thước, thời điểm tải | `results/manifests/vm_2023_parquet.csv` (33 dòng) |

**Ví dụ dễ hiểu:** Chạy `--years 2023 --country VM --format parquet` → tải 33 file của 33 trạm Việt Nam năm 2023 lên HDFS. Chạy lại lần hai → báo "33 file đã có, bỏ qua", không tải gì thêm.

**Đã kiểm tra:** `hdfs dfs -ls /raw/ghcnh/parquet/year=2023/` thấy 33 file; chạy lại lần 2 tải 0 file.
**Chưa làm / hạn chế:** Chưa chia manifest theo node (để giai đoạn 5).
**Commit:** `a1b2c3d feat(ingest): resumable GHCNh ingest into HDFS with manifests` (và các commit khác của phase)
**Tiến độ:** 2/9 phase xong · **Bước tiếp theo:** Phase 3 — pipeline làm sạch + tập Việt Nam.
```
