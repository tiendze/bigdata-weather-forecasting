# Phase 9: Tư liệu báo cáo (Markdown)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Mức chi tiết: task.** Nhóm tự viết báo cáo chính thức (≥ 45 trang, 5 chương) ở nơi khác. Phase này chỉ chuẩn bị **tư liệu Markdown** trong `report/` để nhóm chép/viết lại: dàn ý, ghi chú kỹ thuật theo chương, bảng truy vết số liệu, sơ đồ. Bắt đầu từ tuần 2 và cập nhật sau mỗi phase.

**Goal:** Mọi bảng, hình, con số nhóm đưa vào báo cáo đều truy ngược được về một file trong `results/` (FR-EXP-1), và mọi câu hỏi ở PRD §8.3 đều có câu trả lời dựa trên số đo.

**Architecture:** `report/` gồm dàn ý, một file ghi chú cho mỗi chương, và `traceability.md` do script sinh từ `results/`. Một hàm kiểm tra liên kết bảo đảm không có tham chiếu tới file kết quả không tồn tại.

**Tech Stack:** Markdown, Mermaid (sơ đồ, dùng lại từ `docs/architecture.md`), Python (sinh bảng truy vết).

**Spec:** `docs/superpowers/specs/2026-10-25-weather-forecasting-bigdata-design.md` §1, §2 (phản mục tiêu), §10 bước 9; `docs/PRD.md` §8.3. Kế hoạch tổng: [`2026-10-26-weather-forecasting-bigdata-master-plan.md`](2026-10-26-weather-forecasting-bigdata-master-plan.md).

## Global Constraints

Áp dụng toàn bộ mục 2 của kế hoạch tổng. Riêng phase này:

- Không viết con số nào mà không kèm đường dẫn file kết quả ngay cạnh, dạng `(results/benchmarks/E3/summary.csv)`.
- Phân biệt rõ ba loại trong ghi chú: **số đo** (có file), **giả thuyết/giải thích** (ghi rõ là giả thuyết), **quyết định thiết kế** (trích AD-*/PD-*).
- Ghi rõ code gốc (thuml) vs code nhóm; ghi rõ mọi phần chạy mô phỏng (nếu có); ghi rõ chỉnh look-back/số trạm là phân tích, không phải cải tiến.

---

### Task 1: Dàn ý 5 chương theo yêu cầu môn học

**Files:** `report/README.md` (cách dùng thư mục), `report/outline.md`.

**Tiêu chí kiểm tra:**
- [ ] Đọc file yêu cầu IE405 (PDF lưu local, không commit) để lấy đúng tên/thứ tự 5 chương và các mục bắt buộc (sơ đồ System Architecture, Data Processing Pipeline ở chương 3). **[Claude chạy]** (chỉ đọc).
- [ ] `outline.md`: mỗi mục ghi mã yêu cầu (G*/FR-*/E*/X*) và file ghi chú/kết quả nguồn; ước lượng số trang mỗi chương để tổng ≥ 45.

### Task 2: Bảng truy vết số liệu tự sinh

**Files:** `src/bdwf/experiments/report_index.py`, `tests/experiments/test_report_index.py`, `report/traceability.md`.

**Interfaces:**

```python
def index_results(results_dir: Path) -> pd.DataFrame
#   mỗi file JSON: experiment, file, timestamp_utc, git_commit, run_index, các metric chính; kèm các summary.csv
def render_traceability(df: pd.DataFrame, out_md: Path) -> None
def check_links(md_dir: Path, repo_root: Path) -> list[str]
#   mọi đường dẫn dạng (results/...) trong report/*.md phải tồn tại; trả về danh sách link hỏng
```

**Tiêu chí kiểm tra:**
- [ ] Test: index đúng số file trên thư mục `results/` giả; `check_links` bắt được link hỏng và bỏ qua link ngoài. **[Claude chạy]**
- [ ] `python -m bdwf.experiments.report_index` sinh `traceability.md`; `check_links` trả về rỗng. **[Claude chạy]**, chạy lại sau mỗi phase.

### Task 3: Ghi chú kỹ thuật theo chương

**Files:** `report/ch1-gioi-thieu.md`, `report/ch2-co-so-ly-thuyet.md`, `report/ch3-thiet-ke-he-thong.md`, `report/ch4-thuc-nghiem.md`, `report/ch5-ket-luan.md` (tên chương chỉnh theo Task 1).

**Nội dung tối thiểu:**
- Ch1: bối cảnh, bài toán, giá trị cần chứng minh (PRD §1); phạm vi và phi mục tiêu.
- Ch2: HDFS, MapReduce, Spark/RDD, Structured Streaming, Parquet, iTransformer, DLinear, Transformer; trích references.md (P1–P8, H*, S*).
- Ch3: sơ đồ kiến trúc + pipeline (Mermaid từ `docs/architecture.md`, cập nhật theo hệ thống thật); bố cục HDFS; quy tắc làm sạch (`docs/notes/ghcnh-rules.md`); lý do các AD-*/PD-*; phân vai Hadoop/Spark/GPU.
- Ch4: môi trường (`results/cluster/env/*.json`, điều kiện mạng); tái hiện Weather (`results/models/weather/comparison.*`); kết quả VN (`results/models/vietnam/summary/*`); E1–E8, X3 (mỗi mục: thiết lập, bảng/hình, giải thích, hạn chế).
- Ch5: kết luận, hạn chế (mạng internet giữa node, Kaggle, quy mô test VN nhỏ, các phần mô phỏng nếu có), hướng phát triển.

**Tiêu chí kiểm tra:**
- [ ] Mỗi bảng/hình trong ghi chú có link về `results/`; `check_links` rỗng. **[Claude chạy]**

### Task 4: Checklist câu hỏi PRD §8.3 và phản mục tiêu

**Files:** `report/checklist.md`.

**Tiêu chí kiểm tra:**
- [ ] Trả lời từng câu hỏi PRD §8.3 (vì sao nhanh/chậm hơn, khi dữ liệu tăng thì sao, điểm hòa vốn, Hadoop/Spark đóng góp gì, đánh đổi độ chính xác ↔ tốc độ, tái hiện có gần paper không), mỗi câu trỏ về file kết quả.
- [ ] Đi qua từng phản mục tiêu ở spec §2 và luật cứng CLAUDE.md §3, ghi bằng chứng đã tuân thủ (ví dụ: `step_hours=3` trong `meta.json`; `n_points` bằng nhau trong `results/models/vietnam/summary/accuracy.csv`; `"cluster"` trong file kết quả E3).
- [ ] Người dùng đọc và xác nhận checklist trước khi nhóm viết bản chính thức.

**Phase 9 xong khi:** `report/` có dàn ý, 5 file ghi chú, `traceability.md`, `checklist.md`; `check_links` không còn link hỏng.
