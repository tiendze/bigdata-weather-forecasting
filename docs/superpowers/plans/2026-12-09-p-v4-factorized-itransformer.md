# Kế hoạch P-V4 — Station–Variable Factorized iTransformer

> Thực hiện trên nhánh `feat/p-v4-factorized-itransformer` sau khi người dùng duyệt kế hoạch. Một agent làm trực tiếp trong repo hiện tại.

**Mục tiêu** — Thêm P-V4 vào nhóm Proposed trên tập Việt Nam lưới 3 giờ. Đo tác động của việc tách attention lên độ chính xác và chi phí ở bốn khoảng dự báo. [Tổng quan mô hình và kết quả hiện có](../../project-summary.md)

**Thiết kế đã chốt** — Giữ một token cho mỗi cặp trạm × biến. Trong mỗi lớp encoder, attention chạy theo biến trong cùng trạm, sau đó chạy theo trạm cho cùng biến. P-V4 thuần dùng chung bộ chiếu Q/K/V và bộ chiếu đầu ra giữa hai lượt trong cùng lớp. Cách này giữ số tham số attention bằng P-V1. P-V4 dùng embedding theo chuỗi thời gian, chuẩn hóa và đầu dự báo của iTransformer gốc. Biến thể kết hợp vị trí hoặc khoảng cách dành cho thí nghiệm sau. [iTransformer](https://arxiv.org/abs/2310.06625) · [Axial Attention](https://arxiv.org/abs/1912.12180)

**Bố cục dữ liệu** — Đầu vào `[B, 96, 176]`, đầu ra `[B, H, 176]`, với `H ∈ {8, 16, 40, 56}`. Dùng thứ tự `trạm → biến` của `meta.json`. Bên trong attention, tách token thành `[B, S, V, D]`, xử lý theo hai trục rồi gộp về đúng thứ tự ban đầu. `S` và `V` lấy từ metadata, fixture có thể dùng ít trạm và ít biến hơn.

**Cần kiểm tra kỹ** — Sai thứ tự cột có thể làm trạm và biến bị lẫn. Hai lượt attention phải được thực thi trên các nhóm nhỏ thực sự. Khi lưu TorchScript, kiểu tensor và kích thước batch phải đọc lại được. Bảng kết quả phải ghép đúng phiên, đủ horizon và chấm trên cùng bộ dữ liệu xuất.

**Tiến độ** — Mã attention, CLI, trình tổng hợp và notebook đã có. Hai nhóm kiểm tra tập trung đã qua 17 và 12 bài, gồm một phiên P-V1/P-V4 thật trên fixture CPU với checkpoint TorchScript và bảng CSV. Thử nghiệm GPU trên tập Việt Nam còn chờ người dùng chạy.

## Task 1 — Cài attention theo hai trục

**Tệp:** `src/bdwf/ml/factorized_models.py`, `tests/ml/test_factorized_models.py`.

- [ ] Viết test nhóm trục trên fixture `S=3`, `V=2`. Kiểm tra hai độ dài attention là 2 và 3, các nhóm dùng đúng token, đầu ra có cùng thứ tự và kích thước dự báo. Kiểm tra mô hình P-V4 có số tham số bằng P-V1, forward/backward hữu hạn và từ chối cột đảo thứ tự. Kiểm tra checkpoint TorchScript CPU cho cùng đầu ra với eager trên hai kích thước batch.
- [ ] Thêm `attach_factorized(base: ThumlForecaster, stations: Sequence[str], channels: Sequence[str], columns: Sequence[str]) -> ThumlForecaster`. Báo lỗi nếu mô hình thiếu encoder iTransformer, số token khác `base.n_channels`, danh sách trạm hoặc biến có mục trùng, hoặc `columns` khác danh sách `<trạm>__<biến>` theo đúng thứ tự.
- [ ] Bọc `attention` của từng `EncoderLayer`. Với `x` dạng `[B, S, V, D]`, gọi attention gốc trên `[B*S, V, D]` để lấy `v`. Đổi trục của `x + v` thành `[B*V, S, D]`, gọi lại cùng attention để lấy `s`. Đổi trục `s` về như ban đầu và trả `v + s` theo bố cục `[B, S*V, D]`. Residual và FFN bên ngoài giữ theo `EncoderLayer` hiện có. Trả phần attention phụ là `None` vì hai lượt có hình khác nhau.
- [ ] Chạy lại `python -m pytest -q tests/ml/test_factorized_models.py` với fixture nhỏ trên CPU.

## Task 2 — Tích hợp huấn luyện Việt Nam

**Tệp:** `src/bdwf/ml/run_vn.py`, `tests/ml/test_run_vn.py`.

- [ ] Thêm cờ `--factorized` cho `--model P`. CLI từ chối dùng chung với `--spatial` hoặc `--station-metadata`. Với chế độ P-V4, kiểm tra `scope=vn` và `step_hours=3`, gắn module từ Task 1 sau khi tạo iTransformer và đặt nhãn đầu ra `P-V4`. Dùng kiểm tra CLI và một lượt CPU với dữ liệu tổng hợp nhỏ.
- [ ] Thêm hai tùy chọn `--comparison-session` và `--dataset-sha256`, bắt buộc đi cùng nhau và chỉ dành cho Proposed thuần P-V1 hoặc P-V4. Với mỗi lượt của phiên, ghi JSON độ chính xác và chi phí vào `results/models/vietnam/factorized/sessions/<session_id>/runs/accuracy/` và `cost/`. Hai bản ghi dùng cùng `run_id` riêng cho lượt đó. Trong thư mục phiên, tách checkpoint theo biến thể, horizon và `run_id`. Lượt P-V4 độc lập dùng `factorized/runs/`; CLI hiện có của P-V1–P-V3 giữ bố cục cũ khi chạy độc lập.
- [ ] Ghi `session_id`, nhãn `P-V1` hoặc `P-V4`, `dataset_sha256`, `columns`, mốc chia, `data_meta_commit`, seed, horizon và look-back cho cả hai bản trong phiên. Đối chiếu MSE hữu hạn, JSON độ chính xác và chi phí có cùng cấu hình, điểm chấm đúng với mask và checkpoint đọc lại được. Kiểm tra CLI từ chối một trong hai tùy chọn ghép phiên bị thiếu.

## Task 3 — Notebook Kaggle và so sánh

**Tệp:** `notebooks/kaggle_vn_factorized.ipynb`, `src/bdwf/experiments/model_analysis/factorized_vn.py`, `tests/experiments/test_factorized_vn.py`.

- [ ] Notebook gắn gói mã và tập Việt Nam đã xuất ở chế độ chỉ đọc. Kiểm tra GPU, 22 trạm, 8 kênh và 176 cột. Tính dấu vân tay SHA-256 một lần từ năm file `meta.json`, `stats.json`, `coverage.json`, `wide_values.parquet` và `wide_mask.parquet`. Hàm `dataset_fingerprint(data_dir: Path) -> str` đọc từng file theo khối, sau đó băm danh sách dòng `tên_file:mã_băm` theo thứ tự tên file. Kiểm tra thay một byte trong mask làm đổi dấu vân tay.
- [ ] Mỗi lần chạy notebook tạo `session_id` mới và ghi `session.json` trong `factorized/sessions/<session_id>/`, gồm `session_id`, `mode`, `seed` và `dataset_sha256`. Chế độ mặc định `smoke` có hai lượt P-V1/P-V4 ở mốc 1 ngày, mỗi bản một epoch. Chế độ `full` có đúng tám lượt, gồm hai bản ở bốn horizon với seed mặc định `2021`. Các lượt trong phiên dùng chung GPU, phiên bản PyTorch, batch size, số epoch tối đa và cách dừng sớm.
- [ ] Hàm `write_summary(results_dir: Path, session_id: str) -> Path` tạo `factorized/sessions/<session_id>/summary.csv` dưới `results/models/vietnam/`. Ghép mỗi cặp JSON độ chính xác và chi phí theo `run_id`. Dựa vào `mode` để kiểm tra đủ ma trận biến thể × horizon, kể cả khi cả hai bản cùng thiếu một horizon. Từ chối kết quả trùng, khác phiên, khác dấu vân tay, thứ tự cột, mốc chia, seed, cấu hình huấn luyện hoặc `n_points`. Test các trường hợp này bằng bản ghi nhỏ.
- [ ] Báo P-V2 và P-V3 lịch sử trong bảng tham chiếu riêng nếu không xác minh được cùng dấu vân tay dữ liệu. So tốc độ và VRAM của P-V1 với P-V4 theo các lượt ghép trong cùng phiên Kaggle.
- [ ] Người dùng chạy smoke rồi full trên Kaggle, lấy bản ghi và bảng kết quả về repo. Báo MSE chuẩn hóa, RMSE nhiệt độ, số tham số, giây mỗi epoch, VRAM đỉnh và số cửa sổ dự báo mỗi giây. Nếu muốn kết luận chênh lệch độ chính xác nhỏ có lặp lại được, chạy thêm các seed ghép cặp và báo trung bình cùng độ lệch chuẩn.

### Bàn giao Kaggle

Đưa gói mã P-V4 lên Kaggle dưới dạng Dataset riêng tư và gắn cùng Dataset Việt Nam đã dùng cho P-V1–P-V3. Nhập `notebooks/kaggle_vn_factorized.ipynb` và bật GPU. Nếu cần dựng lại gói mã, chạy từ gốc repo trong PowerShell.

```powershell
# Chọn thư mục out mới nếu đã có gói cần giữ.
python scripts/pack_kaggle_code.py --slug ryuu37/bdwf-code-pv4 --out dist/bdwf-code-pv4 --allow-dirty
kaggle datasets create -p dist/bdwf-code-pv4 --dir-mode zip
```

Chạy `smoke` và kiểm tra bảng có hai dòng P-V1 và P-V4 ở horizon 8. Sau đó đổi `MODE` thành `full`. Tải file ZIP của phiên `full` về khi có đủ tám dòng.

**Hoàn thành khi** — Có kết quả P-V4 ở đủ bốn horizon, đối chiếu được với P-V1 và ghi rõ cả mức sai số lẫn chi phí đo được. Bước này dùng tập Việt Nam đã xuất và Kaggle, nên không cần chạy lại cụm ba máy.
