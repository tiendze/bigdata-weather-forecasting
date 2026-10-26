# results/

Kết quả thí nghiệm (JSON/CSV nhỏ, có commit). Bố cục: `results/<experiment>/<YYYYmmddTHHMMSSZ>_<commit7>[_r<run_index>].json`.

Mỗi file JSON do `bdwf.common.results.write_result` ghi, có các khóa bắt buộc:

| Khóa | Ý nghĩa |
|---|---|
| `experiment` | tên thí nghiệm (cũng là tên thư mục con) |
| `timestamp_utc` | thời điểm ghi, UTC |
| `git_commit` | hash đầy đủ của commit đang chạy |
| `git_dirty` | `true` nếu working tree có thay đổi chưa commit |
| `config` | cấu hình chạy (siêu tham số, đường dẫn, ...) |
| `env` | môi trường: hostname, os, cpu, cpu_count, ram_gb, python, packages, gpu |
| `metrics` | số đo |
| `run_index` | thứ tự lần lặp (`null` nếu không lặp); lần 0 là lần đầu, ghi riêng |
| `notes` | ghi chú tự do |

## Ghi chú riêng cho `results/weather_repro/*.json`

- **Khóa `env` khác lược đồ chuẩn.** File ở đây do `bdwf.experiments.weather_parse` ghi từ `env.json` của notebook Kaggle (`notebooks/kaggle_weather_repro.ipynb`, ô "4. Ghi `env.json`"), nên `env` có các khóa `gpu`, `nvidia_driver`, `torch`, `cuda`, `numpy`, `pandas`, `scikit_learn`, `python`, `platform`, `timestamp_utc`. Lược đồ chuẩn của `collect_env()` (bảng trên: `hostname`, `os`, `cpu`, `cpu_count`, `ram_gb`, `python`, `packages`, `gpu`) không có mặt ở các file này; chỉ `gpu` và `python` trùng tên. Thí nghiệm khác dùng `collect_env()` sẽ có lược đồ chuẩn.
- **Hai `timestamp_utc` khác nghĩa.** `timestamp_utc` ở cấp ngoài là lúc file JSON được ghi (lúc chạy parser trên máy nhóm, không phải lúc huấn luyện). `env.timestamp_utc` là lúc notebook Kaggle bắt đầu ghi `env.json`, tức lúc bắt đầu lần chạy.
- **`git_commit`/`git_dirty` là trạng thái repo lúc chạy parser**, không phải lúc huấn luyện trên Kaggle (code thuml chạy ở commit ghim trong `config.repo_commit`). `git_dirty` là `true` ở cả 12 file `weather_repro`; xem mục "Hạn chế" 6 trong `results/weather/comparison.md`. Quy ước của `git_dirty` (`git status --porcelain` không rỗng, tính cả file chưa theo dõi) chưa đổi; chờ quyết định của người dùng.

Thí nghiệm hệ thống chạy 1 lần đầu + ít nhất 3 lần đo; báo trung bình ± độ lệch chuẩn của các lần đo (`bdwf.common.stats.summarize_runs`).
