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

Thí nghiệm hệ thống chạy 1 lần đầu + ít nhất 3 lần đo; báo trung bình ± độ lệch chuẩn của các lần đo (`bdwf.common.stats.summarize_runs`).
