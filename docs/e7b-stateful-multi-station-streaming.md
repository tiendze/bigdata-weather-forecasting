# E7b · Stateful Multi-station Streaming Inference

E7 gồm hai phần:

| | E7a · Single-station | E7b · Multi-station |
|---|---|---|
| Mô hình | Baseline A, mỗi mẫu một trạm | **Main Proposed (P‑V5)**, mỗi mẫu đủ 22 trạm |
| Đầu vào → đầu ra | `[B, 96, 8]` → `[B, 8, 8]` | `[B, 96, 176]` → `[B, 8, 176]` |
| State | 96 mốc gần nhất của từng trạm | Ghép 22 trạm theo mốc, 96 mốc liên tiếp của toàn mạng |
| Mã | [stream_job.py](../src/bdwf/streaming/stream_job.py), [e7_stream.py](../src/bdwf/experiments/e7_stream.py) | [network_stream_job.py](../src/bdwf/streaming/network_stream_job.py), [network_state.py](../src/bdwf/streaming/network_state.py), [e7b_stream.py](../src/bdwf/experiments/e7b_stream.py) |
| Kết quả | `results/benchmarks/E7/` (giữ nguyên) | `results/benchmarks/E7b/` |

E7b dùng lại producer, nguồn Kafka, log tiến độ, điều kiện dừng và cách đo độ trễ của E7a, lõi suy luận TorchScript của Phase 6 và phép kiểm metadata của E5b. Chạy `local[4]` trên node‑1, không phải cụm.

## Cách hoạt động

```text
Producer (1 bản tin / trạm) → Kafka → Spark: bỏ ô mask = 0 → state "network": ghép 22 trạm theo mốc
   → đủ trạm hoặc hết hạn chờ: chốt mốc → cửa sổ 96 mốc → P‑V5 (CPU) → HDFS + bản sao cục bộ cho dashboard
```

- **Thứ tự và chuẩn hóa.** Thứ tự trạm, kênh lấy từ `config.json` của checkpoint. Job dừng ngay nếu chúng, thống kê z-score hoặc phiên bản dữ liệu khác `meta.json`/`stats.json`.
- **Thiếu bản tin.** Mốc thiếu trạm được chờ `--step-timeout` (15 giây) kể từ khi job thấy nó hoặc mốc sau nó, rồi chốt ở trigger kế tiếp với các trạm đã có. Ô thiếu nhận 0 sau z-score, tức trung bình tập train.
- **Trùng, sai thứ tự, trễ.** Bản trùng bị bỏ và đếm `n_dup`. Bản tin sai thứ tự vẫn được nhận nếu mốc chưa chốt. Tới sau khi chốt thì bỏ và đếm `n_late`; dự báo đã phát không bị sửa.
- **Không dùng dữ liệu tương lai.** Lưới phát lại đã nội suy sẵn các khoảng thiếu ≤ 2 mốc bằng quan trắc của mốc *sau*. E7b bỏ các giá trị đó (`mask = 0`) ngay khi đọc, rồi tự nội suy khi quan trắc phía sau thật sự tới. E7a dùng thẳng giá trị nội suy sẵn, nên hai phần không có cùng đầu vào ở các ô này.
- **Khôi phục.** State và offset nằm trong checkpoint trên ext4 của máy (`/e2/e7b/<lần chạy>/checkpoint`). Mỗi micro-batch ghi đè đúng thư mục `batch_id=N`, nên batch chạy lại sau sự cố không tạo dự báo trùng.

Giới hạn: toàn mạng dùng một khóa state nên việc ghép và suy luận chạy trong một task. Thêm worker không làm E7b nhanh hơn; muốn vậy phải có nhiều mạng trạm độc lập.

## Chuẩn bị (node‑1, terminal Ubuntu, gốc repo)

Cần container `bdwf-tools`, cùng `data/vn_3h`, `data/vn_3h_grid`, `checkpoints/P-V5_h8_l96`. Toàn bộ tính toán chạy trên node‑1, nhưng sink chính và event log của Spark nằm trên HDFS nên NameNode phải ra khỏi safe mode. Với dữ liệu hiện có, việc này cần DataNode của cả ba máy kết nối. Kafka không tự bật lại sau khi khởi động máy.

```bash
docker exec bdwf-tools hdfs dfsadmin -safemode get        # phải là OFF
docker compose -f infra/compose/node1.yaml --profile streaming up -d kafka
docker exec bdwf-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic observations --partitions 4 --replication-factor 1
```

## Chạy

```bash
e7b() { docker exec -it -w /workspace bdwf-tools python -u -m bdwf.experiments.e7b_stream "$@"; }
e7b smoke        # 12 mốc, đối chiếu batch (~3 phút)
e7b faults       # trùng, sai thứ tự, thiếu, trễ (~18 phút)
e7b recovery     # kill -9 job giữa chừng rồi chạy tiếp trên cùng checkpoint (~5 phút)
e7b bench        # hai mức tải × (1 lần đầu + 3 lần đo) (~45 phút)
e7b summary      # dựng lại summary.csv và checks.csv
```

Thời gian trên là ước tính từ lịch phát. Mỗi lần chạy ghi một JSON, kể cả khi lỗi; lệnh trả mã khác 0 nếu có lần không đạt. Log, checkpoint và bản sao dự báo ở `/e2/e7b/<lần chạy>/`. Nhấn Ctrl+C để dừng cả bộ chạy lẫn job. Không chạy song song với E7a hoặc một lần E7b khác vì cùng topic.

## Đọc kết quả

Một **cửa sổ mạng** (network-window) là một dự báo `[8, 176]` cho cả 22 trạm, ứng với **22 bản tin** Kafka.

| Mức | Hệ số | Bản tin/s gửi vào | Cửa sổ mạng/s gửi vào |
|---|---:|---:|---:|
| Thấp | 3.600× | 7,33 | 0,33 |
| Cao | 360.000× | 733 | 33,3 |

| Trường | Ý nghĩa |
|---|---|
| `input_msg_per_s`, `input_network_windows_per_s` | Tốc độ vào đo được, theo hai đơn vị |
| `throughput_msg_per_s`, `throughput_network_windows_per_s` | Dự báo hoàn thành chia cho thời gian từ lúc gửi mốc đầu tới khi dự báo mốc cuối |
| `latency_p50_s`, `latency_p95_s` | Từ lúc gửi bản tin cuối của mốc tới ngay sau forward, cùng định nghĩa với E7a |
| `commit_latency_*` | Như trên nhưng tới khi micro-batch ghi xong hai sink |
| `backlog_max_windows`, `backlog_at_end_windows` | Số cửa sổ đã gửi đủ bản tin nhưng chưa có dự báo: lớn nhất, và lúc producer gửi xong |
| `kept_up` | Độ trễ không tăng dần theo thời gian (hệ số góc < 0,1, như E7a) |
| `parity` | Số cửa sổ, sai lệch tuyệt đối lớn nhất và trung bình so với batch, trên mọi giá trị z-score |

**Warm-up tách khỏi số đo.** Producer gửi dồn 98 mốc, nghỉ 40 giây để mô hình nạp xong và lô warm-up ghi xong rồi mới phát mốc thật. Cửa sổ warm-up, và mốc thật nếu lẫn trong micro-batch warm-up, không được tính.

**Đối chiếu batch.** Tham chiếu dựng lại từng cửa sổ từ `data/vn_3h` mà không qua Kafka, Spark hay state, áp cùng quy tắc không dùng tương lai, rồi chạy cùng checkpoint. Dung sai 10⁻⁴ như E5b.

## Dashboard

Bản sao cục bộ có cùng lược đồ với E7a nên [dashboard React](../demo/README.md) và Streamlit đọc được ngay. Để theo dõi trực tiếp, chạy job với thư mục log mặc định rồi phát dữ liệu:

```bash
run=e7b_demo_1        # tên mới mỗi lượt
docker exec -w /workspace bdwf-tools spark-submit --master 'local[4]' --conf spark.task.cpus=2 --conf spark.hadoop.dfs.replication=1 \
  src/bdwf/streaming/network_stream_job.py --out "hdfs:///predictions/e7b/$run" --checkpoint "file:///e2/e7b/$run/checkpoint"

# terminal khác, sau khi có logs/stream/$run/started.json
docker exec -w /workspace bdwf-tools python -m bdwf.streaming.producer --grid data/vn_3h_grid --start '2024-01-06 00:00' --end '2024-01-08 00:00' --speedup 3600 --warmup-steps 98 --warmup-pause 20
```

Đặt `BDWF_STREAM_RUN=logs/stream/e7b_demo_1` rồi `npm run dev` trong `demo/`, chọn **Dự báo theo luồng → Kafka Replay**.

Job dừng giữa chừng thì chạy lại với cùng `--out`, `--checkpoint`, thêm `--local-copy logs/stream/$run/predictions --log-dir logs/stream/${run}_2`.
