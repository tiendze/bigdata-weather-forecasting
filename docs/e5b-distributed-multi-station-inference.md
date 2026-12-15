# E5b · Distributed Multi-station Inference

E5b mở rộng E5 để đo **Main Proposed (P‑V5, Spatial Factorized iTransformer)** với một tiến trình Python và Spark Standalone có 1, 2 hoặc 3 worker. Dùng checkpoint đã huấn luyện của [lượt P‑V5 horizon 24 giờ](../results/models/vietnam/factorized/sessions/bda8cf6fe3a7466ab644a3a662fe5977/runs/accuracy/20261210T091625Z_d574480.json).

Mỗi mẫu giữ đủ **176 token** theo thứ tự 22 trạm × 8 kênh của checkpoint. Tất cả cấu hình dùng **5.841 cửa sổ test 2024–2025**, look-back 96 bước, horizon 8 bước (24 giờ), lưới 3 giờ. Runner kiểm tra metadata, thứ tự token, thống kê train và số cửa sổ trước khi đo. Spark phân phối theo `t_start`. [Mã E5b](../src/bdwf/experiments/e5b_inference.py)

## Chuẩn bị và chạy Single Python trên node-1

Chạy các khối lệnh trong cùng phiên **Bash trên Ubuntu WSL của node-1**, từ **thư mục gốc repo**, khi cụm đã hoạt động. Cần `bdwf-tools` với mount `/e2` trên ext4, dữ liệu `/features/vn_3h` trên HDFS và checkpoint cục bộ chứa `config.json`, `model.ts`.

```bash
docker exec bdwf-tools hdfs dfs -ls /features/vn_3h
docker exec -w /workspace bdwf-tools bash infra/scripts/package_py.sh

e5b_id="$(date -u +%Y%m%dT%H%M%SZ)"
e5b_session="/e2/e5b/$e5b_id"
e5b_model="/workspace/checkpoints/P-V5_h8_l96"
e5b_master="$(docker exec bdwf-tools printenv SPARK_MASTER_HOST)"
e5b_job="/workspace/src/bdwf/experiments/e5b_inference.py"
e5b_repeats=3

e5b_submit=(
  docker exec -w /workspace bdwf-tools spark-submit
  --master "spark://${e5b_master}:7077"
  --executor-cores 2 --executor-memory 2g
  --conf spark.task.cpus=2
  --conf spark.dynamicAllocation.enabled=false
  --conf spark.sql.shuffle.partitions=48
  --conf spark.sql.adaptive.coalescePartitions.enabled=false
  --conf spark.sql.execution.arrow.maxRecordsPerBatch=256
  --py-files /workspace/dist/bdwf.zip
)

"${e5b_submit[@]}" --total-executor-cores 6 "$e5b_job" prepare --session "$e5b_session" --hdfs-root "hdfs:///e5b/$e5b_id" --model "$e5b_model"
docker exec -w /workspace bdwf-tools python "$e5b_job" single --session "$e5b_session" --repeats "$e5b_repeats"
```

`prepare` dùng lại cách dựng và ghép cửa sổ theo trạm của Spark. Nó kiểm tra TorchScript trên CPU trong image cụm, ghi Parquet 48 partition lên HDFS và sao chép cùng bộ Parquet về `/e2`. Checkpoint được sao chép từ cùng hai tệp cho cả hai engine. Nếu lệnh chuẩn bị lỗi, sửa nguyên nhân và chạy lại với mã phiên mới. Dung lượng riêng của một bộ đầu vào trước nén khoảng 377 MiB, chưa tính dự báo và tệp tạm Spark.

Single Python chạy TorchScript với hai luồng. Lượt Single Python đầu tiên tạo tham chiếu trên HDFS. Runner kiểm tra mọi cửa sổ và giá trị của các lượt lặp theo mốc thời gian. Nếu tài nguyên hạn chế, đặt `e5b_repeats=1` trước khi chạy Single Python và dùng cùng số lượt cho ba cấu hình Spark. Trong phiên đo ngày 15/12/2026 (UTC), mỗi lượt Single Python mất trung bình 118,9 giây; mỗi lượt Spark 1, 2 và 3 worker mất trung bình 343,9, 179,8 và 80,6 giây. [Bảng kết quả E5b](project-summary.md#e5b-trên-cụm-ba-máy)

## Chạy Spark trên node-1

Mỗi Spark worker cấp 2 lõi cho một task suy luận. Giữ ba DataNode hoạt động trong toàn bộ phiên đo. Trên từng máy dưới đây, lệnh Compose chạy trong Ubuntu WSL từ gốc repo của máy đó. Lệnh `run_e5b` chạy trên node-1 trong phiên Bash đã chuẩn bị ở trên.

```bash
run_e5b() {
  local workers="$1" total_cores="$2"
  "${e5b_submit[@]}" --total-executor-cores "$total_cores" "$e5b_job" spark --session "$e5b_session" --workers "$workers" --master-ui "http://${e5b_master}:8080" --repeats "$e5b_repeats"
}
```

| Cấu hình | Thao tác trên worker | Lệnh trên node-1 |
|---|---|---|
| Spark 1 worker | Trên node-2 và node-3, chạy `docker compose -f infra/compose/worker.yaml stop spark-worker` | `run_e5b node-1 2` |
| Spark 2 worker | Trên node-2, chạy `docker compose -f infra/compose/worker.yaml start spark-worker` | `run_e5b node-1,node-2 4` |
| Spark 3 worker | Trên node-3, chạy `docker compose -f infra/compose/worker.yaml start spark-worker` | `run_e5b node-1,node-2,node-3 6` |

Runner đợi tập worker và executor khớp cấu hình. Spark Master có thể mất khoảng một phút để cập nhật khi worker vừa dừng.

## Đọc kết quả

- Mỗi cấu hình ghi một JSON vào `results/benchmarks/E5b/`. Gửi bốn JSON từ các dòng `Đã ghi`. Nếu gặp lỗi, gửi các dòng lỗi cuối và mã Spark application nếu có.
- `execution_seconds` đo đọc Parquet cửa sổ, suy luận và ghi Parquet dự báo. Lượt đầu gồm chi phí nạp hoặc phân phối mô hình. Khâu chuẩn bị, sao chép và đối chiếu đầu ra chạy ngoài thời gian đo. Single Python đọc và ghi trên ổ cục bộ, còn Spark đọc và ghi trên HDFS.
- Bản ghi báo trung bình các lượt đo, độ lệch chuẩn thời gian khi có từ hai lượt, thông lượng theo cửa sổ **toàn mạng** mỗi giây và speedup bằng thời gian trung bình Single Python chia cho thời gian trung bình từng cấu hình Spark.
- Đối chiếu Spark với lượt Single Python đầu tiên theo `t_start`, trên toàn bộ **8.224.128 giá trị dự báo** mỗi lượt. Dung sai tuyệt đối `1e-4` áp dụng cho giá trị z-score. Dùng `spark_app_id` để kiểm tra task suy luận theo executor trong History Server ở cổng 18080.
