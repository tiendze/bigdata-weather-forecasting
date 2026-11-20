#!/usr/bin/env bash
# set-replication.sh [đường_dẫn...]: đặt hệ số nhân bản HDFS và đo thời gian/byte để tính băng thông giữa các node.
# Mặc định: /curated /features /models, hệ số 2 (đổi bằng biến môi trường REPLICATION). Chạy trong container tools:
#   docker exec -w /workspace bdwf-tools bash infra/scripts/set-replication.sh
#   docker exec -w /workspace -e REPLICATION=3 bdwf-tools bash infra/scripts/set-replication.sh /raw
# Output dạng key=value để grep: start_utc=, end_utc=, replication=, du_path=<đường dẫn> bytes=<N>.
# -w chờ tới khi mọi block đủ bản sao, nên (end_utc - start_utc) là thời gian sao chép qua mạng (Tailscale).
set -euo pipefail

REPLICATION="${REPLICATION:-2}"
if [ "$#" -gt 0 ]; then
  paths=("$@")
else
  paths=(/curated /features /models)
fi

echo "replication=${REPLICATION}"
echo "start_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
for p in "${paths[@]}"; do
  # -du -s in "<bytes một bản> <bytes mọi bản sao> <path>"; lấy cột 1 (dữ liệu logic, trước khi nhân bản).
  echo "du_path=${p} bytes=$(hdfs dfs -du -s "$p" | awk '{print $1}')"
done
hdfs dfs -setrep -w "$REPLICATION" "${paths[@]}"
echo "end_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
