#!/usr/bin/env bash
# entrypoint.sh <role>: render cấu hình từ template + biến môi trường, rồi chạy dịch vụ ở foreground.
# role: namenode | datanode | spark-master | spark-worker | history | tools | monitor | resourcemanager | nodemanager
# Template và render_conf.py được compose mount vào /opt/bdwf/{conf,scripts}.
set -euo pipefail

role="${1:-}"

python3 /opt/bdwf/scripts/render_conf.py --templates /opt/bdwf/conf

# Lệnh chạy lại cho tới khi thành công (tối đa $1 lần, cách nhau 5 giây).
retry() {
  local n="$1"; shift
  local i
  for ((i = 1; i <= n; i++)); do
    "$@" && return 0
    echo "chưa được (lần $i/$n): $*" >&2
    sleep 5
  done
  return 1
}

case "$role" in
  namenode)
    # Chỉ format lần đầu; không bao giờ format lại khi đã có dữ liệu.
    if [ ! -f /hdfs/nn/current/VERSION ]; then
      hdfs namenode -format -nonInteractive
    fi
    exec hdfs namenode
    ;;
  datanode)
    exec hdfs datanode
    ;;
  resourcemanager)
    exec yarn resourcemanager
    ;;
  nodemanager)
    exec yarn nodemanager
    ;;
  spark-master)
    exec spark-class org.apache.spark.deploy.master.Master \
      --host "$SPARK_MASTER_HOST" --port 7077 --webui-port 8080
    ;;
  spark-worker)
    exec spark-class org.apache.spark.deploy.worker.Worker \
      --host "$NODE_HOST" --webui-port 8081 "spark://${SPARK_MASTER_HOST}:7077"
    ;;
  history)
    # Thư mục event log phải có trên HDFS trước khi History Server và job Spark ghi vào.
    retry 60 hdfs dfs -mkdir -p /spark-logs
    exec spark-class org.apache.spark.deploy.history.HistoryServer
    ;;
  tools)
    # Job Spark (event log) cần /spark-logs; tạo thử ở đây nữa phòng history chưa kịp tạo.
    # Giới hạn số lần thử: NameNode chưa chạy thì chỉ cảnh báo, container vẫn lên.
    retry 12 hdfs dfs -mkdir -p /spark-logs \
      || echo "cảnh báo: chưa tạo được /spark-logs (NameNode chưa sẵn sàng?), role history sẽ tạo" >&2
    exec sleep infinity
    ;;
  monitor)
    # Đo CPU/RAM/mạng/đĩa của node (FR-EXP-2). Code nằm ở repo src/ (compose mount vào /opt/bdwf/src,
    # PYTHONPATH trỏ tới đó), không nằm trong image. exec để PID 1 nhận SIGTERM và đóng file CSV gọn.
    mkdir -p /logs/monitor
    exec python3 -m bdwf.common.monitor --node "$NODE_NAME" --out "/logs/monitor/${NODE_NAME}.csv"
    ;;
  *)
    echo "role không hợp lệ: '${role}'. Dùng: namenode|datanode|spark-master|spark-worker|history|tools|monitor|resourcemanager|nodemanager" >&2
    exit 2
    ;;
esac
