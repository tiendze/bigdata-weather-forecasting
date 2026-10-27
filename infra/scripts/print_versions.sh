#!/usr/bin/env bash
# print_versions.sh <node>: ghi phiên bản Hadoop/Spark/Java/Python và phần cứng vào results/env/<node>.json.
# Chạy trong container (cần PYTHONPATH=/workspace/src), từ thư mục gốc repo:
#   docker exec -w /workspace bdwf-tools bash infra/scripts/print_versions.sh node-1
set -euo pipefail

node="${1:?dùng: print_versions.sh <node>}"
mkdir -p results/env

HADOOP_VER="$(hadoop version | head -n 1)" \
SPARK_VER="$(spark-submit --version 2>&1 | grep -m1 -o 'version [0-9][0-9.]*')" \
JAVA_VER="$(java -version 2>&1 | head -n 1)" \
python3 - "$node" <<'PY'
import json
import os
import sys

from bdwf.common.env import collect_env

node = sys.argv[1]
env = collect_env()
record = {
    "node": node,
    "hadoop": os.environ["HADOOP_VER"],
    "spark": os.environ["SPARK_VER"],
    "java": os.environ["JAVA_VER"],
    "python": env["python"],
    "cpu": env["cpu"],
    "cpu_count": env["cpu_count"],
    "ram_gb": env["ram_gb"],
    "network": "single-node",
    "env": env,
}
path = f"results/env/{node}.json"
with open(path, "w", encoding="utf-8") as f:
    json.dump(record, f, ensure_ascii=False, indent=2)
print(f"đã ghi {path}")
PY
