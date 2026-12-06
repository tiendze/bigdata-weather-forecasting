#!/usr/bin/env bash
# print_versions.sh <node> [network]: ghi phiên bản Hadoop/Spark/Java/Python và phần cứng vào results/cluster/env/<node>.json.
# network (mặc định "single-node") là nhãn môi trường ghi vào khóa "network"; cụm 3 máy dùng "tailscale-3-node".
# Chạy trong container (cần PYTHONPATH=/workspace/src), từ thư mục gốc repo:
#   docker exec -w /workspace bdwf-tools bash infra/scripts/print_versions.sh node-1            # một máy
#   docker exec -w /workspace bdwf-tools bash infra/scripts/print_versions.sh node-1 tailscale-3-node   # node-1 trong cụm
# Node-2/3 không có container tools: chạy một container tạm trên chính máy đó (xem infra/README-teammate.md):
#   docker run --rm --network host -v "${PWD}:/workspace" -w /workspace -e PYTHONPATH=/workspace/src --entrypoint bash bdwf-node:0.1 infra/scripts/print_versions.sh node-2 tailscale-3-node
set -euo pipefail

node="${1:?dùng: print_versions.sh <node> [network]}"
network="${2:-single-node}"
mkdir -p results/cluster/env

HADOOP_VER="$(hadoop version | head -n 1)" \
SPARK_VER="$(spark-submit --version 2>&1 | grep -m1 -o 'version [0-9][0-9.]*')" \
JAVA_VER="$(java -version 2>&1 | head -n 1)" \
python3 - "$node" "$network" <<'PY'
import json
import os
import sys

from bdwf.common.env import collect_env

node = sys.argv[1]
network = sys.argv[2]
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
    "network": network,
    "env": env,
}
path = f"results/cluster/env/{node}.json"
with open(path, "w", encoding="utf-8") as f:
    json.dump(record, f, ensure_ascii=False, indent=2)
print(f"đã ghi {path}")
PY
