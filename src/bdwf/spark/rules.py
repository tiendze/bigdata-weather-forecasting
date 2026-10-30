"""Code nhóm viết (không thuộc thuml).

Nạp quy tắc làm sạch GHCNh từ config/ghcnh_rules.yaml (FR-PRO-1). Python thuần, không cần pyspark.
"""
from __future__ import annotations

from pathlib import Path

import yaml


def load_rules(path: str | Path = "config/ghcnh_rules.yaml") -> dict:
    """Đọc file quy tắc. Đường dẫn mặc định tính từ thư mục làm việc (gốc repo, hoặc /workspace)."""
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)
