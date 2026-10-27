#!/usr/bin/env bash
# Đóng gói src/bdwf thành dist/bdwf.zip (bdwf/ nằm ở gốc zip) để gửi cho executor bằng --py-files.
# Chạy từ bất kỳ thư mục nào; dùng python3 (module zipfile) nên không cần lệnh `zip`.
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
python3 - "$repo" <<'PY'
import sys
import zipfile
from pathlib import Path

repo = Path(sys.argv[1])
src = repo / "src"
out = repo / "dist" / "bdwf.zip"
out.parent.mkdir(exist_ok=True)
with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
    for f in sorted((src / "bdwf").rglob("*")):
        if f.is_file() and "__pycache__" not in f.parts and f.suffix != ".pyc":
            z.write(f, f.relative_to(src).as_posix())
print(f"đã tạo {out}")
PY
