"""Code nhóm viết (không thuộc thuml).

Sinh file cấu hình Hadoop/Spark từ template `*.tmpl` và biến môi trường (FR-INF-4, NFR-1).
Đổi sang cụm 3 máy chỉ cần đổi `.env` (IP/hostname Tailscale), không sửa template.

Dùng trong entrypoint:
    python3 render_conf.py --templates /opt/bdwf/conf
"""
from __future__ import annotations

import argparse
import os
import shutil
import sys
import tempfile
from pathlib import Path
from string import Template
from typing import Mapping


def render(template_dir: Path, out_dir: Path, env: Mapping[str, str]) -> list[Path]:
    """Mỗi `*.tmpl` trong template_dir -> out_dir/<tên bỏ .tmpl>.

    Dùng string.Template.substitute nên thiếu biến thì ném KeyError (không âm thầm để trống).
    """
    # Môi trường Phase 5/7 đã chạy vẫn render được với template YARN mới.
    values = {"YARN_NODEMANAGER_MEMORY_MB": "2048", **env}
    template_dir, out_dir = Path(template_dir), Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for tmpl in sorted(template_dir.glob("*.tmpl")):
        text = Template(tmpl.read_text(encoding="utf-8")).substitute(values)
        target = out_dir / tmpl.name[: -len(".tmpl")]
        with open(target, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
        written.append(target)
    return written


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):  # console cp1252 / locale C không in được tiếng Việt
        stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--templates", required=True, type=Path, help="thư mục chứa *.tmpl")
    parser.add_argument("--hadoop-conf-dir", type=Path,
                        default=Path(os.environ.get("HADOOP_CONF_DIR", "/opt/hadoop/etc/hadoop")))
    parser.add_argument("--spark-conf-dir", type=Path,
                        default=Path(os.environ.get("SPARK_CONF_DIR", "/opt/spark/conf")))
    args = parser.parse_args(argv)

    with tempfile.TemporaryDirectory() as tmp:
        try:
            files = render(args.templates, Path(tmp), os.environ)
        except KeyError as e:
            print(f"Thiếu biến môi trường {e} (xem infra/compose/.env.example)", file=sys.stderr)
            return 2
        for f in files:
            dest_dir = args.hadoop_conf_dir if f.suffix == ".xml" else args.spark_conf_dir
            dest_dir.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(f, dest_dir / f.name)
            print(f"đã sinh {dest_dir / f.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
