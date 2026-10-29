"""Code nhóm viết (không thuộc thuml).

Cắt N dòng dữ liệu đầu của một file GHCNh thật (PSV hoặc Parquet) thành fixture nhỏ cho unit test
(tests/fixtures/README.md). Nội dung giữ nguyên; chỉ đổi tên thành GHCNh_SAMPLE_2023.<đuôi>.

    python tests/fixtures/make_fixtures.py --src GHCNh_VMM00048802_2023.psv --rows 100
    python tests/fixtures/make_fixtures.py --src GHCNh_VMM00048802_2023.parquet --rows 100
"""
from __future__ import annotations

import argparse
from pathlib import Path

DEFAULT_OUT = Path(__file__).resolve().parent / "ghcnh"


def cut_psv(src: Path, dst: Path, rows: int) -> None:
    """Giữ nguyên byte của dòng header và `rows` dòng dữ liệu đầu."""
    with open(src, "rb") as fin, open(dst, "wb") as fout:
        for i, line in enumerate(fin):
            if i > rows:
                break
            fout.write(line)


def cut_parquet(src: Path, dst: Path, rows: int) -> None:
    import pyarrow.parquet as pq

    pq.write_table(pq.read_table(src).slice(0, rows), dst)


def main(argv: list[str] | None = None) -> Path:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[2])
    p.add_argument("--src", required=True, type=Path)
    p.add_argument("--rows", type=int, default=100)
    p.add_argument("--out", type=Path, default=DEFAULT_OUT)
    a = p.parse_args(argv)
    ext = a.src.suffix.lstrip(".")
    if ext not in ("psv", "parquet"):
        p.error("--src phải là .psv hoặc .parquet")
    a.out.mkdir(parents=True, exist_ok=True)
    dst = a.out / f"GHCNh_SAMPLE_2023.{ext}"
    (cut_psv if ext == "psv" else cut_parquet)(a.src, dst, a.rows)
    print(f"đã tạo {dst} ({a.rows} dòng dữ liệu)")
    return dst


if __name__ == "__main__":
    main()
