"""Code nhóm viết (không thuộc thuml). Mapper PSV cho FR-SRV-4 và E8."""
from __future__ import annotations

import argparse
import csv
import math
import re
import sys
from collections.abc import Iterable, Iterator

if __package__:
    from bdwf.mapreduce.station_year import INPUT_COLUMNS, STATION_RE, TEMPERATURE_RE, TRIM_CHARS, YEAR_RE
    from bdwf.spark.rules import load_rules, qc_rule
else:
    # Hadoop Streaming đặt các file khai báo bằng -files cạnh mapper.
    from rules import load_rules, qc_rule
    from station_year import INPUT_COLUMNS, STATION_RE, TEMPERATURE_RE, TRIM_CHARS, YEAR_RE


def map_rows(lines: Iterable[str], rules: dict) -> Iterator[str]:
    """Đọc file PSV có header và phát một dòng cho mỗi khóa trạm/năm hợp lệ."""
    rows = csv.reader(lines, delimiter="|")
    header = next((row for row in rows if row), None)
    if header is None:
        return
    header[0] = header[0].removeprefix("\ufeff")
    missing = [column for column in INPUT_COLUMNS if column not in header]
    if missing:
        raise ValueError(f"Header PSV thiếu cột: {', '.join(missing)}")

    indices = [header.index(column) for column in INPUT_COLUMNS]
    codes, empty_ok = qc_rule(rules)
    accepted = set(codes)
    for row in rows:
        station, year, temperature, qc = (
            row[i].strip(TRIM_CHARS) if i < len(row) else "" for i in indices
        )
        if not re.fullmatch(STATION_RE, station) or not re.fullmatch(YEAR_RE, year):
            continue
        if (qc in accepted or (qc == "" and empty_ok)) and re.fullmatch(TEMPERATURE_RE, temperature):
            value = float(temperature)
            if math.isfinite(value):
                yield f"{station}|{year}\t1\t1\t{value}"
                continue
        yield f"{station}|{year}\t1\t0\t0"


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rules", default="config/ghcnh_rules.yaml")
    args = parser.parse_args(argv)
    for row in map_rows(sys.stdin, load_rules(args.rules)):
        print(row)


if __name__ == "__main__":
    main()
