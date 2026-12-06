"""Code nhóm viết (không thuộc thuml). Reducer thống kê trạm/năm cho E8."""
from __future__ import annotations

import sys
from collections.abc import Iterable, Iterator
from itertools import groupby
from operator import itemgetter


def reduce_rows(lines: Iterable[str]) -> Iterator[str]:
    """Tổng hợp đầu vào đã sắp theo khóa. Nhiệt độ trung bình thiếu ghi ô trống."""
    rows = (line.rstrip("\r\n").split("\t") for line in lines if line.strip())
    for key, group in groupby(rows, key=itemgetter(0)):
        n_records = n_valid = 0
        total = 0.0
        for _, count, valid, temperature in group:
            n_records += int(count)
            n_valid += int(valid)
            total += float(temperature)
        station, year = key.split("|", 1)
        missing_ratio = (n_records - n_valid) / n_records
        mean = str(total / n_valid) if n_valid else ""
        yield f"{station}\t{year}\t{n_records}\t{n_valid}\t{missing_ratio}\t{mean}"


def main() -> None:
    for row in reduce_rows(sys.stdin):
        print(row)


if __name__ == "__main__":
    main()
