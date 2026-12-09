"""Kiểm tra luồng MapReduce E8 bằng PSV nhỏ và subprocess cục bộ."""

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
RULES = REPO / "config/ghcnh_rules.yaml"
SAMPLE = REPO / "tests/fixtures/ghcnh/station_year_stats.psv"
NOAA_SAMPLE = REPO / "tests/fixtures/ghcnh/GHCNh_SAMPLE_2023.psv"


def run_pipeline(path, rules=RULES):
    env = {**os.environ, "PYTHONPATH": str(REPO / "src"), "PYTHONIOENCODING": "utf-8"}
    mapped = subprocess.run(
        [sys.executable, "-m", "bdwf.mapreduce.mapper", "--rules", str(rules)],
        input=path.read_text(encoding="utf-8"), cwd=REPO, env=env,
        encoding="utf-8", capture_output=True, check=True, timeout=10,
    )
    ordered = sorted(mapped.stdout.splitlines(), key=lambda line: line.split("\t", 1)[0].split("|", 1))
    reduced = subprocess.run(
        [sys.executable, "-m", "bdwf.mapreduce.reducer"],
        input="\n".join(ordered) + ("\n" if ordered else ""), cwd=REPO, env=env,
        encoding="utf-8", capture_output=True, check=True, timeout=10,
    )
    return [line.split("\t") for line in reduced.stdout.splitlines()]


def test_psv_mapper_sort_reducer_counts_missing_and_keeps_groups():
    result = run_pipeline(SAMPLE)
    assert [row[:4] for row in result] == [
        ["A", "2023", "1", "0"],
        ["A", "2024", "8", "2"],
        ["AA", "2024", "3", "2"],
    ]
    assert [float(row[4]) for row in result] == pytest.approx([1.0, 0.75, 1 / 3])
    assert result[0][5] == ""
    assert [float(row[5]) for row in result[1:]] == pytest.approx([1.5, 21.0])


def test_psv_mapper_uses_supplied_qc_rules(tmp_path):
    rules = tmp_path / "rules.yaml"
    rules.write_text('qc_pass:\n  default: ["4"]\nqc_empty_is_pass: false\n', encoding="utf-8")
    result = run_pipeline(SAMPLE, rules)
    assert [row[3] for row in result] == ["0", "0", "1"]
    assert float(result[-1][5]) == 24.0


def test_real_noaa_fixture_keeps_all_records_under_one_station():
    (row,) = run_pipeline(NOAA_SAMPLE)
    assert row[:3] == ["VMM00048802", "2023", "100"]
    assert 0 <= int(row[3]) <= 100


def streaming_cmdenv():
    """Các biến -cmdenv mà run_streaming.sh truyền cho mapper/reducer."""
    script = (REPO / "src/bdwf/mapreduce/run_streaming.sh").read_text(encoding="utf-8")
    return dict(value.split("=", 1) for value in re.findall(r"-cmdenv\s+'?([^'\s]+)'?", script))


def test_mapper_starts_with_only_the_files_shipped_by_hadoop(tmp_path):
    # Hadoop đặt mỗi file -files vào một thư mục cache riêng và chỉ tạo symlink trong thư mục làm việc,
    # nên Python giải symlink của mapper.py và không thấy các module đi kèm qua sys.path[0].
    source = REPO / "src/bdwf"
    work = tmp_path / "work"
    work.mkdir()
    for index, path in enumerate((source / "mapreduce/mapper.py", source / "mapreduce/station_year.py",
                                  source / "spark/rules.py", RULES)):
        cache = tmp_path / "filecache" / str(index)
        cache.mkdir(parents=True)
        shutil.copyfile(path, cache / path.name)
        try:
            (work / path.name).symlink_to(cache / path.name)
        except OSError:
            pytest.skip("máy không cho tạo symlink")
    env = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    result = subprocess.run(
        [sys.executable, "mapper.py", "--rules", RULES.name], cwd=work,
        env={**env, **streaming_cmdenv()},
        input="temperature|Year|temperature_Quality_Code|STATION\n23.5|2024|4|A\n",
        encoding="utf-8", capture_output=True, check=True, timeout=10,
    )
    assert result.stdout.splitlines() == ["A|2024\t1\t1\t23.5"]
