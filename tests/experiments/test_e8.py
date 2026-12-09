import csv
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from bdwf.experiments import e8_mr_vs_spark as e8


ROW = "AA\t2024\t2\t1\t0.5\t25.0\n"
MISSING = "BB\t2024\t1\t0\t1.0\t\n"


@pytest.mark.parametrize(("spark_rows", "differences", "max_error"), [
    (MISSING + ROW.replace("25.0", "25.0000000001"), 0, 1e-10),
    (ROW.replace("25.0", "24.5") + MISSING, 1, 0.5),
    (ROW, 1, 0),
    (ROW + MISSING.rstrip("\n") + "0.0\n", 1, 0),
    (ROW.replace("\t2\t1\t", "\t4\t2\t") + MISSING, 1, 0),
])
def test_compare_outputs(tmp_path, spark_rows, differences, max_error):
    mr, spark = [tmp_path / engine for engine in ("mapreduce", "spark")]
    mr.mkdir()
    spark.mkdir()
    (mr / "part-00000").write_text(ROW, encoding="utf-8")
    (mr / "part-00001").write_text(MISSING, encoding="utf-8")
    (mr / "_SUCCESS").touch()
    (spark / "part-00000").write_text(spark_rows, encoding="utf-8")

    result = e8.compare_outputs(mr, spark)
    assert result["mapreduce_rows"] == 2
    assert result["spark_rows"] == spark_rows.count("\n")
    assert result["different_rows"] == differences
    assert result["max_abs_error"] == pytest.approx(max_error, abs=1e-13)


def test_compare_rejects_duplicate_key(tmp_path):
    (tmp_path / "part-00000").write_text(ROW * 2, encoding="utf-8")
    with pytest.raises(ValueError, match="trùng"):
        e8.compare_outputs(tmp_path, tmp_path)


@pytest.mark.parametrize("directory", e8.MANIFESTS)
def test_discovers_manifests_in_both_layouts(tmp_path, monkeypatch, directory):
    monkeypatch.chdir(tmp_path)
    directory.mkdir(parents=True)
    (directory / "ladder_1_node-1.csv").write_text(
        "key,hdfs_path,size_bytes\nA,/raw/A.psv,100\n", encoding="utf-8",
    )
    assert e8._level_inputs(1, None) == (["/raw/A.psv"], 100)


@pytest.mark.parametrize("mismatch", [False, True])
def test_run_compares_every_pair_before_recording(tmp_path, monkeypatch, mismatch):
    manifests = tmp_path / "manifests"
    manifests.mkdir()
    (manifests / "ladder_1_node-1.csv").write_text(
        "key,hdfs_path,size_bytes\nA,/raw/A.psv,100\nB,/raw/B.psv,200\n", encoding="utf-8",
    )
    results = tmp_path / "results"
    commands = []

    def fake_run(command, **kwargs):
        commands.append(command)
        if command[0] == "hdfs":
            row = ROW
            if mismatch and "/2/spark/" in command[-1]:
                row = ROW.replace("25.0", "24.5")
            kwargs["stdout"].write(row)
        counters = "Total time spent by all map tasks (ms)=123\nTotal time spent by all reduce tasks (ms)=45\n"
        return subprocess.CompletedProcess(command, 0, stdout=counters, stderr="")

    monkeypatch.setattr(e8, "subprocess", SimpleNamespace(run=fake_run, PIPE=subprocess.PIPE))
    if mismatch:
        with pytest.raises(ValueError, match="1 dòng khác"):
            e8.run_level(1, out_root="hdfs:///e8", manifests_dir=manifests, results_dir=results)
        assert not results.exists()
        assert len(commands) == 8
        return

    path = e8.run_level(1, out_root="hdfs:///e8", manifests_dir=manifests, results_dir=results)
    record = json.loads(path.read_text(encoding="utf-8"))
    metrics = record["metrics"]
    assert len(commands) == 16
    assert len({command[-1] for command in commands if command[0] == "hdfs"}) == 8
    for index in range(0, len(commands), 4):
        mr, spark = commands[index:index + 2]
        assert mr[:2] == ["bash", "src/bdwf/mapreduce/run_streaming.sh"]
        assert spark[0] == "spark-submit"
        assert mr[3:] == [spark[i + 1] for i, arg in enumerate(spark) if arg == "--input"]
    assert metrics["first_run"]["metrics"]["map_task_ms"] == 123
    assert metrics["runs"][-1]["metrics"]["reduce_task_ms"] == 45
    assert metrics["runs"][-1]["metrics"]["comparison"]["different_rows"] == 0
    assert metrics["summary"]["spark_seconds"]["n_measured"] == 3
    table = results / "benchmarks/E8/summary.csv"
    with table.open(encoding="utf-8", newline="") as csv_file:
        rows = list(csv.DictReader(csv_file))
    assert [(row["engine"], row["n_measured"]) for row in rows] == [("mapreduce", "3"), ("spark", "3")]
    assert Path(e8.plot_summary(results)).read_bytes().startswith(b"\x89PNG\r\n\x1a\n")


@pytest.mark.parametrize(("master", "expected"), [(None, None), ("spark://h:7077", "spark://h:7077")])
def test_spark_master_defaults_to_cluster_config(monkeypatch, master, expected):
    commands = []

    def fake_run(command, **kwargs):
        commands.append(command)
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    monkeypatch.setattr(e8, "subprocess", SimpleNamespace(run=fake_run, PIPE=subprocess.PIPE))
    kwargs = {} if master is None else {"spark_master": master}
    e8.e8_run(1, "spark", output="hdfs:///o", inputs=["/raw/A.psv"], **kwargs)
    (command,) = commands
    assert (command[command.index("--master") + 1] if "--master" in command else None) == expected
