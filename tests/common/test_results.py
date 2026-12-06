import json
from datetime import datetime, timezone

from bdwf.common import results
from bdwf.common.env import git_commit
from bdwf.common.results import write_result


def test_write_result_has_required_keys(tmp_path):
    p = write_result("demo", config={"lr": 1e-4}, metrics={"mse": 0.17}, out_dir=tmp_path,
                     env={"hostname": "x"})
    d = json.loads(p.read_text(encoding="utf-8"))
    assert set(d) >= {"experiment", "timestamp_utc", "git_commit", "git_dirty",
                      "config", "env", "metrics", "run_index", "notes"}
    assert d["metrics"]["mse"] == 0.17 and d["env"] == {"hostname": "x"}
    assert p.parent == tmp_path / "demo"


def test_model_result_writes_to_grouped_directory(tmp_path):
    path = write_result("vn_accuracy", {}, {}, out_dir=tmp_path, env={})
    assert path.parent == tmp_path / "models" / "vietnam" / "runs"
    assert json.loads(path.read_text(encoding="utf-8"))["experiment"] == "vn_accuracy"


def test_profile_run_writes_separately_from_profile_artifacts(tmp_path):
    path = write_result("p3_describe", {}, {}, out_dir=tmp_path, env={})
    assert path.parent == tmp_path / "pipeline" / "profile" / "runs"
    assert json.loads(path.read_text(encoding="utf-8"))["experiment"] == "p3_describe"


def test_benchmark_prepare_writes_under_parent_benchmark(tmp_path):
    path = write_result("E5_prepare", {}, {}, out_dir=tmp_path, env={})
    assert path.parent == tmp_path / "benchmarks" / "E5" / "prepare"
    assert json.loads(path.read_text(encoding="utf-8"))["experiment"] == "E5_prepare"


def test_result_files_reads_old_and_new_layouts(tmp_path):
    current = write_result("vn_accuracy", {}, {}, out_dir=tmp_path, env={})
    legacy = tmp_path / "vn_accuracy"
    legacy.mkdir()
    old = legacy / "old.json"
    old.write_text("{}", encoding="utf-8")
    (legacy / current.name).write_bytes(current.read_bytes())
    assert results.result_files(tmp_path, "vn_accuracy") == [current, old]


def test_write_result_records_git_status_porcelain(tmp_path, monkeypatch):
    """Kèm `git_status_porcelain` (cả file untracked) để lần sau chẩn đoán được vì sao git_dirty = true."""
    monkeypatch.setattr(results, "git_commit", lambda: ("a" * 40, False))
    monkeypatch.setattr(results, "git_status_porcelain", lambda: ["?? 1.png"])
    p = write_result("demo", {}, {}, out_dir=tmp_path, env={})
    d = json.loads(p.read_text(encoding="utf-8"))
    assert d["git_dirty"] is False and d["git_status_porcelain"] == ["?? 1.png"]


def test_write_result_run_index_in_name(tmp_path):
    p = write_result("demo", {}, {}, out_dir=tmp_path, env={}, run_index=2)
    assert p.name.endswith("_r2.json")


def test_two_writes_do_not_overwrite(tmp_path):
    a = write_result("demo", {}, {}, out_dir=tmp_path, env={}, run_index=0)
    b = write_result("demo", {}, {}, out_dir=tmp_path, env={}, run_index=1)
    assert a != b and a.exists() and b.exists()


def test_same_second_same_name_gets_numeric_suffix_and_keeps_first(tmp_path, monkeypatch):
    """Hai lần ghi cùng experiment, run_index=None, cùng giây và cùng commit: tên trùng -> file thứ hai có hậu tố _1."""
    frozen = datetime(2026, 10, 26, 12, 0, 0, tzinfo=timezone.utc)

    class FrozenDatetime:
        @staticmethod
        def now(tz=None):
            return frozen

    monkeypatch.setattr(results, "datetime", FrozenDatetime)
    monkeypatch.setattr(results, "git_commit", lambda: ("a" * 40, False))
    a = results.write_result("demo", {}, {"mse": 1.0}, out_dir=tmp_path, env={})
    b = results.write_result("demo", {}, {"mse": 2.0}, out_dir=tmp_path, env={})
    c = results.write_result("demo", {}, {"mse": 3.0}, out_dir=tmp_path, env={})
    assert a.name == "20261026T120000Z_aaaaaaa.json"
    assert b.name == "20261026T120000Z_aaaaaaa_1.json" and c.name == "20261026T120000Z_aaaaaaa_2.json"
    assert json.loads(a.read_text(encoding="utf-8"))["metrics"]["mse"] == 1.0  # file đầu không bị ghi đè
    assert json.loads(b.read_text(encoding="utf-8"))["metrics"]["mse"] == 2.0


def test_git_commit_returns_hash():
    h, dirty = git_commit()
    assert len(h) == 40 and isinstance(dirty, bool)
