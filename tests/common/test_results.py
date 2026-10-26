import json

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


def test_write_result_run_index_in_name(tmp_path):
    p = write_result("demo", {}, {}, out_dir=tmp_path, env={}, run_index=2)
    assert p.name.endswith("_r2.json")


def test_two_writes_do_not_overwrite(tmp_path):
    a = write_result("demo", {}, {}, out_dir=tmp_path, env={}, run_index=0)
    b = write_result("demo", {}, {}, out_dir=tmp_path, env={}, run_index=1)
    assert a != b and a.exists() and b.exists()


def test_git_commit_returns_hash():
    h, dirty = git_commit()
    assert len(h) == 40 and isinstance(dirty, bool)
