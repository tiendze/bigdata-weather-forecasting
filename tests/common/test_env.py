"""Test git_commit và phương án dự phòng khi không có .git (Kaggle: code đóng gói bằng scripts/pack_kaggle_code.py)."""
import subprocess

import pytest

from bdwf.common import env

H = "a" * 40


def _git_fails(*_a, **_k):
    raise subprocess.CalledProcessError(128, ["git"], stderr="fatal: not a git repository")


@pytest.fixture
def no_git(monkeypatch):
    monkeypatch.setattr(env, "_git", _git_fails)
    monkeypatch.delenv("BDWF_GIT_COMMIT", raising=False)
    monkeypatch.delenv("BDWF_GIT_DIRTY", raising=False)


def test_git_works_is_primary_even_if_fallback_exists(tmp_path, monkeypatch):
    (tmp_path / "GIT_COMMIT").write_text("b" * 40 + "\ndirty\n", encoding="utf-8")
    monkeypatch.setenv("BDWF_GIT_COMMIT", "c" * 40)
    answers = {"rev-parse": H + "\n", "status": ""}
    monkeypatch.setattr(env, "_git", lambda repo, *a: answers[a[0]])
    assert env.git_commit(tmp_path) == (H, False)


@pytest.mark.parametrize("second, dirty", [("dirty", True), ("clean", False), (None, False)])
def test_git_failure_reads_git_commit_file(no_git, tmp_path, second, dirty):
    text = H + ("\n" + second if second else "") + "\n"
    (tmp_path / "GIT_COMMIT").write_text(text, encoding="utf-8")
    assert env.git_commit(tmp_path) == (H, dirty)


def test_git_failure_reads_env_var_for_default_repo(no_git, monkeypatch):
    monkeypatch.setenv("BDWF_GIT_COMMIT", H)
    monkeypatch.setenv("BDWF_GIT_DIRTY", "1")
    assert env.git_commit() == (H, True)


def test_git_failure_without_any_source_reraises(no_git, tmp_path):
    with pytest.raises(subprocess.CalledProcessError):
        env.git_commit(tmp_path)


def test_git_missing_binary_without_source_reraises(tmp_path, monkeypatch):
    def boom(*_a, **_k):
        raise FileNotFoundError("git")
    monkeypatch.setattr(env, "_git", boom)
    monkeypatch.delenv("BDWF_GIT_COMMIT", raising=False)
    with pytest.raises(FileNotFoundError):
        env.git_commit(tmp_path)


def test_malformed_git_commit_file_is_rejected(no_git, tmp_path):
    (tmp_path / "GIT_COMMIT").write_text("not-a-hash\n", encoding="utf-8")
    with pytest.raises(ValueError, match="GIT_COMMIT"):
        env.git_commit(tmp_path)


def test_real_repo_unchanged():
    h, dirty = env.git_commit()
    assert len(h) == 40 and isinstance(dirty, bool)
