"""Test scripts/pack_kaggle_code.py: gói code lên Kaggle Dataset `bdwf-code` (Phase 4 Task 6)."""
import importlib.util
import json
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("pack_kaggle_code", REPO / "scripts" / "pack_kaggle_code.py")
pack_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pack_mod)

H = "d" * 40
SLUG = "someuser/bdwf-code"


@pytest.fixture(scope="module")
def staged(tmp_path_factory):
    out = tmp_path_factory.mktemp("pack") / "bdwf-code"
    pack_mod.pack(REPO, out, SLUG, git_state=(H, False))
    return out


def test_top_level_entries(staged):
    assert {p.name for p in staged.iterdir()} == {"src", "config", "third_party", "GIT_COMMIT",
                                                 "dataset-metadata.json"}
    assert (staged / "src" / "bdwf" / "ml" / "run_vn.py").is_file()
    assert (staged / "config" / "vn_models.yaml").is_file()


def test_tslib_kept_and_excluded_parts(staged):
    ts = staged / "third_party" / "Time-Series-Library"
    for keep in ("models", "layers", "utils", "exp", "data_provider", "run.py", "LICENSE", "requirements.txt"):
        assert (ts / keep).exists(), keep
    for drop in ("dataset", "pic", "tutorial", "checkpoints", "results", "test_results"):
        assert not (ts / drop).exists(), drop
    assert not (staged / "third_party" / "iTransformer").exists()


def test_no_git_or_pycache_anywhere(staged):
    bad = [p for p in staged.rglob("*") if p.name in (".git", "__pycache__") or p.suffix == ".pyc"]
    assert bad == []


def test_git_commit_file_and_metadata(staged):
    assert (staged / "GIT_COMMIT").read_text(encoding="utf-8").split() == [H, "clean"]
    meta = json.loads((staged / "dataset-metadata.json").read_text(encoding="utf-8"))
    assert meta["id"] == SLUG and meta["title"] == "bdwf-code" and meta["licenses"] == [{"name": "CC0-1.0"}]


def test_real_head_hash_recorded(tmp_path):
    pack_mod.pack(REPO, tmp_path / "o", SLUG, allow_dirty=True)  # cây làm việc có thể đang dirty khi phát triển
    head = subprocess.run(["git", "-C", str(REPO), "rev-parse", "HEAD"], capture_output=True, text=True,
                          check=True).stdout.strip()
    assert (tmp_path / "o" / "GIT_COMMIT").read_text(encoding="utf-8").splitlines()[0] == head


def test_dirty_tree_refused_unless_allowed(tmp_path):
    with pytest.raises(pack_mod.DirtyTreeError, match="allow-dirty"):
        pack_mod.pack(REPO, tmp_path / "o", SLUG, git_state=(H, True))
    assert not (tmp_path / "o").exists()
    pack_mod.pack(REPO, tmp_path / "o", SLUG, allow_dirty=True, git_state=(H, True))
    assert (tmp_path / "o" / "GIT_COMMIT").read_text(encoding="utf-8").split() == [H, "dirty"]


@pytest.mark.parametrize("slug", ["bdwf-code", "a/b/c", "a b/c", "", "o/"])
def test_bad_slug_rejected(tmp_path, slug):
    with pytest.raises(ValueError, match="slug"):
        pack_mod.pack(REPO, tmp_path / "o", slug, git_state=(H, False))


def test_refuses_to_wipe_unrelated_non_empty_out(tmp_path):
    out = tmp_path / "o"
    out.mkdir()
    (out / "important.txt").write_text("x", encoding="utf-8")
    with pytest.raises(ValueError, match="không rỗng"):
        pack_mod.pack(REPO, out, SLUG, git_state=(H, False))
    assert (out / "important.txt").exists()


def test_repack_over_previous_stage_ok(tmp_path):
    out = tmp_path / "o"
    pack_mod.pack(REPO, out, SLUG, git_state=(H, False))
    pack_mod.pack(REPO, out, SLUG, git_state=("e" * 40, False))
    assert (out / "GIT_COMMIT").read_text(encoding="utf-8").split()[0] == "e" * 40
