"""Code nhóm viết (không thuộc thuml). Fixture export nhỏ cho test loader ML (Phase 4)."""
import pytest

from tests.helpers.tiny_export import make_tiny_export


@pytest.fixture
def tiny_export(tmp_path):
    return make_tiny_export(tmp_path / "vn_3h")
