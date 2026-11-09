"""Kiểm tra cấu trúc notebooks/kaggle_vn_train.ipynb (Phase 4 Task 6). Không chạy notebook (cần GPU Kaggle)."""
import ast
import json
from pathlib import Path

import pytest

NB_PATH = Path(__file__).resolve().parents[2] / "notebooks" / "kaggle_vn_train.ipynb"


@pytest.fixture(scope="module")
def nb():
    return json.loads(NB_PATH.read_text(encoding="utf-8"))


def test_nbformat4_shape_and_no_outputs(nb):
    assert nb["nbformat"] == 4 and isinstance(nb["metadata"], dict) and nb["cells"]
    for c in nb["cells"]:
        assert c["cell_type"] in ("markdown", "code") and isinstance(c["metadata"], dict)
        assert isinstance(c["source"], list) and all(isinstance(s, str) for s in c["source"])
        if c["cell_type"] == "code":
            assert c["outputs"] == [] and c["execution_count"] is None


def test_code_cells_compile_and_have_no_magics(nb):
    code = ["".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code"]
    assert len(code) >= 6
    for i, src in enumerate(code):
        assert not any(l.lstrip().startswith(("!", "%")) for l in src.splitlines()), f"magic trong ô code {i}"
        ast.parse(src)


def test_required_content(nb):
    text = "\n".join("".join(c["source"]) for c in nb["cells"])
    for needle in ("bdwf-code", "bdwh-data-vn3h", "run_vn", "--save-preds", "HORIZONS_VN", "GIT_COMMIT", "model.ts",
                   "vn_outputs.zip", "collect_env", "cuda.is_available"):
        assert needle in text, needle
    assert "(8, 16, 40, 56)" not in text  # horizon lấy từ HORIZONS_VN, không ghi cứng
    assert "400 MB" not in text  # từng ghi sai kích thước test_preds.npz (đo thật ~64 MB mỗi cấu hình h16)
