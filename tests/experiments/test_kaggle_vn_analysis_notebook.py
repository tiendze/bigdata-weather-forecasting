"""Kiểm tra cấu trúc notebooks/kaggle_vn_analysis.ipynb (Phase 4 Task 7). Không chạy notebook (cần GPU Kaggle)."""
import ast
import json
from pathlib import Path

import pytest

NB_PATH = Path(__file__).resolve().parents[2] / "notebooks" / "kaggle_vn_analysis.ipynb"


@pytest.fixture(scope="module")
def nb():
    return json.loads(NB_PATH.read_text(encoding="utf-8"))


def _code(nb):
    return ["".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code"]


def test_nbformat4_shape_and_no_outputs(nb):
    assert nb["nbformat"] == 4 and isinstance(nb["metadata"], dict) and nb["cells"]
    for c in nb["cells"]:
        assert c["cell_type"] in ("markdown", "code") and isinstance(c["metadata"], dict)
        assert isinstance(c["source"], list) and all(isinstance(s, str) for s in c["source"])
        if c["cell_type"] == "code":
            assert c["outputs"] == [] and c["execution_count"] is None


def test_code_cells_compile_and_have_no_magics(nb):
    code = _code(nb)
    assert len(code) >= 6
    for i, src in enumerate(code):
        assert not any(l.lstrip().startswith(("!", "%")) for l in src.splitlines()), f"magic trong ô code {i}"
        ast.parse(src)


def test_required_content(nb):
    text = "\n".join("".join(c["source"]) for c in nb["cells"])
    for needle in ("bdwf-code", "bdwh-data-vn3h", "run_vn", "--lookback", "--stations", "HORIZON", "GIT_COMMIT", "ea8e1cc",
                   "vn_analysis_outputs.zip", "collect_env", "cuda.is_available", "không phải cải tiến", "model.ts"):
        assert needle in text, needle


def test_no_save_preds_flag_in_code(nb):
    assert not any("--save-preds" in src for src in _code(nb))
    assert "không** truyền `--save-preds`" in "".join(nb["cells"][0]["source"])


def test_no_unmeasured_size_claim_in_either_kaggle_notebook(nb):
    """Số "400 MB" từng ghi sai (đo thật: test_preds.npz của cấu hình h16 chỉ ~64 MB); không được quay lại."""
    other = json.loads((NB_PATH.parent / "kaggle_vn_train.ipynb").read_text(encoding="utf-8"))
    for notebook in (nb, other):
        assert "400 MB" not in "\n".join("".join(c["source"]) for c in notebook["cells"])
    assert "63,7 đến 63,8 MB" in "".join(nb["cells"][0]["source"])


def test_configs_are_the_11_analysis_runs(nb):
    """Chạy ô cấu hình (chỉ phần thuần Python) và đối chiếu 11 cấu hình + tên thư mục checkpoint theo run_vn."""
    cell = next(s for s in _code(nb) if "CONFIGS =" in s)
    ns: dict = {}
    exec(compile(cell.split("CKPT, RESULTS")[0], "cfg", "exec"), ns)   # bỏ phần tạo thư mục Kaggle
    names = [ns["run_name"](*c) for c in ns["CONFIGS"]]
    assert len(names) == 11 == len(set(names))
    assert names[:9] == [f"{m}_h16_l{L}" for L in (48, 192, 336) for m in "ABP"]
    assert names[9:] == ["P_h16_l96_s10", "P_h16_l96_s20"]
    assert all(c[0] == "P" for c in ns["CONFIGS"][9:])


def test_summary_expects_eleven_and_zip_has_three_top_folders(nb):
    text = "\n".join("".join(c["source"]) for c in nb["cells"])
    assert "11 file trong `results/models/vietnam/runs/`" in text and "11 trong `results/benchmarks/E4/`" in text
    zip_cell = next(s for s in _code(nb) if "zipfile.ZipFile" in s)
    assert 'for d in (CKPT, RESULTS, WORK / "logs")' in zip_cell and "vn_analysis_outputs.zip" in zip_cell
    assert "vn_train_env.json" not in text   # không ghi đè file môi trường của lần chạy chính khi giải nén ở gốc repo
