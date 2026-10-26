"""Test launcher tương thích NumPy 2 trong notebook Kaggle (code nhóm, không đụng thuml)."""
import json
import subprocess
import sys
from pathlib import Path

NOTEBOOK = Path(__file__).parent.parent.parent / "notebooks" / "kaggle_weather_repro.ipynb"
STUB_RUN = '''import sys, os
import numpy as np
print("argv=" + repr(sys.argv))
print("cwd_on_path=" + str(os.getcwd() in sys.path))
print("inf_ok=" + str(np.Inf == float("inf")))
'''


def _cells():
    return ["".join(c["source"]) for c in json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"] if c["cell_type"] == "code"]


def test_launcher_passes_argv_and_adds_np_inf(tmp_path):
    cell = next(c for c in _cells() if "LAUNCHER_SRC" in c)
    ns = {"WORK": tmp_path}
    exec(cell, ns)                                   # ghi tmp_path/compat_run.py đúng như notebook
    (tmp_path / "run.py").write_text(STUB_RUN, encoding="utf-8")
    r = subprocess.run([sys.executable, "-u", str(tmp_path / "compat_run.py"), "--pred_len", "96", "--des", "Exp"],
                       cwd=tmp_path, capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert "argv=['run.py', '--pred_len', '96', '--des', 'Exp']" in r.stdout
    assert "cwd_on_path=True" in r.stdout and "inf_ok=True" in r.stdout


def test_only_official_itransformer_cell_uses_launcher():
    bash = [c for c in _cells() if c.startswith("%%bash")]
    official = [c for c in bash if "cd $WORK/thuml/iTransformer\n" in c]
    tslib = [c for c in bash if "cd $WORK/thuml/Time-Series-Library\n" in c]
    assert len(official) == 1 and len(tslib) == 1
    assert "python -u $WORK/compat_run.py" in official[0] and "python -u run.py" not in official[0]
    assert "compat_run" not in tslib[0] and tslib[0].count("python -u run.py") == 2
