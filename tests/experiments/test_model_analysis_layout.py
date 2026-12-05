"""Confirm that relocated model-analysis modules preserve existing entry points."""

import importlib
import os
import subprocess
import sys
from pathlib import Path

import pytest


PACKAGE = "bdwf.experiments"
SRC = Path(__file__).resolve().parents[2] / "src"


@pytest.mark.parametrize("module", [
    "weather_parse",
    "weather_compare",
    "vn_tables",
    "vn_analysis",
    "e6_tradeoff",
])
def test_legacy_import_shares_the_relocated_module(module):
    legacy = importlib.import_module(f"{PACKAGE}.{module}")
    relocated = importlib.import_module(f"{PACKAGE}.model_analysis.{module}")

    assert legacy is relocated


def test_legacy_vn_tables_cli_from_another_directory(tmp_path):
    env = {**os.environ, "PYTHONPATH": str(SRC), "PYTHONIOENCODING": "utf-8"}
    result = subprocess.run(
        [sys.executable, "-m", f"{PACKAGE}.vn_tables", "--help"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        encoding="utf-8",
        timeout=15,
    )

    assert result.returncode == 0, result.stderr
    assert "--results-dir" in result.stdout
