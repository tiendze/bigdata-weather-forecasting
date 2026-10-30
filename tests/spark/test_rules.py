"""Test quy tắc làm sạch GHCNh trong config/ghcnh_rules.yaml (FR-PRO-1, Phase 3 Task 1).

Python thuần, không cần pyspark: chạy được trên host bằng `python -m pytest tests/spark/test_rules.py -q`.
"""
from pathlib import Path

from bdwf.spark.rules import load_rules

FIX_PSV = Path(__file__).resolve().parents[1] / "fixtures" / "ghcnh" / "GHCNh_SAMPLE_2023.psv"


def test_rules_have_required_keys():
    r = load_rules()
    assert {"version", "variables", "qc_pass", "qc_empty_is_pass", "report_type_priority",
            "source_code_priority", "special_values", "unit_scale", "units"} <= set(r)


def test_rules_cover_all_variables():
    r = load_rules()
    assert set(r["unit_scale"]) == set(r["variables"]) == set(r["units"])
    assert r["special_values"]["wind_direction"]["calm"] == 999
    assert len(r["report_type_priority"]) > 0 and "default" in r["qc_pass"]


def test_rules_variables_exist_in_raw_header():
    header = FIX_PSV.read_text(encoding="utf-8").splitlines()[0].split("|")
    for v in load_rules()["variables"]:
        assert v in header and f"{v}_Quality_Code" in header and f"{v}_Report_Type" in header
