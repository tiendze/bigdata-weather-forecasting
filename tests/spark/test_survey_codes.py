"""Test khảo sát mã QC / loại bản tin / nguồn trên fixture GHCNh (FR-PRO-1, Phase 3 Task 1).

Chạy trong container: docker exec -w /workspace bdwf-tools python -m pytest tests/spark -q
(máy host không có Java/pyspark nên module này tự bỏ qua).
"""
import shutil
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from bdwf.spark.jobs.survey_codes import VARIABLES, survey_codes  # noqa: E402

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "ghcnh"


def test_survey_codes_on_fixture(spark, tmp_path):
    d = tmp_path / "psv" / "year=2023"
    d.mkdir(parents=True)
    shutil.copy(FIX / "GHCNh_SAMPLE_2023.psv", d / "GHCNh_SAMPLE_2023.psv")
    r = survey_codes(spark, str(tmp_path), 2023, "psv")

    assert r["n_rows"] == 100 and set(r["variables"]) == set(VARIABLES)
    assert set(r["dtypes"]) == set(VARIABLES) and set(r["dtypes"].values()) == {"string"}   # PSV đọc toàn string

    # temperature: một bộ ba duy nhất, mọi giá trị đều ép được
    (g,) = r["variables"]["temperature"]["groups"]
    assert (g["quality_code"], g["report_type"], g["source_code"]) == ("1", "FM12", "220")
    assert (g["n_rows"], g["n_value"], g["n_not_castable"]) == (100, 100, 0)
    assert g["min_value"] == pytest.approx(2.9) and g["max_value"] == pytest.approx(18.3)

    # relative_humidity: ô QC trống -> None
    (g,) = r["variables"]["relative_humidity"]["groups"]
    assert g["quality_code"] is None and g["n_value"] == 100

    # sea_level_pressure: toàn trống nhưng vẫn là một nhóm 100 dòng
    (g,) = r["variables"]["sea_level_pressure"]["groups"]
    assert (g["quality_code"], g["report_type"], g["source_code"]) == (None, None, None)
    assert (g["n_rows"], g["n_value"]) == (100, 0)

    # wind_direction: 50 dòng 999, tất cả đi cùng measurement code 'C' (lặng gió)
    groups = r["variables"]["wind_direction"]["groups"]
    assert sum(g["n_999"] for g in groups) == 50 and sum(g["n_zero"] for g in groups) == 0
    by_code = {m["measurement_code"]: m["n_999"] for m in r["wind_direction_by_measurement_code"]}
    assert by_code == {"C": 50, "N": 0}
