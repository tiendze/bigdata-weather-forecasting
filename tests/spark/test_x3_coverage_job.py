import pytest

from bdwf.spark.jobs.x3_coverage_job import summarize_coverage


def test_windows_count_stations_once_and_weight_leap_year_hours():
    counts = [
        ("A", 2019, 8760), ("A", 2020, 5272),
        ("B", 2020, 8784), ("B", 2021, 8760),
        ("C", 2020, 7028), ("D", 2022, 8760),
    ]
    report = summarize_coverage(counts, [2019, 2020, 2021], 0.8)
    assert report["hours_by_year"] == {2019: 8760, 2020: 8784, 2021: 8760}
    assert report["station_year_observed_hours"]["D"] == {2019: 0, 2020: 0, 2021: 0}
    windows = {(row["start_year"], row["end_year"]): row for row in report["windows"]}
    assert windows[2019, 2019]["n_stations"] == 1
    assert windows[2020, 2020]["n_stations"] == 2
    assert windows[2019, 2020]["n_stations"] == 0  # A: 14032/17544 < 80%, dù trung bình hai tỷ lệ năm > 80%.
    assert windows[2020, 2021]["n_stations"] == 1
    assert windows[2020, 2021]["n_tokens"] == 8
    assert windows[2019, 2021]["n_stations"] == 0


def test_periods_can_keep_different_stations_at_inclusive_threshold():
    report = summarize_coverage([("A", 2021, 7008), ("B", 2022, 7008)], [2021, 2022], 0.8)
    assert [row["n_stations"] for row in report["windows"]] == [1, 0, 1]


@pytest.mark.parametrize(("counts", "years", "minimum"), [
    ([("A", 2020, 0)], [2020, 2022], 0.8),
    ([("A", 2020, 8785)], [2020], 0.8),
    ([], [2020], 0.8),
    ([("A", 2020, 0)], [2020], 1.1),
])
def test_invalid_coverage_inputs(counts, years, minimum):
    with pytest.raises(ValueError):
        summarize_coverage(counts, years, minimum)
