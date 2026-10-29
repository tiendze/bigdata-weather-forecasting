"""Test liệt kê file NOAA GHCNh (FR-ING-1). Fixture XML: tests/fixtures/noaa/ (xem README.md ở đó)."""
from pathlib import Path

import pytest

from bdwf.ingest.noaa import hdfs_path_for, list_files, parse_key, parse_list_xml, parse_years

FIX = Path(__file__).parent.parent / "fixtures" / "noaa"
PAGE1 = (FIX / "list_page1.xml").read_text(encoding="utf-8")
PAGE2 = (FIX / "list_page2.xml").read_text(encoding="utf-8")


def test_parse_key():
    f = parse_key("hourly/access/by-year/2023/parquet/GHCNh_VMM00048820_2023.parquet", 123)
    assert (f.station, f.year, f.fmt, f.size) == ("VMM00048820", 2023, "parquet", 123)


def test_parse_key_rejects_unknown_name():
    with pytest.raises(ValueError):
        parse_key("hourly/access/by-year/2023/parquet/readme.txt", 1)


@pytest.mark.parametrize("fmt", ["parquet", "psv"])
@pytest.mark.parametrize("station", ["VMU00vinh-1", "VMUg", "VMUg_ngai-1", "VMM00048802", "VMI0000VVCI"])
def test_parse_key_real_vm_station_ids(station, fmt):
    # id thật của NOAA cho VM năm 2023, có '-' và '_' bên trong id
    f = parse_key(f"hourly/access/by-year/2023/{fmt}/GHCNh_{station}_2023.{fmt}", 5)
    assert (f.station, f.year, f.fmt) == (station, 2023, fmt)
    assert hdfs_path_for(f) == f"/raw/ghcnh/{fmt}/year=2023/GHCNh_{station}_2023.{fmt}"


@pytest.mark.parametrize("key", ["hourly/access/by-year/2023/parquet/GHCNh_VMUg.parquet",
                                 "hourly/access/by-year/2023/parquet/GHCNh_VMUg_2023.csv",
                                 "hourly/access/by-year/2023/parquet/GHCNh_VMUg_23.parquet"])
def test_parse_key_rejects_missing_year_tail(key):
    with pytest.raises(ValueError):
        parse_key(key, 1)


def test_parse_list_xml_page1_has_token():
    files, token = parse_list_xml(PAGE1)
    assert len(files) == 3 and token is not None
    assert files[0].size == 693048  # số đo thật của NOAA trong fixture


def test_parse_list_xml_last_page_no_token():
    assert parse_list_xml(PAGE2)[1] is None


def test_list_files_follows_continuation():
    calls = []

    def fetch(url):
        calls.append(url)
        return PAGE1 if len(calls) == 1 else PAGE2

    files = list_files(2023, "parquet", country="VM", fetch=fetch)
    assert len(files) == 4 and "continuation-token=" in calls[1]
    assert "prefix=hourly/access/by-year/2023/parquet/GHCNh_VM" in calls[0]
    assert len(calls) == 2


@pytest.mark.parametrize("spec,expected", [("2023", [2023]), ("2010-2012", [2010, 2011, 2012]),
                                           ("2023,2019,2023", [2019, 2023])])
def test_parse_years(spec, expected):
    assert parse_years(spec) == expected


def test_parse_years_rejects_reversed_range():
    with pytest.raises(ValueError):
        parse_years("2025-2010")


def test_hdfs_path_for():
    f = parse_key("hourly/access/by-year/2023/psv/GHCNh_VMM00048820_2023.psv", 1)
    assert hdfs_path_for(f) == "/raw/ghcnh/psv/year=2023/GHCNh_VMM00048820_2023.psv"
