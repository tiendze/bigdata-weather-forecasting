import csv

import pytest

from bdwf.experiments import x3_region
from bdwf.ingest.noaa import parse_key


@pytest.fixture
def stations(tmp_path):
    path = tmp_path / "stations.csv"
    path.write_text(
        "GHCN_ID,LATITUDE,LONGITUDE,ELEVATION,STATE,NAME\n"
        "FRM00007156,48.73,2.40,89,TX,Example FR\n"
        "FRM00007157,48.73,2.40,89,,Example FR 2\n"
        "UKM00003772,51.48,-0.46,25,,Example UK\n"
        "USW00094728,40.78,-73.97,40,NY,Example NY\n"
        "USW00094728,40.78,-73.97,40,NY,Example NY\n"
        "USW00014819,41.99,-87.90,205,IL,Example IL\n",
        encoding="utf-8-sig",
    )
    return path


def _file(station, year, *, size=150, fmt="parquet"):
    return parse_key(f"hourly/access/by-year/{year}/{fmt}/GHCNh_{station}_{year}.{fmt}", size)


def test_rank_regions_counts_each_station_once_and_requires_every_year(stations):
    listing = [_file(station, year)
               for station in ("FRM00007156", "UKM00003772", "USW00094728", "USW00014819", "VMM00048820")
               for year in (2022, 2023)]
    listing += [_file("FRM00007157", 2022), _file("FRM00007157", 2023, size=0),
                _file("FRM00007157", 2021), _file("FRM00007156", 2022, fmt="psv")]

    result = x3_region.rank_regions(stations, listing, [2023, 2022, 2023])

    assert list(result.itertuples(index=False, name=None)) == [
        ("US", "US", "", 2), ("FR", "FR", "", 1), ("UK", "UK", "", 1),
        ("US-IL", "US", "IL", 1), ("US-NY", "US", "NY", 1),
    ]


def test_rank_regions_empty_and_missing_years(stations):
    result = x3_region.rank_regions(stations, [_file("FRM00007156", 2022)], [2022, 2023])
    assert result.empty
    assert list(result.columns) == ["region", "country", "state", "n_stations"]
    with pytest.raises(ValueError, match="năm"):
        x3_region.rank_regions(stations, [], [])


def test_rank_regions_rejects_station_list_without_station_id(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("NAME,STATE\nTEST,NY\n", encoding="utf-8")
    with pytest.raises(ValueError, match="GHCN_ID"):
        x3_region.rank_regions(path, [], [2023])


def test_cli_reads_manifest_and_filters_format(stations, tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.csv"
    entries = [_file(station, year, fmt=fmt) for station, year, fmt in (
        ("FRM00007156", 2022, "parquet"), ("FRM00007156", 2023, "parquet"),
        ("UKM00003772", 2022, "parquet"), ("UKM00003772", 2023, "psv"),
    )]
    with manifest.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["key", "size_bytes"])
        writer.writerows((entry.key, entry.size) for entry in entries)

    def unexpected_listing(*args):
        pytest.fail(f"CLI đọc manifest cục bộ mà gọi NOAA: {args}")

    monkeypatch.setattr(x3_region, "list_files", unexpected_listing)
    out = tmp_path / "x3" / "region_candidates.csv"
    assert x3_region.main(["--stations", str(stations), "--years", "2022-2023",
                           "--manifest", str(manifest), "--out", str(out)]) == 0
    with out.open(encoding="utf-8", newline="") as stream:
        assert list(csv.DictReader(stream)) == [{"region": "FR", "country": "FR", "state": "", "n_stations": "1"}]


def test_cli_queries_only_requested_years_and_countries(stations, tmp_path, monkeypatch):
    calls = []

    def fake_listing(year, fmt, country):
        calls.append((year, fmt, country))
        return [_file(f"{country}M00007156", year)] if country == "FR" else []

    monkeypatch.setattr(x3_region, "list_files", fake_listing)
    out = tmp_path / "region_candidates.csv"
    assert x3_region.main(["--stations", str(stations), "--years", "2022-2023",
                           "--country", "fr", "--country", "UK", "--out", str(out)]) == 0
    assert calls == [(year, "parquet", country) for year in (2022, 2023) for country in ("FR", "UK")]


def test_cli_exports_ingest_manifest_for_complete_stations_in_one_state(stations, tmp_path, monkeypatch):
    complete = "USW00094728"

    def fake_listing(year, fmt, country):
        assert (fmt, country) == ("parquet", "US")
        entry = _file(complete, year)
        return [entry, entry, _file("USW00014819", year)]

    monkeypatch.setattr(x3_region, "list_files", fake_listing)
    out = tmp_path / "ny.csv"
    assert x3_region.main(["--stations", str(stations), "--years", "2022-2023",
                           "--select-region", "us-ny", "--out", str(out)]) == 0
    with out.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert [row["hdfs_path"] for row in rows] == [
        f"/raw/ghcnh/parquet/year={year}/GHCNh_{complete}_{year}.parquet" for year in (2022, 2023)
    ]
    assert all(row["status"] == "planned" for row in rows)


def test_select_region_rejects_mixed_formats_across_years(stations):
    listing = [_file("USW00094728", 2022), _file("USW00094728", 2023, fmt="psv")]
    assert x3_region.select_region_files(stations, listing, [2022, 2023], "US-NY", "parquet") == []
