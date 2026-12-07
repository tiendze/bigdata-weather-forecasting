"""Xếp hạng vùng cho X3 từ danh sách trạm và danh mục tệp NOAA GHCNh."""
from __future__ import annotations

import argparse
import csv
import re
from collections import Counter, defaultdict
from pathlib import Path
from xml.etree.ElementTree import ParseError

import pandas as pd
from requests import RequestException

from bdwf.ingest.manifest import read_manifest, write_planned_manifest
from bdwf.ingest.noaa import RemoteFile, list_files, parse_years


def _station_states(path: Path) -> dict[str, str]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        columns = {name.strip().upper(): name for name in reader.fieldnames or []}
        if "GHCN_ID" not in columns:
            raise ValueError(f"Danh sách trạm {path} thiếu cột GHCN_ID")

        stations: dict[str, str] = {}
        for row in reader:
            station = (row[columns["GHCN_ID"]] or "").strip()
            if not station:
                continue
            state = (row.get(columns.get("STATE", "")) or "").strip().upper()
            state = state if station.startswith("US") and re.fullmatch(r"[A-Z]{2}", state) else ""
            previous = stations.get(station, "")
            if previous and state and previous != state:
                raise ValueError(f"Trạm {station} có nhiều mã bang trong {path}")
            stations[station] = state or previous
    return stations


def _complete_stations(station_list_csv: Path, listing: list[RemoteFile], years: list[int]) -> dict[str, str]:
    required = set(years)
    if not required:
        raise ValueError("Cần ít nhất một năm để xếp hạng vùng")

    available: dict[str, set[int]] = defaultdict(set)
    for entry in listing:
        if entry.year in required and entry.size > 0:
            available[entry.station].add(entry.year)

    return {station: state for station, state in _station_states(station_list_csv).items()
            if available.get(station) == required}


def rank_regions(station_list_csv: Path, listing: list[RemoteFile], years: list[int]) -> pd.DataFrame:
    """Đếm trạm có tệp khác rỗng ở mọi năm yêu cầu theo quốc gia và theo bang Mỹ."""
    counts: Counter[tuple[str, str]] = Counter()
    for station, state in _complete_stations(station_list_csv, listing, years).items():
        country = station[:2].upper()
        counts[country, ""] += 1
        if state:
            counts[country, state] += 1

    rows = [(f"{country}-{state}" if state else country, country, state, count)
            for (country, state), count in counts.items()]
    rows.sort(key=lambda row: (-row[3], row[0]))
    return pd.DataFrame.from_records(rows, columns=["region", "country", "state", "n_stations"])


def select_region_files(station_list_csv: Path, listing: list[RemoteFile], years: list[int],
                        region: str, fmt: str) -> list[RemoteFile]:
    """Lấy một tệp mỗi trạm/năm, cùng định dạng và chỉ trong vùng được chọn."""
    country, _, selected_state = region.upper().partition("-")
    required = set(years)
    files = [entry for entry in listing if entry.fmt == fmt and entry.year in required and entry.size > 0]
    stations = _complete_stations(station_list_csv, files, years)
    selected = {(entry.year, entry.station): entry for entry in files
                if entry.station in stations and entry.station[:2] == country
                and (not selected_state or stations[entry.station] == selected_state)}
    return [selected[key] for key in sorted(selected)]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stations", type=Path, required=True, help="CSV danh sách trạm NOAA có cột GHCN_ID")
    parser.add_argument("--years", required=True, help="năm cần đủ tệp, ví dụ 2010-2025 hoặc 2022,2024")
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument("--country", action="append", default=[], help="mã quốc gia GHCNh, có thể lặp")
    scope.add_argument("--select-region", type=str.upper, help="xuất manifest ingest theo vùng, ví dụ US-CA")
    parser.add_argument("--format", choices=("parquet", "psv"), default="parquet")
    parser.add_argument("--manifest", type=Path, action="append", default=[],
                        help="CSV cục bộ có key,size_bytes, có thể lặp. Nếu bỏ qua, liệt kê tệp từ NOAA.")
    parser.add_argument("--out", type=Path, help="đường dẫn CSV đầu ra; bắt buộc với --select-region")
    args = parser.parse_args(argv)
    countries = sorted({country.strip().upper() for country in args.country})
    if any(re.fullmatch(r"[A-Z]{2}", country) is None for country in countries):
        parser.error("--country phải là mã quốc gia GHCNh gồm hai chữ cái")
    if args.select_region:
        if re.fullmatch(r"(?:[A-Z]{2}|US-[A-Z]{2})", args.select_region) is None:
            parser.error("--select-region cần mã quốc gia hoặc mã bang dạng US-CA")
        if args.out is None:
            parser.error("--select-region cần --out để ghi manifest riêng")
        countries = [args.select_region[:2]]

    try:
        years = parse_years(args.years)
        if not args.stations.is_file():
            raise FileNotFoundError(f"Không tìm thấy danh sách trạm {args.stations}")
        if args.manifest:
            listing = [entry for path in args.manifest for entry in read_manifest(path)
                       if entry.fmt == args.format and (not countries or entry.station[:2].upper() in countries)]
        else:
            listing = [entry for year in years for country in (countries or [None])
                       for entry in list_files(year, args.format, country)]
        if args.select_region:
            selected = select_region_files(args.stations, listing, years, args.select_region, args.format)
            if not selected:
                raise ValueError(f"{args.select_region} không có trạm đủ các năm yêu cầu")
            write_planned_manifest(selected, args.out, node="")
            print(f"Đã ghi {len(selected)} tệp vào {args.out}")
        else:
            out = args.out or Path("results/benchmarks/X3/region_candidates.csv")
            ranking = rank_regions(args.stations, listing, years)
            out.parent.mkdir(parents=True, exist_ok=True)
            ranking.to_csv(out, index=False)
            print(f"Đã ghi {len(ranking)} vùng vào {out}")
    except (OSError, ValueError, KeyError, csv.Error, RequestException, ParseError) as exc:
        parser.exit(1, f"X3: {exc}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
