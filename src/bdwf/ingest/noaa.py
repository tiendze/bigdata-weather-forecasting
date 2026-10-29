"""Code nhóm viết (không thuộc thuml).

Liệt kê file NOAA GHCNh theo năm/định dạng/quốc gia qua S3 ListObjectsV2 và ánh xạ sang đường dẫn HDFS
(FR-ING-1, FR-ING-3, FR-ING-4). Không tải dữ liệu ở đây.
"""
from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from typing import Callable
from urllib.parse import quote

import requests

NOAA_BASE = "https://www.ncei.noaa.gov/oa/global-historical-climatology-network"
# id trạm thật có thể chứa '-' và '_' (VMU00vinh-1, VMUg_ngai-1): lấy tham lam, năm là 4 số cuối trước đuôi
_KEY_RE = re.compile(r"(?:^|/)GHCNh_(?P<station>[^/]+)_(?P<year>\d{4})\.(?P<fmt>psv|parquet)$")
_NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}


@dataclass(frozen=True)
class RemoteFile:
    key: str
    size: int
    station: str
    year: int
    fmt: str


def parse_key(key: str, size: int) -> RemoteFile:
    """`hourly/access/by-year/<năm>/<fmt>/GHCNh_<trạm>_<năm>.<fmt>` -> RemoteFile."""
    m = _KEY_RE.search(key)
    if not m:
        raise ValueError(f"key không đúng dạng GHCNh_<trạm>_<năm>.<psv|parquet>: {key}")
    return RemoteFile(key=key, size=size, station=m["station"], year=int(m["year"]), fmt=m["fmt"])


def parse_list_xml(xml_text: str) -> tuple[list[RemoteFile], str | None]:
    """Trả về (các file trong trang, NextContinuationToken hoặc None nếu là trang cuối)."""
    root = ET.fromstring(xml_text)
    files = [parse_key(c.findtext("s3:Key", namespaces=_NS), int(c.findtext("s3:Size", namespaces=_NS)))
             for c in root.findall("s3:Contents", _NS)]
    truncated = root.findtext("s3:IsTruncated", namespaces=_NS) == "true"
    token = root.findtext("s3:NextContinuationToken", namespaces=_NS) if truncated else None
    return files, token


def http_get_text(url: str) -> str:
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    return r.text


def list_files(year: int, fmt: str, country: str | None = None,
               fetch: Callable[[str], str] = http_get_text) -> list[RemoteFile]:
    """Liệt kê mọi file của (năm, định dạng, mã quốc gia tùy chọn), theo continuation-token tới hết."""
    prefix = f"hourly/access/by-year/{year}/{fmt}/GHCNh_{country or ''}"
    base = f"{NOAA_BASE}/?list-type=2&prefix={prefix}"
    files: list[RemoteFile] = []
    url = base
    while True:
        page, token = parse_list_xml(fetch(url))
        files.extend(page)
        if token is None:
            return files
        url = f"{base}&continuation-token={quote(token, safe='/')}"


def hdfs_path_for(f: RemoteFile, raw_root: str = "/raw/ghcnh") -> str:
    return f"{raw_root}/{f.fmt}/year={f.year}/{f.key.rsplit('/', 1)[-1]}"


def parse_years(spec: str) -> list[int]:
    """`2023` | `2010-2025` | `2019,2023` -> danh sách năm tăng dần, không trùng."""
    years: set[int] = set()
    for part in spec.split(","):
        part = part.strip()
        if "-" in part:
            lo, hi = (int(x) for x in part.split("-", 1))
            if lo > hi:
                raise ValueError(f"khoảng năm ngược: {part}")
            years.update(range(lo, hi + 1))
        else:
            years.add(int(part))
    return sorted(years)
