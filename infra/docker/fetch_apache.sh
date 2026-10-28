#!/usr/bin/env bash
# fetch_apache.sh <đường-dẫn-trong-dist> <thư-mục-giải-nén>
#   ví dụ: fetch_apache.sh hadoop/common/hadoop-3.4.1/hadoop-3.4.1.tar.gz /opt/hadoop-3.4.1
# Tải tarball từ mirror ($APACHE_MIRROR) xuống file (không dùng pipe), kiểm SHA-512 theo checksum
# CHÍNH THỨC ở archive.apache.org, giải nén vào /opt rồi xóa tarball (trong cùng một lớp Docker).
set -euo pipefail

OFFICIAL="https://archive.apache.org/dist"

# Đọc nội dung file .sha512 (mọi định dạng) và in ra đúng một chuỗi hex 128 ký tự, chữ thường.
#   BSD:   SHA512 (file) = <hex>
#   GNU:   <hex>  file
#   nhóm:  file: AAAA BBBB ... (có thể nhiều dòng, chữ hoa)
normalize_sha512() {
  tr -d ' \n\r\t' < "$1" | tr 'A-F' 'a-f' | grep -oE '[0-9a-f]{128}' | head -n 1
}

# verify_sha512 <file> <file.sha512>: 0 nếu khớp, 1 nếu lệch hoặc không đọc được checksum.
verify_sha512() {
  local expected actual
  expected="$(normalize_sha512 "$2" || true)"
  if [ -z "$expected" ]; then
    echo "LỖI: không đọc được SHA-512 từ $2" >&2
    return 1
  fi
  actual="$(sha512sum "$1" | cut -d ' ' -f 1)"
  if [ "$expected" != "$actual" ]; then
    echo "LỖI: SHA-512 của $(basename "$1") không khớp checksum chính thức" >&2
    echo "  mong đợi: $expected" >&2
    echo "  thực tế:  $actual" >&2
    return 1
  fi
  echo "SHA-512 khớp: $(basename "$1")"
}

main() {
  local rel="${1:?dùng: fetch_apache.sh <đường-dẫn-trong-dist> <thư-mục-giải-nén>}"
  local dest="${2:?thiếu thư mục giải nén}"
  local mirror="${APACHE_MIRROR:?thiếu APACHE_MIRROR}"
  local file tmp
  file="$(basename "$rel")"
  tmp="/tmp/$file"

  curl -fSL --retry 5 --retry-delay 5 --retry-all-errors --connect-timeout 30 -C - \
    -o "$tmp" "$mirror/$rel"
  curl -fsSL --retry 5 --retry-delay 5 --connect-timeout 30 \
    -o "$tmp.sha512" "$OFFICIAL/$rel.sha512"
  verify_sha512 "$tmp" "$tmp.sha512"

  tar -xz -C /opt -f "$tmp"
  rm -f "$tmp" "$tmp.sha512"
  # Kiểm tra thư mục mong đợi đã xuất hiện (Dockerfile sẽ mv nó sang /opt/hadoop, /opt/spark).
  [ -d "$dest" ] || { echo "LỖI: không thấy $dest sau khi giải nén" >&2; return 1; }
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  main "$@"
fi
