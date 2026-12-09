#!/usr/bin/env bash
# Code nhóm viết (không thuộc thuml). Gửi job E8 từ bdwf-tools lên YARN.
set -euo pipefail

if (( $# < 2 )); then
    echo "Dùng: bash $0 <output-hdfs> <input-psv> [<input-psv> ...]" >&2
    exit 2
fi

output=$1
shift
source_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd -- "$source_dir/../../.." && pwd)
files="$source_dir/mapper.py,$source_dir/reducer.py,$source_dir/station_year.py"
files="$files,$repo/src/bdwf/spark/rules.py,$repo/config/ghcnh_rules.yaml"
inputs=()
for input in "$@"; do
    inputs+=(-input "$input")
done

# Mỗi mapper cần header của file PSV; giữ một split cho mỗi file đầu vào.
# Hadoop để mỗi file -files trong một thư mục cache riêng và chỉ đặt symlink ở thư mục làm việc.
# Python giải symlink của mapper.py khi lập sys.path[0], nên cần PYTHONPATH=. để thấy rules.py, station_year.py.
# Một reducer và comparator theo từng trường bảo đảm thứ tự station, year.
exec mapred streaming \
    -D mapreduce.framework.name=yarn \
    -D mapreduce.job.name=bdwf-e8-station-year \
    -D mapreduce.input.fileinputformat.split.minsize=9223372036854775807 \
    -D mapreduce.job.reduces=1 \
    -D mapreduce.job.output.key.comparator.class=org.apache.hadoop.mapreduce.lib.partition.KeyFieldBasedComparator \
    -D 'mapreduce.map.output.key.field.separator=|' \
    -D 'mapreduce.partition.keycomparator.options=-k1,1 -k2,2n' \
    -files "$files" \
    "${inputs[@]}" \
    -output "$output" \
    -cmdenv PYTHONPATH=. \
    -mapper 'python3 mapper.py --rules ghcnh_rules.yaml' \
    -reducer 'python3 reducer.py'
