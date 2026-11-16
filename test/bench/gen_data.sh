#!/usr/bin/env bash
# Generates the benchmark tables in the cluster's MinIO (docker/compose.yml must be up: `up -d minio`).
#
#   test/bench/gen_data.sh          TPC-H lineitem at SF 2 (12 million rows), as lineitem_large (32 MB files) and
#                                   lineitem_small (8 MB files); about 0.7 GB in MinIO together
#   SF=10 test/bench/gen_data.sh    a larger scale, on request: tables lineitem_large_sf10 / lineitem_small_sf10,
#                                   about 3.5 GB; generated and written in parts of SF 2
#
# Writes data/tables.tsv (data/tables_sf<SF>.tsv for another scale): name, metadata file, file count and sizes.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DUCKDB="${DUCKDB:-$HERE/../../build/release/duckdb}"
SF="${SF:-2}"
suffix=""
list="tables.tsv"
if [ "$SF" != 2 ]; then
	suffix="_sf$SF"
	list="tables_sf$SF.tsv"
fi
mkdir -p "$HERE/data"
[ -x "$HERE/.venv/bin/python" ] || { echo "no $HERE/.venv: create it with python 3.12 and pyiceberg[pyarrow,sql-sqlite]" >&2; exit 2; }
parts=$(((SF + 1) / 2))
files=""
for step in $(seq 0 $((parts - 1))); do
	file="$HERE/data/lineitem_$step.parquet"
	"$DUCKDB" -no-agent -c "CALL dbgen(sf = $SF, children = $parts, step = $step); COPY lineitem TO '$file' (FORMAT parquet, COMPRESSION zstd);"
	files="$files${files:+,}$file"
done
"$HERE/.venv/bin/python" "$HERE/gen_data.py" "$files" "lineitem_large$suffix=32" "lineitem_small$suffix=8" | tee "$HERE/data/$list"
rm -f "$HERE"/data/lineitem_*.parquet
