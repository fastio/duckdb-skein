# Generates the benchmark tables in the cluster's MinIO (docker/compose.yml must be up: `up -d minio`).
#
#   test/bench/gen_data.sh          TPC-H lineitem at SF 2 (12 million rows), as lineitem_large (32 MB files) and
#                                   lineitem_small (8 MB files); about 0.7 GB in MinIO together. And the tables
#                                   the joins of bench.py read lineitem with: orders, customer, part, supplier and
#                                   nation, 32 MB files, about 0.2 GB
#   SF=10 test/bench/gen_data.sh    a larger scale, on request: tables lineitem_large_sf10 / lineitem_small_sf10,
#                                   orders_sf10 and so on, about 4.5 GB; generated and written in parts of SF 2
#   WHAT=dims test/bench/gen_data.sh   only the tables other than lineitem (WHAT=lineitem: only lineitem)
#
# Writes tables.tsv (tables_sf<SF>.tsv for another scale) into test/bench of the storage (see test/storage.sh): name,
# metadata file, file count and sizes; the tables other than lineitem go to dims.tsv (dims_sf<SF>.tsv).
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
DATA="$SKEIN_STORAGE/test/bench"
SF="${SF:-2}"
suffix=""
list="tables.tsv"
if [ "$SF" != 2 ]; then
	suffix="_sf$SF"
	list="tables_sf$SF.tsv"
fi
mkdir -p "$DATA"
[ -x "$HERE/.venv/bin/python" ] || { echo "no $HERE/.venv: create it with python 3.12 and pyiceberg[pyarrow,sql-sqlite]" >&2; exit 2; }
WHAT="${WHAT:-lineitem dims}"
DIMS=(orders customer part supplier nation)
parts=$(((SF + 1) / 2))
for step in $(seq 0 $((parts - 1))); do
	{
		echo "CALL dbgen(sf = $SF, children = $parts, step = $step);"
		[[ " $WHAT " != *" lineitem "* ]] ||
			echo "COPY lineitem TO '$DATA/lineitem_$step.parquet' (FORMAT parquet, COMPRESSION zstd);"
		if [[ " $WHAT " == *" dims "* ]]; then
			for table in "${DIMS[@]}"; do
				echo "COPY $table TO '$DATA/${table}_$step.parquet' (FORMAT parquet, COMPRESSION zstd);"
			done
		fi
	} | "$DUCKDB" -no-agent
done
sources() { seq 0 $((parts - 1)) | sed "s|.*|$DATA/$1_&.parquet|" | paste -sd, -; }
if [[ " $WHAT " == *" lineitem "* ]]; then
	"$HERE/.venv/bin/python" "$HERE/gen_data.py" "$(sources lineitem)" "lineitem_large$suffix=32" "lineitem_small$suffix=8" |
		tee "$DATA/$list"
	rm -f "$DATA"/lineitem_*.parquet
fi
if [[ " $WHAT " == *" dims "* ]]; then
	# (nation is the same at every scale; dbgen's parts each hold all of it, the first is enough)
	for table in "${DIMS[@]}"; do
		if [ "$table" = nation ]; then
			"$HERE/.venv/bin/python" "$HERE/gen_data.py" "$DATA/nation_0.parquet" "nation$suffix=32"
		else
			"$HERE/.venv/bin/python" "$HERE/gen_data.py" "$(sources "$table")" "$table$suffix=32"
		fi
	done | tee "$DATA/${list/tables/dims}"
	for table in "${DIMS[@]}"; do rm -f "$DATA/${table}"_*.parquet; done
fi
