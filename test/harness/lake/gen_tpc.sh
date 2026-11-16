#!/bin/bash
# Generates the TPC-H and TPC-DS tables as Iceberg tables, for the plan coverage runs (test/plan_coverage).
#
#   lake/gen_tpc.sh [tpch|tpcds ...]      default: both; scale factor SF (default 0.01)
#
# The data comes from DuckDB's dbgen / dsdgen (the skein build has both extensions), is exported as Parquet and
# rewritten by Spark into test/lake/warehouse_<benchmark>/db/<table> of the storage (see test/storage.sh). At the default scale both warehouses together
# are a few tens of MB.
set -euo pipefail
LAKE="$(cd "$(dirname "$0")" && pwd)"
source "$LAKE/../../storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
SF="${SF:-0.01}"
[ $# -gt 0 ] || set -- tpch tpcds

for bench in "$@"; do
	case "$bench" in
	tpch) gen="CALL dbgen(sf = $SF);" ;;
	tpcds) gen="CALL dsdgen(sf = $SF);" ;;
	*) echo "unknown benchmark $bench" >&2; exit 2 ;;
	esac
	wh="$SKEIN_LAKE/warehouse_$bench"
	rm -rf "$wh/_staging"
	mkdir -p "$wh/_staging"
	"$DUCKDB" -no-agent -c "$gen EXPORT DATABASE '$wh/_staging' (FORMAT parquet);" > /dev/null
	rm -f "$wh/_staging"/*.sql
	WAREHOUSE_DIR="$wh" GEN_SCRIPT=gen_tpc.py "$LAKE/gen_lake.sh"
	rm -rf "$wh/_staging"
done
