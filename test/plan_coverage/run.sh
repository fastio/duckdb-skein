#!/usr/bin/env bash
# Plan coverage on TPC-H / TPC-DS: where the planner cuts each query, why it does not split an aggregate, and
# whether the distributed result equals the single-node one. The tables are Iceberg tables behind views, so the
# benchmark queries run unchanged (generate them with test/harness/lake/gen_tpc.sh).
#
#   run.sh <tpch|tpcds>            print one line per query and a summary
#   run.sh <tpch|tpcds> --save     also store the per-query lines as baseline/<benchmark>.tsv
#   run.sh <tpch|tpcds> --check    fail when a line differs from the baseline or a result differs
#
# Per query: number, rows, rows only in the single-node result, rows only in the distributed result, the cuts
# (kind x count), the reasons aggregates were not split. A result is compared as a multiset of rows with DOUBLE
# values rounded to 9 significant digits; SKEIN_NODES=host:port,... runs the workers over the network.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SKEIN="$(cd "$HERE/../.." && pwd)"
source "$SKEIN/test/storage.sh"
DUCKDB="${DUCKDB:-$SKEIN_RELEASE}"
BENCH="${1:?usage: run.sh <tpch|tpcds> [--save|--check]}"
ACTION="${2:-}"
DB="$SKEIN_LAKE/warehouse_$BENCH/db"
[ -d "$DB" ] || { echo "no tables at $DB; generate them with test/harness/lake/gen_tpc.sh $BENCH" >&2; exit 2; }
case "$BENCH" in
tpch) count=22 ;;
tpcds) count=99 ;;
*) echo "unknown benchmark $BENCH" >&2; exit 2 ;;
esac
if [ -n "${SKEIN_NODES:-}" ]; then
	# (every node of a cluster listens, this one too)
	workers="SET GLOBAL skein_port = 0; SET skein_cluster_nodes = '$SKEIN_NODES';"
else
	workers="SET skein_local_workers = 3;"
fi

views() { # schema, scan function
	echo "CREATE SCHEMA $1; USE $1;"
	for dir in "$DB"/*/; do
		echo "CREATE VIEW $(basename "$dir") AS FROM $2('${dir%/}');"
	done
}

out="$(mktemp)"
trap 'rm -f "$out"' EXIT
for nr in $(seq 1 "$count"); do
	query="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -list -noheader -c "SELECT query FROM ${BENCH}_queries() WHERE query_nr = $nr" | sed 's/;[[:space:]]*$//')"
	row="$("$DUCKDB" "${SKEIN_TEST_SESSION[@]}" -no-agent -list -separator $'\t' -noheader <<SQL 2>&1 | sed $'s/\x1b\\[[0-9;]*m//g' | grep -v '^$' | tail -1
$workers
CREATE MACRO r9(x) AS CASE WHEN x IS NULL OR x = 0 OR isinf(x) OR isnan(x) THEN x ELSE round(x, (8 - floor(log10(abs(x))))::INTEGER) END;
$(views ref iceberg_scan)
CREATE TEMP TABLE s AS $query;
$(views dist iceberg_cluster)
CREATE TEMP TABLE c AS $query;
CREATE TEMP TABLE cuts AS FROM skein_last_cuts() WHERE kind <> 'order-dependent';
CREATE MACRO norm(x) AS CASE WHEN typeof(x) IN ('DOUBLE', 'FLOAT') THEN r9(TRY_CAST(x::VARCHAR AS DOUBLE))::VARCHAR ELSE x::VARCHAR END;
CREATE TEMP TABLE sr AS SELECT norm(COLUMNS(*)) FROM s;
CREATE TEMP TABLE cr AS SELECT norm(COLUMNS(*)) FROM c;
SELECT (SELECT count(*) FROM s),
  (SELECT count(*) FROM (FROM sr EXCEPT ALL FROM cr)), (SELECT count(*) FROM (FROM cr EXCEPT ALL FROM sr)),
  coalesce((SELECT string_agg(kind || ' x' || n, ', ' ORDER BY kind) FROM (SELECT kind, count(*) AS n FROM cuts WHERE kind NOT LIKE 'no-%' GROUP BY kind)), '-'),
  coalesce((SELECT string_agg(detail || ' x' || n, '; ' ORDER BY detail) FROM (SELECT detail, count(*) AS n FROM cuts WHERE kind LIKE 'no-%' GROUP BY detail)), '-');
SQL
)"
	printf '%s\t%s\n' "$nr" "$row" | tee -a "$out"
done

echo
echo "queries: $count"
echo "results that differ: $(awk -F'\t' '$3 != 0 || $4 != 0 || NF < 6' "$out" | wc -l | tr -d ' ')"
echo "cuts by kind:"
cut -f5 "$out" | tr ',' '\n' | sed 's/^ *//' | awk '$1 != "-" && NF == 2 { sub("x", "", $2); n[$1] += $2 } END { for (k in n) printf "  %-20s %d\n", k, n[k] }' | sort
echo "aggregates not split, by reason:"
cut -f6 "$out" | tr ';' '\n' | sed 's/^ *//' | awk '$0 != "-" && $0 != "" { c = $NF; sub("x", "", c); sub(/ x[0-9]+$/, ""); n[$0] += c } END { for (k in n) printf "  %4d  %s\n", n[k], k }' | sort -rn

status=0
[ "$(awk -F'\t' '$3 != 0 || $4 != 0 || NF < 6' "$out" | wc -l | tr -d ' ')" = 0 ] || status=1
case "$ACTION" in
--save) cp "$out" "$HERE/baseline/$BENCH.tsv" ;;
--check) diff "$HERE/baseline/$BENCH.tsv" "$out" || status=1 ;;
esac
exit $status
