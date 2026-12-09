#!/usr/bin/env bash
# Usage: DUCKDB=<binary> SKEIN_LAKE=<lake fixture> test/bench/ndv_planning.sh > test/bench/results/ndv_planning_tpcds.tsv
#
# Planning time of each TPC-DS query (EXPLAIN, not run) with and without the distinct counts of the Iceberg
# statistics files. Per query and setting: a session that plans the query once (cold), then ten times more.
# Output: query, cold ms off, cold ms on, mean warm ms off, mean warm ms on.
set -uo pipefail
DUCKDB="${DUCKDB:?the duckdb binary of a build with the Iceberg extension}"
DB="$SKEIN_LAKE/warehouse_tpcds/db"
views="CREATE SCHEMA c; USE c;"
for dir in "$DB"/*/; do
	views+="CREATE VIEW $(basename "$dir") AS FROM iceberg_cluster('${dir%/}');"
done
plan() { # query number, setting
	local query
	query="$("$DUCKDB" -no-agent -list -noheader -c "SELECT query FROM tpcds_queries() WHERE query_nr = $1" | sed 's/;[[:space:]]*$//')"
	"$DUCKDB" -no-agent -list -noheader <<SQL 2>&1 | awk '
		/^Run Time/ { t[n++] = $5 * 1000 }
		END {
			# the first is the cold one, the ten after it the warm ones
			for (i = 1; i < n; i++) warm += t[i]
			printf("%.1f %.2f\n", t[0], (n > 1) ? warm / (n - 1) : -1)
		}'
SET GLOBAL skein_port = 0;
SET skein_local_workers = 3;
SET skein_iceberg_distinct_counts = $2;
$views
.output /dev/null
.timer on
EXPLAIN $query;
EXPLAIN $query;
EXPLAIN $query;
EXPLAIN $query;
EXPLAIN $query;
EXPLAIN $query;
EXPLAIN $query;
EXPLAIN $query;
EXPLAIN $query;
EXPLAIN $query;
EXPLAIN $query;
.timer off
.output
SQL
}
printf 'query\tcold_ms_off\tcold_ms_on\twarm_ms_off\twarm_ms_on\n'
for nr in $(seq 1 99); do
	read -r cold_off warm_off <<< "$(plan "$nr" false)"
	read -r cold_on warm_on <<< "$(plan "$nr" true)"
	printf '%d\t%s\t%s\t%s\t%s\n' "$nr" "$cold_off" "$cold_on" "$warm_off" "$warm_on"
done
