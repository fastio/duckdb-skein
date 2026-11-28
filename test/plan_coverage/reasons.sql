-- Why the operators of the plan coverage stay on the initiator: the queries of each baseline per reason, from the
-- sixth column of baseline/<baseline>.tsv. Run it from the root of the repository:
--
--   duckdb -c ".read test/plan_coverage/reasons.sql"
--
-- The column holds the details the planner noted, "<detail> x<count>" joined by "; ". A detail says what it is
-- about from the outside in ("INNER join: SEMI join: its right side ...") and may list several reasons itself,
-- again joined by "; ". Each part between two "; " falls into one category, the first that matches:
--
--   MARK join                 the part names a MARK join ("MARK join:")
--   no equality               "no equality between its sides"
--   aggregate without keys    "an aggregate with no group keys"
--   grouping sets             "an aggregate that already exports its states", "an aggregate with grouping sets",
--                             "state-exporting aggregate with grouping sets" or "grouping sets" (most GROUPING
--                             SETS, ROLLUP and CUBE reach the planner already as a union of aggregates over CTEs,
--                             DuckDB's GroupingSetsOptimizer; they leave no note)
--   merge of exported states  "no state type callback: combine_aggr": the initiator merges with combine_aggr the
--                             states the workers' aggregate exported, and that merge is not split again
--   side not a shared scan    "is not a scan the workers can share"
--   side shape                "more than scans, filters": a side the workers cannot run in a stage, or one that
--                             is not a scan every worker can read in full
--   other                     anything else (no part of the stored baselines)
--
-- A query counts once per category, and in every category one of its parts falls into. operator_3a names the
-- operator the category is about when it is one that stays on the initiator only because no stage can hold it
-- (window, set operation, aggregate without keys, grouping sets, join without an equality, MARK join), else '-'.
-- Windows and set operations leave no note: they are counted from the plans, by test/bench/stage3_upper_bound.sh
-- (results/stage3_affected.tsv). The categories side shape and side not a shared scan are about the side of a join;
-- such a side often holds one of those operators, which the notes do not say.
WITH baseline AS (
	SELECT regexp_extract(filename, '([a-z_]+)\.tsv$', 1) AS baseline, query, reasons
	FROM read_csv(['test/plan_coverage/baseline/tpch.tsv', 'test/plan_coverage/baseline/tpch_shuffle.tsv',
	               'test/plan_coverage/baseline/tpcds.tsv', 'test/plan_coverage/baseline/tpcds_shuffle.tsv'],
	              delim = '\t', quote = '', escape = '', header = false, filename = true,
	              columns = {'query': 'INTEGER', 'row_count': 'BIGINT', 'only_single': 'BIGINT',
	                         'only_distributed': 'BIGINT', 'cuts': 'VARCHAR', 'reasons': 'VARCHAR',
	                         'gathers': 'BIGINT'})
),
part AS (
	SELECT baseline, query, regexp_replace(trim(unnest(string_split(reasons, '; '))), ' x[0-9]+$', '') AS part
	FROM baseline
	WHERE reasons <> '-'
),
categorized AS (
	SELECT baseline, query,
	       CASE
	           WHEN part LIKE '%MARK join:%' THEN 'MARK join'
	           WHEN part LIKE '%no equality between its sides%' THEN 'no equality'
	           WHEN part LIKE '%an aggregate with no group keys%' THEN 'aggregate without keys'
	           WHEN part LIKE '%an aggregate that already exports its states%'
	                OR part LIKE '%aggregate with grouping sets%' OR part = 'grouping sets' THEN 'grouping sets'
	           WHEN part LIKE '%no state type callback: combine_aggr%' THEN 'merge of exported states'
	           WHEN part LIKE '%is not a scan the workers can share%' THEN 'side not a shared scan'
	           WHEN part LIKE '%more than scans, filters%' THEN 'side shape'
	           ELSE 'other'
	       END AS category
	FROM part
)
SELECT baseline, category,
       CASE category
           WHEN 'MARK join' THEN 'MARK join'
           WHEN 'no equality' THEN 'join without an equality'
           WHEN 'aggregate without keys' THEN 'aggregate without keys'
           WHEN 'grouping sets' THEN 'grouping sets'
           ELSE '-'
       END AS operator_3a,
       count(DISTINCT query) AS queries
FROM categorized
GROUP BY ALL
ORDER BY baseline, queries DESC, category;
