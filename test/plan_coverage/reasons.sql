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
--   grouping sets             "an aggregate that already exports its states" (GROUPING SETS, ROLLUP and CUBE are
--                             such aggregates by the time the planner sees them) or "an aggregate with grouping sets"
--   side not a shared scan    "is not a scan the workers can share"
--   side shape                "more than scans, filters": a side the workers cannot run in a stage, or one that
--                             is not a scan every worker can read in full
--   other                     anything else (no part of the stored baselines)
--
-- A query counts once per category, and in every category one of its parts falls into.
WITH baseline AS (
	SELECT regexp_extract(filename, '([a-z_]+)\.tsv$', 1) AS baseline, query, reasons
	FROM read_csv(['test/plan_coverage/baseline/tpch.tsv', 'test/plan_coverage/baseline/tpch_shuffle.tsv',
	               'test/plan_coverage/baseline/tpcds.tsv', 'test/plan_coverage/baseline/tpcds_shuffle.tsv'],
	              delim = '\t', quote = '', escape = '', header = false, filename = true,
	              columns = {'query': 'INTEGER', 'row_count': 'BIGINT', 'only_single': 'BIGINT',
	                         'only_distributed': 'BIGINT', 'cuts': 'VARCHAR', 'reasons': 'VARCHAR'})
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
	                OR part LIKE '%an aggregate with grouping sets%' THEN 'grouping sets'
	           WHEN part LIKE '%is not a scan the workers can share%' THEN 'side not a shared scan'
	           WHEN part LIKE '%more than scans, filters%' THEN 'side shape'
	           ELSE 'other'
	       END AS category
	FROM part
)
SELECT baseline, category, count(DISTINCT query) AS queries
FROM categorized
GROUP BY ALL
ORDER BY baseline, queries DESC, category;
