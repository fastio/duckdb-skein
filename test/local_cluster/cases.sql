-- Each case runs in its own process. Its output, joined into one line with "|", must equal "expect";
-- "expect: contains:<text>" / "expect: lacks:<text>" only look for <text> in it. A case may have several
-- expectations, each of which must hold.
-- {DB} is the directory of the lake fixture's tables.

-- case: EXPLAIN: a gather in place of the scan, what the workers run, their sub-plan with the filter they apply
-- expect: contains:SKEIN_GATHER
-- expect: lacks:ICEBERG_CLUSTER
-- expect: contains:Distributed: cascades
-- expect: contains:SKEIN_SPLIT_SCAN: id > 10
SET skein_local_workers = 3;
EXPLAIN SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') WHERE id > 10 GROUP BY region;

-- case: without workers the scan stays local
-- expect: lacks:SKEIN_GATHER
EXPLAIN SELECT count(*) FROM iceberg_cluster('{DB}/pos_part');

-- case: join of two distributed scans: one stage graph
-- expect: 0,0,1
SET skein_local_workers = 3;
CREATE TEMP TABLE s AS SELECT a.id, a.name, b.amount FROM iceberg_scan('{DB}/pos_part') a JOIN iceberg_scan('{DB}/dv_v3') b ON a.id = b.id WHERE b.region = 1;
CREATE TEMP TABLE c AS SELECT a.id, a.name, b.amount FROM iceberg_cluster('{DB}/pos_part') a JOIN iceberg_cluster('{DB}/dv_v3') b ON a.id = b.id WHERE b.region = 1;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(DISTINCT scan_id) FROM skein_last_scans() WHERE error IS NULL);

-- case: self join and union of the same table
-- expect: 0,0
SET skein_local_workers = 2;
CREATE TEMP TABLE s AS SELECT a.id FROM iceberg_scan('{DB}/pos_unpart') a JOIN iceberg_scan('{DB}/pos_unpart') b ON a.id = b.id + 1 UNION ALL SELECT id FROM iceberg_scan('{DB}/pos_unpart') WHERE id % 3 = 0;
CREATE TEMP TABLE c AS SELECT a.id FROM iceberg_cluster('{DB}/pos_unpart') a JOIN iceberg_cluster('{DB}/pos_unpart') b ON a.id = b.id + 1 UNION ALL SELECT id FROM iceberg_cluster('{DB}/pos_unpart') WHERE id % 3 = 0;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s));

-- case: LIMIT ends the scan early
-- expect: 5
SET skein_local_workers = 3;
CREATE TEMP TABLE c AS SELECT * FROM iceberg_cluster('{DB}/dv_v3') LIMIT 5;
SELECT count(*) FROM c;

-- case: LIMIT 0
-- expect: 0
SET skein_local_workers = 3;
CREATE TEMP TABLE c AS SELECT * FROM iceberg_cluster('{DB}/dv_v3') LIMIT 0;
SELECT count(*) FROM c;

-- case: an error on a worker fails the query; the session runs the next one
-- expect: contains:boom
-- expect: contains:|true
SET skein_local_workers = 3;
CREATE TEMP TABLE r AS SELECT count(*) AS n FROM iceberg_scan('{DB}/pos_part');
SELECT count(*) FROM iceberg_cluster('{DB}/pos_part') WHERE CASE WHEN id % 100 = 0 THEN error('boom') ELSE id > 0 END;
SELECT (SELECT count(*) FROM iceberg_cluster('{DB}/pos_part')) = (SELECT n FROM r);

-- case: a prepared statement with a parameter in the scan gets the value of each execution
-- expect: true|true
SET skein_local_workers = 3;
SET VARIABLE n300 = (SELECT count(*) FROM iceberg_scan('{DB}/pos_part') WHERE id < 300);
SET VARIABLE n10 = (SELECT count(*) FROM iceberg_scan('{DB}/pos_part') WHERE id < 10);
PREPARE q AS SELECT count(*) = getvariable('n' || $1::VARCHAR) FROM iceberg_cluster('{DB}/pos_part') WHERE id < $1;
EXECUTE q(300);
EXECUTE q(10);

-- case: a prepared statement is planned again on every execution, also when the value has the type of its parameter
-- and nothing in it asks for that, as getvariable() does: the workers run it. PREPARE plans it with the parameter,
-- which is what the warning is of.
-- expect: contains:the statement refers to a prepared statement parameter
-- expect: contains:|true|3|true|true
SET skein_local_workers = 3;
PREPARE q AS SELECT count(*) > 0 FROM iceberg_cluster('{DB}/pos_part') WHERE id < $1::BIGINT;
EXECUTE q(300::BIGINT);
SELECT count(DISTINCT node_id) FROM skein_last_scans();
EXECUTE q(10::BIGINT);
SELECT count(DISTINCT node_id) > 0 FROM skein_last_scans();

-- case: a prepared statement without parameters is distributed on every execution
-- expect: true|true|3
SET skein_local_workers = 3;
SET VARIABLE n = (SELECT count(*) FROM iceberg_scan('{DB}/pos_part') WHERE id < 300);
PREPARE q AS SELECT count(*) = getvariable('n') FROM iceberg_cluster('{DB}/pos_part') WHERE id < 300;
EXECUTE q;
EXECUTE q;
SELECT count(DISTINCT node_id) FROM skein_last_scans();

-- case: more workers than splits
-- expect: 0,0
SET skein_local_workers = 16;
CREATE TEMP TABLE s AS FROM iceberg_scan('{DB}/addfiles_unpart');
CREATE TEMP TABLE c AS FROM iceberg_cluster('{DB}/addfiles_unpart');
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s));

-- case: debug_verify_aggregate_state_export makes every aggregate export its state; the workers run those too
-- expect: 0,0,workers
SET skein_local_workers = 3;
SET debug_verify_aggregate_state_export = true;
CREATE TEMP TABLE s AS SELECT id % 7 AS g, count(*), sum(id), min(name), avg(amount) FROM iceberg_scan('{DB}/pos_part') GROUP BY ALL;
CREATE TEMP TABLE c AS SELECT id % 7 AS g, count(*), sum(id), min(name), avg(amount) FROM iceberg_cluster('{DB}/pos_part') GROUP BY ALL;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());

-- case: an aggregate that already exports an approximate state
-- expect: 0,0,workers
SET skein_local_workers = 3;
SET debug_verify_aggregate_state_export = true;
CREATE TEMP TABLE s AS SELECT id % 5 AS g, approx_quantile(amount, 0.5) FROM iceberg_scan('{DB}/pos_part') GROUP BY ALL;
CREATE TEMP TABLE c AS SELECT id % 5 AS g, approx_quantile(amount, 0.5) FROM iceberg_cluster('{DB}/pos_part') GROUP BY ALL;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());

-- case: the statistics of a group expression travel with the sub-plan: the worker uses a perfect hash aggregate
-- expect: 0,0,workers|true|false
SET skein_local_workers = 3;
CREATE TEMP TABLE s AS SELECT id % 1000 AS g, count(*), sum(amount) FROM iceberg_scan('{DB}/pos_part') GROUP BY ALL;
CREATE TEMP TABLE c AS SELECT id % 1000 AS g, count(*), sum(amount) FROM iceberg_cluster('{DB}/pos_part') GROUP BY ALL;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());
SELECT bool_or(plan LIKE '%Perfect Hash Group By%') FROM skein_worker_plans('SELECT id % 1000 AS g, count(*), sum(amount) FROM iceberg_cluster(''{DB}/pos_part'') GROUP BY ALL');
SELECT bool_or(plan LIKE '%Perfect Hash Group By%') FROM skein_worker_plans('SELECT id AS g, count(*) FROM iceberg_cluster(''{DB}/pos_part'') GROUP BY ALL');

-- case: the session's settings reach the workers: an ICU function in the sub-plan uses the session's time zone
-- expect: 0,0,workers
SET skein_local_workers = 3;
SET TimeZone = 'Pacific/Kiritimati';
CREATE TEMP TABLE s AS SELECT hour(to_timestamp(id * 3600)) AS h, count(*), min(strftime(to_timestamp(id * 3600), '%Y-%m-%d %H')) FROM iceberg_scan('{DB}/pos_part') GROUP BY ALL;
CREATE TEMP TABLE c AS SELECT hour(to_timestamp(id * 3600)) AS h, count(*), min(strftime(to_timestamp(id * 3600), '%Y-%m-%d %H')) FROM iceberg_cluster('{DB}/pos_part') GROUP BY ALL;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());

-- case: equality deletes are applied by the workers: the row counts the hand-written commits leave behind
-- expect: 1847,1995|workers
SET skein_local_workers = 3;
SELECT (SELECT count(*) FROM iceberg_cluster('{DB}/eq_unpart')), (SELECT count(*) FROM iceberg_cluster('{DB}/eq_part'));
SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts();

-- case: an aggregate whose state cannot be exported is not split: the workers run it whole
-- expect: contains:cascades-aggregating,
-- expect: lacks:cascades-mergingaggregated
SET skein_local_workers = 2;
EXPLAIN SELECT region, reservoir_quantile(amount, 0.5) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
FROM skein_last_cuts();

-- case: a worker error inside a pre-aggregation reaches the client
-- expect: contains:Conversion Error
SET skein_local_workers = 3;
SELECT region, sum(name::INTEGER) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;

-- case: a prepared aggregate with a parameter in the filter
-- expect: contains:|4,1579,2592265|4,1579,2592265|4,499,1122750|workers
SET skein_local_workers = 3;
PREPARE ps AS SELECT count(*), sum(c), sum(s) FROM (SELECT region, count(*) AS c, sum(id) AS s FROM iceberg_scan('{DB}/pos_part') WHERE id > ? GROUP BY region);
PREPARE pc AS SELECT count(*), sum(c), sum(s) FROM (SELECT region, count(*) AS c, sum(id) AS s FROM iceberg_cluster('{DB}/pos_part') WHERE id > ? GROUP BY region);
EXECUTE ps(700);
EXECUTE pc(700);
EXECUTE pc(2000);
SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts();

-- case: a parameter in LIMIT
-- expect: contains:|7|7
SET skein_local_workers = 3;
PREPARE pc AS SELECT count(*) FROM (SELECT id FROM iceberg_cluster('{DB}/pos_part') ORDER BY id LIMIT ?);
PREPARE pl AS SELECT count(*) FROM (SELECT id FROM iceberg_cluster('{DB}/pos_part') LIMIT ?);
EXECUTE pc(7);
EXECUTE pl(7);

-- case: now() and other values of the initiator's query reach the workers as constants: every worker returns the same value, the one this statement sees
-- expect: 1,true,1,true,workers
SET skein_local_workers = 3;
SET disabled_optimizers = 'expression_rewriter';
SELECT count(DISTINCT n), bool_and(n = now()), count(DISTINCT t), bool_and(t = txid_current()), (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts()) FROM (SELECT now() + INTERVAL (id % 1) SECOND AS n, txid_current() + (id % 1) AS t FROM iceberg_cluster('{DB}/pos_part') WHERE id % 2 = 0);

-- case: the same with the optimizer's own constant folding
-- expect: 1,true,workers
SET skein_local_workers = 3;
SELECT count(DISTINCT n), bool_and(n = now()), (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts()) FROM (SELECT now() + INTERVAL (id % 1) SECOND AS n FROM iceberg_cluster('{DB}/pos_part') WHERE id % 2 = 0);

-- case: skein_last_cuts() names the function that keeps an operator on the initiator
-- expect: contains:cascades-initiator,in_search_path is evaluated on the initiator
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT region, count(*) FILTER (in_search_path('memory', name)) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
FROM skein_last_cuts();

-- case: a volatile function above a scan: the statement runs on this node
-- expect: 0
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT id, random() FROM iceberg_cluster('{DB}/pos_part') WHERE id < 100;
SELECT count(*) FILTER (kind = 'cascades-stage') FROM skein_last_cuts();

-- case: a plan that cannot be serialized: the statement runs on this node
-- expect: contains:skein_dev_unshippable cannot be serialized; the statement runs on this node
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT region, sum(u) FROM (SELECT region, skein_dev_unshippable(id) AS u FROM iceberg_cluster('{DB}/pos_part') WHERE id > 10) GROUP BY region;
FROM skein_last_cuts();

-- case: order-dependent constructs are reported
-- expect: order-dependent,first without ORDER BY|order-dependent,arg_max returns any of the rows that tie|order-dependent,LIMIT without ORDER BY|true
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT region, first(id), arg_max(name, id) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region LIMIT 3;
SELECT kind, detail FROM skein_last_cuts() WHERE kind = 'order-dependent';
SELECT count(*) FILTER (kind = 'cascades-stage') > 0 FROM skein_last_cuts();

-- case: order-dependent constructs: collated GROUP BY, DISTINCT ON, window functions without ORDER BY
-- expect: the value shown for a group of a collated GROUP BY is any value of the group|DISTINCT ON without ORDER BY|row_number over a window without ORDER BY|lag over a window without ORDER BY|window aggregate with a ROWS frame and no ORDER BY
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT name COLLATE NOCASE AS n, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY ALL;
SELECT detail FROM skein_last_cuts() WHERE kind = 'order-dependent';
CREATE OR REPLACE TEMP TABLE x AS SELECT DISTINCT ON (region) region, id FROM iceberg_cluster('{DB}/pos_part');
SELECT detail FROM skein_last_cuts() WHERE kind = 'order-dependent';
CREATE OR REPLACE TEMP TABLE x AS SELECT id, row_number() OVER (), lag(id) OVER (PARTITION BY region), sum(id) OVER (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM iceberg_cluster('{DB}/pos_part');
SELECT detail FROM skein_last_cuts() WHERE kind = 'order-dependent';

-- case: what has a defined result is not reported: ordered aggregates, top-n, DISTINCT ON with ORDER BY, ordered windows, LIMIT 0, constructs that never see distributed rows
-- expect: 0|0|0|0|0
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT region, first(id ORDER BY id), last(name ORDER BY id), list(name ORDER BY id), string_agg(name, ',' ORDER BY id), count(*), min(id) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region ORDER BY region LIMIT 3;
SELECT count(*) FROM skein_last_cuts() WHERE kind = 'order-dependent';
CREATE OR REPLACE TEMP TABLE x AS SELECT DISTINCT ON (region) region, id FROM iceberg_cluster('{DB}/pos_part') ORDER BY region, id;
SELECT count(*) FROM skein_last_cuts() WHERE kind = 'order-dependent';
CREATE OR REPLACE TEMP TABLE x AS SELECT id, row_number() OVER (ORDER BY id), sum(id) OVER (PARTITION BY region), rank() OVER () FROM iceberg_cluster('{DB}/pos_part');
SELECT count(*) FROM skein_last_cuts() WHERE kind = 'order-dependent';
CREATE OR REPLACE TEMP TABLE x AS SELECT * FROM iceberg_cluster('{DB}/pos_part') LIMIT 0;
SELECT count(*) FROM skein_last_cuts() WHERE kind = 'order-dependent';
CREATE OR REPLACE TEMP TABLE x AS SELECT * FROM (SELECT first(range) FROM range(10)) a, (SELECT range FROM range(10) LIMIT 3) b, (SELECT count(*) FROM iceberg_cluster('{DB}/pos_part')) c;
SELECT count(*) FROM skein_last_cuts() WHERE kind = 'order-dependent';

-- case: an aggregate the optimizer moves behind a CTE is still found
-- expect: arg_max returns any of the rows that tie|string_agg without ORDER BY
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT region, arg_max(name, id), mode(region), string_agg(name, ',') FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT detail FROM skein_last_cuts() WHERE kind = 'order-dependent';

-- case: the first of a scalar subquery, or of any first(x) guarded by count(*) > 1 THEN error, sees at most one row and is not reported
-- expect: 0|0|0
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT r.id, (SELECT name FROM iceberg_cluster('{DB}/pos_part') WHERE id = 5) FROM range(3) r(id);
SELECT count(*) FROM skein_last_cuts() WHERE kind = 'order-dependent';
-- The optimizer turns the repeated subquery into a CTE, which separates the aggregate from its guard
CREATE OR REPLACE TEMP TABLE x AS SELECT r.id FROM range(3) r(id) WHERE r.id < (SELECT region FROM iceberg_cluster('{DB}/pos_part') WHERE id = 5) OR r.id > (SELECT region FROM iceberg_cluster('{DB}/pos_part') WHERE id = 5);
SELECT count(*) FROM skein_last_cuts() WHERE kind = 'order-dependent';
CREATE OR REPLACE TEMP TABLE x AS SELECT CASE WHEN count(*) > 1 THEN error('many') ELSE first(name) END FROM iceberg_cluster('{DB}/pos_part') WHERE id = 5;
SELECT count(*) FROM skein_last_cuts() WHERE kind = 'order-dependent';

-- case: a first that can see several rows is still reported: scalar subqueries that return any row, first read outside the guard, a FILTER, another bound
-- expect: first without ORDER BY|first without ORDER BY|first without ORDER BY|first without ORDER BY|first without ORDER BY
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT first(name), count(*) FROM iceberg_cluster('{DB}/pos_part') WHERE id = 5;
SELECT detail FROM skein_last_cuts() WHERE kind = 'order-dependent';
CREATE OR REPLACE TEMP TABLE x AS SELECT CASE WHEN count(*) > 1 THEN error('many') ELSE first(name) END, first(name) || 'a' FROM iceberg_cluster('{DB}/pos_part') WHERE id = 5;
SELECT detail FROM skein_last_cuts() WHERE kind = 'order-dependent';
CREATE OR REPLACE TEMP TABLE x AS SELECT CASE WHEN count(*) > 1 THEN error('many') ELSE first(name) FILTER (WHERE id > 0) END FROM iceberg_cluster('{DB}/pos_part') WHERE id = 5;
SELECT detail FROM skein_last_cuts() WHERE kind = 'order-dependent';
CREATE OR REPLACE TEMP TABLE x AS SELECT CASE WHEN count(*) > 2 THEN error('many') ELSE first(name) END FROM iceberg_cluster('{DB}/pos_part') WHERE id < 3;
SELECT detail FROM skein_last_cuts() WHERE kind = 'order-dependent';
SET scalar_subquery_error_on_multiple_rows = false;
CREATE OR REPLACE TEMP TABLE x AS SELECT r.id, (SELECT name FROM iceberg_cluster('{DB}/pos_part') WHERE id = 5) FROM range(3) r(id);
SELECT detail FROM skein_last_cuts() WHERE kind = 'order-dependent';

-- case: skein_order_dependent = local does not keep a scalar subquery on this node
-- expect: 3|3
SET skein_local_workers = 3;
SET skein_order_dependent = 'local';
CREATE TEMP TABLE l AS SELECT r.id, (SELECT name FROM iceberg_cluster('{DB}/pos_part') WHERE id = 5) AS name FROM range(3) r(id);
SELECT count(*) FROM l;
SELECT count(DISTINCT node_id) FROM skein_last_scans() WHERE error IS NULL;

-- case: skein_order_dependent = local keeps a statement with such a construct on this node, and only such a statement
-- expect: 4|order-dependent,first without ORDER BY|no-cut,skein_order_dependent = local: the statement runs on this node|0|4|3|true
SET skein_local_workers = 3;
SET skein_order_dependent = 'local';
CREATE TEMP TABLE l AS SELECT region, first(id) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT count(*) FROM l;
FROM skein_last_cuts();
SELECT count(*) FROM skein_last_scans();
CREATE TEMP TABLE d AS SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT count(*) FROM d;
SELECT count(DISTINCT node_id) FROM skein_last_scans() WHERE error IS NULL;
SELECT count(*) FILTER (kind = 'cascades-stage') > 0 FROM skein_last_cuts();

-- case: the runtime filters of a join are taken anew on every execution of a prepared statement
-- expect: 16|16,1|100|100,1|100
SET skein_local_workers = 3;
CREATE TEMP TABLE keys AS SELECT range AS id FROM range(100, 140);
PREPARE q AS SELECT count(*) FROM iceberg_cluster('{DB}/pos_part') t JOIN keys USING (id);
EXECUTE q;
SELECT sum(rows), max(runtime_filters) FROM skein_last_scans();
DELETE FROM keys;
INSERT INTO keys SELECT range FROM range(2000, 2100);
EXECUTE q;
SELECT sum(rows), max(runtime_filters) FROM skein_last_scans();
SELECT count(*) FROM iceberg_scan('{DB}/pos_part') t JOIN keys USING (id);

-- case: time travel: a prepared statement reads the snapshot each execution names
-- expect: 1000|1000|900|900|true
SET skein_local_workers = 3;
SET VARIABLE first = (SELECT snapshot_id FROM iceberg_snapshots('{DB}/pos_part') ORDER BY sequence_number LIMIT 1);
SET VARIABLE second = (SELECT snapshot_id FROM iceberg_snapshots('{DB}/pos_part') ORDER BY sequence_number LIMIT 1 OFFSET 1);
PREPARE c AS SELECT count(id) FROM iceberg_cluster('{DB}/pos_part', snapshot_from_id = $1);
PREPARE s AS SELECT count(*) FROM iceberg_scan('{DB}/pos_part', snapshot_from_id = $1);
EXECUTE c(getvariable('first'));
EXECUTE s(getvariable('first'));
EXECUTE c(getvariable('second'));
EXECUTE s(getvariable('second'));
SELECT count(*) FILTER (splits > 0) > 0 FROM skein_last_scans();

-- case: count(*) answered from the manifests, as a prepared statement and next to a distributed statement
-- expect: 200|200|0|4|true
SET skein_local_workers = 3;
PREPARE p AS SELECT count(*) FROM iceberg_cluster('{DB}/stats_full');
EXECUTE p;
EXECUTE p;
SELECT count(*) FROM skein_last_scans();
CREATE TEMP TABLE d AS SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT count(*) FROM d;
SELECT count(*) FILTER (kind = 'cascades-stage') > 0 FROM skein_last_cuts();

-- case: skein_fallback = local: a statement of which workers could only scan runs on this node
-- expect: 0,0,0|no-cut,skein_fallback = local: workers would only scan; the statement runs on this node
SET skein_local_workers = 3;
SET skein_fallback = 'local';
CREATE TEMP TABLE s AS SELECT id, name FROM iceberg_scan('{DB}/pos_part') WHERE id < 500;
CREATE TEMP TABLE c AS SELECT id, name FROM iceberg_cluster('{DB}/pos_part') WHERE id < 500;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM skein_last_scans());
FROM skein_last_cuts();

-- case: skein_fallback = local: an aggregate whose state cannot be exported is work for the workers, which run it whole
-- expect: true|workers
SET skein_local_workers = 3;
SET skein_fallback = 'local';
CREATE TEMP TABLE c AS SELECT region, reservoir_quantile(amount, 0.5) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT count(*) > 0 FROM skein_last_scans();
SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts();

-- case: skein_fallback = local: a statement with a scan the workers would only scan and one they aggregate is distributed
-- expect: 0,0,true|workers
SET skein_local_workers = 3;
SET skein_fallback = 'local';
CREATE TEMP TABLE s AS SELECT a.region, a.c, b.id FROM (SELECT region, count(*) AS c FROM iceberg_scan('{DB}/pos_part') GROUP BY region) a JOIN (SELECT id, region FROM iceberg_scan('{DB}/pos_part') WHERE id < 20) b USING (region);
CREATE TEMP TABLE c AS SELECT a.region, a.c, b.id FROM (SELECT region, count(*) AS c FROM iceberg_cluster('{DB}/pos_part') GROUP BY region) a JOIN (SELECT id, region FROM iceberg_cluster('{DB}/pos_part') WHERE id < 20) b USING (region);
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) > 0 FROM skein_last_scans());
SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts();

-- case: skein_fallback = local: statements whose every scan is below an aggregate, DISTINCT, top-n or LIMIT that workers run are distributed
-- expect: workers,2|workers,1|workers,1|workers,1|workers,1
SET skein_local_workers = 3;
SET skein_fallback = 'local';
CREATE TEMP TABLE c1 AS SELECT sum(id) FROM iceberg_cluster('{DB}/pos_part') UNION ALL SELECT count(*) FROM iceberg_cluster('{DB}/pos_part') WHERE region = 1;
SELECT (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts()), (SELECT count(DISTINCT scan_id) FROM skein_last_scans() WHERE error IS NULL);
CREATE TEMP TABLE c2 AS SELECT id FROM iceberg_cluster('{DB}/pos_part') ORDER BY id LIMIT 5;
SELECT (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts()), (SELECT count(DISTINCT scan_id) FROM skein_last_scans() WHERE error IS NULL);
CREATE TEMP TABLE c3 AS SELECT DISTINCT region FROM iceberg_cluster('{DB}/pos_part');
SELECT (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts()), (SELECT count(DISTINCT scan_id) FROM skein_last_scans() WHERE error IS NULL);
CREATE TEMP TABLE c4 AS SELECT * FROM iceberg_cluster('{DB}/pos_part') LIMIT 7;
SELECT (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts()), (SELECT count(DISTINCT scan_id) FROM skein_last_scans() WHERE error IS NULL);
CREATE TEMP TABLE c5 AS SELECT c, count(*) FROM (SELECT id % 100 AS k, count(*) AS c FROM iceberg_cluster('{DB}/pos_part') GROUP BY ALL) GROUP BY c;
SELECT (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts()), (SELECT count(DISTINCT scan_id) FROM skein_last_scans() WHERE error IS NULL);

-- case: skein_fallback = local decides per statement, also for the executions of a prepared statement
-- expect: contains:|4|2|true|4|workers,3|no-cut
SET skein_local_workers = 3;
SET skein_fallback = 'local';
PREPARE rows AS SELECT max(rn) FROM (SELECT row_number() OVER (ORDER BY id) AS rn FROM iceberg_cluster('{DB}/pos_part') WHERE id < $1);
EXECUTE rows(5);
EXECUTE rows(3);
SELECT count(*) FILTER (kind = 'cascades-stage') > 0 FROM skein_last_cuts();
CREATE TEMP TABLE d AS SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT count(*) FROM d;
SELECT (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts()), (SELECT count(DISTINCT node_id) FROM skein_last_scans() WHERE error IS NULL);
CREATE TEMP TABLE l AS SELECT id FROM iceberg_cluster('{DB}/pos_part') WHERE id < 10;
SELECT kind FROM skein_last_cuts();

-- case: skein_fallback = local: a plan that cannot be copied stays here, with the reason
-- expect: contains:no-cut,the plan cannot be copied: skein_dev_unshippable cannot be serialized; the statement runs on this node|0
SET skein_local_workers = 2;
SET skein_fallback = 'local';
CREATE TEMP TABLE x AS SELECT region, sum(u) FROM (SELECT region, skein_dev_unshippable(id) AS u FROM iceberg_cluster('{DB}/pos_part') WHERE id > 10) GROUP BY region;
FROM skein_last_cuts();
SELECT count(*) FROM skein_last_scans();

-- case: execution report: an aggregate the workers run returns a few rows of what the files hold
-- expect: cascades,3,20,2522,true,true,true|true,true
SET skein_local_workers = 3;
-- (the table has a partition per region: by its partitions the workers would return the groups finished)
SET skein_iceberg_bucket_distribution = false;
CREATE TEMP TABLE c AS SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT mode, nodes, splits, split_rows, returned_rows <= 12, returned_ratio < 0.01, skipped_nodes IS NULL AND reason IS NULL FROM skein_last_report();
SELECT planning_us > 0 AND startup_us >= 0 AND first_rows_us >= startup_us AND total_us >= first_rows_us, table_location LIKE '%pos_part' AND worker_plan LIKE '%EXPORT_STATE%' FROM skein_last_report();

-- case: execution report: an aggregate whose state cannot be exported is run whole by the workers, which return its groups
-- expect: cascades,NULL,3,20,2522,4,false,true
SET skein_local_workers = 3;
CREATE TEMP TABLE c AS SELECT region, reservoir_quantile(amount, 0.5) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT mode, reason, nodes, splits, split_rows, returned_rows, returned_ratio BETWEEN 0.8 AND 0.9, returned_bytes > 0 FROM skein_last_report();

-- case: execution report: files pruned on the initiator are not part of what is scanned
-- expect: cascades,5,632,548,true
SET skein_local_workers = 3;
CREATE TEMP TABLE c AS SELECT * FROM iceberg_cluster('{DB}/pos_part') WHERE region = 1;
SELECT mode, splits, split_rows, returned_rows, split_bytes < (SELECT sum(file_size_in_bytes) FROM iceberg_scan_plan('{DB}/pos_part')) FROM skein_last_report();

-- case: execution report: a row per scan of the statement, and what each node did adds up to it
-- expect: 1,cascades|true
SET skein_local_workers = 2;
CREATE TEMP TABLE c AS SELECT a.region, a.c, b.id FROM (SELECT region, count(*) AS c FROM iceberg_cluster('{DB}/pos_part') GROUP BY region) a JOIN (SELECT id, region FROM iceberg_cluster('{DB}/dv_v3') WHERE id < 20) b USING (region);
SELECT count(*), string_agg(mode, '+' ORDER BY mode) FROM skein_last_report();
SELECT bool_and((r.nodes, r.splits, r.returned_rows, r.returned_bytes) = (n.nodes, n.splits, n.rows, n.bytes)) FROM skein_last_report() r JOIN (SELECT scan_id, count(DISTINCT node_id) AS nodes, sum(splits)::BIGINT AS splits, sum(rows)::BIGINT AS rows, sum(bytes)::BIGINT AS bytes, min(elapsed_us) AS e FROM skein_last_scans() GROUP BY scan_id) n USING (scan_id);

-- case: execution report: a statement a setting keeps on this node is one row that says so
-- expect: local,skein_fallback = local: workers would only scan; the statement runs on this node,0,true|local,first without ORDER BY; skein_order_dependent = local: the statement runs on this node,0|cascades,3,true
SET skein_local_workers = 3;
CREATE TEMP TABLE d AS SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SET skein_fallback = 'local';
CREATE TEMP TABLE l AS SELECT id FROM iceberg_cluster('{DB}/pos_part') WHERE id < 10;
SELECT mode, reason, nodes, scan_id IS NULL AND splits IS NULL AND total_us IS NULL AND planning_us >= 0 FROM skein_last_report();
RESET skein_fallback;
SET skein_order_dependent = 'local';
CREATE TEMP TABLE o AS SELECT region, first(id) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT mode, (SELECT string_agg(detail, '; ') FROM skein_last_cuts()), nodes FROM skein_last_report();
CREATE TEMP TABLE d2 AS SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT mode, nodes, reason IS NULL FROM skein_last_report();

-- case: a table read on this node is a warning in the log, unless a setting asked for that
-- expect: contains:|0|WARNING,true|0
SET skein_local_workers = 3;
CALL enable_logging(level = 'warning', storage = 'memory');
SET skein_fallback = 'local';
CREATE TEMP TABLE l AS SELECT id FROM iceberg_cluster('{DB}/pos_part') WHERE id < 10;
SELECT count(*) FROM duckdb_logs WHERE message LIKE 'skein:%';
RESET skein_fallback;
CREATE TEMP TABLE o AS SELECT id, n FROM iceberg_cluster('{DB}/pos_part') WITH ORDINALITY AS t(id, region, name, amount, n) WHERE id < 10;
SELECT log_level, message LIKE 'skein: %pos_part is read on this node: the planner found nothing of the statement that workers can run' FROM duckdb_logs WHERE message LIKE 'skein:%';
CALL truncate_duckdb_logs();
CREATE TEMP TABLE d AS SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
CREATE TEMP TABLE s AS SELECT region, count(*) FROM iceberg_scan('{DB}/pos_part') GROUP BY region;
SELECT count(*) FROM duckdb_logs WHERE message LIKE 'skein:%';

-- case: skein_require_distributed: a statement workers run passes, what would be read here fails with the reason
-- expect: contains:pos_part would be read on this node: skein_fallback = local: workers would only scan; the statement runs on this node
SET skein_local_workers = 3;
SET skein_require_distributed = true;
CREATE TEMP TABLE d AS SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SET skein_fallback = 'local';
SELECT id FROM iceberg_cluster('{DB}/pos_part') WHERE id < 10;

-- case: skein_require_distributed: iceberg_scan is a read on this node
-- expect: contains:pos_part') would be read on this node: the planner found nothing of the statement that workers can run
SET skein_local_workers = 3;
SET skein_require_distributed = true;
SELECT sum(id) FROM iceberg_scan('{DB}/pos_part');

-- case: skein_require_distributed: a session without workers
-- expect: contains:pos_part would be read on this node: the session has no workers (skein_cluster_nodes, skein_local_workers)
SET skein_require_distributed = true;
SELECT 1;
SELECT sum(id) FROM iceberg_cluster('{DB}/pos_part');

-- case: files: iceberg_scan('<location>') is distributed like iceberg_cluster('<location>')
-- expect: 0,0|file-scan,true|cascades|true
SET skein_local_workers = 3;
CREATE TEMP TABLE s AS SELECT region, count(*) AS n, sum(amount) AS a FROM iceberg_scan('{DB}/pos_part') WHERE id > 10 GROUP BY region;
SET skein_distribute_files = true;
CREATE TEMP TABLE c AS SELECT region, count(*) AS n, sum(amount) AS a FROM iceberg_scan('{DB}/pos_part') WHERE id > 10 GROUP BY region;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s));
SELECT kind, detail LIKE 'iceberg\_scan(''%pos\_part'')' ESCAPE '\' FROM skein_last_cuts() WHERE kind LIKE '%file-scan';
SELECT mode FROM skein_last_report();
SELECT count(*) > 0 FROM skein_last_scans() WHERE error IS NULL;

-- case: files: without the setting iceberg_scan('<location>') is read on this node
-- expect: 0|0
SET skein_local_workers = 3;
SET skein_distribute_files = false;
CREATE TEMP TABLE c AS SELECT region, count(*) AS n FROM iceberg_scan('{DB}/pos_part') GROUP BY region;
SELECT count(*) FROM skein_last_scans();
SELECT count(*) FROM skein_last_cuts();

-- case: files: a join of two iceberg_scan('<location>') and an aggregate above it
-- expect: 0,0|2
SET skein_local_workers = 2;
CREATE TEMP TABLE s AS SELECT b.region, count(*) AS n, sum(b.amount) AS a FROM iceberg_scan('{DB}/pos_part') a JOIN iceberg_scan('{DB}/dv_v3') b ON a.id = b.id GROUP BY b.region;
SET skein_distribute_files = true;
CREATE TEMP TABLE c AS SELECT b.region, count(*) AS n, sum(b.amount) AS a FROM iceberg_scan('{DB}/pos_part') a JOIN iceberg_scan('{DB}/dv_v3') b ON a.id = b.id GROUP BY b.region;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s));
SELECT count(*) FROM skein_last_cuts() WHERE kind = 'file-scan';

-- case: files: the snapshot options of iceberg_scan go to the workers
-- expect: true|true|file-scan
SET skein_local_workers = 2;
SET VARIABLE first_snapshot = (SELECT snapshot_id FROM iceberg_snapshots('{DB}/pos_part') ORDER BY sequence_number LIMIT 1);
SET VARIABLE old_rows = (SELECT count(*) FROM iceberg_scan('{DB}/pos_part', snapshot_from_id = getvariable('first_snapshot')));
SET skein_distribute_files = true;
SELECT getvariable('old_rows') <> (SELECT count(*) FROM iceberg_scan('{DB}/pos_part') WHERE id IS NOT NULL OR id IS NULL);
SELECT count(*) = getvariable('old_rows') FROM iceberg_scan('{DB}/pos_part', snapshot_from_id = getvariable('first_snapshot')) WHERE id IS NOT NULL OR id IS NULL;
SELECT kind FROM skein_last_cuts() WHERE kind LIKE '%file-scan';

-- case: files: a scan that reads a virtual column stays on this node, with the reason and a warning
-- expect: contains:|0,0|no-file-scan,true|0|WARNING
SET skein_local_workers = 2;
CREATE TEMP TABLE s AS SELECT parse_filename(filename) AS f, count(*) AS n FROM iceberg_scan('{DB}/pos_part') GROUP BY ALL;
SET skein_distribute_files = true;
CALL enable_logging(level = 'warning', storage = 'memory');
CREATE TEMP TABLE c AS SELECT parse_filename(filename) AS f, count(*) AS n FROM iceberg_scan('{DB}/pos_part') GROUP BY ALL;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s));
SELECT kind, detail LIKE '%the statement reads a virtual column%' FROM skein_last_cuts();
SELECT count(*) FROM skein_last_scans();
SELECT log_level FROM duckdb_logs WHERE message LIKE 'skein: iceberg\_scan(%pos\_part'') is read on this node: %virtual column%' ESCAPE '\';

-- case: files: an option workers do not read with keeps the scan on this node
-- expect: contains:|true|no-file-scan,true
SET skein_local_workers = 2;
SET skein_distribute_files = true;
SELECT count(*) > 0 FROM iceberg_scan('{DB}/pos_part', hive_partitioning = false);
SELECT kind, detail LIKE '%workers do not read with the option hive_partitioning' FROM skein_last_cuts();

-- case: execution report: it is of the last statement, also after one that failed
-- expect: contains:|cascades,3|cascades,3,2522
SET skein_local_workers = 3;
SELECT count(*) FROM iceberg_cluster('{DB}/pos_part') WHERE CASE WHEN id % 100 = 0 THEN error('boom') ELSE id > 0 END;
SELECT mode, nodes FROM skein_last_report();
CREATE TEMP TABLE c AS SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT mode, nodes, split_rows FROM skein_last_report();

-- case: session objects: a join with a temporary table
-- expect: 0,0,workers
SET skein_local_workers = 3;
CREATE TEMP TABLE t AS SELECT range AS id, 'k' || range AS k FROM range(0, 3000, 7);
CREATE TEMP TABLE c AS SELECT p.region, t.k, p.amount FROM iceberg_cluster('{DB}/pos_part') p JOIN t USING (id) WHERE p.id IN (SELECT id FROM t WHERE id % 2 = 0);
SET VARIABLE cuts = (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());
CREATE TEMP TABLE s AS SELECT p.region, t.k, p.amount FROM iceberg_scan('{DB}/pos_part') p JOIN t USING (id) WHERE p.id IN (SELECT id FROM t WHERE id % 2 = 0);
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), getvariable('cuts');

-- case: session objects: a table of another database of the session
-- expect: 0,0,workers
SET skein_local_workers = 3;
ATTACH ':memory:' AS other;
CREATE TABLE other.dim AS SELECT range AS region, 'r' || range AS label FROM range(4);
CREATE TEMP TABLE c AS SELECT d.label, count(*) AS n FROM iceberg_cluster('{DB}/pos_part') p JOIN other.dim d USING (region) GROUP BY 1;
SET VARIABLE cuts = (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());
CREATE TEMP TABLE s AS SELECT d.label, count(*) AS n FROM iceberg_scan('{DB}/pos_part') p JOIN other.dim d USING (region) GROUP BY 1;
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), getvariable('cuts');

-- case: session objects: macros are expanded before the statement is planned
-- expect: 0,0,workers|true,workers
SET skein_local_workers = 3;
CREATE MACRO plus1(x) AS x + 1;
CREATE MACRO below(lim) AS TABLE SELECT id, region FROM iceberg_cluster('{DB}/pos_part') WHERE id < lim;
CREATE TEMP TABLE c AS SELECT region, sum(plus1(id)) AS q FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SET VARIABLE cuts = (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());
CREATE TEMP TABLE s AS SELECT region, sum(id + 1) AS q FROM iceberg_scan('{DB}/pos_part') GROUP BY region;
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), getvariable('cuts');
CREATE TEMP TABLE m AS SELECT count(*) AS n FROM below(100);
SELECT (SELECT n FROM m) = (SELECT count(*) FROM iceberg_scan('{DB}/pos_part') WHERE id < 100), (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());

-- case: session objects: a type of the session travels with the plans of the stages
-- expect: 0,0,workers
SET skein_local_workers = 3;
CREATE TYPE small_region AS ENUM ('0', '1', '2');
CREATE TEMP TABLE c AS SELECT try_cast(region::VARCHAR AS small_region) AS r, count(*) AS n FROM iceberg_cluster('{DB}/pos_part') GROUP BY 1;
SET VARIABLE cuts = (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());
CREATE TEMP TABLE s AS SELECT try_cast(region::VARCHAR AS small_region) AS r, count(*) AS n FROM iceberg_scan('{DB}/pos_part') GROUP BY 1;
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), getvariable('cuts');

-- case: session objects: variables and settings of the session
-- expect: 0,0,workers|true,workers
SET skein_local_workers = 3;
SET VARIABLE lim = 500;
CREATE TEMP TABLE c AS SELECT region, count(*) AS n FROM iceberg_cluster('{DB}/pos_part') WHERE id < getvariable('lim') GROUP BY region;
SET VARIABLE cuts = (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());
CREATE TEMP TABLE s AS SELECT region, count(*) AS n FROM iceberg_scan('{DB}/pos_part') WHERE id < 500 GROUP BY region;
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), getvariable('cuts');
SET default_null_order = 'nulls_first';
SET default_order = 'desc';
CREATE TEMP TABLE o AS SELECT id FROM (SELECT CASE WHEN id % 3 = 0 THEN NULL ELSE id END AS k, id FROM iceberg_cluster('{DB}/pos_part')) ORDER BY k, id LIMIT 5;
SET VARIABLE cuts = (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());
SELECT (SELECT list(id ORDER BY id) FROM o) = (SELECT list(id ORDER BY id) FROM (SELECT id FROM (SELECT CASE WHEN id % 3 = 0 THEN NULL ELSE id END AS k, id FROM iceberg_scan('{DB}/pos_part')) ORDER BY k, id LIMIT 5)), getvariable('cuts');

-- case: session objects: a sequence is read here, the workers scan
-- expect: contains:true,workers
SET skein_local_workers = 3;
CREATE SEQUENCE seq;
CREATE TEMP TABLE c AS SELECT count(DISTINCT nextval('seq')) AS n FROM iceberg_cluster('{DB}/pos_part');
SELECT (SELECT n FROM c) = (SELECT count(*) FROM iceberg_scan('{DB}/pos_part')), (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());

-- case: session objects: a function a client registered is evaluated here, and the plan says why
-- expect: contains:0,0,workers,true|true,true|workers
SET skein_local_workers = 3;
SET skein_test_session_function = true;
CREATE TEMP TABLE c AS SELECT region, sum(skein_test_session_udf(id)) AS q FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SET VARIABLE cuts = (SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts());
SET VARIABLE why = (SELECT detail FROM skein_last_cuts() WHERE kind = 'cascades-initiator');
CREATE TEMP TABLE s AS SELECT region, sum(id + 1) AS q FROM iceberg_scan('{DB}/pos_part') GROUP BY region;
SELECT (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), getvariable('cuts'), getvariable('why') = 'skein_test_session_udf (a function registered in this session, which workers do not have) is evaluated on the initiator';
CREATE TEMP TABLE f AS SELECT count(*) AS n FROM iceberg_cluster('{DB}/pos_part') WHERE skein_test_session_udf(id) < 100;
SELECT (SELECT n FROM f) = (SELECT count(*) FROM iceberg_scan('{DB}/pos_part') WHERE id < 99), (SELECT bool_or(kind = 'cascades-initiator' AND detail LIKE 'skein_test_session_udf (a function registered in this session%') FROM skein_last_cuts());
CREATE TEMP TABLE b AS SELECT region, sum(abs(id)) AS q FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT CASE WHEN count(*) FILTER (kind = 'cascades-stage') > 0 THEN 'workers' ELSE 'here' END FROM skein_last_cuts();

-- case: EXPLAIN names the table and both scans of a join the workers run
-- expect: contains:SKEIN_SPLIT_SCAN #2
SET skein_local_workers = 3;
EXPLAIN SELECT a.id, b.id FROM iceberg_cluster('{DB}/pos_part') a JOIN iceberg_cluster('{DB}/eq_part') b USING (id) ORDER BY 1 LIMIT 3;

-- case: EXPLAIN ANALYZE counts the splits of the scan and says what each worker did
-- expect: contains:Splits: 20
-- expect: contains:Per Worker:
SET skein_local_workers = 3;
EXPLAIN ANALYZE SELECT count(*), sum(id) FROM iceberg_cluster('{DB}/pos_part') WHERE id > 5;

-- case: limits: skein_worker_threads reaches the workers and holds a sub-query to that many threads
-- expect: 1|true,true
SET skein_local_workers = 1;
CREATE TEMP TABLE a AS SELECT count(*) AS n FROM iceberg_cluster('{DB}/pos_part') WHERE md5(repeat(id::VARCHAR, 60000)) <> '';
SET VARIABLE unlimited = (SELECT total_us FROM skein_last_report());
SET skein_worker_threads = 1;
SELECT value FROM skein_session_settings() WHERE name = 'skein_worker_threads';
CREATE TEMP TABLE b AS SELECT count(*) AS n FROM iceberg_cluster('{DB}/pos_part') WHERE md5(repeat(id::VARCHAR, 60000)) <> '';
SELECT (SELECT total_us FROM skein_last_report()) > 2 * getvariable('unlimited'), (SELECT n FROM a) = (SELECT n FROM b);

-- case: limits: skein_worker_memory_limit reaches the workers and limits the operators of a sub-query
-- expect: 64MB|true|64000000
SET skein_local_workers = 2;
SET VARIABLE unlimited = (SELECT DISTINCT skein_test_operator_memory_limit() FROM iceberg_cluster('{DB}/pos_part'));
SET skein_worker_memory_limit = '64MB';
SELECT value FROM skein_session_settings() WHERE name = 'skein_worker_memory_limit';
SELECT getvariable('unlimited') > 64000000;
SELECT DISTINCT skein_test_operator_memory_limit() FROM iceberg_cluster('{DB}/pos_part');

-- case: limits: a skein_worker_memory_limit that is no size is refused when it is set
-- expect: contains:Unknown unit for memory
SET skein_worker_memory_limit = '64 parsecs';

-- case: limits: a statement that runs longer than skein_query_timeout_ms fails
-- expect: contains:INTERRUPT Error: skein: the statement ran longer than skein_query_timeout_ms (100 ms); its sub-queries are cancelled
SET skein_local_workers = 2;
SET skein_worker_threads = 1;
SET skein_query_timeout_ms = 100;
SELECT count(*) FROM iceberg_cluster('{DB}/pos_part') WHERE md5(repeat(id::VARCHAR, 60000)) <> '';

-- case: limits: a statement within skein_query_timeout_ms is not touched, whatever ran in the session before
-- expect: true|true
SET skein_local_workers = 2;
SET skein_query_timeout_ms = 400;
SELECT count(*) > 0 FROM iceberg_cluster('{DB}/pos_part');
SELECT count(*) > 0 FROM (SELECT sleep_ms(500)), iceberg_cluster('{DB}/pos_part');

-- case: history: the distributed statements of the process, with what their scans did; other statements are not kept
-- expect: 2|ok,cascades,1,true,true,true,true,true|ok,cascades,1,true,true,true,true,true
SET skein_local_workers = 2;
CREATE TEMP TABLE a AS SELECT region, count(*) AS n FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
CREATE TEMP TABLE b AS SELECT 42 AS not_distributed;
CREATE TEMP TABLE c AS SELECT id FROM iceberg_cluster('{DB}/pos_part') WHERE id % 7 = 0;
SELECT count(*) FROM skein_query_history();
SELECT status, modes, scans, splits > 0, error IS NULL, query LIKE 'CREATE TEMP TABLE % AS SELECT %', elapsed_us > 0 AND started <= now(), read_rows > 0 AND read_bytes > 0 FROM skein_query_history() ORDER BY id;

-- case: history: a statement that failed is kept with its error
-- expect: contains:|error,cascades,true,true
SET skein_local_workers = 2;
CREATE TEMP TABLE c AS SELECT id FROM iceberg_cluster('{DB}/pos_part') WHERE CASE WHEN id > 0 THEN error('boom') ELSE true END;
SELECT status, modes, error LIKE '%boom%', returned_rows = 0 FROM skein_query_history();

-- case: history: skein_query_history_size is how many statements are kept
-- expect: 2,true
SET skein_local_workers = 2;
SET skein_query_history_size = 2;
CREATE TEMP TABLE a AS SELECT count(*) AS n FROM iceberg_cluster('{DB}/pos_part') WHERE id > 1;
CREATE TEMP TABLE b AS SELECT count(*) AS n FROM iceberg_cluster('{DB}/pos_part') WHERE id > 2;
CREATE TEMP TABLE c AS SELECT count(*) AS n FROM iceberg_cluster('{DB}/pos_part') WHERE id > 3;
SELECT count(*), min(query) LIKE '%id > 2%' FROM skein_query_history();

-- case: history: every recorded statement is also a line of JSON in DuckDB's log
-- expect: contains:|ok,cascades,true
SET skein_local_workers = 2;
CALL enable_logging(level = 'info', storage = 'memory');
CREATE TEMP TABLE a AS SELECT count(*) AS n FROM iceberg_cluster('{DB}/pos_part') WHERE id > 1;
CALL disable_logging();
SELECT j->>'status', j->>'modes', (j->>'splits')::BIGINT > 0 FROM (SELECT substr(message, 13)::JSON AS j FROM duckdb_logs WHERE message LIKE 'skein query {%');
