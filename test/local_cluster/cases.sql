-- Each case runs in its own process. Its output, joined into one line with "|", must equal "expect";
-- "expect: contains:<text>" / "expect: lacks:<text>" only look for <text> in it.
-- {DB} is the directory of the lake fixture's tables.

-- case: the plan has a gather in place of the scan
-- expect: contains:SKEIN_GATHER
SET skein_local_workers = 3;
EXPLAIN SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') WHERE id > 10 GROUP BY region;

-- case: the scan itself is no longer in the initiator's plan
-- expect: lacks:ICEBERG_CLUSTER
SET skein_local_workers = 3;
EXPLAIN SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') WHERE id > 10 GROUP BY region;

-- case: without workers the scan stays local
-- expect: lacks:SKEIN_GATHER
EXPLAIN SELECT count(*) FROM iceberg_cluster('{DB}/pos_part');

-- case: join of two distributed scans
-- expect: 0,0,2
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

-- case: join with a local table (the runtime join filter stays on the initiator)
-- expect: 0,0
SET skein_local_workers = 3;
CREATE TEMP TABLE keys AS SELECT range AS id FROM range(100, 140);
CREATE TEMP TABLE s AS SELECT t.* FROM iceberg_scan('{DB}/pos_part') t JOIN keys USING (id);
CREATE TEMP TABLE c AS SELECT t.* FROM iceberg_cluster('{DB}/pos_part') t JOIN keys USING (id);
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s));

-- case: top-n over a distributed scan
-- expect: 0,0
SET skein_local_workers = 3;
CREATE TEMP TABLE s AS SELECT id, amount FROM iceberg_scan('{DB}/part_evo') ORDER BY amount DESC, id LIMIT 20;
CREATE TEMP TABLE c AS SELECT id, amount FROM iceberg_cluster('{DB}/part_evo') ORDER BY amount DESC, id LIMIT 20;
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

-- case: a filter that matches nothing
-- expect: 0
SET skein_local_workers = 3;
SELECT count(*) FROM iceberg_cluster('{DB}/pos_part') WHERE id < -1;

-- case: an error on a worker fails the query
-- expect: contains:boom
SET skein_local_workers = 3;
SELECT count(*) FROM iceberg_cluster('{DB}/pos_part') WHERE CASE WHEN id % 100 = 0 THEN error('boom') ELSE id > 0 END;

-- case: the session keeps working after a failed distributed query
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

-- case: a prepared statement without parameters is distributed on every execution
-- expect: true|true|3
SET skein_local_workers = 3;
SET VARIABLE n = (SELECT count(*) FROM iceberg_scan('{DB}/pos_part') WHERE id < 300);
PREPARE q AS SELECT count(*) = getvariable('n') FROM iceberg_cluster('{DB}/pos_part') WHERE id < 300;
EXECUTE q;
EXECUTE q;
SELECT count(*) FROM skein_last_scans();

-- case: time travel options reach the split source
-- expect: 0,0
SET skein_local_workers = 3;
SET VARIABLE snap = (SELECT min(snapshot_id) FROM iceberg_snapshots('{DB}/pos_part'));
CREATE TEMP TABLE s AS FROM iceberg_scan('{DB}/pos_part', snapshot_from_id = getvariable('snap'));
CREATE TEMP TABLE c AS FROM iceberg_cluster('{DB}/pos_part', snapshot_from_id = getvariable('snap'));
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s));

-- case: more workers than splits
-- expect: 0,0
SET skein_local_workers = 16;
CREATE TEMP TABLE s AS FROM iceberg_scan('{DB}/addfiles_unpart');
CREATE TEMP TABLE c AS FROM iceberg_cluster('{DB}/addfiles_unpart');
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s));

-- case: skein_split_scan and skein_gather cannot be called from SQL
-- expect: contains:skein_split_scan is internal
SELECT * FROM skein_split_scan();

-- (the first() that setting puts above every aggregate is reported as order-dependent; it only ever sees one row)
-- case: debug_verify_aggregate_state_export makes every aggregate export its state; the planner splits those too
-- expect: 0,0,aggregate-exported
SET skein_local_workers = 3;
SET debug_verify_aggregate_state_export = true;
CREATE TEMP TABLE s AS SELECT id % 7 AS g, count(*), sum(id), min(name), avg(amount) FROM iceberg_scan('{DB}/pos_part') GROUP BY ALL;
CREATE TEMP TABLE c AS SELECT id % 7 AS g, count(*), sum(id), min(name), avg(amount) FROM iceberg_cluster('{DB}/pos_part') GROUP BY ALL;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT string_agg(kind, '+') FROM skein_last_cuts() WHERE kind <> 'order-dependent');

-- case: an aggregate that already exports an approximate state is not split either
-- expect: 0,0,no-agg-cut+scan
SET skein_local_workers = 3;
SET debug_verify_aggregate_state_export = true;
CREATE TEMP TABLE s AS SELECT id % 5 AS g, approx_quantile(amount, 0.5) FROM iceberg_scan('{DB}/pos_part') GROUP BY ALL;
CREATE TEMP TABLE c AS SELECT id % 5 AS g, approx_quantile(amount, 0.5) FROM iceberg_cluster('{DB}/pos_part') GROUP BY ALL;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT string_agg(kind, '+') FROM skein_last_cuts() WHERE kind <> 'order-dependent');

-- case: the statistics of a group expression travel with the sub-plan: the worker uses a perfect hash aggregate
-- expect: 0,0,aggregate|aggregate,true|aggregate,false
SET skein_local_workers = 3;
CREATE TEMP TABLE s AS SELECT id % 1000 AS g, count(*), sum(amount) FROM iceberg_scan('{DB}/pos_part') GROUP BY ALL;
CREATE TEMP TABLE c AS SELECT id % 1000 AS g, count(*), sum(amount) FROM iceberg_cluster('{DB}/pos_part') GROUP BY ALL;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT string_agg(kind, '+') FROM skein_last_cuts());
SELECT cut, plan LIKE '%Perfect Hash Group By%' FROM skein_worker_plans('SELECT id % 1000 AS g, count(*), sum(amount) FROM iceberg_cluster(''{DB}/pos_part'') GROUP BY ALL');
SELECT cut, plan LIKE '%Perfect Hash Group By%' FROM skein_worker_plans('SELECT id AS g, count(*) FROM iceberg_cluster(''{DB}/pos_part'') GROUP BY ALL');

-- case: the session's settings reach the workers: an ICU function in the sub-plan uses the session's time zone
-- expect: 0,0,aggregate
SET skein_local_workers = 3;
SET TimeZone = 'Pacific/Kiritimati';
CREATE TEMP TABLE s AS SELECT hour(to_timestamp(id * 3600)) AS h, count(*), min(strftime(to_timestamp(id * 3600), '%Y-%m-%d %H')) FROM iceberg_scan('{DB}/pos_part') GROUP BY ALL;
CREATE TEMP TABLE c AS SELECT hour(to_timestamp(id * 3600)) AS h, count(*), min(strftime(to_timestamp(id * 3600), '%Y-%m-%d %H')) FROM iceberg_cluster('{DB}/pos_part') GROUP BY ALL;
SELECT (SELECT count(*) FROM (FROM s EXCEPT ALL FROM c)), (SELECT count(*) FROM (FROM c EXCEPT ALL FROM s)), (SELECT string_agg(kind, '+') FROM skein_last_cuts());

-- case: equality deletes are applied by the workers: the row counts the hand-written commits leave behind
-- expect: 1847,1995|aggregate
SET skein_local_workers = 3;
SELECT (SELECT count(*) FROM iceberg_cluster('{DB}/eq_unpart')), (SELECT count(*) FROM iceberg_cluster('{DB}/eq_part'));
SELECT string_agg(DISTINCT kind, '+') FROM skein_last_cuts();

-- case: skein_last_cuts() says why an aggregate was not split
-- expect: contains:no-agg-cut,no state type callback: reservoir_quantile
SET skein_local_workers = 2;
EXPLAIN SELECT region, reservoir_quantile(amount, 0.5) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
FROM skein_last_cuts();

-- case: a worker error inside a pre-aggregation reaches the client
-- expect: contains:Conversion Error
SET skein_local_workers = 3;
SELECT region, sum(name::INTEGER) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;

-- case: a prepared aggregate with a parameter in the filter
-- expect: 4,1579,2592265|4,1579,2592265|4,499,1122750|aggregate
SET skein_local_workers = 3;
PREPARE ps AS SELECT count(*), sum(c), sum(s) FROM (SELECT region, count(*) AS c, sum(id) AS s FROM iceberg_scan('{DB}/pos_part') WHERE id > ? GROUP BY region);
PREPARE pc AS SELECT count(*), sum(c), sum(s) FROM (SELECT region, count(*) AS c, sum(id) AS s FROM iceberg_cluster('{DB}/pos_part') WHERE id > ? GROUP BY region);
EXECUTE ps(700);
EXECUTE pc(700);
EXECUTE pc(2000);
SELECT string_agg(kind, '+') FROM skein_last_cuts();

-- case: a parameter in LIMIT
-- expect: 7|7
SET skein_local_workers = 3;
PREPARE pc AS SELECT count(*) FROM (SELECT id FROM iceberg_cluster('{DB}/pos_part') ORDER BY id LIMIT ?);
PREPARE pl AS SELECT count(*) FROM (SELECT id FROM iceberg_cluster('{DB}/pos_part') LIMIT ?);
EXECUTE pc(7);
EXECUTE pl(7);

-- case: now() and other values of the initiator's query reach the workers as constants: every worker returns the same value, the one this statement sees
-- expect: 1,true,1,true,scan
SET skein_local_workers = 3;
SET disabled_optimizers = 'expression_rewriter';
SELECT count(DISTINCT n), bool_and(n = now()), count(DISTINCT t), bool_and(t = txid_current()), (SELECT string_agg(kind, '+') FROM skein_last_cuts()) FROM (SELECT now() + INTERVAL (id % 1) SECOND AS n, txid_current() + (id % 1) AS t FROM iceberg_cluster('{DB}/pos_part') WHERE id % 2 = 0);

-- case: the same with the optimizer's own constant folding
-- expect: 1,true,scan
SET skein_local_workers = 3;
SELECT count(DISTINCT n), bool_and(n = now()), (SELECT string_agg(kind, '+') FROM skein_last_cuts()) FROM (SELECT now() + INTERVAL (id % 1) SECOND AS n FROM iceberg_cluster('{DB}/pos_part') WHERE id % 2 = 0);

-- case: skein_last_cuts() names the function that keeps an operator on the initiator
-- expect: no-agg-cut,in_search_path is evaluated on the initiator|scan,
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT region, count(*) FILTER (in_search_path('memory', name)) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
FROM skein_last_cuts();

-- case: a volatile function above a scan stays on the initiator, the scan below it is distributed
-- expect: no-cut,scan: random gives a new value per row; workers evaluate it only below an aggregate|scan,
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT id, random() FROM iceberg_cluster('{DB}/pos_part') WHERE id < 100;
FROM skein_last_cuts();

-- case: a sub-plan that cannot be serialized is cut again below the operator that cannot
-- expect: no-cut,aggregate: skein_dev_unshippable cannot be serialized|no-cut,scan: skein_dev_unshippable cannot be serialized|scan,
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT region, sum(u) FROM (SELECT region, skein_dev_unshippable(id) AS u FROM iceberg_cluster('{DB}/pos_part') WHERE id > 10) GROUP BY region;
FROM skein_last_cuts();

-- case: order-dependent constructs are reported
-- expect: order-dependent,first without ORDER BY|order-dependent,arg_max returns any of the rows that tie|order-dependent,LIMIT without ORDER BY|aggregate
SET skein_local_workers = 2;
CREATE OR REPLACE TEMP TABLE x AS SELECT region, first(id), arg_max(name, id) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region LIMIT 3;
SELECT kind, detail FROM skein_last_cuts() WHERE kind = 'order-dependent';
SELECT kind FROM skein_last_cuts() WHERE kind <> 'order-dependent';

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

-- case: skein_order_dependent = local keeps a statement with such a construct on this node, and only such a statement
-- expect: 4|order-dependent,first without ORDER BY|no-cut,skein_order_dependent = local: the statement runs on this node|0|4|3|aggregate
SET skein_local_workers = 3;
SET skein_order_dependent = 'local';
CREATE TEMP TABLE l AS SELECT region, first(id) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT count(*) FROM l;
FROM skein_last_cuts();
SELECT count(*) FROM skein_last_scans();
CREATE TEMP TABLE d AS SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT count(*) FROM d;
SELECT count(DISTINCT node_id) FROM skein_last_scans() WHERE error IS NULL;
SELECT kind FROM skein_last_cuts();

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

-- case: iceberg_cluster tells the optimizer how many rows the table has (the snapshot's total, before deletes), so that a join with a small table builds on the small table
-- expect: contains:~2,522 rows
EXPLAIN SELECT * FROM iceberg_cluster('{DB}/pos_part');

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
-- expect: 200|200|0|4|aggregate
SET skein_local_workers = 3;
PREPARE p AS SELECT count(*) FROM iceberg_cluster('{DB}/stats_full');
EXECUTE p;
EXECUTE p;
SELECT count(*) FROM skein_last_scans();
CREATE TEMP TABLE d AS SELECT region, count(*) FROM iceberg_cluster('{DB}/pos_part') GROUP BY region;
SELECT count(*) FROM d;
SELECT kind FROM skein_last_cuts();
