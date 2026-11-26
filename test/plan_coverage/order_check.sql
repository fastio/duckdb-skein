-- Whether the distributed result of a query that ends in ORDER BY has its rows in an order the single-node one
-- allows. run.sh reads it into the session that ran the query, after it set:
--
--   s, c                   temp tables of the single-node and the distributed result, rows in the query's order
--   norm(x)                the macro that turns a value into the VARCHAR the results are compared by
--   VARIABLE order_query   the text of the query
--
-- and it leaves temp table order_check with one row: ordered (whether the query ends in ORDER BY), keys (how many
-- sort keys it has), checked (how many of those the check uses) and out_of_place (rows of either result that are not
-- where the other has them; NULL when the query is not ordered).
--
-- A sort key is checked when it names a column of the result: by position (ORDER BY 2), by being the same
-- expression as an item of the select list, or by an unqualified name of a column of the result. The keys checked
-- are those before the first that is not. Rows with the same values of the checked keys form a group; a result is
-- in order when its groups come in the same order as those of the other, each with the same multiset of rows.
-- Ties within a group may come in any order, and so may the rows a key that is not checked tells apart: the check
-- never fails a result DuckDB itself might return, it only finds fewer errors with fewer keys.

CREATE OR REPLACE TEMP TABLE order_node AS
SELECT CASE
           WHEN NOT coalesce((j ->> '$.error')::BOOLEAN, true) AND json_array_length(j -> '$.statements') = 1
               THEN j -> '$.statements[0].node'
       END AS node
FROM (SELECT json_serialize_sql(getvariable('order_query'))::JSON AS j);

CREATE OR REPLACE TEMP TABLE order_items AS
WITH modifier AS (
	SELECT unnest(json_extract(node, '$.modifiers[*]')) AS m
	FROM order_node
),
orders AS (
	SELECT json_extract(m, '$.orders[*]') AS items
	FROM modifier
	WHERE m ->> '$.type' = 'ORDER_MODIFIER'
	LIMIT 1
)
SELECT i, items[i] -> '$.expression' AS expression
FROM orders, range(1, len(items) + 1) AS t(i);

-- what an expression is regardless of where the query has it and what it is called
CREATE OR REPLACE TEMP MACRO order_shape(e) AS
	regexp_replace(e::VARCHAR, '"(query_location|query_location_length|alias)":(-?[0-9]+|"[^"]*"),?', '', 'g');

CREATE OR REPLACE TEMP TABLE order_columns AS
SELECT row_number() OVER (ORDER BY column_index) AS position, lower(column_name) AS name
FROM duckdb_columns()
WHERE database_name = 'temp' AND schema_name = 'main' AND table_name = 's';

CREATE OR REPLACE TEMP TABLE order_select AS
WITH item AS (
	SELECT unnest(json_extract(node, '$.select_list[*]')) AS e
	FROM order_node
)
SELECT row_number() OVER () AS position, order_shape(e) AS shape, e ->> '$.class' AS class
FROM item;

CREATE OR REPLACE TEMP TABLE order_keys AS
WITH positioned AS (
	SELECT i,
	       CASE
	           WHEN expression ->> '$.class' = 'STAR' THEN -1
	           WHEN expression ->> '$.class' = 'CONSTANT' AND expression ->> '$.literal.kind' = 'INTEGER'
	               THEN TRY_CAST(expression ->> '$.literal.text' AS BIGINT)
	           ELSE coalesce(
	               (SELECT min(position) FROM order_select
	                WHERE shape = order_shape(expression)
	                  AND NOT EXISTS (SELECT 1 FROM order_select WHERE class = 'STAR')
	                HAVING count(*) = 1),
	               (SELECT min(position) FROM order_columns
	                WHERE expression ->> '$.class' = 'COLUMN_REF'
	                  AND json_array_length(expression -> '$.column_names') = 1
	                  AND name = lower(expression ->> '$.column_names[0]')
	                HAVING count(*) = 1))
	       END AS position
	FROM order_items
),
usable AS (
	SELECT i, position,
	       bool_and(position IS NOT NULL AND (position = -1 OR position BETWEEN 1 AND (SELECT count(*) FROM order_columns)))
	           OVER (ORDER BY i) AS usable
	FROM positioned
)
SELECT i, position FROM usable WHERE usable;

-- ORDER BY ALL orders by every column
SET VARIABLE order_positions = (
	SELECT CASE WHEN EXISTS (SELECT 1 FROM order_keys WHERE position = -1)
	            THEN range(1, (SELECT count(*) FROM order_columns) + 1)
	            ELSE (SELECT coalesce(list(position ORDER BY i), []) FROM order_keys) END
);

-- each row as the list of its values, in the order of the result
CREATE OR REPLACE TEMP TABLE order_rows AS
SELECT 's' AS side, order_check_pos AS pos, list_value(*COLUMNS(* EXCLUDE (order_check_pos))) AS r
FROM (SELECT rowid AS order_check_pos, norm(COLUMNS(*)) FROM s)
UNION ALL
SELECT 'c', order_check_pos, list_value(*COLUMNS(* EXCLUDE (order_check_pos)))
FROM (SELECT rowid AS order_check_pos, norm(COLUMNS(*)) FROM c);

-- a row's group: how often the checked keys changed from one row to the next up to it
CREATE OR REPLACE TEMP TABLE order_groups AS
SELECT side, sum(CASE WHEN key IS DISTINCT FROM previous THEN 1 ELSE 0 END) OVER (PARTITION BY side ORDER BY pos) AS grp, r
FROM (
	SELECT side, pos, r, key, lag(key) OVER (PARTITION BY side ORDER BY pos) AS previous
	FROM (SELECT side, pos, r, list_select(r, getvariable('order_positions')) AS key FROM order_rows)
);

CREATE OR REPLACE TEMP TABLE order_check AS
SELECT ordered, keys, checked,
       CASE WHEN ordered THEN
           (SELECT count(*) FROM (SELECT grp, r FROM order_groups WHERE side = 's'
                                  EXCEPT ALL SELECT grp, r FROM order_groups WHERE side = 'c'))
           + (SELECT count(*) FROM (SELECT grp, r FROM order_groups WHERE side = 'c'
                                    EXCEPT ALL SELECT grp, r FROM order_groups WHERE side = 's'))
       END AS out_of_place
FROM (SELECT (SELECT count(*) FROM order_items) > 0 AS ordered,
             (SELECT count(*) FROM order_items) AS keys,
             len(getvariable('order_positions')) AS checked);
