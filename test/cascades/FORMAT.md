# Case files and expected outputs

A case is one search of the Cascades optimizer: `skein_cascades_ingest` writes what the optimizer is given for a
statement, and `skein_cascades_replay` runs the search of it and returns what the optimizer did. It is two JSON
documents:

- The **case file**: what the optimizer is given. The memo right after ingestion with the attributes of every step
  that the rules, the statistics derivation and the cost model read, the cluster size, the cost configuration and
  the settings. Enough to run the same search without a database.
- The **expected output**: what the optimizer did. The tasks it executed, the memo after the search, the chosen plan.

A statement that is planned in several searches (a CTE is planned on its own) gives a case per search.

Conventions:

- A number that the optimizer holds as a double is written with the digits that give the same double back. A
  value that is not finite is the string `"inf"`, `"-inf"` or `"nan"`.
- Group ids are indexes: the memo creates groups in order and never removes one.
- An expression is referred to as its index in the `logical` or the `physical` list of its group in the expected
  output. Both lists only grow during the search, so an index means the same expression at any time.

## Properties

The physical properties of an expression, and what an expression requires of an input (`required`).

| Field | Meaning |
|---|---|
| `sorting` | The order of each stream: a list of sort columns (below), empty when unordered. |
| `distribution.node_count` | Nodes the data is spread over. 1 or the cluster size. |
| `distribution.replicated` | Every node has all the data. |
| `distribution.columns` | The columns the data is hash-partitioned by, in the order the hash chains them. Each entry is a set of column names that hold equal values, as a sorted list. Empty: no particular partitioning. |
| `distribution.hash_types` | The type each key is cast to before hashing, parallel to `columns`; empty when the keys are hashed as they are. |
| `distribution.without_enforcer` | In a requirement: the input must have this distribution without an exchange added for it. In the properties of an expression: it has. |
| `stream_layout` | `"unknown"`, `"single"` (one stream per node) or `"disjoint"` (the streams of a node are disjoint on `stream_disjoint_columns`). |
| `stream_disjoint_columns` | Column sets as in `distribution.columns`; not empty exactly for `"disjoint"`. |
| `sorting_for_window` | The order is required by a window. Carried along with `sorting`; takes no part in whether properties satisfy a requirement. |

A sort column:

| Field | Meaning |
|---|---|
| `column` | Column name. |
| `direction` | 1 ascending, -1 descending. |
| `nulls_direction` | 1: NULLs and NaNs compare greater, -1: less. |
| `collation` | Locale of the collator, or null. |
| `with_fill` | `WITH FILL` is set on the column. |

## Statistics

The statistics of a group, shared by all its expressions.

| Field | Meaning |
|---|---|
| `rows` | Estimated row count. |
| `min_rows`, `max_rows` | Proven bounds of the row count. |
| `distinct_bound` | Estimated upper bound of the number of distinct rows. |
| `bytes_per_row` | Estimated average width of a row. |
| `physical_read_bytes` | For a read: the bytes it scans. 0 when unknown and for other steps. |
| `columns` | Per output column name, the fields below. A column without an entry has no statistics. |
| `columns.*.ndv` | Number of distinct values; 0 when unknown. |
| `columns.*.avg_bytes` | Average width of a value; 0 when unknown. |
| `columns.*.ndv_provenance`, `range_provenance` | Where the distinct count and the value range come from and what was done to them since (`measured-statistics[row-subset]`). |
| `columns.*.min`, `max` | The value range as text, or null. |
| `columns.*.null_fraction` | Fraction of NULLs, or null. |
| `equivalences` | Classes of output columns that hold equal values on every row: a sorted list of sorted name lists. |

## Case file

| Field | Meaning |
|---|---|
| `sql` | The SQL of the case. For people; nothing reads it back. |
| `context` | Below. |
| `hints` | The statistics hints of the tables as JSON, or null when the case has none. Per table: `cardinality`, `distinct_keys` (per column), `avg_row_bytes`, `column_bytes` (per column); all optional. |
| `root.group` | The group of the plan's root. |
| `root.required` | The properties required of the root. |
| `groups` | The memo after ingestion, one entry per group, in id order. |
| `groups[].id` | Group id. |
| `groups[].step` | The step of the group's only logical expression (below). |
| `groups[].inputs` | Its inputs: `group` and the `required` properties. A sort without a limit is not a group: it is the `sorting` required of the input it was above. |
| `groups[].prepopulated_stats` | Statistics that ingestion set on the group (reads, and filters right above a read), or null. A read can be without: its statistics are then derived during the search from the table's rows and column sizes, which the case file does not have, so a replay of the derivation takes them from `group_stats`. |
| `group_stats` | The statistics of every group after the search, by group id as a string; null for a group that was never reached. Includes the groups that rules created. A replay of the search takes them as given; a replay of the statistics derivation compares against them. |

### `context`

| Field | Meaning |
|---|---|
| `cluster_node_count` | Nodes the query is planned for, 1 to 256. |
| `cost_config` | All ten constants of the cost model: `work_weight`, `network_weight`, `sequential_weight`, `exchange_fixed_overhead`, `expression_cost_per_row`, `hash_table_build_factor`, `hash_table_build_cost_per_byte` (1 when the case has none), `unknown_leaf_cost`, `funnel_sequential_cost_per_row`, `merge_sequential_cost_per_row`. |
| `task_limit` | The task budget. |
| `distributed_plan_execute_locally` | All nodes read the same local storage, so a replicated read is allowed on storage that is not shared. |
| `distributed_aggregation_memory_efficient` | The partial half of a two-stage aggregation produces its result in bucket order. |
| `distributed_plan_force_shuffle_aggregation` | Only the shuffle aggregation where it applies. |
| `distributed_plan_partial_aggregation_before_shuffle` | Partial states may be shuffled and merged on all nodes. |
| `cascades_aggregation_pushdown` | The `AggregationPushdown` rule is registered. |
| `exact_rows_before_limit` | A top-N is not split. |
| `passthrough_at_required_count` | Optional, false when absent. A step that passes the distribution on is implemented at the required node count also when the required columns do not map through it. skein's own searches set it. |

### `step`

Every step has:

| Field | Meaning |
|---|---|
| `kind` | Which of the tables below applies: `Join`, `Read`, `Filter`, `Expression`, `Aggregating`, `MergingAggregated`, `Sorting`, `Distinct`, `Window`, `Union`, `Limit`, `Offset`, `Rollup`, `Cube`, `IntersectOrExcept`, `Exchange`, or `Other` for a step no rule looks into. |
| `name` | The step's name (`JoinLogical`, `ReadFromMergeTree`, ...). |
| `serialization_name` | The name the memo uses for the expression (`Join` for `JoinLogical`, `PreDistinct` for a preliminary `Distinct`). Part of the identity of an expression. |
| `description` | The step's description. Part of the identity of an expression. |
| `input_headers` | One header per input. |
| `output_header` | The header the step produces, or null if it has none. |
| `distribution_passthrough` | The `DistributionPassthrough` rule takes the step: an `Expression`, a `Filter`, a preliminary `Distinct`, a runtime filter build. |

A header is a list of columns:

| Field | Meaning |
|---|---|
| `name` | Column name. |
| `type` | Type name. Two columns have the same type exactly when the names are equal. |
| `default_width` | Bytes of a value when no statistics give its width: the size of a fixed-size type, the size of the state for an aggregate function state, 64 for `String`, 128 for the rest. |
| `width_known` | The type gives the width (the first two of those). When every column of a row has a known width or a width in the statistics, the row width is their sum; otherwise it is at least the width of the input row. |
| `breaks_hash_sharding` | Equal values of the type can hash differently (floats, `JSON`, `Dynamic`), so data cannot be split by it. |

#### `Join`

| Field | Meaning |
|---|---|
| `join_kind` | `INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `COMMA`, `PASTE`. |
| `strictness` | `ALL`, `ANY`, `SEMI`, `ANTI`, `ASOF`, `RIGHT_ANY`, or empty for a cross join. skein also writes `MARK` and `SINGLE` (kind `LEFT`) for the joins DuckDB has of those types: they have no equi keys for the rules, so they are joined on one node or with the right side broadcast, and their sides are not swapped; their rows are estimated as those of `ANY`. |
| `locality` | `Unspecified`, `Local`, `Global`. |
| `set_operation` | `None`, or the set operation the join executes (`IntersectDistinct`, ...). |
| `can_split_left_input` | The left input may be partitioned while the right one is replicated (a broadcast join is correct). |
| `predicates` | The conjuncts of the join condition, below. |
| `residual_filter` | The conjuncts applied after the join, as text. |
| `join_any_take_last_row` | The setting; an `ANY` join is not commuted with it. |
| `join_algorithms` | The enabled algorithms. |
| `allows_hash_family` | `HASH`, `GRACE_HASH` or `AUTO` is among them; without it only the local join is made. |
| `has_nondeterministic` | The join's expressions contain a function that is not deterministic within a query. |
| `result_rows_estimation` | The row estimate of the join order optimizer, or null. A lower bound for the estimate. |
| `dag` | The expressions of the join (see `dag` below). |

A predicate:

| Field | Meaning |
|---|---|
| `text` | The predicate as text. |
| `op` | `=`, `!=`, `<=>` (null-safe equality), `<`, `<=`, `>`, `>=`, `AND`, `OR`; `Unknown` for a predicate that is none of them. |
| `left`, `right` | Absent, with the fields below, when the predicate is not a comparison of two columns. The two sides: `column`, `type`, and `from_left` / `from_right` (which input the column comes from; a side can be `from_right` on the left). |
| `types_equal` | Both sides have the same type. |
| `exact_equality` | Equality of the two types is equality of the values: such an `=` predicate is a join key. |
| `least_supertype` | The least common supertype, or null when there is none. The hash type of the key when the types differ. |

#### `Read`

| Field | Meaning |
|---|---|
| `database`, `table` | The table. Hints are looked up by `table`. |
| `all_columns` | The columns the read needs, including those only its `PREWHERE` uses. |
| `shared_storage` | Every node sees the same data. |
| `buckets_for_parallel_read` | Buckets the read splits into when asked for `cluster_node_count`. A parallel read exists when it is that many. Null on one node. |
| `buckets_for_replicated_read` | The same when asked for 1 bucket. A replicated read exists when it is 1. Null on one node. |

#### `Filter` and `Expression`

| Field | Meaning |
|---|---|
| `has_nondeterministic` | The actions contain a function that is not deterministic within a query: the step then runs on one node only. |
| `outputs` | How each output of the actions maps to the input: `name`, `class` and `input`. `traced`: the output is the input column `input`, through aliases and `materialize`. `computed`: a function made it. A name that is not listed is `passthrough`: the step carries it around unchanged. |
| `dag` | The actions (below). |
| `filter_column` | `Filter` only: the name of the predicate's column. |
| `predicate` | `Filter` only: the predicate as a tree, or null when the column is not a node of the actions. Each node has `type` (`INPUT`, `COLUMN`, `ALIAS`, `FUNCTION`, ...), `name`, `function` (name or null), `constant` and `children`. |

`dag` is `nodes`, `inputs` and `outputs`; the last two are lists of node ids. A node:

| Field | Meaning |
|---|---|
| `id` | Index of the node. |
| `type` | `INPUT`, `COLUMN`, `ALIAS`, `ARRAY_JOIN`, `FUNCTION`, `PLACEHOLDER`. |
| `name` | Result column name. |
| `result_type` | Result type name. |
| `function` | Function name, or null. |
| `deterministic_in_query` | For a function: it gives the same result for the same arguments within a query. Null otherwise. |
| `constant` | The node holds a constant. |
| `value` | The constant as text, or null (not a constant, or one without a text form, such as a set). |
| `children` | Ids of the argument nodes. |

#### `Aggregating` and `MergingAggregated`

| Field | Meaning |
|---|---|
| `keys` | The grouping keys. |
| `aggregates` | Per aggregate: `column` (output name), `function`, `parameters`, `arguments` (input column names), `state_type` (type of the partial state), `result_type`, `size_of_data` (bytes of the state: the width of the state column of a partial aggregation). |
| `overflow_row`, `max_rows_to_group_by`, `only_merge` | Aggregator parameters the rules check. |
| `final` | The step finalizes the states. |
| `unsplittable` | Only written when true: the states of an aggregate cannot be exported (a `DISTINCT` aggregate, one that already exports its state), so the aggregation has no two-stage alternative and its states are not shuffled. |
| `grouping_sets` | Per grouping set, `used_keys` and `missing_keys`; empty without `GROUPING SETS`. |
| `bucket_order` | The step promises its result in bucket order. |
| `group_by_use_nulls`, `in_order`, `explicit_sorting_required`, `using_memory_bound_merging` | `Aggregating` only. |
| `memory_efficient`, `memory_bound_merging_will_be_used` | `MergingAggregated` only. |

#### `Sorting`

A sort with a limit, or a sort that is not a full sort; a full sort without a limit is a requirement, not a step.

| Field | Meaning |
|---|---|
| `sort_type` | `Full`, `FinishSorting`, `PartitionedFinishSorting`, `MergingSorted`. |
| `sort_description` | The order, as sort columns. |
| `limit` | The limit, 0 for none. |
| `partition_by` | The partition keys of a partitioned sort, as sort columns. |
| `partial_top_n` | The step is the per-node half of a split top-N. |
| `window_sorting` | The sort is for a window. |
| `is_top_n` | The top-N rules take the step: a full sort with a limit and without partitions. |

#### Other kinds

| Kind | Fields |
|---|---|
| `Distinct` | `columns`; `preliminary`; `preserves_input_order`; `deduplication_skipped`; `max_rows`, `max_bytes` (limits on the set, 0 for none). |
| `Window` | `partition_by`, `order_by`, `full_sort_description` (sort columns); `frame` (text); `streams_fan_out`; `functions` (`column`, `function`, `arguments`). |
| `Union` | `narrowing_allowed`: the union may run on all nodes. |
| `Limit` | `limit`, `offset`. |
| `Offset` | `offset`. |
| `Rollup`, `Cube` | `keys`. |
| `IntersectOrExcept` | `operator`: `INTERSECT_ALL`, `INTERSECT_DISTINCT`, `EXCEPT_ALL`, `EXCEPT_DISTINCT`. |
| `Exchange` | `exchange` (below). Only in the expected output: ingestion sees no exchanges. |

## Expected output

| Field | Meaning |
|---|---|
| `tasks` | Number of tasks executed. |
| `task_trace` | The tasks in the order they ran (below). |
| `groups` | The memo after the search, in id order (below). |
| `plan` | The chosen plan as a tree (below), or null when there is none. |
| `error` | Null, `"task_budget_exceeded"` (tasks were left when the budget ran out) or `"no_plan_at_root"` (the root group has no candidate for the required properties). |

A task has `task` and `group`, and by kind:

| `task` | Fields |
|---|---|
| `OptimizeGroup` | `required`. |
| `ExploreGroup` | |
| `ExploreExpression` | `expression`. |
| `OptimizeExpression` | `expression`, `required`. |
| `ApplyRule` | `rule`, `expression`, `required`. |
| `OptimizeInputs` | `expression`, `input` (index of the input to optimize next; the number of inputs when the expression is to be costed). |

`expression` is `{"kind": "logical" | "physical", "index": N}`: the place of the expression in its group at the end of
the search.

A group:

| Field | Meaning |
|---|---|
| `id` | Group id. |
| `logical` | The logical expressions in the order they were added. |
| `physical` | The physical expressions in the order they were added. |
| `best` | The best candidates, by distribution shape: `node_count`, `replicated` and `expressions`, indexes into `physical`. The buckets are sorted by shape. The order within a bucket is the memo's: of two candidates with the same cost, the first one wins. |

An expression:

| Field | Meaning |
|---|---|
| `name` | Serialization name of the step. |
| `description` | Name and description of the step, as the memo compares and prints them. |
| `strategy` | Name of the implementation strategy, or null. |
| `description_suffix` | What a join rule adds to tell its candidates apart (`(by <key>)`). |
| `properties` | Its properties. For a logical expression they mean nothing. |
| `inputs` | `group` and `required` per input. |
| `enforced_for` | For an enforcer, the requirements it was made for; empty otherwise. |
| `partial_of_two_stage_aggregation` | The expression is the partial half that `TwoStageAggregation` made. |
| `cost` | Null when the expression was never costed. Otherwise `local` (the operator alone) and `subtree` (with the best candidates of its inputs at the time), each `work`, `network`, `sequential` and their weighted `total`. |
| `physical_output_rows` | Rows the expression emits when that differs from the group's statistics, or null. |
| `step` | Logical expressions: the step, as in the case file (reads without the bucket fields' values: they are null). |
| `output_header` | Physical expressions: the names of the output columns. |
| `exchange` | Physical expressions: null, or for an exchange `source_buckets`, `result_buckets`, `keys` (the shuffle columns; empty for gather, broadcast and round-robin scatter) and `maintain_sort` (the order a gather merges by, as sort columns, or null). |

A plan node:

| Field | Meaning |
|---|---|
| `name`, `serialization_name`, `description` | Of the step. The description of a join names its strategy. |
| `group`, `expression` | The physical expression the node was built from. Both null for a `Convert column list` expression, which plan extraction adds where a child's columns are not in the order its parent expects. |
| `rows` | Estimated rows of the group, null for an added node. |
| `cost` | Total cost of the subtree, null for an added node. |
| `output_header` | Names of the output columns. |
| `exchange` | As for an expression. |
| `children` | The inputs. |
