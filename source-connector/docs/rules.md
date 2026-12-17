# Source connector checks

Generated from the code by `RulesPageTest` (run it with `GOLDEN_UPDATE=1` to rewrite this page): every check that can refuse a table or stop a task, in the order it runs. Each has a stable id that appears in logs and tests.

A refusal (`REFUSE`) lists every problem with its fix and the connector or task doesn't start. A stop (`STOP`) names the first problem; the task fails and is not retried. Every message starts with its reason code.

## Settings

Checked by `validate()`, where each problem shows against its setting, and again at start: the Kafka Connect settings, then each transform.

| Id | Checks | When | Does | Reason |
|---|---|---|---|---|
| `config.exactly-once-support` | `exactly.once.support` is `required` | ON_VALIDATE | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `config.transaction-boundary` | `transaction.boundary` is `connector` | ON_VALIDATE | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `config.errors-tolerance` | `errors.tolerance` isn't `all` | ON_VALIDATE | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `config.errors-retry-timeout` | below Kafka Connect 4.0, `errors.retry.timeout` is `-1` | ON_VALIDATE | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `config.incremental-without-transforms` | in `incremental` mode, no transform is configured | ON_VALIDATE | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `config.tls-needs-https` | with `clickhouse.ssl` or a trust store, `clickhouse.url` is `https://` | ON_VALIDATE | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `config.value-converter` | `value.converter` is set on the connector, to the JSON, JSON Schema, Avro or Protobuf converter | ON_VALIDATE | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `config.key-converter` | with `record.key.columns`, `key.converter` is set on the connector, to the JSON, JSON Schema, Avro or Protobuf converter | ON_VALIDATE | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `config.transform-allowed` | each transform changes records but never drops or reorders them, or changes their column types | ON_VALIDATE | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `config.transform-identity-headers` | no transform writes the `ch.*` identity headers | ON_VALIDATE | REFUSE | `SETTINGS` (`IneligibleTableException`) |

## Table

Checked at connector and task start on one snapshot of the table's metadata. A missing table is the only problem reported.

| Id | Checks | When | Does | Reason |
|---|---|---|---|---|
| `table.exists` | the table exists | ON_START | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `table.engine` | the engine is MergeTree, ReplicatedMergeTree or SharedMergeTree | ON_START | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `table.database-engine` | the database isn't Ordinary | ON_START | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `table.block-settings` | `enable_block_number_column` and `enable_block_offset_column` are on | ON_START | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `table.legacy-parts` | no active merged part lacks the block columns | ON_START | REFUSE | `SETTINGS` (`IneligibleTableException`) |

## Column

Checked at start for each column; a column reports its first problem.

| Id | Checks | When | Does | Reason |
|---|---|---|---|---|
| `column.reserved-name` | the name isn't one the reader uses (`__p`, `__part`, `_block_number`, …) | ON_START | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `column.aggregate-state` | a sent column doesn't hold aggregate states | ON_START | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `column.mappable-type` | a sent column's type can be sent exactly | ON_START | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `column.converter-capability` | the connector's `value.converter`, and `key.converter` for a key column, write a sent column's values exactly | ON_START | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `column.stable-sort-key-default` | a sort-key column with a non-deterministic default is stored in every part | ON_START | REFUSE | `SETTINGS` (`IneligibleTableException`) |

## Planning

Checked when the connector freezes each plan in the task configs, and on each task config: every problem is listed and the connector doesn't start its tasks.

| Id | Checks | When | Does | Reason |
|---|---|---|---|---|
| `planning.closed-set-cap` | a partition's closed set has at most 1,000 block ranges | ON_TASK_CONFIGS | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `planning.unit-row-limit` | every unit is planned to at most W rows | ON_TASK_CONFIGS | WARN | `WARNING` |
| `planning.entry-size` | a plan's offset entry fits the 256 KiB offset value cap | ON_TASK_CONFIGS | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `planning.plans-per-sweep` | a partition's snapshot fits 16 plans | ON_TASK_CONFIGS | REFUSE | `SETTINGS` (`IneligibleTableException`) |
| `planning.task-config-size` | a task's config, with the plans it holds, fits one config record | ON_TASK_CONFIGS | REFUSE | `SETTINGS` (`IneligibleTableException`) |

## Plan input

Checked before each read, on the values the stored plan brings from the offsets topic: only the table's own sort key, plain literals and fixed forms reach the SQL.

| Id | Checks | When | Does | Reason |
|---|---|---|---|---|
| `plan.closed-set-cap` | the closed set has at most 1,000 block ranges | BEFORE_READ | STOP | `IDENTITY` (`IdentityConflictException`) |
| `plan.key-is-table-key` | the plan's key is a prefix of the table's sort key | BEFORE_READ | STOP | `IDENTITY` (`IdentityConflictException`) |
| `plan.literal-count` | no more key values than key columns | BEFORE_READ | STOP | `IDENTITY` (`IdentityConflictException`) |
| `plan.literal-is-plain` | every key value is a plain number or quoted string | BEFORE_READ | STOP | `IDENTITY` (`IdentityConflictException`) |
| `plan.edge-predicate` | an edge predicate is isNull or isNaN of a key column | BEFORE_READ | STOP | `IDENTITY` (`IdentityConflictException`) |

## Read result

Checked while each result streams in: its columns, each part name it returns, then every row.

| Id | Checks | When | Does | Reason |
|---|---|---|---|---|
| `result.columns-as-at-task-start` | the result's columns are, by position, the names and types the task started with | AFTER_READ | STOP | `SETTINGS` (`IneligibleTableException`) |
| `row.part-name` | the part name the server returned for a row or marker is a valid part name | AFTER_READ | STOP | `IDENTITY` (`IdentityConflictException`) |
| `row.in-partition` | the row is in the unit's partition | PER_ROW | STOP | `IDENTITY` (`IdentityConflictException`) |
| `row.inside-part-range` | the row's block is inside its part's block range | PER_ROW | STOP | `RANGE_CHECK` (`IncompleteReadException`) |
| `row.block-required` | the row's block is one the unit requires | PER_ROW | STOP | `IDENTITY` (`IdentityConflictException`) |
| `row.unique` | the row's identity comes back once | PER_ROW | STOP | `IDENTITY` (`IdentityConflictException`) |

## While running

Checked by each task at the start of a poll, at most once every `max(poll.interval.ms, 5 s)`: what changed in the table since the task started. The first problem stops the task.

| Id | Checks | When | Does | Reason |
|---|---|---|---|---|
| `runtime.eligibility` | the table still passes the table checks: it exists, its engine and database are eligible and both block settings are on | EACH_POLL | STOP | `SETTINGS` (`IneligibleTableException`) |
| `runtime.table-identity` | the table's UUID is the one it had when the task started | EACH_POLL | STOP | `SETTINGS` (`IneligibleTableException`) |
| `runtime.attach` | below `fail.on.attach.below.version`, no part was attached into the table since the last check (`system.query_log`, `system.part_log` on every replica) | EACH_POLL | STOP | `ATTACH` (`AttachedPartException`) |
| `runtime.partition-drop` | no `TRUNCATE`, `DROP`, `DETACH`, `REPLACE` or `MOVE PARTITION` took partitions out of the table since the last check (`system.query_log`) | EACH_POLL | STOP | `PARTITION_DROP` (`DroppedPartitionException`) |
| `runtime.block-reuse` | on plain MergeTree, every part as inserted at a block this task delivered is the part it read (`hash_of_all_files`, kept in the slot's `fp` and the plan's `fp`) | EACH_POLL | STOP | `REUSE` (`ReusedBlockNumberException`) |

## Key slices

Checked by a task before it reads each key slice of a huge new block: the part it reads the slice from. The first problem stops the task.

| Id | Checks | When | Does | Reason |
|---|---|---|---|---|
| `runtime.slice-part-as-planned` | on plain MergeTree, a key slice read from a part as inserted reads the part its slice plan was cut from (`hash_of_all_files` in the plan's `fp`) | BEFORE_READ | STOP | `REUSE` (`ReusedBlockNumberException`) |

## Fresh start

Checked when the connector starts, with the total-loss tripwire on (`tripwire.kafka.bootstrap.servers`): the end of the topic and of its control topic are read back before the offsets.

| Id | Checks | When | Does | Reason |
|---|---|---|---|---|
| `start.total-loss-tripwire` | with the tripwire on, a start without committed offsets finds no record of the configured epoch at the end of the topic | ON_START | STOP | `IDENTITY` (`IdentityConflictException`) |

## Query shapers

Not checks with a verdict: rewrites that make the server fail a read rather than answer it inexactly.

| Id | Does |
|---|---|
| `read.map-as-entries` | reads a Map as `arrayZip(mapKeys, mapValues)`, so duplicate keys aren't collapsed |
| `read.text-valid-utf8` | makes the server throw on text that isn't valid UTF-8, at any depth |

## Query settings

Every read carries these, so a user profile can't shorten a result, and is sent with `wait_end_of_query = 1`, so an error part-way through comes back coded:

```sql
SETTINGS limit = 0, offset = 0, result_overflow_mode = 'throw', read_overflow_mode = 'throw', read_overflow_mode_leaf = 'throw', timeout_overflow_mode = 'throw', timeout_overflow_mode_leaf = 'throw', additional_table_filters = {}, additional_result_filter = '', enable_parallel_replicas = 0, max_parallel_replicas = 1
```
