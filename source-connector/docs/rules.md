# Source connector checks

Every check that can refuse a table or stop a task, in the order it runs. Each has a stable id that
appears in tests and in this page; the tests fail if a check is added, removed or reordered without
this page changing too.

A refusal at start (`SETTINGS`) lists every problem with its fix. A stop while running names the
first problem; the task fails and is not retried (`IDENTITY`, `RANGE_CHECK`, `SETTINGS`).

## Table

Run at start on one snapshot of the table's metadata (`TableRules`). Raises `IneligibleTableException` (`SETTINGS`).

| Id | Checks | Fix it names |
|---|---|---|
| `table.exists` | the table exists | — |
| `table.engine` | the engine is MergeTree, ReplicatedMergeTree or SharedMergeTree | use one of them |
| `table.database-engine` | the database isn't Ordinary | move the table to an Atomic database |
| `table.block-settings` | `enable_block_number_column` and `enable_block_offset_column` are on | `ALTER TABLE … MODIFY SETTING …` |
| `table.legacy-parts` | no active merged part lacks the block columns | `OPTIMIZE TABLE … FINAL` (26.x: `REWRITE PARTS`) |

## Column

Run at start for each column, reporting its first problem (`TableRules`). Raises `IneligibleTableException` (`SETTINGS`).

| Id | Checks | Fix it names |
|---|---|---|
| `column.reserved-name` | the name isn't one the reader uses (`__p`, `__part`, `_block_number`, …) | rename the column |
| `column.aggregate-state` | a sent column doesn't hold aggregate states | — |
| `column.mappable-type` | a sent column's type can be sent exactly | change the type or leave the table out |
| `column.stable-sort-key-default` | a sort-key column with a non-deterministic default is stored in every part | `ALTER TABLE … MATERIALIZE COLUMN …` |

## Plan input

Run before each tile read on the values the stored plan brings from the offsets topic (`PlanInputRules`). Raises `IdentityConflictException` (`IDENTITY`).

| Id | Checks |
|---|---|
| `plan.closed-set-cap` | the closed set has at most 1,000 block ranges |
| `plan.key-is-table-key` | the plan's key is a prefix of the table's sort key |
| `plan.literal-count` | no more key values than key columns |
| `plan.literal-is-plain` | every key value is a plain number or quoted string |
| `plan.edge-predicate` | an edge predicate is `isNull` or `isNaN` of a key column |

## Column read

Not checks that stop: rules that rewrite how a column is read (`ColumnReads`).

| Id | Does |
|---|---|
| `read.map-as-entries` | reads a Map as `arrayZip(mapKeys, mapValues)`, so duplicate keys aren't collapsed |
| `read.text-valid-utf8` | makes the server throw on text that isn't valid UTF-8, at any depth |

## Read result

Run on every read (`ResultTypes`, `ReadResultRules`).

| Id | Checks | Raises |
|---|---|---|
| `result.columns-as-at-task-start` | the result's columns are, by position, the names and types the task started with | `IneligibleTableException` (`SETTINGS`) |
| `row.part-name` | the part name the server returned for a row or marker is a valid part name | `IdentityConflictException` (`IDENTITY`) |
| `row.in-partition` | the row is in the unit's partition | `IdentityConflictException` (`IDENTITY`) |
| `row.inside-part-range` | the row's block is inside its part's block range | `IncompleteReadException` (`RANGE_CHECK`) |
| `row.block-required` | the row's block is one the unit requires | `IdentityConflictException` (`IDENTITY`) |
| `row.unique` | the row's identity comes back once | `IdentityConflictException` (`IDENTITY`) |
