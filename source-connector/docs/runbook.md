# Source connector runbook

What an operator does with the source connector: before the first start, when a task stops, and
when the offsets need a change. Every setting is in the [settings reference](config.md) and every
check in the [checks page](rules.md). `<name>` below is the connector's name and `<worker>` a
worker's REST address.

## Before the first start

- **Its own offsets topic.** Give each connector its own `offsets.storage.topic`. Every
  exactly-once task keeps an in-memory copy of the offsets topic it reads, so a shared topic
  multiplies that copy by tasks and connectors.
- **Heap for W.** Each task reads up to `reader.threads` units at once (default 2) and holds each
  one, up to `max.rows.per.transaction` (W) rows, until its transaction commits; the unit being
  sent counts as one of them. Plan for about `reader.threads` × W rows per task. A single insert
  above W is read in key slices of at most W rows, several at once. A unit still known to be larger
  than W (a key value with more than W rows, or an insert that can't be cut, such as one on a table
  without a usable sort key) is read alone, so it is never held together with others. With 4 tasks per worker, 2 readers and W = 100,000,
  narrow rows fit in 1 GB, ~1 KB rows need 2 GB.
- **`scheduled.rebalance.max.delay.ms`.** After a worker is lost, its tasks pause for up to this
  long (5 minutes by default). Lower it if that pause is too long.
- **Consumers read committed.** The connector can't enforce `isolation.level=read_committed`; a
  `read_uncommitted` consumer sees records of transactions that were later aborted.

### Converters must be set on the connector

The connector must set `value.converter` itself, and `key.converter` too when
`record.key.columns` is set. Each must be one of the JSON (`JsonConverter`), JSON Schema, Avro or
Protobuf converters, by class name or Connect's alias. A worker's default converter is invisible to
the connector, so it can't be checked, and start is refused without one on the connector
(`config.value-converter`, `config.key-converter`).

At start, each column is checked against the converter (`column.converter-capability`): a column
the converter can't bring back exactly is refused. Avro is exact for every type. Both JSON
converters refuse Float columns (NaN, ±Inf and -0.0 come back as 0.0) and geometry; schemaless JSON
also refuses Decimal, big integers in `bigint.mode=decimal`, and non-text Map keys. Protobuf refuses
nested arrays, null array elements, and nullable scalars unless
`value.converter.optional.for.nullables=true`.

### Transforms

A transform that can drop records, create them, or change a column's type after the connector
checked it would break exactly-once, so the connector refuses it at `validate()` and at start
(`config.transform-allowed`):

- **Allowed** (Apache Kafka built-ins, `$Key` and `$Value` variants): `InsertField`,
  `ReplaceField`, `MaskField`, `TimestampConverter`, `HoistField`, `ExtractField`,
  `SetSchemaMetadata`, `ValueToKey`, `RegexRouter`, `TimestampRouter`, `HeaderFrom`,
  `InsertHeader`.
- **Refused:** `Filter` (drops records), `DropHeaders` (could remove `ch.id`), `Cast` and `Flatten`
  (change the schema after the check), and any other class, custom transforms included.
- No transform may write a header whose name starts with `ch.` (`config.transform-identity-headers`).
- In `mode=incremental`, **no** transform is allowed (`config.incremental-without-transforms`): the
  control record passes through transforms, which fail on it or route it away. Use
  `mode=snapshot_then_incremental` to keep transforms.

Predicates count only through the transforms that use them.

### The control topic of `mode=incremental`

In `mode=incremental`, task 0 first sends one control record to `<topic>.control` (e.g.
`shop.orders.control`): it records which blocks were already in the table at the first start, and
no task sends data until it is committed. **Create that topic first** (one partition is enough), or
let Connect create it with `topic.creation.default.replication.factor` and
`topic.creation.default.partitions` on the connector. Without it, the control record can't be
written and no task sends data. Consumers of the data topic never see the control record. `snapshot` and
`snapshot_then_incremental` don't use the control topic.

### A read-only ClickHouse user

The connector only reads. A user with `SELECT` on the table is enough:

```sql
CREATE USER kafka_source IDENTIFIED BY '…';
GRANT SELECT ON shop.orders TO kafka_source;
```

It also reads `system.tables`, `system.databases`, `system.columns`, `system.parts`,
`system.parts_columns`, `system.merge_tree_settings`, `system.settings` and the table function
`mergeTreeIndex()`. Those system tables are readable by default; on a server with
`select_from_system_db_requires_grant` on, also grant `SELECT` on each of them.

Don't give the user `readonly = 1`: every read sets query settings (`limit = 0`, overflow modes
`throw`…, listed on the [checks page](rules.md#query-settings)) so that a profile can't shorten a
result, and `readonly = 1` refuses any setting change. `readonly = 2` (reads only, settings
allowed) works.

### TLS

Use an `https://` URL (e.g. `https://ch.example.com:8443`). The certificate chain and the hostname
are always checked. For a server certificate from a private CA, point
`clickhouse.ssl.truststore.location` at a trust store holding that CA, with
`clickhouse.ssl.truststore.password` and `clickhouse.ssl.truststore.type` (`JKS`, `PKCS12`; empty
means the JVM's default type). Unset, the JVM's default trust store is used.

`clickhouse.ssl=true` makes TLS mandatory: an `http://` URL is then refused
(`config.tls-needs-https`), as it is whenever a trust store is set, because the URL's scheme alone
decides whether the connection is encrypted.

## When a task stops

A stopped task is `FAILED` in `GET /connectors/<name>/status`, and its trace starts with the reason
code in brackets, e.g. `[IDENTITY] …`. The message names the problem and its fix. A stop is never
retried by the connector: whatever it found doesn't go away by reading again.

### Restart FAILED tasks automatically

Kafka Connect can fail a task during exactly-once start-up if a worker dies at that moment, and
doesn't retry it. A restart is always safe: the task carries on from its committed offsets. Run a
watchdog (a script or the orchestrator) that, whenever a task is `FAILED`, calls:

```sh
curl -X POST "http://<worker>/connectors/<name>/restart?includeTasks=true&onlyFailed=true"
```

A task that fails again right after the restart has a real stop: read its reason code below. Don't
loop restarts on a stop whose code says the table changed.

### Reason codes

#### `SETTINGS`
`IneligibleTableException`. A setting or the table makes exactly-once impossible: a Kafka Connect
setting (`exactly.once.support`, `transaction.boundary`, `errors.tolerance`,
`errors.retry.timeout`, the converters, the transforms), the TLS settings, the table missing, its
engine, a block setting off, merged parts without the block columns, a column type or default the
connector can't send exactly, or a task config too large for the config topic. At start, every
problem is listed with its fix.
**Do:** apply each fix in the message, then restart the connector. A table that changed while the
connector ran (a block setting turned off, a column type changed) needs its fix and, if rows were
rewritten under the old settings, a full re-send (below).

#### `IDENTITY`
`IdentityConflictException`. The committed offsets disagree with the table or with each other: two
rows with one identity in a unit, a plan value from the offsets that isn't the table's sort key, a
slot claiming another slot's block, plans that conflict or are missing.
**Do:** don't edit offsets by hand to get past it. Collect the message and
`GET /connectors/<name>/offsets` for support. If the offsets were edited, restore them or send the
table again.

#### `RANGE_CHECK`
`IncompleteReadException`. A read still didn't cover all its blocks after `coverage.timeout.ms`, or
a row came back outside its part's block range (a stored block number from elsewhere, e.g. through
`ATTACH`).
**Do:** check the server for long merges, mutations or replica lag; a restart retries the read. A
row outside its range needs support.

#### `ATTACH`
`AttachedPartException`. Parts were attached (`ATTACH PARTITION`, `REPLACE PARTITION FROM`) on a
server below `fail.on.attach.below.version` (26.8): attached rows keep the block numbers of the
table they came from, so their identities can collide with rows already sent.
**Do:** send the table again (offset reset, below). From ClickHouse 26.8, attached rows get new
identities and this stop doesn't happen.

#### `REUSE`
`ReusedBlockNumberException`. A block number was given to a new insert after a part was lost (plain
`MergeTree`, a part lost on power loss before it reached disk).
**Do:** send the table again.

#### `PARTIAL_OFFSET`
`PartialCommitException`. A transaction was committed in the middle of a unit: Kafka Connect
committed without the connector's transaction boundary.
**Do:** check that `transaction.boundary=connector` and the worker's
`exactly.once.source.support=enabled`, then send the table again: the rows of the half-committed
unit can't be told apart.

#### `DROPPED`
`DroppedRecordException`. A transform or converter dropped a record after its transaction
committed, so its row is missing from the topic.
**Do:** remove the transform or fix the converter, then send the table again.

#### `PARTITION_DROP`
`DroppedPartitionException`. `TRUNCATE`, `DROP PARTITION`, `DETACH PARTITION`, `REPLACE PARTITION`
or `MOVE PARTITION` out of the table took away partitions whose progress is committed, so that
progress no longer matches the table (rule `runtime.partition-drop`, checked every poll cycle on
every server version; `DROP PART` doesn't stop). Their handling isn't designed yet.
**Do:** send the table again.

### Warnings

Some checks only warn (`WARN` on the [checks page](rules.md)): they're logged with their rule id
and counted in the metrics, and never stop anything. For example `planning.unit-row-limit` says a
hot key value holds more than W rows, so one transaction will be larger than W.

## Offsets

The offsets are the connector's whole progress: plan entries, the tiles of a snapshot done, each
slot's delivered blocks (and, in `ks`, its huge blocks whose key slices are part done, with their
slice plan and slices), and the start entry of `mode=incremental`. They are in the connector's
offsets topic and readable over REST (Kafka Connect 3.6 and later, KIP-875):

```sh
curl "http://<worker>/connectors/<name>/offsets"
```

### Send everything again (offset reset)

A reset is a deliberate full re-send: every row is sent again, so consumers see each row twice
unless they start from the new records.

```sh
curl -X PUT "http://<worker>/connectors/<name>/stop"
curl -X DELETE "http://<worker>/connectors/<name>/offsets"
# raise "epoch" in the config, so consumers can tell the two sends apart by the ch.ep header
curl -X PUT -H "Content-Type: application/json" \
     --data @orders-source.json "http://<worker>/connectors/<name>/config"
curl -X PUT "http://<worker>/connectors/<name>/resume"
```

> **Caution (seen on Kafka Connect 3.9.1, not yet explained):** for an exactly-once connector the
> reset returned HTTP 200 and `GET …/offsets` showed every entry as null, but the resumed connector
> and its task still read the old offsets. Until this is understood, re-create the connector under
> a new name with a new offsets topic to send a table again, and raise `epoch` so the total-loss
> tripwire lets the re-send through.

Raise `epoch` only together with a reset; it's written to every record's `ch.ep` header.

### Edit offsets

`PATCH /connectors/<name>/offsets` works only with the connector stopped. The connector checks every
entry with the same decoder its tasks read it with, and refuses the whole request if any entry is
of another table or would be refused by a task; removing an entry (a `null` offset) is always
allowed. An edit can still make the connector skip rows or send them twice; prefer a full reset
unless support asks for a specific edit.

## Metrics

Each task registers JMX MBeans in the domain `kafka.connect.clickhouse.source` when it starts, and
removes them when it stops. Every name carries `connector=<name>,task=<task id>`.

| MBean | Attributes |
|---|---|
| `type=task` | `RowsRead`, `RowsSent`, `RecordsSent` (control records included), `TilesAssigned`, `TilesDone`, `SnapshotPercentDone`, `Stale`, `StaleReason` |
| `type=unit-kind,kind=<kind>` | `UnitsRead`, `RowsRead`, for `snapshot_tile`, `catch_up_tile`, `incremental_fresh`, `incremental_merged_away` |
| `type=rule,rule=<rule id>` | `Violations`: warnings, retries and the stop, per check |
| `type=partition,partition=<id>` | `UndeliveredBlocks`, `OldestUndeliveredBlock` (`-1` when none), `OldestUndeliveredAgeMs`, for the task's slots, as of its last scan of the parts |

- **Lag** is `UndeliveredBlocks` and `OldestUndeliveredAgeMs`. The age counts from when the task
  first saw the block waiting (parts carry no insert time the connector reads), so it restarts at 0
  after a task restart.
- **Stale** means the task's config no longer matches the committed offsets: it sends nothing until
  the connector plans again, which it does on its own within `catchup.check.interval.ms`. A task
  that stays stale for minutes needs a connector restart and, if it persists, support.
- A bean for a kind, rule or partition appears the first time the task reports it.
