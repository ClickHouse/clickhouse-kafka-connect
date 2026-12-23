# ClickHouse Kafka Connect Source

A Kafka Connect **source** connector that sends the rows of one ClickHouse table to a Kafka topic,
**exactly once**: every inserted row is written once, with no loss and no duplicates, for consumers
that read with `isolation.level=read_committed`. It reads a snapshot of the rows already in the
table, then every row inserted after it (`mode=snapshot_then_incremental`, the default), or either
part alone.

Each row is sent as it looks when the connector reads it. Updates and deletes aren't sent as
events, and rows already sent aren't sent again when they change.

## Requirements

- ClickHouse 25.8 or later; a `MergeTree`, `ReplicatedMergeTree` or `SharedMergeTree` table in an
  `Atomic` or `Replicated` database.
- The table settings `enable_block_number_column = 1` and `enable_block_offset_column = 1`, with
  the data written before they were on rewritten once (`OPTIMIZE TABLE … FINAL` on 25.8,
  `ALTER TABLE … REWRITE PARTS` on 26.x). The connector refuses the table otherwise.
- Kafka Connect in distributed mode with `exactly.once.source.support=enabled`; tested on 3.9. Below
  4.0, set `errors.retry.timeout=-1` on the connector.
- Consumers that read with `isolation.level=read_committed`.

## Install

Build the plugin archive and unzip it into a directory on the workers' `plugin.path`:

```sh
./gradlew :source-connector:createSourceConfluentArchive
# source-connector/build/confluent/clickhouse-kafka-connect-source-<version>.zip
```

The archive holds the connector jar with its dependencies (`lib/`), this README, the settings
reference and the runbook (`doc/`), and a `manifest.json` for Confluent Hub.

## A minimal configuration

```json
{
  "name": "orders-source",
  "config": {
    "connector.class": "com.clickhouse.kafka.connect.source.ClickHouseSourceConnector",
    "tasks.max": "4",
    "clickhouse.url": "https://ch.example.com:8443",
    "clickhouse.user": "kafka_source",
    "clickhouse.password": "…",
    "clickhouse.database": "shop",
    "clickhouse.table": "orders",
    "exactly.once.support": "required",
    "transaction.boundary": "connector",
    "errors.retry.timeout": "-1",
    "offsets.storage.topic": "orders-source-offsets",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081"
  }
}
```

The records go to `shop.orders` (`<topic.prefix>.<database>.<table>`, or `topic`). Every record
carries the row's identity in the `ch.id` header (`partition:block:offset`) and the connector's
`epoch` in `ch.ep`.

## Documentation

- [Settings](docs/config.md): every setting with its default and valid values, generated from the
  code.
- [Checks](docs/rules.md): every check that can refuse a table or stop a task, with its id and
  reason code, generated from the code.
- [Runbook](docs/runbook.md): what to do when a task stops, offsets, the control topic,
  converters and transforms, TLS, a read-only user, and the JMX metrics.

## Help

[File an issue](https://github.com/ClickHouse/clickhouse-kafka-connect/issues) or ask in the
[ClickHouse public Slack](https://clickhouse.com/slack).
