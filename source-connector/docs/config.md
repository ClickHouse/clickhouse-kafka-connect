# Source connector settings

Generated from `SourceConfig.CONFIG_DEF` by `ConfigPageTest` (run it with `GOLDEN_UPDATE=1` to rewrite this page); never edit it by hand. These are the connector's own settings. The Kafka Connect settings it checks (`exactly.once.support`, `transaction.boundary`, the converters, the transforms…) are on the [checks page](rules.md#settings), and what to do about each is in the [runbook](runbook.md).

## ClickHouse

| Key | Type | Default | Valid values | Importance | Description |
|---|---|---|---|---|---|
| `clickhouse.url` | string | required | http:// or https:// URL | high | ClickHouse HTTP(S) endpoint, e.g. https://ch.example.com:8443. |
| `clickhouse.user` | string | `default` | non-empty string | high | ClickHouse user. |
| `clickhouse.password` | password | "" |  | high | ClickHouse password. |
| `clickhouse.database` | string | required | non-empty string | high | Database of the source table. |
| `clickhouse.table` | string | required | non-empty string | high | Source table. One table per connector. |
| `clickhouse.cluster` | string | `auto` | non-empty string | low | Cluster used to read the part and query logs of every replica; 'auto' finds it in system.clusters. |
| `clickhouse.socket.timeout.ms` | long | `120000` | [1000,...] | low | HTTP socket read timeout. |

## TLS

| Key | Type | Default | Valid values | Importance | Description |
|---|---|---|---|---|---|
| `clickhouse.ssl` | boolean | `false` | true, false | medium | Require TLS: an http:// URL is then refused. An https:// URL always uses TLS, with full certificate and hostname checks. |
| `clickhouse.ssl.truststore.location` | string | none |  | medium | Trust store file the server certificate is checked against, for a private CA. Unset: the JVM's default trust store. |
| `clickhouse.ssl.truststore.password` | password | "" |  | medium | Password of the trust store, if it has one. |
| `clickhouse.ssl.truststore.type` | string | "" |  | low | Trust store type, e.g. JKS or PKCS12. Empty: the JVM's default type. |

## Kafka

| Key | Type | Default | Valid values | Importance | Description |
|---|---|---|---|---|---|
| `topic` | string | none | a Kafka topic name: letters, digits, '.', '_' or '-' | medium | Target topic. Defaults to &lt;topic.prefix&gt;.&lt;database&gt;.&lt;table&gt;. |
| `topic.prefix` | string | "" | letters, digits, '.', '_' or '-', not starting or ending with '.' | medium | Prefix of the default topic and of the record schema names. |
| `tripwire.kafka.bootstrap.servers` | string | "" |  | medium | Kafka brokers of the topic, for the total-loss tripwire: at start, with no committed offsets, the connector reads the topic's last records and stops if they carry this epoch. Empty turns it off. Other tripwire.kafka.* settings (security, SASL) go to its consumer. |

## Reading

| Key | Type | Default | Valid values | Importance | Description |
|---|---|---|---|---|---|
| `mode` | string | `snapshot_then_incremental` | [snapshot, incremental, snapshot_then_incremental] | high | snapshot: existing rows only; incremental: rows inserted from now on; snapshot_then_incremental: both. |
| `max.rows.per.transaction` | long | `100000` | [1000,...,10000000] | high | Most rows in one unit of work and one Kafka transaction. |
| `poll.interval.ms` | long | `250` | [10,...,60000] | medium | How long a task sleeps when it has nothing to read. |
| `coverage.timeout.ms` | long | `300000` | [1000,...] | medium | How long a read may keep failing its coverage check before the task stops. |
| `transient.retry.timeout.ms` | long | `600000` | [-1,...] | medium | How long temporary ClickHouse errors are retried; -1 means forever. |
| `read.retries` | int | `5` | [0,...,100] | low | Retries of one failed read inside a poll. |
| `fail.on.attach.below.version` | string | `26.8` | major.minor, e.g. 26.8 | low | Servers below this version stop the connector on ATTACH or REPLACE PARTITION. |
| `epoch` | long | `0` | [0,...] | low | Written to the ch.ep header. Raise it only together with an offset reset. |
| `slow.poll.warn.ms` | long | `60000` | [1000,...] | low | Log a warning when one poll takes longer than this. |
| `reader.threads` | int | `2` | [1,...,4] | medium | Units each task reads at once. Commits stay one transaction per unit, in the order the units were picked. A task holds about reader.threads x max.rows.per.transaction rows. |

## Catch-up

| Key | Type | Default | Valid values | Importance | Description |
|---|---|---|---|---|---|
| `catchup.min.blocks` | long | `64` | [1,...] | low | Undelivered blocks in a partition before a catch-up round is planned. |
| `catchup.round.min.rows` | long | `5000000` | [1,...] | low | Undelivered rows in a partition before a catch-up round is planned. |
| `catchup.min.interval.ms` | long | `30000` | [0,...] | low | Shortest time between two catch-up rounds. |
| `catchup.check.interval.ms` | long | `5000` | [1000,...] | low | How often the connector checks the tasks' plans against the committed offsets, and for a backlog. |

## Records

| Key | Type | Default | Valid values | Importance | Description |
|---|---|---|---|---|---|
| `record.key.columns` | list | "" |  | medium | Columns that form the record key. Empty means a null key. |
| `schema.type.labels` | string | `debezium` | [debezium, clickhouse] | low | Logical-type names used in the record schemas. |
| `bigint.mode` | string | `decimal` | [decimal, string] | low | How UInt64 and 128/256-bit integers are sent. |
| `map.mode` | string | `strict` | [strict, entries] | low | strict: a Map with duplicate keys fails; entries: send a list of entries. |
