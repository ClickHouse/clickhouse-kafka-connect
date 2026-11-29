# Choosing a Kafka Connect converter

Choose the converter that matches the bytes already present on the Kafka topic. A converter selects the input format; it is not a general transformation step. In particular, do not use `JsonConverter` or `StringConverter` for Avro or Protobuf payloads, and do not convert Avro to JSON only as a sink workaround.

## Overview

| Kafka value input | Converter to configure | Insert path | Use it when | Main limitation |
| --- | --- | --- | --- | --- |
| Plain JSON objects without a Connect schema envelope | `org.apache.kafka.connect.json.JsonConverter` with `value.converter.schemas.enable=false` | `JSONEachRow` | Application JSON or flattened CDC JSON should map to table columns by field name | No Connect schema, so `auto.evolve` is unavailable and every record is serialized as JSON text |
| JSON with an embedded Connect schema (`schema` + `payload`) | `JsonConverter` with `value.converter.schemas.enable=true` | Schema-based insert, normally RowBinary | Producers already emit typed Connect schema envelopes | Fails or misreads data when the topic actually contains plain JSON without the envelope |
| Avro or Protobuf with Schema Registry | The corresponding Avro or Protobuf converter | Schema-based insert, normally RowBinary | A schema-registry pipeline needs typed values and schema evolution | Outside the JSON/StringConverter decision; converting it through JSON adds cost and can lose type fidelity |
| Preformatted CSV, TSV, or JSONEachRow text | `org.apache.kafka.connect.storage.StringConverter` with `customInsertFormat=true` and a matching `insertFormat` | Direct ClickHouse text input format | Producers already emit the exact row format ClickHouse should parse | The text must exactly match the chosen format; there is no Connect schema or `auto.evolve` support |

All paths insert into an existing ClickHouse table. JSON paths match fields by name; CSV and TSV match values by column position.

## Plain JSON objects

Use this path when values are ordinary JSON objects, for example:

```json
{"user_id": 42, "event_type": "click", "ts": "2026-10-01 12:00:00"}
```

Configure the connector with:

```properties
value.converter=org.apache.kafka.connect.json.JsonConverter
value.converter.schemas.enable=false
```

This is the usual JSON choice because the payload already contains the field names ClickHouse needs. The connector serializes the schemaless value as `JSONEachRow`.

Limitations:

- `auto.evolve=true` is not supported because schemaless JSON has no Connect schema.
- Nested JSON must still match the table design or be reshaped before the sink.
- The connector pays JSON serialization cost for every record. For high-volume topics, compare this with preformatted text or a schema-based binary path instead of assuming either is faster.

If `value.converter.schemas.enable=true` is set for this payload shape, the converter expects a `schema`/`payload` envelope and plain JSON records fail before they reach the sink.

## JSON with a Connect schema envelope

Use this path only when producers emit Kafka Connect JSON envelopes, for example:

```json
{
  "schema": {
    "type": "struct",
    "fields": [
      {"field": "user_id", "type": "int64"},
      {"field": "event_type", "type": "string"}
    ]
  },
  "payload": {"user_id": 42, "event_type": "click"}
}
```

Configure the connector with:

```properties
value.converter=org.apache.kafka.connect.json.JsonConverter
value.converter.schemas.enable=true
```

The embedded schema puts the record on the schema-based path. That path normally inserts through RowBinary and is the JSON path that can support schema-aware behavior such as `auto.evolve`.

Limitations:

- This is not the right setting for plain JSON objects. Enable it only when the envelope is present in every record.
- JSON text remains less compact than a binary schema-registry format for dense typed pipelines.
- `bypassRowBinary=true` can force `JSONEachRow` on this schema-based path, but it does not make the record schemaless and is not a substitute for choosing the correct converter.

## Preformatted CSV, TSV, or JSONEachRow text

Use `StringConverter` when the producer already writes rows in the exact text format ClickHouse should parse. For example, when a CSV value already looks like:

```text
42,click,2026-10-01 12:00:00
```

configure the connector with:

```properties
value.converter=org.apache.kafka.connect.storage.StringConverter
customInsertFormat=true
insertFormat=CSV
```

Use `insertFormat=TSV` for tab-separated rows. Use `insertFormat=JSON` when each value is already one JSONEachRow object and you want ClickHouse to parse that text directly instead of using `JsonConverter` to deserialize and reserialize it.

This path avoids most Connect-side conversion work. It is useful for high-throughput pipelines whose producers already generate ClickHouse-ready rows.

Limitations:

- `customInsertFormat=true` and a non-default `insertFormat` are required. Without them, string records fail at runtime with `using org.apache.kafka.connect.storage.StringConverter, but did not enable.`
- CSV and TSV are positional. Column order, quoting, null representation, and escaping must match the target table and ClickHouse input format.
- `insertFormat=JSON` means ClickHouse `JSONEachRow` text; it does not mean a Kafka Connect schema envelope.
- There is no Connect schema, so `auto.evolve` is unsupported.
- Lower Connect CPU does not guarantee lower end-to-end cost: ClickHouse still parses CSV, TSV, or JSON text. Validate batch size, ClickHouse CPU, and consumer lag before choosing this path for performance.

## Avro and Protobuf

Avro and Protobuf are separate schema-registry input formats, not inputs for `JsonConverter` or `StringConverter`. Use the appropriate Schema Registry converter and the schema-based insert path described in the [public Kafka Connect Sink documentation](https://clickhouse.com/docs/en/integrations/kafka/clickhouse-kafka-connect-sink).

Do not convert Avro or Protobuf to JSON merely to make this sink consume it. That conversion belongs upstream only if the pipeline deliberately changes its data contract; it adds serialization cost and can lose schema or type information. `bypassRowBinary=true` is an insert-format option for already schema-based records, not an Avro-to-JSON conversion feature.

## Quick failure checks

| Symptom | Likely cause | Correction |
| --- | --- | --- |
| Records fail before insert with schema-envelope errors | Plain JSON is consumed with `value.converter.schemas.enable=true` | Set it to `false`, or change the producer to emit real Connect envelopes |
| Runtime error says StringConverter was not enabled | `customInsertFormat` or `insertFormat` is missing | Set `customInsertFormat=true` and `insertFormat` to `CSV`, `TSV`, or `JSON` |
| ClickHouse rejects rows as malformed | `insertFormat` does not match the text payload | Validate one record with `clickhouse-client` using the same ClickHouse format |
| Values land in wrong columns | CSV/TSV column order does not match the table | Fix producer column order or use a name-based JSON path |
| New fields do not evolve the table | The input is schemaless JSON or StringConverter text | Use a schema-based input format for `auto.evolve` |

## Further reading

- [ClickHouse Kafka Connect Sink documentation](https://clickhouse.com/docs/en/integrations/kafka/clickhouse-kafka-connect-sink)
- [`docs/DESIGN.md`](./DESIGN.md) for connector architecture and exactly-once behavior
- [`Support Scripts.md`](../Support%20Scripts.md) for complete connector configuration examples
