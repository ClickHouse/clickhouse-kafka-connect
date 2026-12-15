package com.clickhouse.kafka.connect.source.record;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.RowId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;

/**
 * Builds one Kafka record per ClickHouse row. The value holds every selected column; the key is
 * null unless key columns are configured; the partition is left to Kafka's partitioner. The headers
 * name the row, so every record can be traced back to it.
 */
public final class RecordBuilder {

    /** {@code partition:block:offset} of the row. */
    public static final String ID_HEADER = "ch.id";

    /** Always {@code c}: every record is an inserted row. */
    public static final String OP_HEADER = "ch.op";

    /** The configured epoch, raised only together with an offsets reset. */
    public static final String EPOCH_HEADER = "ch.ep";

    private static final String INSERT = "c";

    private final String topic;
    private final String epoch;
    private final List<String> names;
    private final List<ColumnType> types;
    private final Schema valueSchema;
    private final Schema keySchema;
    private final int[] keyIndexes;

    /**
     * @param tableColumns the table's columns in table order; only {@linkplain Column#isSelected()
     *     selected} ones are sent, in the order the reader returns them
     * @throws ConfigException if a key column isn't a selected column
     */
    public RecordBuilder(SourceConfig config, List<Column> tableColumns) {
        TypeMapping mapping =
                new TypeMapping(config.typeLabels(), config.bigIntMode(), config.mapMode());
        List<Column> columns =
                tableColumns.stream().filter(Column::isSelected).collect(Collectors.toList());
        this.topic = config.topic();
        this.epoch = Long.toString(config.epoch());
        this.names = columns.stream().map(Column::name).collect(Collectors.toUnmodifiableList());
        this.types = new ArrayList<>();
        String prefix = config.topicPrefix();
        String schemaName =
                (prefix.isEmpty() ? "" : prefix + ".") + config.database() + "." + config.table();
        SchemaBuilder value = SchemaBuilder.struct().name(schemaName + ".Value");
        for (Column column : columns) {
            ColumnType type = mapping.of(column.name(), column.type());
            types.add(type);
            value.field(column.name(), type.schema());
        }
        this.valueSchema = value.build();

        List<String> keyColumns = config.recordKeyColumns();
        this.keyIndexes = new int[keyColumns.size()];
        SchemaBuilder key = SchemaBuilder.struct().name(schemaName + ".Key");
        for (int i = 0; i < keyColumns.size(); i++) {
            String name = keyColumns.get(i);
            int index = names.indexOf(name);
            if (index < 0) {
                throw new ConfigException(
                        SourceConfig.RECORD_KEY_COLUMNS,
                        name,
                        "not a column the connector sends; use stored columns of "
                                + config.database()
                                + "."
                                + config.table());
            }
            keyIndexes[i] = index;
            key.field(name, types.get(index).schema());
        }
        this.keySchema = keyColumns.isEmpty() ? null : key.build();
    }

    public Schema valueSchema() {
        return valueSchema;
    }

    /** The key schema, or null without key columns. */
    public Schema keySchema() {
        return keySchema;
    }

    public SourceRecord build(
            ReadRow row,
            Map<String, ?> sourcePartition,
            Map<String, ?> sourceOffset,
            long timestampMs) {
        List<Object> values = row.values();
        Struct value = new Struct(valueSchema);
        List<Object> converted = new ArrayList<>(values.size());
        RowId id = row.id();
        String identity = id.partition() + ":" + id.block() + ":" + id.offset();
        for (int i = 0; i < names.size(); i++) {
            Object v;
            try {
                v = types.get(i).toConnect(values.get(i));
            } catch (DataException e) {
                throw new DataException("row " + identity + ": " + e.getMessage(), e);
            }
            converted.add(v);
            value.put(names.get(i), v);
        }
        Struct key = null;
        if (keySchema != null) {
            key = new Struct(keySchema);
            for (int index : keyIndexes) {
                key.put(names.get(index), converted.get(index));
            }
        }
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString(ID_HEADER, identity);
        headers.addString(OP_HEADER, INSERT);
        headers.addString(EPOCH_HEADER, epoch);
        return new SourceRecord(
                sourcePartition,
                sourceOffset,
                topic,
                null,
                keySchema,
                key,
                valueSchema,
                value,
                timestampMs,
                headers);
    }
}
