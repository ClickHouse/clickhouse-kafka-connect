package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.TableHistory;
import com.clickhouse.kafka.connect.source.model.UnitSource;

/** What a running task works with; closing it closes the connection. */
public final class TaskParts implements AutoCloseable {

    private final ClickHouseConnection connection;
    private final UnitSource reads;
    private final RecordBuilder records;
    private final MetadataSource metadata;
    private final TableHistory history;
    private final String tableUuid;
    private final String serverVersion;

    TaskParts(
            ClickHouseConnection connection,
            UnitSource reads,
            RecordBuilder records,
            MetadataSource metadata,
            TableHistory history,
            String tableUuid,
            String serverVersion) {
        this.connection = connection;
        this.reads = reads;
        this.records = records;
        this.metadata = metadata;
        this.history = history;
        this.tableUuid = tableUuid;
        this.serverVersion = serverVersion;
    }

    /** The table's part and query logs, for the running checks. */
    TableHistory history() {
        return history;
    }

    /** {@code version()} of the server, read at start. */
    String serverVersion() {
        return serverVersion;
    }

    /** The table's UUID as the task found it at start. */
    String tableUuid() {
        return tableUuid;
    }

    /** The table's parts, for the slots' new blocks. */
    public MetadataSource metadata() {
        return metadata;
    }

    /** Reads units, checking each before and while it's read. */
    public UnitSource reads() {
        return reads;
    }

    public RecordBuilder records() {
        return records;
    }

    @Override
    public void close() {
        connection.close();
    }
}
