package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.model.UnitSource;

/** What a running task works with; closing it closes the connection. */
public final class TaskParts implements AutoCloseable {

    private final ClickHouseConnection connection;
    private final UnitSource reads;
    private final RecordBuilder records;

    TaskParts(ClickHouseConnection connection, UnitSource reads, RecordBuilder records) {
        this.connection = connection;
        this.reads = reads;
        this.records = records;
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
