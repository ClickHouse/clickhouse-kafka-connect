package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.Mark;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * C28: the marks query reads a DateTime64 sort key as {@code toUnixTimestamp64Nano(col)}, which
 * throws {@code DECIMAL_OVERFLOW} (code 407, not retried) for any value after 2262-04-11
 * 23:47:16.854775807, so planning fails on every attempt for a table with one such key value.
 *
 * <p>Scenario: on ClickHouse 25.8, a table ordered by {@code (expiry DateTime64(3), id)} holds a
 * 2299-12-31 sentinel row next to ordinary ones; {@link ClickHouseMetadata#marks} is asked for the
 * cuts over {@code expiry}. Once fixed, every cut is a literal that finds its own rows.
 *
 * <p>Fails until C28 is fixed.
 */
class C28DateTime64OverflowReproIT {

    private ClickHouseConnection connection;
    private String database;

    @BeforeEach
    void createDatabase() {
        connection = ClickHouseServer.connect();
        database = ClickHouseServer.newDatabase(connection);
    }

    @AfterEach
    void dropDatabase() {
        connection.execute("DROP DATABASE IF EXISTS " + database);
        connection.close();
    }

    @Test
    void aDateTime64KeyAfter2262IsCutOn() {
        connection.execute(
                "CREATE TABLE "
                        + database
                        + ".t (expiry DateTime64(3, 'UTC'), id UInt64) ENGINE = MergeTree"
                        + " ORDER BY (expiry, id) SETTINGS index_granularity = 1,"
                        + " enable_block_number_column = 1, enable_block_offset_column = 1");
        connection.execute(
                "INSERT INTO "
                        + database
                        + ".t VALUES ('2026-01-01 00:00:00.500', 1), ('2100-01-01 00:00:00', 2),"
                        + " ('2299-12-31 23:59:59.123', 3)");
        ClickHouseMetadata metadata =
                new ClickHouseMetadata(
                        connection, new SourceConfig(ClickHouseServer.props(database, "t")));
        List<Mark> marks;
        try {
            marks = metadata.marks(metadata.activeParts(), 1);
        } catch (RuntimeException e) {
            Throwable root = e;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            fail(
                    "C28: the marks query failed for a DateTime64 key value after 2262-04-11: "
                            + root.getMessage().lines().findFirst().orElse(""),
                    e);
            return;
        }
        for (Mark mark : marks) {
            String literal = mark.cut().orElseThrow().get(0);
            long rows =
                    connection
                            .query(
                                    "SELECT count() AS c FROM "
                                            + database
                                            + ".t WHERE expiry = "
                                            + literal,
                                    Map.of())
                            .get(0)
                            .getLong("c");
            assertTrue(rows > 0, "C28: the cut " + literal + " finds no row of its granule");
        }
    }
}
