package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseServer;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Each running check, triggered on purpose on a scratch database of a 25.8 server. */
class RuntimeRulesIT {

    private static final String TABLE =
            "CREATE TABLE {db}.t (id UInt64, p UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY id"
                    + " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1";

    private ClickHouseConnection connection;
    private String database;
    private ClickHouseMetadata metadata;
    private String uuidAtStart;

    @BeforeEach
    void createTable() {
        connection = ClickHouseServer.connect();
        database = ClickHouseServer.newDatabase(connection);
        sql(TABLE);
        sql("INSERT INTO {db}.t VALUES (1, 1), (2, 2)");
        metadata =
                new ClickHouseMetadata(
                        connection, new SourceConfig(ClickHouseServer.props(database, "t")));
        uuidAtStart = metadata.eligibility().table().orElseThrow().uuid();
    }

    @AfterEach
    void dropDatabase() {
        connection.execute("DROP DATABASE IF EXISTS " + database);
        connection.close();
    }

    private void sql(String statement) {
        connection.execute(statement.replace("{db}", database));
    }

    private Optional<Violation> check() {
        PollCycle cycle = PollCycle.of(metadata.eligibility(), uuidAtStart);
        return Validators.builtIn().get(ValidatorKey.RUNTIME).firstViolation(cycle);
    }

    private Violation stop(String ruleId, ReasonCode reason) {
        Violation violation = check().orElseThrow();
        assertEquals(ruleId, violation.ruleId(), violation.toString());
        assertEquals(reason, violation.reason());
        return violation;
    }

    @Test
    void anUnchangedTablePasses() {
        sql("INSERT INTO {db}.t VALUES (3, 1)");
        sql("OPTIMIZE TABLE {db}.t FINAL");
        assertEquals(Optional.empty(), check());
    }

    @Test
    void aBlockSettingTurnedOffWhileRunningStops() {
        sql("ALTER TABLE {db}.t MODIFY SETTING enable_block_number_column = 0");
        Violation violation = stop("runtime.eligibility", ReasonCode.SETTINGS);
        assertTrue(violation.message().contains("enable_block_number_column = 1"));
    }

    @Test
    void aTableCreatedAgainUnderItsNameStops() {
        sql("DROP TABLE {db}.t SYNC");
        assertTrue(
                stop("runtime.eligibility", ReasonCode.SETTINGS).message().contains("not found"));
        sql(TABLE);
        stop("runtime.table-identity", ReasonCode.SETTINGS);
    }
}
