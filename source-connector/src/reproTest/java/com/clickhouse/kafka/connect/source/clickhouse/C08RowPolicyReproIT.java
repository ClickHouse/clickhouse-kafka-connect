package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.error.SourceConnectorException;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.validation.Validated;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * C08: a row policy on the connector's principal makes a filtered read pass as complete.
 *
 * <p>Scenario, on ClickHouse 25.8: a table with both block settings holds one fresh part of 100
 * rows. The operator adds {@code CREATE ROW POLICY ... FOR SELECT USING id < 20 TO <connector
 * user>}. Connecting as that user, the table checks run as at start, then the fresh part is read by
 * name. The connector must not deliver a filtered read as the whole part: either the checks refuse
 * the table, or the read is refused or not complete. Now the checks pass, and the read returns 20
 * rows with the part's marker, so it is complete and the block would commit as delivered with 80
 * rows never sent.
 *
 * <p>Fails until C08 is fixed.
 */
class C08RowPolicyReproIT {

    private static final String BLOCK_SETTINGS =
            " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1";
    private static final int ROWS = 100;
    private static final int VISIBLE = 20;

    private ClickHouseConnection admin;
    private String database;
    private String user;
    private final String password = "c08-" + UUID.randomUUID();

    @BeforeEach
    void tableWithARowPolicyOnTheConnectorUser() throws InterruptedException {
        admin = ClickHouseServer.connect();
        database = ClickHouseServer.newDatabase(admin);
        user = "src_" + database;
        sql(
                "CREATE TABLE {db}.t (id UInt64, s String) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql("SYSTEM STOP MERGES {db}.t");
        sql("INSERT INTO {db}.t SELECT number, 'a' FROM numbers(" + ROWS + ")");
        sql("CREATE USER " + user + " IDENTIFIED BY '" + password + "'");
        sql("GRANT SELECT ON {db}.* TO " + user);
        sql("GRANT SELECT ON system.* TO " + user);
        sql(
                "CREATE ROW POLICY lim_"
                        + database
                        + " ON {db}.t FOR SELECT USING id < "
                        + VISIBLE
                        + " TO "
                        + user);
        Thread.sleep(2_100); // a part counts as present once older than one second
    }

    @AfterEach
    void dropAll() {
        sql("DROP ROW POLICY IF EXISTS lim_" + database + " ON {db}.t");
        sql("DROP USER IF EXISTS " + user);
        sql("DROP DATABASE IF EXISTS " + database);
        admin.close();
    }

    private void sql(String statement) {
        admin.execute(statement.replace("{db}", database));
    }

    @Test
    void aReadFilteredByARowPolicyIsNeverComplete() {
        Map<String, String> props = ClickHouseServer.props(database, "t");
        props.put(SourceConfig.USER, user);
        props.put(SourceConfig.PASSWORD, password);
        SourceConfig config = new SourceConfig(props);
        try (ClickHouseConnection connection = ClickHouseConnection.open(config)) {
            ClickHouseMetadata metadata = new ClickHouseMetadata(connection, config);
            List<Part> parts = metadata.activeParts();
            assertEquals(1, parts.size(), "setup: one fresh part " + parts);
            Part part = parts.get(0);
            assertEquals(ROWS, part.rows(), "setup: system.parts shows every row to the user");

            TableSnapshot snapshot;
            try {
                snapshot = metadata.snapshot();
            } catch (SourceConnectorException refused) {
                return; // fixed: refused at start
            }
            List<Violation> problems =
                    Validators.builtIn().get(ValidatorKey.TABLE).validate(snapshot).violations();
            if (!problems.isEmpty()) {
                return; // fixed: the table checks refuse the table
            }

            TableInfo info = snapshot.table().orElseThrow();
            ClickHouseUnitSource source =
                    ClickHouseUnitSource.open(
                            connection,
                            config,
                            ReadShape.of(snapshot.columns()),
                            info,
                            Validated.reads(Validators.builtIn(), info.sortingKeyExpressions()));
            ReadResult result;
            try {
                result = source.read(ReadUnit.freshPart("all", part.name(), part.minBlock()));
            } catch (SourceConnectorException refused) {
                return; // fixed: the read is refused
            }
            assertTrue(
                    !result.isComplete() || result.rows().size() == part.rows(),
                    "C08: a row policy on the connector's user hid "
                            + (part.rows() - result.rows().size())
                            + " of the "
                            + part.rows()
                            + " rows of "
                            + part.name()
                            + ", yet the table checks passed and the fresh-part read is complete"
                            + " with "
                            + result.rows().size()
                            + " rows, so the block would commit as delivered");
        }
    }
}
