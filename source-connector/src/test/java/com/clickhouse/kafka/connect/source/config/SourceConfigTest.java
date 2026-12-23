package com.clickhouse.kafka.connect.source.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.ClickHouseSourceConnector;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class SourceConfigTest {

    private static Map<String, String> required() {
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        return props;
    }

    private static SourceConfig with(String key, String value) {
        Map<String, String> props = required();
        props.put(key, value);
        return new SourceConfig(props);
    }

    @ParameterizedTest
    @CsvSource({
        "clickhouse.user, default",
        "clickhouse.cluster, auto",
        "clickhouse.socket.timeout.ms, 120000",
        "topic.prefix, ''",
        "mode, snapshot_then_incremental",
        "max.rows.per.transaction, 100000",
        "poll.interval.ms, 250",
        "coverage.timeout.ms, 300000",
        "transient.retry.timeout.ms, 600000",
        "read.retries, 5",
        "fail.on.attach.below.version, 26.8",
        "epoch, 0",
        "slow.poll.warn.ms, 60000",
        "catchup.min.blocks, 64",
        "catchup.round.min.rows, 5000000",
        "catchup.min.interval.ms, 30000",
        "catchup.check.interval.ms, 5000",
        "schema.type.labels, debezium",
        "bigint.mode, decimal",
        "map.mode, strict",
        "reader.threads, 2",
        "clickhouse.ssl, false",
        "clickhouse.ssl.truststore.location, null",
        "clickhouse.ssl.truststore.type, ''"
    })
    void defaults(String key, String expected) {
        assertEquals(expected, String.valueOf(new SourceConfig(required()).values().get(key)));
    }

    @ParameterizedTest
    @CsvSource({
        "clickhouse.url, ftp://host",
        "clickhouse.url, not a url",
        "mode, cdc",
        "max.rows.per.transaction, 999",
        "max.rows.per.transaction, 10000001",
        "poll.interval.ms, 9",
        "coverage.timeout.ms, 999",
        "transient.retry.timeout.ms, -2",
        "read.retries, 101",
        "fail.on.attach.below.version, 26",
        "epoch, -1",
        "schema.type.labels, avro",
        "bigint.mode, long",
        "map.mode, lenient",
        "reader.threads, 0",
        "reader.threads, 5"
    })
    void rejects(String key, String value) {
        assertThrows(ConfigException.class, () -> with(key, value));
    }

    @ParameterizedTest
    @ValueSource(strings = {"clickhouse.url", "clickhouse.database", "clickhouse.table"})
    void requiredKeysAreRequired(String key) {
        Map<String, String> props = required();
        props.remove(key);
        ConfigException e = assertThrows(ConfigException.class, () -> new SourceConfig(props));
        assertTrue(e.getMessage().contains(key), e.getMessage());
    }

    @Test
    void topicDefaultsToDatabaseAndTable() {
        assertEquals("shop.orders", new SourceConfig(required()).topic());
    }

    @Test
    void topicPrefixIsPrepended() {
        assertEquals("ch.shop.orders", with("topic.prefix", "ch").topic());
    }

    @Test
    void explicitTopicWins() {
        assertEquals("orders", with("topic", "orders").topic());
    }

    @Test
    void typedGettersReadTheirKeys() {
        SourceConfig config = with("mode", "incremental");
        assertEquals(Mode.INCREMENTAL, config.mode());
        assertEquals(100_000L, config.maxRowsPerTransaction());
        assertEquals(BigIntMode.DECIMAL, config.bigIntMode());
        assertEquals(MapMode.STRICT, config.mapMode());
        assertEquals(TypeLabels.DEBEZIUM, config.typeLabels());
    }

    @Test
    void transientRetryForeverIsMinusOne() {
        assertEquals(-1L, with("transient.retry.timeout.ms", "-1").transientRetryTimeoutMs());
    }

    @Test
    void recordKeyColumnsDefaultToNone() {
        assertEquals(List.of(), new SourceConfig(required()).recordKeyColumns());
        assertEquals(
                List.of("id", "tenant"),
                with("record.key.columns", "id, tenant").recordKeyColumns());
    }

    @Test
    void trustStoreSettingsAreReadAndItsPasswordIsHidden() {
        Map<String, String> props = required();
        props.put("clickhouse.ssl", "true");
        props.put("clickhouse.ssl.truststore.location", "/etc/ch/trust.p12");
        props.put("clickhouse.ssl.truststore.password", "s3cret");
        props.put("clickhouse.ssl.truststore.type", "PKCS12");
        SourceConfig config = new SourceConfig(props);
        assertTrue(config.ssl());
        assertEquals("/etc/ch/trust.p12", config.trustStoreLocation().orElseThrow());
        assertEquals("s3cret", config.trustStorePassword());
        assertEquals("PKCS12", config.trustStoreType());
        assertFalse(config.values().toString().contains("s3cret"));
    }

    @Test
    void noTrustStoreMeansTheJvmDefault() {
        SourceConfig config = new SourceConfig(required());
        assertFalse(config.ssl());
        assertTrue(config.trustStoreLocation().isEmpty());
        assertEquals("", config.trustStorePassword());
    }

    @Test
    void passwordIsNotPrintedByToString() {
        SourceConfig config = with("clickhouse.password", "s3cret");
        assertEquals("s3cret", config.password());
        assertFalse(config.values().toString().contains("s3cret"));
    }

    @Test
    void connectorExposesTheConfigDef() {
        assertSame(SourceConfig.CONFIG_DEF, new ClickHouseSourceConnector().config());
    }

    @ParameterizedTest
    @CsvSource({
        "topic, ''",
        "topic, orders!",
        "topic.prefix, ch.",
        "topic.prefix, .ch",
        "topic.prefix, c h"
    })
    void rejectsInvalidTopicNames(String key, String value) {
        assertThrows(ConfigException.class, () -> with(key, value));
    }

    @Test
    void topicDefaultsToNone() {
        assertEquals(null, new SourceConfig(required()).values().get("topic"));
    }
}
