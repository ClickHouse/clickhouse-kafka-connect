package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.client.api.Client;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ClickHouseConnectionTest {

    private static final RuntimeException CLOSE_FAILED = new RuntimeException("close failed");

    private static AutoCloseable failingClose(Exception failure) {
        return () -> {
            throw failure;
        };
    }

    @Test
    void errorFromTheReadSurvivesAFailingClose() {
        AssertionError read = new AssertionError("read failed");
        AssertionError thrown =
                assertThrows(
                        AssertionError.class,
                        () ->
                                ClickHouseConnection.closing(
                                        failingClose(CLOSE_FAILED),
                                        () -> {
                                            throw read;
                                        }));
        assertSame(read, thrown);
        assertSame(CLOSE_FAILED, thrown.getSuppressed()[0]);
    }

    @Test
    void checkedExceptionThrownSneakilySurvivesAFailingClose() {
        java.io.IOException read = new java.io.IOException("socket reset");
        Exception thrown =
                assertThrows(
                        Exception.class,
                        () ->
                                ClickHouseConnection.closing(
                                        failingClose(CLOSE_FAILED), () -> sneakyThrow(read)));
        assertSame(read, thrown);
        assertSame(CLOSE_FAILED, thrown.getSuppressed()[0]);
    }

    @SuppressWarnings("unchecked")
    private static <T, E extends Throwable> T sneakyThrow(Throwable e) throws E {
        throw (E) e;
    }

    @Test
    void closeFailureAloneIsReported() {
        IllegalStateException thrown =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                ClickHouseConnection.closing(
                                        failingClose(CLOSE_FAILED), () -> "rows"));
        assertSame(CLOSE_FAILED, thrown.getCause());
    }

    @Test
    void interruptedCloseRestoresTheInterruptFlag() {
        assertThrows(
                IllegalStateException.class,
                () ->
                        ClickHouseConnection.closing(
                                failingClose(new InterruptedException()), () -> "rows"));
        assertTrue(Thread.interrupted());
    }

    @Test
    void bodyResultIsReturnedAndTheResourceClosed() {
        boolean[] closed = {false};
        assertEquals("rows", ClickHouseConnection.closing(() -> closed[0] = true, () -> "rows"));
        assertTrue(closed[0]);
    }

    @Test
    void theTrustStoreReachesTheClient(@TempDir Path dir) throws Exception {
        Path store = dir.resolve("trust.p12");
        KeyStore empty = KeyStore.getInstance("PKCS12");
        empty.load(null, null);
        try (OutputStream out = Files.newOutputStream(store)) {
            empty.store(out, "changeit".toCharArray());
        }
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        props.put("clickhouse.ssl", "true");
        props.put("clickhouse.ssl.truststore.location", store.toString());
        props.put("clickhouse.ssl.truststore.password", "changeit");
        props.put("clickhouse.ssl.truststore.type", "PKCS12");
        try (Client client = ClickHouseConnection.builder(new SourceConfig(props)).build()) {
            Map<String, String> settings = client.getConfiguration();
            assertEquals(store.toString(), settings.get("trust_store"));
            assertEquals("PKCS12", settings.get("key_store_type"));
            assertEquals("STRICT", settings.getOrDefault("ssl_mode", "STRICT"));
        }
    }

    @Test
    void withoutATrustStoreTheClientUsesTheJvmDefault() {
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        try (Client client = ClickHouseConnection.builder(new SourceConfig(props)).build()) {
            assertFalse(client.getConfiguration().containsKey("trust_store"));
        }
    }
}
