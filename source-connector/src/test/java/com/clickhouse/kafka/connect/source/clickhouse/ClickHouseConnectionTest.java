package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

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
}
