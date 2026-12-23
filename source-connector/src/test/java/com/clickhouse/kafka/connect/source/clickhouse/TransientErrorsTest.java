package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.ConnectionInitiationException;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.TransportException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.util.concurrent.CompletionException;
import javax.net.ssl.SSLHandshakeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TransientErrorsTest {

    // stands in for SourceConnectorException, which the task passes in
    private static final class Stop extends RuntimeException {
        Stop(Throwable cause) {
            super("stop", cause);
        }
    }

    private static final Class<Stop> STOP = Stop.class;

    @Test
    void stopWrappingANetworkFailureIsNotTransient() {
        assertFalse(TransientErrors.isTransient(new Stop(new SocketTimeoutException()), STOP));
        assertFalse(
                TransientErrors.isTransient(
                        new CompletionException(new Stop(new SocketTimeoutException())), STOP));
    }

    @Test
    void memoryLimitIsNotTransient() {
        // the client marks 241 as retryable itself; it has its own short budget instead
        assertTrue(server(241).isRetryable());
        assertFalse(TransientErrors.isTransient(server(241), STOP));
        assertTrue(TransientErrors.isMemoryLimit(server(241), STOP));
        assertTrue(TransientErrors.isMemoryLimit(new ClientException("read", server(241)), STOP));
        assertFalse(TransientErrors.isMemoryLimit(new Stop(server(241)), STOP));
        assertFalse(TransientErrors.isMemoryLimit(server(159), STOP));
    }

    private static ServerException server(int code) {
        return new ServerException(code, "Code: " + code, 500, "q1");
    }

    @Test
    void connectionRefusedIsTransient() {
        assertTrue(TransientErrors.isTransient(new ConnectException("Connection refused"), STOP));
        assertTrue(
                TransientErrors.isTransient(
                        new ConnectionInitiationException("can't connect", new ConnectException()),
                        STOP));
    }

    @Test
    void socketTimeoutIsTransientEvenWhenWrapped() {
        assertTrue(
                TransientErrors.isTransient(
                        new CompletionException(
                                new ClientException("read failed", new SocketTimeoutException())),
                        STOP));
    }

    @ParameterizedTest
    @ValueSource(ints = {159, 202, 209, 210, 279, 999})
    void retriableServerErrorsAreTransient(int code) {
        assertTrue(TransientErrors.isTransient(server(code), STOP));
    }

    @ParameterizedTest
    @ValueSource(ints = {47, 60, 62, 53})
    void queryErrorsAreNotTransient(int code) {
        // UNKNOWN_IDENTIFIER, UNKNOWN_TABLE, SYNTAX_ERROR, TYPE_MISMATCH
        assertFalse(TransientErrors.isTransient(server(code), STOP));
    }

    @Test
    void programmingErrorsAreNotTransient() {
        assertFalse(TransientErrors.isTransient(new IllegalStateException("bug"), STOP));
        assertFalse(TransientErrors.isTransient(new NullPointerException(), STOP));
    }

    @Test
    void sslProblemsAreNotTransient() {
        assertFalse(
                TransientErrors.isTransient(
                        new TransportException(
                                "SSL Problem", new SSLHandshakeException("bad cert"), "q1"),
                        STOP));
    }

    @ParameterizedTest
    @ValueSource(ints = {502, 503, 504})
    void gatewayErrorsAreTransient(int httpStatus) {
        assertTrue(
                TransientErrors.isTransient(
                        new ServerException(0, "Bad Gateway", httpStatus, "q1"), STOP));
    }

    @Test
    void otherHttpErrorsWithoutACodeAreNotTransient() {
        assertFalse(
                TransientErrors.isTransient(new ServerException(0, "Forbidden", 403, "q1"), STOP));
    }
}
