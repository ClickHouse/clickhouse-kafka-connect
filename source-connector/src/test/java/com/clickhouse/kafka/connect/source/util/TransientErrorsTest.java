package com.clickhouse.kafka.connect.source.util;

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

    private static ServerException server(int code) {
        return new ServerException(code, "Code: " + code, 500, "q1");
    }

    @Test
    void connectionRefusedIsTransient() {
        assertTrue(TransientErrors.isTransient(new ConnectException("Connection refused")));
        assertTrue(
                TransientErrors.isTransient(
                        new ConnectionInitiationException(
                                "can't connect", new ConnectException())));
    }

    @Test
    void socketTimeoutIsTransientEvenWhenWrapped() {
        assertTrue(
                TransientErrors.isTransient(
                        new CompletionException(
                                new ClientException("read failed", new SocketTimeoutException()))));
    }

    @ParameterizedTest
    @ValueSource(ints = {159, 202, 209, 210, 241, 279, 999})
    void retriableServerErrorsAreTransient(int code) {
        assertTrue(TransientErrors.isTransient(server(code)));
    }

    @ParameterizedTest
    @ValueSource(ints = {47, 60, 62, 53})
    void queryErrorsAreNotTransient(int code) {
        // UNKNOWN_IDENTIFIER, UNKNOWN_TABLE, SYNTAX_ERROR, TYPE_MISMATCH
        assertFalse(TransientErrors.isTransient(server(code)));
    }

    @Test
    void programmingErrorsAreNotTransient() {
        assertFalse(TransientErrors.isTransient(new IllegalStateException("bug")));
        assertFalse(TransientErrors.isTransient(new NullPointerException()));
    }

    @Test
    void sslProblemsAreNotTransient() {
        assertFalse(
                TransientErrors.isTransient(
                        new TransportException(
                                "SSL Problem", new SSLHandshakeException("bad cert"), "q1")));
    }

    @ParameterizedTest
    @ValueSource(ints = {502, 503, 504})
    void gatewayErrorsAreTransient(int httpStatus) {
        assertTrue(
                TransientErrors.isTransient(
                        new ServerException(0, "Bad Gateway", httpStatus, "q1")));
    }

    @Test
    void otherHttpErrorsWithoutACodeAreNotTransient() {
        assertFalse(TransientErrors.isTransient(new ServerException(0, "Forbidden", 403, "q1")));
    }
}
