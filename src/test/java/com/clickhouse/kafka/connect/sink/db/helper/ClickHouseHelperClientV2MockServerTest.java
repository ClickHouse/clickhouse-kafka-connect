package com.clickhouse.kafka.connect.sink.db.helper;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.DataStreamWriter;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.config.ClickHouseProxyType;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.kafka.connect.sink.helper.MockClickHouseHttpServer;
import com.clickhouse.kafka.connect.sink.helper.MockClickHouseHttpServer.RecordedRequest;
import com.clickhouse.kafka.connect.sink.helper.MockClickHouseHttpServer.Response;
import com.clickhouse.kafka.connect.util.Utils;
import org.apache.kafka.connect.errors.RetriableException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Runs the client V2 that {@link ClickHouseHelperClient} builds against a mock server, so the tests observe the real
 * client behaviour (request path, internal retries, exception types) and how {@link Utils#handleException} classifies
 * what the client throws.
 */
public class ClickHouseHelperClientV2MockServerTest {

    private static final String DATABASE = "kafka_db";
    private static final String TABLE = "test_table";
    private static final String PAYLOAD = "row-binary-payload";
    private static final String DATABASE_HEADER = "X-ClickHouse-Database";
    private static final String EXCEPTION_CODE_HEADER = "X-ClickHouse-Exception-Code";
    // One attempt plus the client V2 default of 3 retries ("retry" option), which the connector does not override.
    private static final int CLIENT_V2_DEFAULT_ATTEMPTS = 4;

    private MockClickHouseHttpServer server;

    @AfterEach
    public void stopServer() {
        if (server != null) {
            server.close();
        }
    }

    @Test
    @DisplayName("Client V2 sends requests to the root path and passes the database in a header, not in the URL path")
    public void clientV2SendsRequestsToRootPathWithDatabaseHeader() throws IOException {
        server = new MockClickHouseHttpServer(request -> Response.ok(
                "{\"name\":\"id\",\"type\":\"Int32\",\"default_type\":\"\",\"default_expression\":\"\",\"comment\":\"\",\"is_subcolumn\":false}\n"));

        try (ClickHouseHelperClient chc = clientV2()) {
            chc.describeTable(DATABASE, TABLE);
        }

        assertFalse(server.getRecordedRequests().isEmpty());
        for (RecordedRequest request : server.getRecordedRequests()) {
            assertEquals("/", request.getPath(), "Request URI: " + request.getUri());
            assertEquals(DATABASE, request.getHeader(DATABASE_HEADER));
        }
    }

    @Test
    @DisplayName("HTTP 503 without ClickHouse headers: client V2 retries the full insert, then it is retriable only with retryOnSocketException")
    public void serviceUnavailableIsRetriedByClientThenRetriableOnlyWithRetryOnSocketException() throws IOException {
        server = new MockClickHouseHttpServer(request -> Response.of(503, Map.of(), "Service Unavailable"));

        Exception e = insertAndCaptureFailure();

        assertEquals(CLIENT_V2_DEFAULT_ATTEMPTS, server.getRecordedRequests().size());
        for (RecordedRequest request : server.getRecordedRequests()) {
            assertEquals(PAYLOAD, request.getBody(), "every client retry must resend the full batch");
        }
        assertInstanceOf(ConnectException.class, Utils.getRootCause(e, true));
        assertNotRetriable(e, false);
        assertThrows(RetriableException.class, () -> handle(e, true));
    }

    @Test
    @DisplayName("Unknown HTTP status without ClickHouse headers: not retried by client V2 and not retriable")
    public void unknownHttpStatusIsNotRetried() throws IOException {
        server = new MockClickHouseHttpServer(request -> Response.of(418, Map.of(), "I'm a teapot"));

        Exception e = insertAndCaptureFailure();

        assertEquals(1, server.getRecordedRequests().size());
        assertInstanceOf(ClientException.class, Utils.getRootCause(e, true));
        assertNotRetriable(e, false);
        assertNotRetriable(e, true);
    }

    @Test
    @DisplayName("Server error 159 (TIMEOUT_EXCEEDED): not retried by client V2 but retriable by the connector")
    public void timeoutExceededIsNotRetriedByClientButRetriableByConnector() throws IOException {
        server = new MockClickHouseHttpServer(request -> Response.of(500,
                Map.of(EXCEPTION_CODE_HEADER, "159"),
                "Code: 159. DB::Exception: Timeout exceeded: elapsed 5.0 seconds, maximum: 1. (TIMEOUT_EXCEEDED)"));

        Exception e = insertAndCaptureFailure();

        assertEquals(1, server.getRecordedRequests().size());
        ServerException serverException = assertInstanceOf(ServerException.class, Utils.getRootCause(e, true));
        assertEquals(159, serverException.getCode());
        assertThrows(RetriableException.class, () -> handle(e, false));
    }

    private ClickHouseHelperClient clientV2() {
        return new ClickHouseHelperClient.ClickHouseClientBuilder("127.0.0.1", server.getPort(), ClickHouseProxyType.IGNORE, null, -1)
                .setDatabase(DATABASE)
                .useClientV2(true)
                .build();
    }

    private Exception insertAndCaptureFailure() {
        DataStreamWriter writer = out -> {
            out.write(PAYLOAD.getBytes(StandardCharsets.UTF_8));
            out.close();
        };
        try (ClickHouseHelperClient chc = clientV2()) {
            return assertThrows(Exception.class, () -> chc.getClient()
                    .insert(TABLE, writer, ClickHouseFormat.RowBinary, new InsertSettings())
                    .get(30, TimeUnit.SECONDS)
                    .close());
        }
    }

    private static void handle(Exception e, boolean retryOnSocketException) {
        Utils.handleException(e, false, retryOnSocketException, Collections.emptySet(), List.of());
    }

    private static void assertNotRetriable(Exception e, boolean retryOnSocketException) {
        RuntimeException thrown = assertThrows(RuntimeException.class, () -> handle(e, retryOnSocketException));
        assertFalse(thrown instanceof RetriableException,
                "expected a non-retriable failure with retryOnSocketException=" + retryOnSocketException);
    }
}
