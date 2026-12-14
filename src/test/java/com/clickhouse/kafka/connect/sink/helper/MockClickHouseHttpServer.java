package com.clickhouse.kafka.connect.sink.helper;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/**
 * Minimal HTTP server standing in for ClickHouse in tests that must control the exact HTTP response (status code,
 * headers, body) the client receives. Every request is recorded before the responder is called.
 */
public class MockClickHouseHttpServer implements AutoCloseable {

    private final HttpServer server;
    private final List<RecordedRequest> recordedRequests = new CopyOnWriteArrayList<>();

    public MockClickHouseHttpServer(Function<RecordedRequest, Response> responder) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> handle(exchange, responder));
        server.start();
    }

    private void handle(HttpExchange exchange, Function<RecordedRequest, Response> responder) throws IOException {
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        RecordedRequest request = new RecordedRequest(
                exchange.getRequestURI().getPath(),
                exchange.getRequestURI().toString(),
                exchange.getRequestMethod(),
                new HashMap<>(exchange.getRequestHeaders()),
                body);
        recordedRequests.add(request);

        Response response = responder.apply(request);
        response.headers.forEach((name, value) -> exchange.getResponseHeaders().add(name, value));
        exchange.sendResponseHeaders(response.status, response.body.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(response.body);
        }
    }

    public int getPort() {
        return server.getAddress().getPort();
    }

    public List<RecordedRequest> getRecordedRequests() {
        return recordedRequests;
    }

    public void clearRecordedRequests() {
        recordedRequests.clear();
    }

    @Override
    public void close() {
        server.stop(0);
    }

    public static class Response {
        private final int status;
        private final Map<String, String> headers;
        private final byte[] body;

        private Response(int status, Map<String, String> headers, String body) {
            this.status = status;
            this.headers = headers;
            this.body = body.getBytes(StandardCharsets.UTF_8);
        }

        public static Response ok(String body) {
            return new Response(200, Map.of(), body);
        }

        public static Response of(int status, Map<String, String> headers, String body) {
            return new Response(status, headers, body);
        }
    }

    public static class RecordedRequest {
        private final String path;
        private final String uri;
        private final String method;
        private final Map<String, List<String>> headers;
        private final String body;

        public RecordedRequest(String path, String uri, String method, Map<String, List<String>> headers, String body) {
            this.path = path;
            this.uri = uri;
            this.method = method;
            this.headers = headers;
            this.body = body;
        }

        public String getPath() {
            return path;
        }

        public String getUri() {
            return uri;
        }

        public String getMethod() {
            return method;
        }

        public Map<String, List<String>> getHeaders() {
            return headers;
        }

        public String getBody() {
            return body;
        }

        public String getHeader(String name) {
            for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
                if (entry.getKey().equalsIgnoreCase(name)) {
                    List<String> values = entry.getValue();
                    return (values != null && !values.isEmpty()) ? values.get(0) : null;
                }
            }
            return null;
        }
    }
}
