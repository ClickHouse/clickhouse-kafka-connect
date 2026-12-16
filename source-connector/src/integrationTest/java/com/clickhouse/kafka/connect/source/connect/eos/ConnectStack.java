package com.clickhouse.kafka.connect.source.connect.eos;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.clickhouse.ClickHouseContainer;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * ClickHouse, a single-node KRaft broker and a Connect worker in exactly-once mode, on one network,
 * with the source connector's shadow jar as a plugin. Scratch containers only.
 */
final class ConnectStack implements AutoCloseable {

    static final String CLICKHOUSE_IMAGE =
            "clickhouse/clickhouse-server:" + System.getProperty("clickhouse.version", "25.8");
    static final String KAFKA_IMAGE = "confluentinc/cp-server:7.9.11";
    static final String CONNECT_IMAGE = "confluentinc/cp-server-connect:7.9.11";
    static final String CONNECTOR_CLASS =
            "com.clickhouse.kafka.connect.source.ClickHouseSourceConnector";

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int REST_PORT = 8083;

    private final Network network = Network.newNetwork();
    private final HttpClient http = HttpClient.newHttpClient();
    final ClickHouseContainer clickhouse;
    final ConfluentKafkaContainer kafka;
    final GenericContainer<?> connect;
    private final int restPort;

    ConnectStack() {
        clickhouse =
                new ClickHouseContainer(CLICKHOUSE_IMAGE)
                        .withNetwork(network)
                        .withNetworkAliases("clickhouse")
                        .withEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1");
        kafka =
                new ConfluentKafkaContainer(
                                DockerImageName.parse(KAFKA_IMAGE)
                                        .asCompatibleSubstituteFor("confluentinc/cp-kafka"))
                        .withNetwork(network)
                        .withListener("kafka:19092")
                        .withEnv("KAFKA_CONFLUENT_LICENSE_TOPIC_REPLICATION_FACTOR", "1")
                        .withEnv("KAFKA_CONFLUENT_BALANCER_TOPIC_REPLICATION_FACTOR", "1")
                        .withEnv("KAFKA_CONFLUENT_METRICS_REPORTER_TOPIC_REPLICAS", "1")
                        .withEnv("KAFKA_METRIC_REPORTERS", "")
                        .withEnv("KAFKA_CONFLUENT_METRICS_ENABLE", "false");
        // a fixed host port, so the REST address survives a worker restart
        restPort = freePort();
        Path plugin = Path.of(System.getProperty("source.plugin.jar")).toAbsolutePath();
        connect =
                new GenericContainer<>(CONNECT_IMAGE)
                        .withNetwork(network)
                        .withNetworkAliases("connect")
                        .withFileSystemBind(
                                plugin.toString(),
                                "/plugins/ch-source/" + plugin.getFileName(),
                                BindMode.READ_ONLY)
                        .withEnv(workerEnv())
                        .withExposedPorts(REST_PORT)
                        .withCreateContainerCmdModifier(
                                cmd ->
                                        cmd.getHostConfig()
                                                .withPortBindings(
                                                        new PortBinding(
                                                                Ports.Binding.bindPort(restPort),
                                                                new ExposedPort(REST_PORT))))
                        .waitingFor(
                                Wait.forHttp("/connector-plugins")
                                        .forPort(REST_PORT)
                                        .withStartupTimeout(Duration.ofMinutes(3)));
        clickhouse.start();
        kafka.start();
        connect.start();
    }

    private static Map<String, String> workerEnv() {
        Map<String, String> env = new HashMap<>();
        env.put("CONNECT_BOOTSTRAP_SERVERS", "kafka:19092");
        env.put("CONNECT_REST_ADVERTISED_HOST_NAME", "connect");
        env.put("CONNECT_GROUP_ID", "eos-it");
        env.put("CONNECT_CONFIG_STORAGE_TOPIC", "_connect_configs");
        env.put("CONNECT_OFFSET_STORAGE_TOPIC", "_connect_offsets");
        env.put("CONNECT_STATUS_STORAGE_TOPIC", "_connect_status");
        env.put("CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR", "1");
        env.put("CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR", "1");
        env.put("CONNECT_STATUS_STORAGE_REPLICATION_FACTOR", "1");
        env.put("CONNECT_KEY_CONVERTER", "org.apache.kafka.connect.json.JsonConverter");
        env.put("CONNECT_VALUE_CONVERTER", "org.apache.kafka.connect.json.JsonConverter");
        env.put("CONNECT_PLUGIN_PATH", "/plugins");
        env.put("CONNECT_EXACTLY_ONCE_SOURCE_SUPPORT", "enabled");
        env.put("CONNECT_SCHEDULED_REBALANCE_MAX_DELAY_MS", "1000");
        return env;
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** A connection to ClickHouse from the test, outside the network. */
    ClickHouseConnection clickhouseFromHost() {
        Map<String, String> props = new HashMap<>(connectorProps("default", "unused"));
        props.put(
                SourceConfig.URL,
                "http://" + clickhouse.getHost() + ":" + clickhouse.getMappedPort(8123));
        return ClickHouseConnection.open(new SourceConfig(props));
    }

    /** The connector's settings as the worker sees ClickHouse. */
    Map<String, String> connectorProps(String database, String table) {
        Map<String, String> props = new HashMap<>();
        props.put("connector.class", CONNECTOR_CLASS);
        props.put(SourceConfig.URL, "http://clickhouse:8123");
        props.put(SourceConfig.USER, clickhouse.getUsername());
        props.put(SourceConfig.PASSWORD, clickhouse.getPassword());
        props.put(SourceConfig.DATABASE, database);
        props.put(SourceConfig.TABLE, table);
        props.put("exactly.once.support", "required");
        props.put("transaction.boundary", "connector");
        props.put("errors.retry.timeout", "-1");
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        props.put("value.converter.schemas.enable", "true");
        return props;
    }

    JsonNode put(String path, Map<String, String> body) {
        return send(
                HttpRequest.newBuilder(uri(path))
                        .header("Content-Type", "application/json")
                        .PUT(HttpRequest.BodyPublishers.ofString(json(body)))
                        .build());
    }

    JsonNode get(String path) {
        return send(HttpRequest.newBuilder(uri(path)).GET().build());
    }

    void delete(String path) {
        send(HttpRequest.newBuilder(uri(path)).DELETE().build());
    }

    void post(String path) {
        send(HttpRequest.newBuilder(uri(path)).POST(HttpRequest.BodyPublishers.noBody()).build());
    }

    /** Restarts the worker container: its JVM dies with any open transaction. */
    void restartWorker() {
        DockerClientFactory.instance()
                .client()
                .restartContainerCmd(connect.getContainerId())
                .withTimeout(0)
                .exec();
        await(
                Duration.ofMinutes(3),
                () -> reachable("/connector-plugins"),
                "the worker's REST API");
    }

    static void await(Duration timeout, BooleanSupplier condition, String what) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    private boolean reachable(String path) {
        try {
            return http.send(
                                    HttpRequest.newBuilder(uri(path)).GET().build(),
                                    HttpResponse.BodyHandlers.discarding())
                            .statusCode()
                    == 200;
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + restPort + path);
    }

    private JsonNode send(HttpRequest request) {
        try {
            HttpResponse<String> response =
                    http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() >= 300) {
                throw new AssertionError(
                        request.method()
                                + " "
                                + request.uri()
                                + " → "
                                + response.statusCode()
                                + ": "
                                + response.body());
            }
            return response.body().isEmpty() ? JSON.nullNode() : JSON.readTree(response.body());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static String json(Map<String, String> body) {
        try {
            return JSON.writeValueAsString(body);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void close() {
        connect.stop();
        kafka.stop();
        clickhouse.stop();
        network.close();
    }
}
