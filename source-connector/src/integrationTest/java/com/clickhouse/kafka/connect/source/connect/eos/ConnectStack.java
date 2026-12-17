package com.clickhouse.kafka.connect.source.connect.eos;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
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
 * with the source connector's shadow jar as a plugin, and a Schema Registry when asked for. Scratch
 * containers only. Every host port is fixed, so a container keeps its address across a restart.
 */
public final class ConnectStack implements AutoCloseable {

    static final String CLICKHOUSE_IMAGE =
            "clickhouse/clickhouse-server:" + System.getProperty("clickhouse.version", "25.8");
    static final String KAFKA_IMAGE = "confluentinc/cp-server:7.9.11";
    static final String CONNECT_IMAGE = "confluentinc/cp-server-connect:7.9.11";
    static final String REGISTRY_IMAGE = "confluentinc/cp-schema-registry:7.9.11";
    static final String CONNECTOR_CLASS =
            "com.clickhouse.kafka.connect.source.ClickHouseSourceConnector";

    /** The worker's offsets topic: every connector's committed offsets. */
    static final String OFFSETS_TOPIC = "_connect_offsets";

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int REST_PORT = 8083;
    private static final int CLICKHOUSE_HTTP_PORT = 8123;
    private static final int CLICKHOUSE_NATIVE_PORT = 9000;
    private static final int KAFKA_HOST_PORT = 9092;
    private static final int REGISTRY_PORT = 8081;
    private static final String REGISTRY_ALIAS = "schema-registry";
    private static final Duration RESTART_TIMEOUT = Duration.ofMinutes(3);

    private final Network network = Network.newNetwork();
    private final HttpClient http = HttpClient.newHttpClient();
    private final StackOptions options;
    private final Map<Integer, Integer> restHostPort = ContainerFaults.freeHostPorts(REST_PORT);
    final ClickHouseContainer clickhouse;
    final ConfluentKafkaContainer kafka;
    private final GenericContainer<?> registry;
    GenericContainer<?> connect;
    private Path pluginJar;

    ConnectStack() {
        this(StackOptions.defaults());
    }

    public ConnectStack(StackOptions options) {
        this.options = options;
        clickhouse =
                new ClickHouseContainer(CLICKHOUSE_IMAGE)
                        .withNetwork(network)
                        .withNetworkAliases("clickhouse")
                        .withEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1");
        ContainerFaults.bindHostPorts(
                clickhouse,
                ContainerFaults.freeHostPorts(CLICKHOUSE_HTTP_PORT, CLICKHOUSE_NATIVE_PORT));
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
        ContainerFaults.bindHostPorts(kafka, ContainerFaults.freeHostPorts(KAFKA_HOST_PORT));
        registry = options.schemaRegistry() ? registry() : null;
        pluginJar = options.pluginJar();
        connect = worker(pluginJar);
        clickhouse.start();
        kafka.start();
        if (registry != null) {
            registry.start();
        }
        connect.start();
    }

    private GenericContainer<?> registry() {
        GenericContainer<?> container =
                new GenericContainer<>(REGISTRY_IMAGE)
                        .withNetwork(network)
                        .withNetworkAliases(REGISTRY_ALIAS)
                        .withEnv("SCHEMA_REGISTRY_HOST_NAME", REGISTRY_ALIAS)
                        .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:" + REGISTRY_PORT)
                        .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "kafka:19092")
                        .withExposedPorts(REGISTRY_PORT)
                        .waitingFor(
                                Wait.forHttp("/subjects")
                                        .forPort(REGISTRY_PORT)
                                        .withStartupTimeout(Duration.ofMinutes(2)));
        return container;
    }

    private GenericContainer<?> worker(Path pluginJar) {
        GenericContainer<?> container =
                new GenericContainer<>(CONNECT_IMAGE)
                        .withNetwork(network)
                        .withNetworkAliases("connect")
                        .withFileSystemBind(
                                pluginJar.toString(),
                                "/plugins/ch-source/" + pluginJar.getFileName(),
                                BindMode.READ_ONLY)
                        .withEnv(workerEnv())
                        .withExposedPorts(REST_PORT)
                        .waitingFor(
                                Wait.forHttp("/connector-plugins")
                                        .forPort(REST_PORT)
                                        .withStartupTimeout(RESTART_TIMEOUT));
        // a replaced worker keeps the REST address of the one before it
        ContainerFaults.bindHostPorts(container, restHostPort);
        return container;
    }

    private Map<String, String> workerEnv() {
        Map<String, String> env = new HashMap<>();
        env.put("CONNECT_BOOTSTRAP_SERVERS", "kafka:19092");
        env.put("CONNECT_REST_ADVERTISED_HOST_NAME", "connect");
        env.put("CONNECT_GROUP_ID", "eos-it");
        env.put("CONNECT_CONFIG_STORAGE_TOPIC", "_connect_configs");
        env.put("CONNECT_OFFSET_STORAGE_TOPIC", OFFSETS_TOPIC);
        env.put("CONNECT_STATUS_STORAGE_TOPIC", "_connect_status");
        env.put("CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR", "1");
        env.put("CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR", "1");
        env.put("CONNECT_STATUS_STORAGE_REPLICATION_FACTOR", "1");
        env.put("CONNECT_KEY_CONVERTER", "org.apache.kafka.connect.json.JsonConverter");
        env.put("CONNECT_VALUE_CONVERTER", "org.apache.kafka.connect.json.JsonConverter");
        env.put("CONNECT_PLUGIN_PATH", "/plugins");
        env.put("CONNECT_EXACTLY_ONCE_SOURCE_SUPPORT", "enabled");
        env.put("CONNECT_SCHEDULED_REBALANCE_MAX_DELAY_MS", "1000");
        options.workerHeap().ifPresent(heap -> env.put("KAFKA_HEAP_OPTS", "-Xms1g -Xmx" + heap));
        return env;
    }

    /** The Schema Registry as the worker reaches it; the stack must have been built with one. */
    public String registryUrlInNetwork() {
        requireRegistry();
        return "http://" + REGISTRY_ALIAS + ":" + REGISTRY_PORT;
    }

    /** The Schema Registry as the test reaches it. */
    public String registryUrlFromHost() {
        requireRegistry();
        return "http://" + registry.getHost() + ":" + registry.getMappedPort(REGISTRY_PORT);
    }

    private void requireRegistry() {
        if (registry == null) {
            throw new IllegalStateException("this stack was built without a Schema Registry");
        }
    }

    /** A connection to ClickHouse from the test, outside the network. */
    public ClickHouseConnection clickhouseFromHost() {
        Map<String, String> props = new HashMap<>(connectorProps("default", "unused"));
        props.put(SourceConfig.URL, clickhouseUrlFromHost());
        return ClickHouseConnection.open(new SourceConfig(props));
    }

    /** ClickHouse's HTTP address as the test reaches it. */
    public String clickhouseUrlFromHost() {
        return "http://"
                + clickhouse.getHost()
                + ":"
                + clickhouse.getMappedPort(CLICKHOUSE_HTTP_PORT);
    }

    /** The broker as the test reaches it. */
    public String bootstrapServersFromHost() {
        return kafka.getBootstrapServers();
    }

    /** The connector's settings as the worker sees ClickHouse. */
    public Map<String, String> connectorProps(String database, String table) {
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

    public JsonNode put(String path, Map<String, String> body) {
        return send(
                HttpRequest.newBuilder(uri(path))
                        .header("Content-Type", "application/json")
                        .PUT(HttpRequest.BodyPublishers.ofString(json(body)))
                        .build());
    }

    public JsonNode get(String path) {
        return send(HttpRequest.newBuilder(uri(path)).GET().build());
    }

    public void delete(String path) {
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
        awaitWorker();
    }

    /**
     * Kills the worker container, leaves it dead for {@code down}, and starts it again: the group
     * sees the worker leave, not just come back.
     */
    void killWorker(Duration down) {
        ContainerFaults.kill(connect);
        sleep(down);
        ContainerFaults.start(connect);
        awaitWorker();
    }

    /** Replaces the worker with one that loads another plugin jar, on the same topics. */
    void replaceWorker(Path jar) {
        GenericContainer<?> next = worker(jar.toAbsolutePath());
        connect.stop();
        connect = next;
        pluginJar = jar.toAbsolutePath();
        connect.start();
    }

    /** The plugin jar the worker runs now. */
    Path pluginJar() {
        return pluginJar;
    }

    private void awaitWorker() {
        await(RESTART_TIMEOUT, () -> reachable("/connector-plugins"), "the worker's REST API");
    }

    /** Kills ClickHouse mid-whatever and starts it again with its parts. */
    void restartClickHouse(Duration down) {
        ContainerFaults.kill(clickhouse);
        sleep(down);
        ContainerFaults.start(clickhouse);
        await(RESTART_TIMEOUT, this::clickhouseAnswers, "ClickHouse after its restart");
    }

    private boolean clickhouseAnswers() {
        URI ping = URI.create(clickhouseUrlFromHost() + "/ping");
        return answers(HttpRequest.newBuilder(ping).GET().build());
    }

    /** Kills the only broker and starts it again with its log. */
    void restartKafka(Duration down) {
        ContainerFaults.kill(kafka);
        sleep(down);
        ContainerFaults.start(kafka);
        await(RESTART_TIMEOUT, this::brokerAnswers, "the broker after its restart");
    }

    private boolean brokerAnswers() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        try (Admin admin = Admin.create(props)) {
            admin.describeCluster().nodes().get(5, TimeUnit.SECONDS);
            return true;
        } catch (ExecutionException | TimeoutException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** Deletes a topic, so long runs don't fill the broker's disk. */
    public void deleteTopic(String topic) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        try (Admin admin = Admin.create(props)) {
            admin.deleteTopics(List.of(topic)).all().get(1, TimeUnit.MINUTES);
        } catch (ExecutionException | TimeoutException e) {
            throw new AssertionError("deleting topic " + topic, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    public static void sleep(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    public static void await(Duration timeout, BooleanSupplier condition, String what) {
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
        return answers(HttpRequest.newBuilder(uri(path)).GET().build());
    }

    private boolean answers(HttpRequest request) {
        try {
            return http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + restHostPort.get(REST_PORT) + path);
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
        if (registry != null) {
            registry.stop();
        }
        kafka.stop();
        clickhouse.stop();
        network.close();
    }
}
