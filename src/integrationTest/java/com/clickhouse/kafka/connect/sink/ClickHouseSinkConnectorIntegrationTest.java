package com.clickhouse.kafka.connect.sink;

import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.kafka.connect.ClickHouseSinkConnector;
import com.clickhouse.kafka.connect.sink.db.helper.ClickHouseHelperClient;
import com.clickhouse.kafka.connect.sink.helper.ClickHouseCluster;
import com.clickhouse.kafka.connect.sink.helper.ClickHouseTestHelpers;
import com.clickhouse.kafka.connect.sink.helper.ConfluentPlatform;
import com.clickhouse.kafka.connect.sink.helper.CreateTableStatement;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.clickhouse.ClickHouseContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.toxiproxy.ToxiproxyContainer;
import org.testcontainers.utility.MountableFile;
import org.json.JSONArray;
import org.json.JSONObject;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * <pre>
 * NOTE 1: this test does NOT run against ClickHouse cloud
 * </pre>
 * <pre>
 * NOTE 2: this test explicitly connects to the proxy endpoint and avoids setting PROXY_HOST/PROXY_PORT
 * because the client makes requests with absolute URI's to the server when the proxy config is set.
 * TODO: Once <a href="https://github.com/ClickHouse/ClickHouse/issues/58828">this issue</a> is fixed, we can revert this test to use the client proxy config.
 * </pre>
 */
public class ClickHouseSinkConnectorIntegrationTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(ClickHouseSinkConnectorIntegrationTest.class);
    public static ConfluentPlatform confluentPlatform;
    private static ClickHouseContainer db;
    private static ClickHouseCluster cluster;
    private static ClickHouseHelperClient chcNoProxy;
    public static ToxiproxyContainer toxiproxy;
    public static Proxy clickhouseProxy;
    private static final int PROXY_PORT = 8666;
    private static final String SINK_CONNECTOR_NAME = "ClickHouseSinkConnector";
    private static final boolean isCluster = ClickHouseTestHelpers.isCluster();
    private static final boolean isCloud = ClickHouseTestHelpers.isCloud();
    private static final Supplier<CreateTableStatement> STOCK_TABLE = () -> CreateTableStatement.create()
            .column("side", "String")
            .column("quantity", "Int32")
            .column("symbol", "String")
            .column("price", "Int32")
            .column("account", "String")
            .column("userid", "String")
            .column("insertTime", "DateTime DEFAULT now()")
            .orderByColumn("symbol");
    private static final Path RESOURCES_ROOT = Path.of("src", "integrationTest", "resources");

    @BeforeAll
    public static void setup() throws IOException {
        Assumptions.assumeFalse(isCloud, "ClickHouseSinkConnectorIntegrationTest is not supported against cloud");
        Network network = Network.newNetwork();
        List<String> connectorPath = new LinkedList<>();
        String confluentArchive = new File(Path.of("build", "confluentArchive").toString()).getAbsolutePath();
        connectorPath.add(confluentArchive);
        confluentPlatform = new ConfluentPlatform(network, connectorPath);

        if (isCluster) {
            cluster = ClickHouseCluster.getClusterFromEnvVarOrThrow();
            cluster.start();
        } else {
            db = new ClickHouseContainer(ClickHouseTestHelpers.CLICKHOUSE_DOCKER_IMAGE)
                    .withNetwork(network)
                    .withNetworkAliases(ClickHouseTestHelpers.CLICKHOUSE_DB_NETWORK_ALIAS);
            db.start();
        }

        toxiproxy = new ToxiproxyContainer(ClickHouseTestHelpers.TOXIPROXY_DOCKER_IMAGE_NAME)
                .withNetwork(network)
                .withNetworkAliases(ClickHouseTestHelpers.TOXIPROXY_NETWORK_ALIAS);
        if (isCluster) {
            toxiproxy = toxiproxy.withExtraHost("host.docker.internal", "host-gateway");
        }
        toxiproxy.start();

        LOGGER.info("Started proxy container: {}", toxiproxy.getControlPort());
        ToxiproxyClient toxiproxyClient = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort());

        String upstream;
        if (isCluster) {
            upstream = String.format("host.docker.internal:%d", cluster.getPort());
        } else {
            upstream = String.format("%s:%d", ClickHouseTestHelpers.CLICKHOUSE_DB_NETWORK_ALIAS, ClickHouseProtocol.HTTP.getDefaultPort());
        }
        clickhouseProxy = toxiproxyClient.createProxy("clickhouse-proxy", "0.0.0.0:" + PROXY_PORT, upstream);
        LOGGER.info("Proxy configured {}", clickhouseProxy.getListen());
        chcNoProxy = ClickHouseTestHelpers.createClient(getTestProperties());
    }

    @BeforeEach
    public void beforeEach() throws IOException {
        confluentPlatform.deleteConnectors(SINK_CONNECTOR_NAME);
    }

    @AfterAll
    public static void tearDown() {
        if (isCluster) {
            cluster.stop();
        } else {
            db.stop();
        }
        toxiproxy.stop();
        confluentPlatform.close();
    }

    @Test
    public void stockGenSingleTaskTest() throws IOException, InterruptedException {
        String topicName = "stockGenSingleTaskTest";
        confluentPlatform.createTopic(topicName, 1);
        int dataCount = generateData(topicName, 1, 100);
        setupConnector(topicName, 1);
        ClickHouseTestHelpers.waitWhileCounting(chcNoProxy, topicName, 3);
        assertTrue(dataCount <= ClickHouseTestHelpers.countRows(chcNoProxy, topicName));
    }

    @Test
    public void stockGenWithJdbcPropSingleTaskTest() throws IOException, InterruptedException {
        String topicName = "stockGenWithJdbcPropSingleTaskTest";
        confluentPlatform.createTopic(topicName, 1);
        int dataCount = generateData(topicName, 1, 100);
        setupConnectorWithJdbcProperties(topicName, 1);
        ClickHouseTestHelpers.waitWhileCounting(chcNoProxy, topicName, 3);
        assertTrue(dataCount <= ClickHouseTestHelpers.countRows(chcNoProxy, topicName));
    }

    @Test
    public void stockGenSingleTaskSchemalessTest() throws IOException, InterruptedException {
        String topicName = "stockGenSingleTaskSchemalessTest";
        confluentPlatform.createTopic(topicName, 1);
        int dataCount = generateSchemalessData(topicName, 1, 100);
        setupSchemalessConnector(topicName, 1);
        ClickHouseTestHelpers.waitWhileCounting(chcNoProxy, topicName, 3);
        assertTrue(dataCount <= ClickHouseTestHelpers.countRows(chcNoProxy, topicName));
    }

    @Test
    public void stockGenSingleTaskInterruptTest() throws IOException, InterruptedException {
        checkInterruptTest("stockGenSingleTaskInterruptTest", 1);
    }

    @Test
    public void stockGenMultiTaskInterruptTest() throws IOException, InterruptedException {
        checkInterruptTest("stockGenMultiTaskInterruptTest", 3);
    }

    @Test
    public void stockGenMultiTaskTopicTest() throws IOException, InterruptedException {
        String topicName = "stockGenMultiTaskTopicTest";
        int parCount = 3;
        confluentPlatform.createTopic(topicName, parCount);
        int dataCount = generateData(topicName, parCount, 200);
        setupConnector(topicName, parCount);
        ClickHouseTestHelpers.waitWhileCounting(chcNoProxy, topicName, 3);
        LOGGER.info(confluentPlatform.getConnectors());
        assertTrue(dataCount <= ClickHouseTestHelpers.countRows(chcNoProxy, topicName));
    }

    @Test
    public void stockGenMultiTaskSchemalessTest() throws IOException, InterruptedException {
        String topicName = "stockGenMultiTaskSchemalessTest";
        int parCount = 3;
        confluentPlatform.createTopic(topicName, parCount);
        int dataCount = generateSchemalessData(topicName, parCount, 200);
        setupSchemalessConnector(topicName, parCount);
        ClickHouseTestHelpers.waitWhileCounting(chcNoProxy, topicName, 3);
        LOGGER.info(confluentPlatform.getConnectors());
        assertTrue(dataCount <= ClickHouseTestHelpers.countRows(chcNoProxy, topicName));
    }

    /** A gateway returns 502 for an insert that ClickHouse has already saved, and client V2 sends the insert again. */
    @Test
    public void insertRetriedAfterGateway502IsNotDuplicatedTest() throws IOException, InterruptedException {
        Assumptions.assumeFalse(isCluster, "nginx_lost_response.conf targets a single server");
        String topicName = "insertRetriedAfterGateway502IsNotDuplicatedTest";
        confluentPlatform.createTopic(topicName, 1);
        int dataCount = generateSchemalessData(topicName, 1, 100);
        // No DEFAULT now(): without a deduplication token, ClickHouse only drops the retry if its content is identical.
        STOCK_TABLE.get().tableName(topicName).column("insertTime", "DateTime").execute(chcNoProxy);
        ClickHouseTestHelpers.executeQueryIgnoreResult(chcNoProxy,
                String.format("ALTER TABLE `%s` MODIFY SETTING non_replicated_deduplication_window = 1000", topicName));

        try (GenericContainer<?> nginx = new GenericContainer<>("nginx:1.30.0")) {
            nginx.withNetwork(db.getNetwork())
                    .withNetworkAliases("nginx")
                    .withExposedPorts(8080)
                    .withCopyFileToContainer(MountableFile.forClasspathResource("nginx_lost_response.conf"), "/etc/nginx/conf.d/default.conf")
                    .start();

            JSONObject connector = new JSONObject(SinkConfigs.BASE_SCHEMALESS.getJsonPayload(1, topicName));
            connector.getJSONObject("config")
                    .put(ClickHouseSinkConnector.HOSTNAME, "nginx")
                    .put(ClickHouseSinkConnector.PORT, "8080")
                    .put(ClickHouseSinkConnector.CLIENT_VERSION, "V2")
                    .put(ClickHouseSinkConfig.IGNORE_PARTITIONS_WHEN_BATCHING, "true"); // no deduplication token
            confluentPlatform.createConnectorAndWaitUntilRunning(SINK_CONNECTOR_NAME, connector.toString());
            ClickHouseTestHelpers.waitWhileCounting(chcNoProxy, topicName, 3);

            assertTrue(nginx.getLogs().contains("\" 502 "), "The first insert should have got a 502");
            assertEquals(dataCount, ClickHouseTestHelpers.countRows(chcNoProxy, topicName));
        }
    }

    private static Map<String, String> getTestProperties() {
        Map<String, String> props = new HashMap<>();
        props.put(ClickHouseSinkConfig.PROXY_TYPE, "IGNORE");
        props.put(ClickHouseSinkConnector.SSL_ENABLED, "false");
        props.put(ClickHouseSinkConnector.CLIENT_VERSION, ClickHouseTestHelpers.extractClientVersion());
        if (isCluster) {
            props.putAll(cluster.getClusterProps(ClickHouseTestHelpers.DATABASE_DEFAULT));
        } else {
            // standalone
            props.put(ClickHouseSinkConnector.HOSTNAME, db.getHost());
            props.put(ClickHouseSinkConnector.PORT, String.valueOf(db.getMappedPort(ClickHouseProtocol.HTTP.getDefaultPort())));
            props.put(ClickHouseSinkConnector.DATABASE, ClickHouseTestHelpers.DATABASE_DEFAULT);
            props.put(ClickHouseSinkConnector.USERNAME, db.getUsername());
            props.put(ClickHouseSinkConnector.PASSWORD, db.getPassword());
        }
        return props;
    }

    private int generateData(String topicName, int numberOfPartitions, int numberOfRecords) throws IOException, InterruptedException {
        return confluentPlatform.generateData(Path.of(RESOURCES_ROOT.toString(), "stock_gen.json").toString(), topicName, numberOfPartitions, numberOfRecords);
    }

    private int generateSchemalessData(String topicName, int numberOfPartitions, int numberOfRecords) throws IOException, InterruptedException {
        return confluentPlatform.generateData(Path.of(RESOURCES_ROOT.toString(), "stock_gen_json.json").toString(), topicName, numberOfPartitions, numberOfRecords);
    }

    private void setupConnector(String topicName, int taskCount) throws IOException, InterruptedException {
        LOGGER.info("Setting up connector...");
        confluentPlatform.deleteConnectors(SINK_CONNECTOR_NAME);
        ClickHouseTestHelpers.dropTable(chcNoProxy, topicName);
        STOCK_TABLE.get().tableName(topicName).execute(chcNoProxy);
        confluentPlatform.createConnectorAndWaitUntilRunning(SINK_CONNECTOR_NAME, SinkConfigs.BASE.getJsonPayload(taskCount, topicName));
    }

    private void setupSchemalessConnector(String topicName, int taskCount) throws IOException, InterruptedException {
        LOGGER.info("Setting up schemaless connector...");
        ClickHouseTestHelpers.dropTable(chcNoProxy, topicName);
        STOCK_TABLE.get().tableName(topicName).execute(chcNoProxy);
        confluentPlatform.createConnectorAndWaitUntilRunning(SINK_CONNECTOR_NAME, SinkConfigs.BASE_SCHEMALESS.getJsonPayload(taskCount, topicName));
    }

    private void setupAvroConnector(String topicName) throws IOException, InterruptedException {
        LOGGER.info("Setting up Avro connector for topic {}...", topicName);
        confluentPlatform.deleteConnectors(SINK_CONNECTOR_NAME);
        confluentPlatform.createConnectorAndWaitUntilRunning(SINK_CONNECTOR_NAME, SinkConfigs.AVRO.getJsonPayload(1, topicName));
    }

    // Same as setupAvroConnector but with input_format_binary_read_json_as_string=1, required for
    // fixtures whose target table has a JSON column (RowBinary writes the JSON value as a string).
    private void setupAvroConnectorWithJson(String topicName) throws IOException, InterruptedException {
        LOGGER.info("Setting up Avro connector (JSON as string) for topic {}...", topicName);
        confluentPlatform.deleteConnectors(SINK_CONNECTOR_NAME);
        confluentPlatform.createConnectorAndWaitUntilRunning(SINK_CONNECTOR_NAME, SinkConfigs.AVRO_JSON.getJsonPayload(1, topicName));
    }

    private void setupProtobufConnector(String topicName) throws IOException, InterruptedException {
        LOGGER.info("Setting up Protobuf connector for topic {}...", topicName);
        confluentPlatform.deleteConnectors(SINK_CONNECTOR_NAME);
        confluentPlatform.createConnectorAndWaitUntilRunning(SINK_CONNECTOR_NAME, SinkConfigs.PROTOBUF.getJsonPayload(1, topicName));
    }

    private void setupConnectorWithJdbcProperties(String topicName, int taskCount) throws IOException, InterruptedException {
        LOGGER.info("Setting up connector with jdbc properties...");
        confluentPlatform.deleteConnectors(SINK_CONNECTOR_NAME);
        ClickHouseTestHelpers.dropTable(chcNoProxy, topicName);
        STOCK_TABLE.get().tableName(topicName).execute(chcNoProxy);
        confluentPlatform.createConnectorAndWaitUntilRunning(SINK_CONNECTOR_NAME, SinkConfigs.JDBC_PROP.getJsonPayload(taskCount, topicName));
    }

    private void checkInterruptTest(String topicName, int parCount) throws InterruptedException, IOException {
        confluentPlatform.createTopic(topicName, parCount);
        int dataCount = generateData(topicName, parCount, 2500);
        setupConnector(topicName, parCount);
        int databaseCount = ClickHouseTestHelpers.countRows(chcNoProxy, topicName);
        int lastCount = 0;
        int loopCount = 0;

        while (databaseCount != lastCount || loopCount < 5) {
            if (loopCount == 0) {
                LOGGER.info("Disabling proxy");
                clickhouseProxy.disable();
            } else if (!clickhouseProxy.isEnabled()) {
                LOGGER.info("Re-enabling proxy");
                clickhouseProxy.enable();
            }
            Thread.sleep(3500);
            databaseCount = ClickHouseTestHelpers.countRows(chcNoProxy, topicName);
            if (lastCount == databaseCount) {
                loopCount++;
            } else {
                loopCount = 0;
            }

            lastCount = databaseCount;
        }

        assertTrue(dataCount <= ClickHouseTestHelpers.countRows(chcNoProxy, topicName));
    }

    private static Stream<Path> getCompatibleAvroSchemaPaths() {
        final File schemaDir = new File(Path.of("src", "testFixtures", "avro", "schemas", "compatible").toString());
        Assertions.assertTrue(schemaDir.exists());
        return Stream.of(Objects.requireNonNull(schemaDir.listFiles())).map(file -> Path.of(schemaDir.toPath().toString(), file.getName()));
    }

    /*
        Test sinking Avro records with various schemas that the connector currently supports.

        To add a new compatible schema to test:
        1. create a new JSON file in `src/testFixtures/avro/schemas/compatible`
        2. copy the structure from another schema file - ensure the following fields exists: [description, schema, clickhouse_columns, clickhouse_order_by, records, expected_row_count]

        The test will pick up the new schema automatically.

        To add a new incompatible schema, follow the same instructions as above but add the schema to `src/testFixtures/avro/schemas/incompatible`.
        Over time, the goal is to fix the connector to make previously incompatible schemas compatible wherever possible.
     */
    @ParameterizedTest
    @MethodSource("getCompatibleAvroSchemaPaths")
    public void avroSchemaTest(Path schemaPath) throws Exception {
        JSONObject fixture = new JSONObject(String.join("", Files.readAllLines(schemaPath)));

        // fixture JSON keys
        final String descriptionKey = "description";
        final String schemaKey = "schema";
        final String clickhouseColumnsKey = "clickhouse_columns";
        final String clickhouseOrderByKey = "clickhouse_order_by";
        final String recordsKey = "records";
        final String expectedRowCountKey = "expected_row_count";

        int expectedRowCount = fixture.getInt(expectedRowCountKey);

        // Derive topic name from fixture filename (remove .json extension)
        String fileName = schemaPath.getFileName().toString();
        String topicName = "avro_test_" + fileName.replace(".json", "").replace("-", "_");

        LOGGER.info("Running avro integration test: {} (topic: {}, expected rows: {})", fixture.getString(descriptionKey), topicName, expectedRowCount);

        // 1. Create topic
        confluentPlatform.createTopic(topicName, 1);

        // 2. Create ClickHouse table
        ClickHouseTestHelpers.dropTable(chcNoProxy, topicName);
        CreateTableStatement tableStmt = CreateTableStatement.create()
                .tableName(topicName)
                .orderByColumn(fixture.getString(clickhouseOrderByKey));
        JSONObject clickhouseColumns = fixture.getJSONObject(clickhouseColumnsKey);
        boolean hasJsonColumn = false;
        for (String colName : clickhouseColumns.keySet()) {
            String colType = clickhouseColumns.getString(colName);
            tableStmt.column(colName, colType);
            hasJsonColumn |= colType.contains("JSON");
        }
        tableStmt.execute(chcNoProxy);

        // 3. Produce Avro records via REST proxy
        int producedCount = confluentPlatform.produceAvroRecords(
                topicName,
                fixture.getJSONObject(schemaKey).toString(),
                fixture.getJSONArray(recordsKey)
        );
        LOGGER.info("Produced {} records to topic {}", producedCount, topicName);

        // 4. Setup sink connector with Avro converter (JSON-as-string variant when a JSON column is present)
        if (hasJsonColumn) {
            setupAvroConnectorWithJson(topicName);
        } else {
            setupAvroConnector(topicName);
        }

        // 5. Wait for data to flow through
        ClickHouseTestHelpers.waitWhileCounting(chcNoProxy, topicName, 3);

        // 6. Check for connector task failure
        Optional<String> taskFailure = confluentPlatform.getFirstTaskFailureOpt(SINK_CONNECTOR_NAME);
        if (taskFailure.isPresent()) {
            Assertions.fail(String.format("Connector task failed for %s: %s", fileName, taskFailure.orElseThrow()));
        }

        // 7. Check row count
        Assertions.assertEquals(expectedRowCount, ClickHouseTestHelpers.countRows(chcNoProxy, topicName));

        // 8. Optionally verify the data actually landed as expected (not just the row count).
        // A fixture opts in by declaring "expected_rows"; rows are matched to expectations by the
        // order-by column so the assertion doesn't depend on ClickHouse's return order.
        final String expectedRowsKey = "expected_rows";
        if (fixture.has(expectedRowsKey)) {
            String orderByColumn = fixture.getString(clickhouseOrderByKey);
            JSONArray expectedRows = fixture.getJSONArray(expectedRowsKey);
            List<JSONObject> actualRows =
                    isCloud
                            ? ClickHouseTestHelpers.getAllRowsAsJsonCloud(chcNoProxy, topicName)
                            : ClickHouseTestHelpers.getAllRowsAsJson(chcNoProxy, topicName);

            Map<String, JSONObject> actualByKey = new HashMap<>();
            for (JSONObject row : actualRows) {
                actualByKey.put(String.valueOf(row.get(orderByColumn)), row);
            }

            for (int i = 0; i < expectedRows.length(); i++) {
                JSONObject expectedRow = expectedRows.getJSONObject(i);
                String key = String.valueOf(expectedRow.get(orderByColumn));
                JSONObject actualRow = actualByKey.get(key);
                Assertions.assertNotNull(
                        actualRow,
                        String.format("%s: no row found for %s=%s", fileName, orderByColumn, key));
                for (String col : expectedRow.keySet()) {
                    Assertions.assertTrue(
                            jsonContains(expectedRow.get(col), actualRow.opt(col)),
                            String.format(
                                    "%s: column '%s' mismatch for %s=%s (expected %s, got %s)",
                                    fileName, col, orderByColumn, key, expectedRow.get(col), actualRow.opt(col)));
                }
            }
        }
    }

    // Asserts the expected value is contained in what ClickHouse returned: object keys are matched
    // recursively (extra keys on the actual side are ignored, since a JSON column drops unset
    // union branches that serialize as null), key order is irrelevant, and numbers compare by value
    // (an Int32 reads back as a wider numeric type).
    private static boolean jsonContains(Object expected, Object actual) {
        if (expected instanceof JSONObject) {
            if (!(actual instanceof JSONObject)) {
                return false;
            }
            JSONObject expectedObj = (JSONObject) expected;
            JSONObject actualObj = (JSONObject) actual;
            for (String k : expectedObj.keySet()) {
                if (!actualObj.has(k) || !jsonContains(expectedObj.get(k), actualObj.get(k))) {
                    return false;
                }
            }
            return true;
        }
        if (expected instanceof JSONArray) {
            if (!(actual instanceof JSONArray)) {
                return false;
            }
            JSONArray expectedArr = (JSONArray) expected;
            JSONArray actualArr = (JSONArray) actual;
            if (expectedArr.length() != actualArr.length()) {
                return false;
            }
            for (int i = 0; i < expectedArr.length(); i++) {
                if (!jsonContains(expectedArr.get(i), actualArr.get(i))) {
                    return false;
                }
            }
            return true;
        }
        if (expected instanceof Number && actual instanceof Number) {
            return ((Number) expected).doubleValue() == ((Number) actual).doubleValue();
        }
        return String.valueOf(expected).equals(String.valueOf(actual));
    }

    private static Stream<Path> getCompatibleProtoSchemaPaths() {
        final File schemaDir = new File(Path.of("src", "testFixtures", "proto", "schemas", "compatible").toString());
        Assertions.assertTrue(schemaDir.exists());
        return Stream.of(Objects.requireNonNull(schemaDir.listFiles((dir, name) -> name.endsWith(".json")))).map(file -> Path.of(schemaDir.toPath().toString(), file.getName()));
    }

    /*
        Test sinking Protobuf records with various schemas that the connector currently supports.

        Each fixture is a pair of files sharing a basename, located under `src/testFixtures/proto/schemas/compatible`:
          - <name>.proto: proto3 IDL. The first top-level message is the record type.
          - <name>.json:  { description, clickhouse_columns, clickhouse_order_by, records, expected_row_count }
                          Records follow protobuf JSON encoding (https://protobuf.dev/programming-guides/json/).

        To add a new compatible schema, add a matching <name>.proto + <name>.json pair into the directory above with the same structure as other files.
        The test picks up new fixtures automatically.

        To add a new incompatible schema, follow the same instructions as above but add the .json + .proto pair under `src/testFixtures/proto/schemas/incompatible`.
        Over time, the goal is to fix the connector to make previously incompatible schemas compatible wherever possible.
     */
    @ParameterizedTest
    @MethodSource("getCompatibleProtoSchemaPaths")
    public void protoSchemaTest(Path jsonPath) throws Exception {
        JSONObject fixture = new JSONObject(String.join("", Files.readAllLines(jsonPath)));

        // fixture JSON keys
        final String descriptionKey = "description";
        final String clickhouseColumnsKey = "clickhouse_columns";
        final String clickhouseOrderByKey = "clickhouse_order_by";
        final String recordsKey = "records";
        final String expectedRowCountKey = "expected_row_count";

        int expectedRowCount = fixture.getInt(expectedRowCountKey);

        // Derive basename and sibling .proto path
        String fileName = jsonPath.getFileName().toString();
        String baseName = fileName.replace(".json", "");
        Path protoPath = jsonPath.resolveSibling(baseName + ".proto");
        String protoSchema = String.join("\n", Files.readAllLines(protoPath));

        String topicName = "proto_test_" + baseName.replace("-", "_");

        LOGGER.info("Running protobuf integration test: {} (topic: {}, expected rows: {})", fixture.getString(descriptionKey), topicName, expectedRowCount);

        // 1. Create topic
        confluentPlatform.createTopic(topicName, 1);

        // 2. Create ClickHouse table
        ClickHouseTestHelpers.dropTable(chcNoProxy, topicName);
        CreateTableStatement tableStmt = CreateTableStatement.create()
                .tableName(topicName)
                .orderByColumn(fixture.getString(clickhouseOrderByKey));
        JSONObject clickhouseColumns = fixture.getJSONObject(clickhouseColumnsKey);
        for (String colName : clickhouseColumns.keySet()) {
            tableStmt.column(colName, clickhouseColumns.getString(colName));
        }
        tableStmt.execute(chcNoProxy);

        // 3. Produce Protobuf records via REST proxy
        int producedCount = confluentPlatform.produceProtoRecords(
                topicName,
                protoSchema,
                fixture.getJSONArray(recordsKey)
        );
        LOGGER.info("Produced {} records to topic {}", producedCount, topicName);

        // 4. Setup sink connector with Protobuf converter
        setupProtobufConnector(topicName);

        // 5. Wait for data to flow through
        ClickHouseTestHelpers.waitWhileCounting(chcNoProxy, topicName, 3);

        // 6. Check for connector task failure
        Optional<String> taskFailure = confluentPlatform.getFirstTaskFailureOpt(SINK_CONNECTOR_NAME);
        if (taskFailure.isPresent()) {
            Assertions.fail(String.format("Connector task failed for %s: %s", fileName, taskFailure.orElseThrow()));
        }

        // 7. Check row count
        Assertions.assertEquals(expectedRowCount, ClickHouseTestHelpers.countRows(chcNoProxy, topicName));
    }

    private static enum SinkConfigs {
        BASE("clickhouse_sink.json"),
        BASE_SCHEMALESS("clickhouse_sink_schemaless.json"),
        PROTOBUF("clickhouse_sink_protobuf.json"),
        AVRO("clickhouse_sink_avro.json"),
        AVRO_JSON("clickhouse_sink_avro_json.json"),
        JDBC_PROP("clickhouse_sink_with_jdbc_prop.json");

        final Path pathToJsonConfig;
        SinkConfigs(String jsonFileName) {
            pathToJsonConfig = RESOURCES_ROOT.resolve(jsonFileName);
            Assertions.assertTrue(Files.exists(pathToJsonConfig));
        }

        public String getJsonPayload(int taskCount, String topicName) throws IOException {
            String configFormat = String.join("", Files.readAllLines(pathToJsonConfig));
            // The client makes requests with absolute URIs when a proxy is configured - currently, requests with absolute paths are rejected by CH server.
            // To work around this, transparently connect to the toxiproxy endpoint and avoid configuring the proxy settings on the client. The proxy will relay relative URIs, which the CH server expects.
            return String.format(configFormat, SINK_CONNECTOR_NAME, SINK_CONNECTOR_NAME, taskCount, topicName, "toxiproxy", PROXY_PORT, chcNoProxy.getUsername(), chcNoProxy.getPassword());
        }
    }
}
