package com.clickhouse.kafka.connect.sink.db.helper;

import com.clickhouse.client.ClickHouseClient;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseRequest;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.client.config.ClickHouseClientOption;
import com.clickhouse.client.http.config.ClickHouseHttpOption;
import com.clickhouse.kafka.connect.ClickHouseSinkConnector;
import com.clickhouse.kafka.connect.sink.ClickHouseBase;
import com.clickhouse.kafka.connect.sink.ClickHouseSinkConfig;
import com.clickhouse.kafka.connect.sink.db.mapping.Table;
import com.clickhouse.kafka.connect.sink.helper.ClickHouseCluster;
import com.clickhouse.kafka.connect.sink.helper.ClickHouseTestHelpers;
import com.clickhouse.kafka.connect.sink.helper.CreateTableStatement;
import com.clickhouse.kafka.connect.test.junit.extension.FromVersionConditionExtension;
import com.clickhouse.kafka.connect.test.junit.extension.SinceClickHouseVersion;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Supplier;
import java.util.stream.Collectors;

@ExtendWith(FromVersionConditionExtension.class)
public class ClickHouseHelperClientTest extends ClickHouseBase {
    private static final Logger LOGGER = LoggerFactory.getLogger(ClickHouseHelperClientTest.class);

    private static final Supplier<CreateTableStatement> SINGLE_NUM_TABLE = () -> CreateTableStatement.create()
            .column("num", "String")
            .orderByColumn("num");

    ClickHouseHelperClient chc = null;

    @BeforeEach
    public void setUp() {
        LOGGER.info("Setting up...");
        Map<String, String> props = getBaseProps();
        chc = ClickHouseTestHelpers.createClient(props);
    }

    @Test
    public void ping() {
        Assertions.assertTrue(chc.ping());
    }

    @Test
    public void showTables() {
        String topic = createTopicName("simple_table_test");
        SINGLE_NUM_TABLE.get().tableName(topic).execute(chc);
        try {
            List<Table.TableDesc> tableDescs = chc.showTables(chc.getDatabase());
            List<String> tableNames = tableDescs.stream().map(Table.TableDesc::getCleanName).collect(Collectors.toList());
            Assertions.assertTrue(tableNames.contains(topic));
        } finally {
            ClickHouseTestHelpers.dropTable(chc, topic);
        }
    }

    @Test
    public void describeNestedFlattenedTable() {
        String topic = createTopicName("nested_flattened_table_test");
        CreateTableStatement.create()
                .tableName(topic)
                .column("num", "String")
                .column("nested", "Nested (innerInt Int32, innerString String)")
                .orderByColumn("num").execute(chc);

        try {
            Table table = chc.describeTable(chc.getDatabase(), topic);
            Assertions.assertEquals(3, table.getRootColumnsList().size());
        } finally {
            ClickHouseTestHelpers.dropTable(chc, topic);
        }
    }

    @Test
    public void ignoreArrayWithNestedTable() {
        String topic = createTopicName("nested_table_test");
        CreateTableStatement.create()
                .tableName(topic)
                .column("num", "String")
                .column("nested", "Array(Nested (innerInt Int32, innerString String))")
                .orderByColumn("num").execute(chc);

        try {
            Table table = chc.describeTable(chc.getDatabase(), topic);
            Assertions.assertNull(table);
        } finally {
            ClickHouseTestHelpers.dropTable(chc, topic);
        }
    }

    @Test
    @SinceClickHouseVersion("24.1")
    public void describeNestedUnFlattenedTable() {
        String nestedTopic = createTopicName("nested_unflattened_table_test");
        String normalTopic = createTopicName("normal_unflattened_table_test");
        String testUsername = createTestUsername("unflatten");

        String randomNums = new Random().ints(5, 0, 9).mapToObj(String::valueOf).collect(Collectors.joining(""));
        String randomSpecialChar = List.of("!", "?", "^", "&", "*").get(new Random().nextInt(5));
        String testPassword = randomSpecialChar + RandomStringUtils.secure().nextAlphanumeric(15) + randomNums;
        String clusterClause = ClickHouseTestHelpers.getClusterClauseOrEmpty();
        ClickHouseHelperClient adminChc = chc;
        ClickHouseTestHelpers.executeQueryIgnoreResult(adminChc, String.format("CREATE USER IF NOT EXISTS `%s`%s IDENTIFIED BY '%s' SETTINGS flatten_nested=0", testUsername, clusterClause, testPassword));
        if (isCluster) {
            ClickHouseTestHelpers.executeQueryIgnoreResult(adminChc, String.format("GRANT%s CREATE ON *.* TO `%s`", clusterClause, testUsername));
            ClickHouseTestHelpers.executeQueryIgnoreResult(adminChc, String.format("GRANT%s DROP ON *.* TO `%s`", clusterClause, testUsername));
            ClickHouseTestHelpers.executeQueryIgnoreResult(adminChc, String.format("GRANT%s SHOW ON *.* TO `%s`", clusterClause, testUsername));
        } else {
            ClickHouseTestHelpers.executeQueryIgnoreResult(adminChc, String.format("GRANT CURRENT GRANTS ON *.* TO `%s`", testUsername));
        }

        Map<String, String> props = getBaseProps();
        props.put("username", testUsername);
        props.put("password", testPassword);
        chc = ClickHouseTestHelpers.createClient(props);

        CreateTableStatement.create()
                .tableName(nestedTopic)
                .column("num", "String")
                .column("nested", "Nested (innerInt Int32, innerString String)")
                .orderByColumn("num").execute(chc);
        SINGLE_NUM_TABLE.get().tableName(normalTopic).execute(chc);

        try {
            Table nestedTable = chc.describeTable(chc.getDatabase(), nestedTopic);
            Assertions.assertNull(nestedTable);

            Table normalTable = chc.describeTable(chc.getDatabase(), normalTopic);
            Assertions.assertEquals(1, normalTable.getRootColumnsList().size());
        } finally {
            ClickHouseTestHelpers.dropTable(adminChc, nestedTopic);
            ClickHouseTestHelpers.dropTable(adminChc, normalTopic);
            ClickHouseTestHelpers.executeQueryIgnoreResult(adminChc, String.format("DROP USER IF EXISTS `%s`%s", testUsername, clusterClause));
        }
    }

    /**
     * DESCRIBE TABLE drops alias, materialized and ephemeral columns and adds subcolumns that
     * {@code system.columns} does not report, so neither of a described {@link Table}'s column lists
     * matches the count {@link ClickHouseHelperClient#showTables} returns. Since
     * {@code extractTablesMapping} compares those two counts to decide whether a cached description is
     * stale, {@link Table#getNumColumns()} has to stay aligned with the listed count.
     */
    @Test
    public void describedColumnCountMatchesListedColumnCount() {
        String plainTopic = createTopicName("described_count_plain_test");
        String skippedColsTopic = createTopicName("described_count_skipped_cols_test");
        String subColsTopic = createTopicName("described_count_subcols_test");

        CreateTableStatement.create()
                .tableName(plainTopic)
                .column("off16", "Int16")
                .column("str", "String")
                .orderByColumn("off16").execute(chc);
        CreateTableStatement.create()
                .tableName(skippedColsTopic)
                .column("off16", "Int16")
                .column("null_str_alias", "Nullable(String) ALIAS formatReadableSize(`off16`)")
                .column("null_str_eph", "Nullable(String) EPHEMERAL")
                .column("null_str_mat", "Nullable(String) MATERIALIZED formatReadableSize(`off16`)")
                .orderByColumn("off16").execute(chc);
        CreateTableStatement.create()
                .tableName(subColsTopic)
                .column("off16", "Int16")
                .column("null_str", "Nullable(String)")
                .column("map", "Map(String, UInt64)")
                .column("tuple", "Tuple(s String, i Int64)")
                .orderByColumn("off16").execute(chc);

        try {
            Map<String, Integer> listedNumColumns = chc.showTables(chc.getDatabase()).stream()
                    .collect(Collectors.toMap(Table.TableDesc::getCleanName, Table.TableDesc::getNumColumns));

            for (String topic : List.of(plainTopic, skippedColsTopic, subColsTopic)) {
                Table table = chc.describeTable(chc.getDatabase(), topic);
                Assertions.assertNotNull(table, topic);
                Assertions.assertEquals(listedNumColumns.get(topic).intValue(), table.getNumColumns(),
                        String.format("Described and listed column counts disagree for %s, so extractTablesMapping "
                                + "cannot tell a stale description from a current one", topic));
            }

            // Neither column list can stand in for the count: one is short of it, the other overshoots
            Table skippedCols = chc.describeTable(chc.getDatabase(), skippedColsTopic);
            Assertions.assertEquals(1, skippedCols.getRootColumnsList().size());
            Assertions.assertEquals(4, skippedCols.getNumColumns());

            Table subCols = chc.describeTable(chc.getDatabase(), subColsTopic);
            Assertions.assertEquals(4, subCols.getNumColumns());
            Assertions.assertTrue(subCols.getAllColumnsList().size() > subCols.getNumColumns(),
                    "Expected subcolumns to make the full column list longer than the listed column count");
        } finally {
            ClickHouseTestHelpers.dropTable(chc, plainTopic);
            ClickHouseTestHelpers.dropTable(chc, skippedColsTopic);
            ClickHouseTestHelpers.dropTable(chc, subColsTopic);
        }
    }

    @Test
    public void ignoreSubColumnsOfAliasEphemeralAndMaterialized() {
        String topic = createTopicName("alias_ephemeral_subcol_test");

        CreateTableStatement.create()
                .tableName(topic)
                .column("off16", "Int16")
                .column("null_str_alias", "Nullable(String) ALIAS formatReadableSize(`off16`)")
                .column("null_str_eph", "Nullable(String) EPHEMERAL")
                .column("null_str_mat", "Nullable(String) MATERIALIZED formatReadableSize(`off16`)")
                .column("arr_eph", "Array(Array(Array(UInt32))) EPHEMERAL")
                .column("tuple_eph", "Tuple(s String, i Int64) EPHEMERAL")
                .column("map_eph", "Map(String, UInt64) EPHEMERAL")
                .column("nested_eph", "Nested(ID UInt32, Serial UInt32, InnerNested Nested(InnerId UInt32)) EPHEMERAL")
                .orderByColumn("off16").execute(chc);

        try {
            Table table = chc.describeTable(chc.getDatabase(), topic);
            Assertions.assertEquals(1, table.getAllColumnsMap().size());
            Assertions.assertEquals(1, table.getAllColumnsList().size());
            Assertions.assertEquals(1, table.getRootColumnsList().size());
            Assertions.assertEquals(1, table.getRootColumnsMap().size());
            Assertions.assertEquals("off16", table.getAllColumnsList().get(0).getName());
            Assertions.assertEquals("off16", table.getRootColumnsList().get(0).getName());
        } finally {
            ClickHouseTestHelpers.dropTable(chc, topic);
        }
    }

    private ClickHouseRequest<?> createMockRequest() {
        ClickHouseNode node = ClickHouseNode.builder()
                .host("localhost")
                .port(ClickHouseProtocol.HTTP, 8123)
                .build();
        return ClickHouseClient.newInstance(ClickHouseProtocol.HTTP).read(node);
    }

    @Test
    public void testSetReplicaTagHeaderV1_DisabledFeatureFlag() {
        ClickHouseHelperClient client = new ClickHouseHelperClient.ClickHouseClientBuilder("localhost", 8123, null, null, -1)
                .enableReplicaPinning(false)
                .build();
        client.pinReplica();
        ClickHouseRequest<?> req = createMockRequest();
        client.setReplicaTagHeaderV1(req);
        Assertions.assertFalse(req.hasOption(ClickHouseHttpOption.CUSTOM_HEADERS));
    }

    @Test
    public void testSetReplicaTagHeaderV1_NoPriorCustomHeaders() {
        ClickHouseHelperClient client = new ClickHouseHelperClient.ClickHouseClientBuilder("localhost", 8123, null, null, -1)
                .enableReplicaPinning(true)
                .build();
        client.pinReplica();
        ClickHouseRequest<?> req = createMockRequest();
        client.setReplicaTagHeaderV1(req);
        Assertions.assertTrue(req.hasOption(ClickHouseHttpOption.CUSTOM_HEADERS));
        String customHeaders = (String) req.getConfig().getOption(ClickHouseHttpOption.CUSTOM_HEADERS);
        Assertions.assertTrue(customHeaders.startsWith(ClickHouseHelperClient.REPLICA_TAG_HEADER + "="), "Got customHeaders: " + customHeaders);
    }

    @Test
    public void testSetReplicaTagHeaderV1_EmptyCustomHeaders() {
        ClickHouseHelperClient client = new ClickHouseHelperClient.ClickHouseClientBuilder("localhost", 8123, null, null, -1)
                .enableReplicaPinning(true)
                .build();
        client.pinReplica();
        ClickHouseRequest<?> req = createMockRequest();
        req.option(ClickHouseHttpOption.CUSTOM_HEADERS, "");
        client.setReplicaTagHeaderV1(req);
        String customHeaders = (String) req.getConfig().getOption(ClickHouseHttpOption.CUSTOM_HEADERS);
        Assertions.assertTrue(customHeaders.startsWith(ClickHouseHelperClient.REPLICA_TAG_HEADER + "="), "Got customHeaders: " + customHeaders);
    }

    @Test
    public void testSetReplicaTagHeaderV1_PreExistingCustomHeadersWithoutTrailingComma() {
        ClickHouseHelperClient client = new ClickHouseHelperClient.ClickHouseClientBuilder("localhost", 8123, null, null, -1)
                .enableReplicaPinning(true)
                .build();
        client.pinReplica();
        ClickHouseRequest<?> req = createMockRequest();
        req.option(ClickHouseHttpOption.CUSTOM_HEADERS, "Header1=Val1,Header2=Val2");
        client.setReplicaTagHeaderV1(req);
        String customHeaders = (String) req.getConfig().getOption(ClickHouseHttpOption.CUSTOM_HEADERS);
        Assertions.assertEquals("Header1=Val1,Header2=Val2," + ClickHouseHelperClient.REPLICA_TAG_HEADER + "=" + client.getReplicaTag(), customHeaders);
    }

    @Test
    public void testSetReplicaTagHeaderV1_PreExistingCustomHeadersWithTrailingComma() {
        ClickHouseHelperClient client = new ClickHouseHelperClient.ClickHouseClientBuilder("localhost", 8123, null, null, -1)
                .enableReplicaPinning(true)
                .build();
        client.pinReplica();
        ClickHouseRequest<?> req = createMockRequest();
        req.option(ClickHouseHttpOption.CUSTOM_HEADERS, "Header1=Val1,");
        client.setReplicaTagHeaderV1(req);
        String customHeaders = (String) req.getConfig().getOption(ClickHouseHttpOption.CUSTOM_HEADERS);
        Assertions.assertEquals("Header1=Val1," + ClickHouseHelperClient.REPLICA_TAG_HEADER + "=" + client.getReplicaTag(), customHeaders);
    }

    @Test
    public void testSetReplicaTagHeaderV1_AppendsToExistingReplicaTag() {
        ClickHouseHelperClient client = new ClickHouseHelperClient.ClickHouseClientBuilder("localhost", 8123, null, null, -1)
                .enableReplicaPinning(true)
                .build();
        client.pinReplica();
        ClickHouseRequest<?> req = createMockRequest();
        req.option(ClickHouseHttpOption.CUSTOM_HEADERS, "Header1=Val1,X-ClickHouse-Replica-Tag=oldTag123,Header2=Val2");
        client.setReplicaTagHeaderV1(req);
        String customHeaders = (String) req.getConfig().getOption(ClickHouseHttpOption.CUSTOM_HEADERS);
        Assertions.assertEquals("Header1=Val1,X-ClickHouse-Replica-Tag=oldTag123,Header2=Val2," + ClickHouseHelperClient.REPLICA_TAG_HEADER + "=" + client.getReplicaTag(), customHeaders);
    }

    @Test
    public void testSetReplicaTagHeaderV1_UnpinReset() {
        ClickHouseHelperClient client = new ClickHouseHelperClient.ClickHouseClientBuilder("localhost", 8123, null, null, -1)
                .enableReplicaPinning(true)
                .build();
        client.pinReplica();
        client.unpinReplica();
        ClickHouseRequest<?> req = createMockRequest();
        client.setReplicaTagHeaderV1(req);
        Assertions.assertFalse(req.hasOption(ClickHouseHttpOption.CUSTOM_HEADERS));
    }

    @Test
    public void testSetReplicaTagHeaderV2() {
        ClickHouseHelperClient client = new ClickHouseHelperClient.ClickHouseClientBuilder("localhost", 8123, null, null, -1)
                .useClientV2(true)
                .enableReplicaPinning(true)
                .build();
        client.pinReplica();
        QuerySettings qs = new QuerySettings();
        InsertSettings is = new InsertSettings();
        client.setReplicaTagHeaderV2(qs);
        client.setReplicaTagHeaderV2(is);
        String expectedOptionKey = "http_header_" + ClickHouseHelperClient.REPLICA_TAG_HEADER.toUpperCase(java.util.Locale.US);
        Assertions.assertNotNull(qs.getAllSettings().get(expectedOptionKey));
        Assertions.assertNotNull(is.getAllSettings().get(expectedOptionKey));

        client.unpinReplica();
        QuerySettings qs2 = new QuerySettings();
        client.setReplicaTagHeaderV2(qs2);
        Assertions.assertNull(qs2.getAllSettings().get(expectedOptionKey));
    }

    @Test
    public void testSetCompressionMethod_DefaultIsTrue() {
        ClickHouseHelperClient client =
                new ClickHouseHelperClient.ClickHouseClientBuilder("localhost", 8123, null, null, -1)
                        .build();
        Assertions.assertTrue(client.isSetCompressionMethod());

        // V1 client options
        Map<com.clickhouse.config.ClickHouseOption, java.io.Serializable> defaultOptions = client.getDefaultClientOptions();
        Assertions.assertEquals(ClickHouseHelperClient.NETWORK_COMPRESSION_METHOD + "=" + ClickHouseHelperClient.LZ4,
                defaultOptions.get(ClickHouseClientOption.CUSTOM_SETTINGS));

        // V1 node options
        Assertions.assertEquals(ClickHouseHelperClient.LZ4,
                client.getServer().getOptions().get(ClickHouseHelperClient.NETWORK_COMPRESSION_METHOD));

        // V2 client configuration
        Map<String, String> v2Config = client.getClient().getConfiguration();
        Assertions.assertTrue(v2Config.entrySet().stream()
                .anyMatch(e -> e.getKey().contains(ClickHouseHelperClient.NETWORK_COMPRESSION_METHOD) && ClickHouseHelperClient.LZ4.equals(e.getValue())));
    }

    @Test
    public void testSetCompressionMethod_Disabled() {
        ClickHouseHelperClient client = new ClickHouseHelperClient.ClickHouseClientBuilder("localhost", 8123, null, null, -1)
                .setCompressionMethod(false)
                .build();
        Assertions.assertFalse(client.isSetCompressionMethod());

        // V1 client options
        Map<com.clickhouse.config.ClickHouseOption, java.io.Serializable> defaultOptions = client.getDefaultClientOptions();
        Assertions.assertNull(defaultOptions.get(ClickHouseClientOption.CUSTOM_SETTINGS));

        // V1 node options
        Assertions.assertNull(client.getServer().getOptions().get(ClickHouseHelperClient.NETWORK_COMPRESSION_METHOD));

        // V2 client configuration
        Map<String, String> v2Config = client.getClient().getConfiguration();
        Assertions.assertFalse(v2Config.entrySet().stream()
                .anyMatch(e -> e.getKey().contains(ClickHouseHelperClient.NETWORK_COMPRESSION_METHOD)));
    }

    @Test
    public void initializesBothClientsRegardlessOfConfiguredVersion() {
        Map<String, String> v1Props = getConnectorProps();
        v1Props.put(ClickHouseSinkConnector.CLIENT_VERSION, "V1");
        Map<String, String> v2Props = getConnectorProps();
        v2Props.put(ClickHouseSinkConnector.CLIENT_VERSION, "V2");

        try (ClickHouseHelperClient clientV1 =
                        new ClickHouseHelperClient.ClickHouseClientBuilder(new ClickHouseSinkConfig(v1Props))
                                .build();
                ClickHouseHelperClient clientV2 =
                        new ClickHouseHelperClient.ClickHouseClientBuilder(new ClickHouseSinkConfig(v2Props))
                                .build()) {
            Assertions.assertNotNull(clientV1.getServer());
            Assertions.assertNotNull(clientV1.getClient());
            Assertions.assertNotNull(clientV2.getServer());
            Assertions.assertNotNull(clientV2.getClient());
        }
    }

    @Test
    public void testClientUsesCopiedPropertiesWithoutMutatingConnectorProperties() {
        Map<String, String> connectorProps = getConnectorProps();
        connectorProps.put(ClickHouseSinkConnector.CLIENT_VERSION, "V1");

        try (ClickHouseHelperClient testClient = ClickHouseTestHelpers.createClient(connectorProps)) {
            Assertions.assertEquals("V1", connectorProps.get(ClickHouseSinkConnector.CLIENT_VERSION));
            Assertions.assertTrue(testClient.isUseClientV2());
        }
    }

    @Test
    public void testSinkConfig_SetCompressionMethod() {
        // Default is true
        ClickHouseSinkConfig configDefault = new ClickHouseSinkConfig(Map.of());
        Assertions.assertTrue(configDefault.isSetCompressionMethod());

        // Set to false via canonical config key
        ClickHouseSinkConfig configFalse = new ClickHouseSinkConfig(Map.of(ClickHouseSinkConfig.SET_COMPRESSION_METHOD, "false"));
        Assertions.assertFalse(configFalse.isSetCompressionMethod());

        // Set to false via snake_case alias
        ClickHouseSinkConfig configSnake = new ClickHouseSinkConfig(Map.of("set_compression_method", "false"));
        Assertions.assertFalse(configSnake.isSetCompressionMethod());

        // Verify config definition exists
        Assertions.assertTrue(ClickHouseSinkConfig.CONFIG.configKeys().containsKey(ClickHouseSinkConfig.SET_COMPRESSION_METHOD));
        Assertions.assertEquals(true, ClickHouseSinkConfig.CONFIG.configKeys().get(ClickHouseSinkConfig.SET_COMPRESSION_METHOD).defaultValue);
    }

    @Test
    public void testJdbcConnectionPropertiesPassthroughAndDatabaseOnClientV2() {
        // Covers the core V2 URL fix: addEndpoint(String) only accepts protocol/host/port,
        // so the connector must pass an address-only URL and apply database + jdbc options
        // via dedicated Builder APIs instead of appending them to the (ignored) URL.
        // No TLS client-cert properties here so Client.Builder.build() does not need to
        // load any certificate material from disk.
        String jdbc = "sslmode=STRICT&custom_opt=1";
        ClickHouseHelperClient client = new ClickHouseHelperClient.ClickHouseClientBuilder("clickhouse.example.com", 8443, null, null, -1)
                .sslEnable(true)
                .setJdbcConnectionProperties(jdbc)
                .setDatabase("analytics")
                .build();

        Map<String, String> cfg = client.getClient().getConfiguration();
        Assertions.assertEquals("STRICT", cfg.get("sslmode"));
        Assertions.assertEquals("1", cfg.get("custom_opt"));
        // Database is set via Builder, not the ignored URL path
        Assertions.assertEquals("analytics", cfg.get(ClientConfigProperties.DATABASE.getKey()));
    }

    @Test
    public void testApplyJdbcConnectionPropertiesV2_MapsTlsCertificates() {
        // sslkey must map to client-v2 ssl_key (setClientKey); sslrootcert/sslcert keys match.
        // TLS certificates alone do not select certificate authentication.
        //
        // Exercises ClickHouseHelperClient.applyJdbcConnectionPropertiesV2 directly against a
        // bare Client.Builder rather than going through ClickHouseHelperClient.build(): the real
        // Client.Builder.build() eagerly loads certificate files from disk when SSL auth /
        // root certificates are configured, which would require real certificate files to exist
        // on the filesystem just to unit-test the string-to-Builder-API mapping.
        String jdbc = "sslrootcert=/certs/ca.crt&sslcert=/certs/client.crt&sslkey=/certs/client-key.pem";
        Client.Builder clientBuilder = new Client.Builder();

        ClickHouseHelperClient.applyJdbcConnectionPropertiesV2(jdbc, clientBuilder);

        Map<String, String> cfg = getBuilderConfiguration(clientBuilder);
        Assertions.assertEquals("/certs/ca.crt", cfg.get(ClientConfigProperties.CA_CERTIFICATE.getKey()));
        Assertions.assertEquals("/certs/client.crt", cfg.get(ClientConfigProperties.SSL_CERTIFICATE.getKey()));
        Assertions.assertEquals("/certs/client-key.pem", cfg.get(ClientConfigProperties.SSL_KEY.getKey()));
        Assertions.assertNotEquals("true", cfg.get(ClientConfigProperties.SSL_AUTH.getKey()));
    }

    @Test
    public void testApplyJdbcConnectionPropertiesV2_IsCaseInsensitive() {
        String jdbc = "SSLROOTCERT=/certs/ca.crt&SSLCERT=/certs/client.crt&SSLKEY=/certs/client-key.pem&CUSTOM_OPT=1";
        Client.Builder clientBuilder = new Client.Builder();

        ClickHouseHelperClient.applyJdbcConnectionPropertiesV2(jdbc, clientBuilder);

        Map<String, String> cfg = getBuilderConfiguration(clientBuilder);
        Assertions.assertEquals("/certs/ca.crt", cfg.get(ClientConfigProperties.CA_CERTIFICATE.getKey()));
        Assertions.assertEquals("/certs/client.crt", cfg.get(ClientConfigProperties.SSL_CERTIFICATE.getKey()));
        Assertions.assertEquals("/certs/client-key.pem", cfg.get(ClientConfigProperties.SSL_KEY.getKey()));
        Assertions.assertNotEquals("true", cfg.get(ClientConfigProperties.SSL_AUTH.getKey()));
        Assertions.assertEquals("1", cfg.get("custom_opt"));
    }

    @Test
    public void testCertificateAuthenticationPasswordSelection() {
        Assertions.assertFalse(ClickHouseHelperClient.shouldSetPassword("", "sslcert=/certs/client.crt"));
        Assertions.assertFalse(ClickHouseHelperClient.shouldSetPassword("secret", "sslcert=/certs/client.crt&ssl_authentication=true"));
        Assertions.assertFalse(ClickHouseHelperClient.shouldSetPassword("", "SSL_AUTHENTICATION=true"));
        Assertions.assertTrue(ClickHouseHelperClient.shouldSetPassword("secret", "sslcert=/certs/client.crt"));
        Assertions.assertTrue(ClickHouseHelperClient.shouldSetPassword("", "sslcert=/certs/client.crt&ssl_authentication=false"));
        Assertions.assertTrue(ClickHouseHelperClient.shouldSetPassword("secret", "ssl_authentication=false"));
        Assertions.assertTrue(ClickHouseHelperClient.shouldSetPassword("secret", "sslmode=STRICT"));
        Assertions.assertTrue(ClickHouseHelperClient.shouldSetPassword("", null));
    }

    @Test
    public void testEmptyPasswordIsPreservedWithoutSslClientCertificate() {
        ClickHouseHelperClient client = new ClickHouseHelperClient.ClickHouseClientBuilder("clickhouse.example.com", 8443, null, null, -1)
                .sslEnable(true)
                .setUsername("default")
                .setPassword("")
                .setDatabase("analytics")
                .build();

        Map<String, String> cfg = client.getClient().getConfiguration();
        Assertions.assertTrue(cfg.containsKey(ClientConfigProperties.PASSWORD.getKey()));
        Assertions.assertEquals("", cfg.get(ClientConfigProperties.PASSWORD.getKey()));
    }

    private static Map<String, String> getBuilderConfiguration(Client.Builder clientBuilder) {
        try {
            java.lang.reflect.Field configurationField = Client.Builder.class.getDeclaredField("configuration");
            configurationField.setAccessible(true);
            //noinspection unchecked
            return (Map<String, String>) configurationField.get(clientBuilder);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Unable to read Client.Builder configuration via reflection", e);
        }
    }

}
