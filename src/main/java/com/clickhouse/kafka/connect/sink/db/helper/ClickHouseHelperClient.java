package com.clickhouse.kafka.connect.sink.db.helper;

import com.clickhouse.client.ClickHouseClient;
import com.clickhouse.client.ClickHouseException;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseNodeSelector;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseRequest;
import com.clickhouse.client.ClickHouseResponse;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.enums.ProxyType;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.client.api.query.Records;
import com.clickhouse.client.config.ClickHouseClientOption;
import com.clickhouse.client.config.ClickHouseProxyType;
import com.clickhouse.client.config.ClickHouseSslMode;
import com.clickhouse.client.http.config.ClickHouseHttpOption;
import com.clickhouse.config.ClickHouseOption;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.data.ClickHouseRecord;
import com.clickhouse.kafka.connect.sink.ClickHouseSinkConfig;
import com.clickhouse.kafka.connect.sink.Version;
import com.clickhouse.kafka.connect.sink.db.mapping.Column;
import com.clickhouse.kafka.connect.sink.db.mapping.Table;
import lombok.Getter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

public class ClickHouseHelperClient implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(ClickHouseHelperClient.class);

    private final String hostname;
    private final int port;
    @Getter
    private final String username;
    @Getter
    private final String database;
    @Getter
    private final String password;
    private final boolean sslEnabled;
    private final String jdbcConnectionProperties;
    private final int timeout;
    @Getter
    @Deprecated
    private final ClickHouseNode server;
    @Getter
    private final Client client;
    private final int retry;
    private ClickHouseProxyType proxyType = null;
    private String proxyHost = null;
    private int proxyPort = -1;
    @Getter
    private boolean useClientV2 = false;
    private final String sslSocketSni;
    private final String clusterClause;
    @Getter
    private final boolean enableReplicaPinning;
    @Getter
    private final boolean setCompressionMethod;

    // Part of HTTP protocol header
    public static final String REPLICA_TAG_HEADER = "X-ClickHouse-Replica-Tag";
    public static final String NETWORK_COMPRESSION_METHOD = "network_compression_method";
    public static final String LZ4 = "lz4";

    public ClickHouseHelperClient(ClickHouseClientBuilder builder) {
        this.hostname = builder.hostname;
        this.port = builder.port;
        this.username = builder.username;
        this.password = builder.password;
        this.database = builder.database;
        this.sslEnabled = builder.sslEnabled;
        this.jdbcConnectionProperties = builder.jdbcConnectionProperties;
        this.timeout = builder.timeout;
        this.retry = builder.retry;
        this.proxyType = builder.proxyType;
        this.proxyHost = builder.proxyHost;
        this.proxyPort = builder.proxyPort;
        this.useClientV2 = builder.useClientV2;
        this.sslSocketSni = builder.sslSocketSni;
        this.clusterClause = builder.clusterClause;
        this.enableReplicaPinning = builder.enableReplicaPinning;
        this.setCompressionMethod = builder.setCompressionMethod;
        // Keep initialization independent: neither client is built from the other client's objects.
        this.server = createClientV1();
        this.client = createClientV2();
    }

    public static final String CONNECT_CLIENT_NAME = "clickhouse-kafka-connect/" + Version.ARTIFACT_VERSION;

    public Map<ClickHouseOption, Serializable> getDefaultClientOptions() {
        Map<ClickHouseOption, Serializable> options = new HashMap<>();
        options.put(ClickHouseClientOption.CLIENT_NAME, CONNECT_CLIENT_NAME);
        if (setCompressionMethod) {
            options.put(ClickHouseClientOption.CUSTOM_SETTINGS, NETWORK_COMPRESSION_METHOD + "=" + LZ4);
        }
        // V1 defaults to compressed responses while V2 does not; disable it explicitly for parity.
        options.put(ClickHouseClientOption.COMPRESS, false);
        if (proxyType != null && !proxyType.equals(ClickHouseProxyType.IGNORE)) {
            options.put(ClickHouseClientOption.PROXY_TYPE, proxyType);
            options.put(ClickHouseClientOption.PROXY_HOST, proxyHost);
            options.put(ClickHouseClientOption.PROXY_PORT, proxyPort);
        }
        return options;
    }

    private ClickHouseNode createClientV1() {
        String protocol = "http";
        if (this.sslEnabled)
            protocol += "s";

        String tmpJdbcConnectionProperties = jdbcConnectionProperties;
        if (tmpJdbcConnectionProperties != null && !tmpJdbcConnectionProperties.startsWith("?")) {
            tmpJdbcConnectionProperties = "?" + tmpJdbcConnectionProperties;
        }

        String url = String.format("%s://%s:%d/%s%s",
                protocol,
                hostname,
                port,
                database,
                tmpJdbcConnectionProperties
        );

        LOGGER.info("ClickHouse URL: {}", url);

        final Map<String, String> options = new HashMap<>();
        if (setCompressionMethod) {
            options.put(NETWORK_COMPRESSION_METHOD, LZ4);
        }
        options.put(ClickHouseClientOption.COMPRESS.getKey(), "false");
        if (username != null && password != null) {
            LOGGER.debug(String.format("Adding username [%s]", username));
            options.put("user", username);
            options.put("password", password);
        }
        if (sslSocketSni != null && !sslSocketSni.isEmpty()) {
            options.put(ClickHouseClientOption.SSL_SOCKET_SNI.getKey(), sslSocketSni);
            options.put(ClickHouseClientOption.SSL_MODE.getKey(), ClickHouseSslMode.NONE.name().toLowerCase()); // disable hostname/cert validation (matches client v2 behavior - see HttpAPIClientHelper.createHttpClient)
        }
        return ClickHouseNode.of(url, options);
    }

    private Client createClientV2() {
        String protocol = "http";
        if (this.sslEnabled)
            protocol += "s";

        // addEndpoint(String) ignores query strings, so apply JDBC properties through
        // Client.Builder APIs instead of appending them to the URL.
        String url = String.format("%s://%s:%d/%s", protocol, hostname, port, database);
        LOGGER.info("ClickHouse URL: {}", url);

        Client.Builder clientBuilder = new Client.Builder()
                .addEndpoint(url)
                .setUsername(this.username)
                .setClientName(CONNECT_CLIENT_NAME)
                // Keep the response format aligned with the explicit V1 COMPRESS=false setting.
                .compressServerResponse(false)
                .setDefaultDatabase(this.database);

        // Client V2 rejects combining password authentication with SSL client
        // certificate authentication. A client certificate is TLS material first:
        // with a non-empty password it is used for mTLS plus password login, while
        // certificate-only authentication is selected when ssl_authentication=true
        // or when the password is empty. Otherwise preserve even an empty password
        // because ClickHouse treats an omitted password differently.
        if (shouldSetPassword(this.password, jdbcConnectionProperties)) {
            clientBuilder.setPassword(this.password);
        }

        if (setCompressionMethod) {
            clientBuilder.serverSetting(NETWORK_COMPRESSION_METHOD, LZ4);
        }

        applyJdbcConnectionPropertiesV2(jdbcConnectionProperties, clientBuilder);
        if (usesCertificateAuthentication(this.password, jdbcConnectionProperties)) {
            clientBuilder.useSSLAuthentication(true);
        }

        if (ClickHouseProxyType.HTTP.equals(proxyType)) {
            clientBuilder.addProxy(ProxyType.HTTP, proxyHost, proxyPort);
        } else if (ClickHouseProxyType.SOCKS.equals(proxyType)) {
            // V2 does not consume the V1 proxy enum; translate the shared connector setting.
            clientBuilder.addProxy(ProxyType.SOCKS, proxyHost, proxyPort);
        }
        if (sslSocketSni != null && !sslSocketSni.isEmpty()) {
            clientBuilder.sslSocketSNI(sslSocketSni);
        }
        return clientBuilder.build();
    }

    static boolean shouldSetPassword(String password, String jdbcConnectionProperties) {
        return password != null && !usesCertificateAuthentication(password, jdbcConnectionProperties);
    }

    private static boolean usesCertificateAuthentication(String password, String jdbcConnectionProperties) {
        Boolean explicit = certificateAuthenticationSetting(jdbcConnectionProperties);
        if (explicit != null) {
            return explicit;
        }
        return hasClientCertificate(jdbcConnectionProperties) && (password == null || password.isEmpty());
    }

    private static Boolean certificateAuthenticationSetting(String jdbcConnectionProperties) {
        if (jdbcConnectionProperties == null) {
            return null;
        }
        String props = jdbcConnectionProperties.startsWith("?")
                ? jdbcConnectionProperties.substring(1)
                : jdbcConnectionProperties;
        for (String pair : props.split("&")) {
            String[] kv = pair.split("=", 2);
            if (kv.length == 2 && kv[0].equalsIgnoreCase("ssl_authentication")) {
                return Boolean.parseBoolean(kv[1]);
            }
        }
        return null;
    }

    private static boolean hasClientCertificate(String jdbcConnectionProperties) {
        if (jdbcConnectionProperties == null) {
            return false;
        }
        String props = jdbcConnectionProperties.startsWith("?")
                ? jdbcConnectionProperties.substring(1)
                : jdbcConnectionProperties;
        for (String pair : props.split("&")) {
            String[] kv = pair.split("=", 2);
            if (kv.length == 2 && kv[0].equalsIgnoreCase("sslcert") && !kv[1].isEmpty()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Maps {@code jdbcConnectionProperties} onto Client V2 Builder APIs.
     * TLS keys ({@code sslrootcert}, {@code sslcert}, {@code sslkey}) use dedicated
     * setters so mTLS works; everything else is passed through {@link Client.Builder#setOption}.
     */
    static void applyJdbcConnectionPropertiesV2(String jdbcConnectionProperties, Client.Builder clientBuilder) {
        if (jdbcConnectionProperties == null || jdbcConnectionProperties.isEmpty()) {
            return;
        }
        String props = jdbcConnectionProperties.startsWith("?")
                ? jdbcConnectionProperties.substring(1)
                : jdbcConnectionProperties;
        for (String pair : props.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            String[] kv = pair.split("=", 2);
            if (kv.length != 2 || kv[0].isEmpty()) {
                continue;
            }
            String key = kv[0].toLowerCase(Locale.ROOT);
            String value = kv[1];
            switch (key) {
                case "sslrootcert":
                    clientBuilder.setRootCertificate(value);
                    break;
                case "sslcert":
                    clientBuilder.setClientCertificate(value);
                    break;
                case "sslkey":
                case "ssl_key":
                    clientBuilder.setClientKey(value);
                    break;
                default:
                    clientBuilder.setOption(key, value);
                    break;
            }
        }
    }

    public boolean ping() {
        if (useClientV2) {
            return pingV2();
        } else {
            return pingV1();
        }
    }

    private boolean pingV1() {
        ClickHouseClient clientPing = ClickHouseClient.builder()
                .options(getDefaultClientOptions())
                .nodeSelector(ClickHouseNodeSelector.of(ClickHouseProtocol.HTTP))
                .build();
        LOGGER.debug(String.format("Server [%s] , Timeout [%d]", server, timeout));
        int retryCount = 0;

        while (retryCount < retry) {
            if (clientPing.ping(server, timeout)) {
                LOGGER.info("Ping was successful.");
                clientPing.close();
                return true;
            }
            retryCount++;
            LOGGER.warn(String.format("Ping retry %d out of %d", retryCount, retry));
        }
        LOGGER.error("Unable to ping ClickHouse instance.");
        clientPing.close();
        return false;
    }

    private boolean pingV2() {
        int retryCount = 0;
        while (retryCount < retry) {
            if (client.ping(timeout)) {
                LOGGER.info("Ping was successful.");
                return true;
            }
            retryCount++;
            LOGGER.warn(String.format("Ping retry %d out of %d", retryCount, retry));
        }
        LOGGER.error("Unable to ping ClickHouse instance.");
        return false;
    }

    public String version() {
        if (useClientV2) {
            return versionV2();
        } else {
            return versionV1();
        }
    }

    public String versionV1() {
        try (ClickHouseClient client = ClickHouseClient.builder()
                .options(getDefaultClientOptions())
                .nodeSelector(ClickHouseNodeSelector.of(ClickHouseProtocol.HTTP))
                .build();
             ClickHouseResponse response = client.read(server)
                     .query("SELECT VERSION()")
                     .executeAndWait()) {
            return response.firstRecord().getValue(0).asString();
        } catch (ClickHouseException e) {
            LOGGER.error("Exception when trying to retrieve VERSION()", e);
            return null;
        }
    }

    public String versionV2() {
        QuerySettings settings = new QuerySettings().setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes);
        CompletableFuture<Records> futureRecords =
                client.queryRecords("SELECT VERSION()", settings);
        try (Records records = futureRecords.get()) {

            for (GenericRecord record : records) {
                return record.getString(1); // string column col3
            }
        } catch (InterruptedException e) {
            LOGGER.error("Exception when trying to retrieve VERSION()", e);
            return null;
        } catch (ExecutionException e) {
            LOGGER.error("Exception when trying to retrieve VERSION()", e);
            return null;
        } catch (Exception e) {
            LOGGER.error("Exception when trying to retrieve VERSION()", e);
            return null;
        }
        return null;
    }

    public ClickHouseResponse queryV1(String query) {
        return queryV1(query, null);
    }

    public ClickHouseResponse queryV1(String query, ClickHouseFormat clickHouseFormat) {
        int retryCount = 0;
        Exception ce = null;
        while (retryCount < retry) {
            try (ClickHouseClient client = ClickHouseClient.builder()
                    .options(getDefaultClientOptions())
                    .nodeSelector(ClickHouseNodeSelector.of(ClickHouseProtocol.HTTP))
                    .build();
                 ClickHouseResponse response = client.read(server)
                         .format(clickHouseFormat)
                         .query(query)
                         .executeAndWait()) {
                return response;
            } catch (ClickHouseException e) {
                retryCount++;
                LOGGER.warn(String.format("Query retry %d out of %d", retryCount, retry), e);
                ce = e;
            }
        }
        throw new RuntimeException(ce);
    }

    public Records queryV2(String query) {
        return queryV2(query, new QuerySettings());
    }

    public Records queryV2(String query, QuerySettings settings) {
        int retryCount = 0;
        Exception ce = null;
        while (retryCount < retry) {
            CompletableFuture<Records> futureRecords = client.queryRecords(query, settings);
            try {
                Records records = futureRecords.get();
                return records;
            } catch (ExecutionException e) {
                retryCount++;
                LOGGER.warn(String.format("Query retry %d out of %d", retryCount, retry), e);
                ce = e;
            } catch (InterruptedException e) {
                retryCount++;
                LOGGER.warn(String.format("Query retry %d out of %d", retryCount, retry), e);
                ce = e;
            }
        }
        throw new RuntimeException(ce);
    }

    public List<Table.TableDesc> showTables(String database) {
        if (useClientV2) {
            return showTablesV2(database);
        } else {
            return showTablesV1(database);
        }
    }

    public List<Table.TableDesc> showTablesV1(String database) {
        List<Table.TableDesc> tables = new ArrayList<>();
        try (ClickHouseClient client = ClickHouseClient.builder()
                .options(getDefaultClientOptions())
                .nodeSelector(ClickHouseNodeSelector.of(ClickHouseProtocol.HTTP))
                .build();
             ClickHouseResponse response = client.read(server)
                     .query(String.format("select database, table, count(*) as col_count from system.columns where database = '%s' group by database, table", database))
                     .format(ClickHouseFormat.RowBinaryWithNamesAndTypes)
                     .executeAndWait()) {
            for (ClickHouseRecord r : response.records()) {
                String databaseName = r.getValue(0).asString();
                String tableName = r.getValue(1).asString();
                int colCount = r.getValue(2).asInteger();
                tables.add(new Table.TableDesc(databaseName, tableName, colCount));
            }
        } catch (ClickHouseException e) {
            LOGGER.error("Failed in show tables", e);
        }
        return tables;
    }

    public List<Table.TableDesc> showTablesV2(String database) {
        List<Table.TableDesc> tablesList = new ArrayList<>();
        try (Records records = queryV2(String.format("select database, table, count(*) as col_count from system.columns where database = '%s' group by database, table", database))) {
            for (GenericRecord record : records) {
                String databaseName = record.getString(1);
                String tableName = record.getString(2);
                int colCount = record.getInteger(3);
                LOGGER.debug("table name: {}", tableName);
                tablesList.add(new Table.TableDesc(databaseName, tableName, colCount));
            }
        } catch (Exception e) {
            LOGGER.error("Failed in show tables", e);
        }
        return tablesList;
    }

    public Table describeTable(String database, String tableName) {
        if (useClientV2) {
            return describeTableV2(database, tableName);
        } else {
            return describeTableV1(database, tableName);
        }
    }

    public Table describeTableV1(String database, String tableName) {
        if (tableName.startsWith(".inner"))
            return null;
        String describeQuery = String.format("DESCRIBE TABLE `%s`.`%s`", database, tableName);
        LOGGER.debug(describeQuery);

        try (ClickHouseClient client = ClickHouseClient.builder()
                .options(getDefaultClientOptions())
                .nodeSelector(ClickHouseNodeSelector.of(ClickHouseProtocol.HTTP))
                .build();
             ClickHouseResponse response = setReplicaTagHeaderV1(client.read(server)
                     .set("describe_include_subcolumns", true)
                     .format(ClickHouseFormat.JSONEachRow)
                     .query(describeQuery))
                     .executeAndWait();
             BufferedReader reader = new BufferedReader(new InputStreamReader(response.getInputStream(), StandardCharsets.UTF_8))) {

            Set<String> skippedCols = new HashSet<>();
            boolean hasDefaults = false;
            int numColumns = 0;
            List<Column> columns = new ArrayList<>();
            String line;
            while ((line = reader.readLine()) != null) {
                ClickHouseFieldDescriptor fieldDescriptor = ClickHouseFieldDescriptor.fromJsonRow(line);
                // Count what system.columns counts: top-level columns, including the ones skipped below
                if (!fieldDescriptor.isSubcolumn()) {
                    numColumns++;
                }

                if (fieldDescriptor.isAlias() || fieldDescriptor.isMaterialized() || fieldDescriptor.isEphemeral()) {
                    LOGGER.debug("Skipping column {} as it is either an alias, materialized view, or ephemeral", fieldDescriptor.getName());
                    skippedCols.add(fieldDescriptor.getName());
                    continue;
                }
                if (fieldDescriptor.isSubcolumn()) {
                    String parentName = fieldDescriptor.getName().substring(0, fieldDescriptor.getName().lastIndexOf("."));
                    if (skippedCols.contains(parentName)) {
                        LOGGER.debug("Skipping subcolumn {} as its parent column is either an alias, materialized view, or ephemeral", fieldDescriptor.getName());
                        skippedCols.add(fieldDescriptor.getName());
                        continue;
                    }
                }

                if (fieldDescriptor.hasDefault()) {
                    hasDefaults = true;
                }

                Column column = Column.extractColumn(fieldDescriptor);
                //If we run into a rare column we can't handle, just ignore the table and warn the user
                if (column == null) {
                    LOGGER.warn("Unable to handle column: {}", fieldDescriptor.getName());
                    return null;
                }
                columns.add(column);
            }

            return new Table(database, tableName, hasDefaults, columns, numColumns);
        } catch (ClickHouseException | IOException e) {
            LOGGER.error(String.format("Exception when running describeTable %s", describeQuery), e);
            return null;
        }
    }

    public Table describeTableV2(String database, String tableName) {
        if (tableName.startsWith(".inner"))
            return null;
        String describeQuery = String.format("DESCRIBE TABLE `%s`.`%s`", database, tableName);
        LOGGER.debug(describeQuery);

        try {
            QuerySettings settings = new QuerySettings().setFormat(ClickHouseFormat.JSONEachRow);
            settings.serverSetting("describe_include_subcolumns", "1");
            settings.setDatabase(database);
            setReplicaTagHeaderV2(settings);

            boolean hasDefaults = false;
            int numColumns = 0;
            List<Column> columns = new ArrayList<>();
            try (QueryResponse queryResponse = client.query(describeQuery, settings).get();
                 BufferedReader br = new BufferedReader(new InputStreamReader(queryResponse.getInputStream(), StandardCharsets.UTF_8))) {
                String line = null;
                Set<String> skippedCols = new HashSet<>();
                while ((line = br.readLine()) != null) {
                    ClickHouseFieldDescriptor fieldDescriptor = ClickHouseFieldDescriptor.fromJsonRow(line);
                    // Count what system.columns counts: top-level columns, including the ones skipped below
                    if (!fieldDescriptor.isSubcolumn()) {
                        numColumns++;
                    }

                    if (fieldDescriptor.isAlias() || fieldDescriptor.isMaterialized() || fieldDescriptor.isEphemeral()) { // TODO: add subcolumn filter here?
                        LOGGER.debug("Skipping column {} as it is either an alias, materialized view, or ephemeral", fieldDescriptor.getName());
                        skippedCols.add(fieldDescriptor.getName());
                        continue;
                    }
                    if (fieldDescriptor.isSubcolumn()) {
                        String parentName = fieldDescriptor.getName().substring(0, fieldDescriptor.getName().lastIndexOf("."));
                        if (skippedCols.contains(parentName)) {
                            LOGGER.debug("Skipping subcolumn {} as its parent column is either an alias, materialized view, or ephemeral", fieldDescriptor.getName());
                            skippedCols.add(fieldDescriptor.getName());
                            continue;
                        }
                    }

                    if (fieldDescriptor.hasDefault()) {
                        hasDefaults = true;
                    }

                    Column column = Column.extractColumn(fieldDescriptor);
                    //If we run into a rare column we can't handle, just ignore the table and warn the user
                    if (column == null) {
                        LOGGER.warn("Unable to handle column: {}", fieldDescriptor.getName());
                        return null;
                    }
                    columns.add(column);
                }
            }
            return new Table(database, tableName, hasDefaults, columns, numColumns);
        } catch (Exception e) {
            LOGGER.error("describeTableV2 failed", e);
            return null;
        }
    }

    public void alterTableAddColumns(String database, String tableName, List<String> columnDefs, Map<String, String> clickhouseSettings) {
        String addClauses = columnDefs.stream()
                .map(colDef -> "ADD COLUMN IF NOT EXISTS " + colDef)
                .collect(Collectors.joining(", "));
        String sql = String.format("ALTER TABLE `%s`.`%s`%s%s", database, tableName, clusterClause, addClauses);
        LOGGER.info("Executing DDL: {}", sql);
        if (useClientV2) {
            alterTableAddColumnV2(sql, clickhouseSettings);
        } else {
            alterTableAddColumnV1(sql, clickhouseSettings);
        }
    }

    private void alterTableAddColumnV1(String sql, Map<String, String> clickhouseSettings) {
        try (ClickHouseClient client = ClickHouseClient.builder()
                .options(getDefaultClientOptions())
                .nodeSelector(ClickHouseNodeSelector.of(ClickHouseProtocol.HTTP))
                .build()) {
            ClickHouseRequest<?> request = client.read(server).query(sql).set("alter_sync", "1");
            for (Map.Entry<String, String> entry : clickhouseSettings.entrySet()) {
                request.set(entry.getKey(), entry.getValue());
            }
            try (ClickHouseResponse response = request.executeAndWait()) {
                // DDL executed; alter_sync=1 waits for the local replica to apply
            }
        } catch (ClickHouseException e) {
            throw new RuntimeException("Failed to execute ALTER TABLE: " + sql, e);
        }
    }

    private void alterTableAddColumnV2(String sql, Map<String, String> clickhouseSettings) {
        QuerySettings settings = new QuerySettings().serverSetting("alter_sync", "1");
        for (Map.Entry<String, String> entry : clickhouseSettings.entrySet()) {
            settings.serverSetting(entry.getKey(), entry.getValue());
        }
        try (QueryResponse response = client.query(sql, settings).get()) {
            // DDL executed; alter_sync=1 waits for the local replica to apply
        } catch (Exception e) {
            throw new RuntimeException("Failed to execute ALTER TABLE: " + sql, e);
        }
    }

    public List<Table> extractTablesMapping(String database, Map<String, Table> cache) {
        List<Table> tableList = new ArrayList<>();
        for (Table.TableDesc tableDesc : showTables(database)) {
            // (Full) Table names are escaped in the cache
            String escapedTableName = tableDesc.getFullName();

            // Read from cache if we already described this table before
            // This means we won't pick up edited table configs until the connector is restarted
            if (cache.containsKey(escapedTableName)) {
                // 2 -> 3
                if (cache.get(escapedTableName).getNumColumns() < tableDesc.getNumColumns()) {
                    LOGGER.info("Table {} has been updated, re-describing", tableDesc.getCleanName());
                } else {
                    // No need to re-describe since no columns have been added
                    continue;
                }
            }
            // A described table counts its own columns, so a DESCRIBE that observed an older schema
            // version than the count query above stays behind the count and is re-described next cycle
            Table tableDescribed = describeTable(database, tableDesc.getCleanName());
            if (tableDescribed != null) {
                // this table will be returned and added to `cache` then will return to this method and
                // rechecked.
                tableList.add(tableDescribed);
            }
        }
        return tableList;
    }

    // thread local without inheritance to pass replica tag to operations
    private final ThreadLocal<String> replicaTag = new ThreadLocal<>();

    public String getReplicaTag() {
        return replicaTag.get();
    }

    /**
     * Pins replica for next calls until unpinReplica() is called.
     * This process is based on setting {@code X-ClickHouse-Replica-Tag} header to randomly generated string.
     * New random string is required to always pin to a new replica.
     * This approach works on for ClickHouse cloud and when enabled.
     * Pinning affects only insert and describe operations to make them hit same replica in case of failure.
     * Do not call it in main path. Code that called pinReplica() must call unpinReplica()
     */
    public void pinReplica() {
        if (!enableReplicaPinning) {
            return;
        }
        try {
            final String chars_en = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
            ThreadLocalRandom random = ThreadLocalRandom.current();
            int size = 32;
            final StringBuilder tag = new StringBuilder();
            random.ints(size, 0, chars_en.length()).forEach(operand -> tag.append(chars_en.charAt(operand)));
            replicaTag.set(tag.toString());
            LOGGER.debug("Replica pinned by tag {}", replicaTag.get());
        } catch (Exception e) {
            LOGGER.error("Failed to pin replica", e);
        }
    }

    public ClickHouseRequest setReplicaTagHeaderV1(ClickHouseRequest request) {
        String tag = replicaTag.get();
        if (tag != null && request != null) {
            try {
                String customHeaders = (String) request.getConfig().getOption(ClickHouseHttpOption.CUSTOM_HEADERS);
                if (customHeaders == null || customHeaders.trim().isEmpty()) {
                    customHeaders = REPLICA_TAG_HEADER + "=" + tag;
                } else {
                    if (!customHeaders.trim().endsWith(",")) {
                        customHeaders += ",";
                    }
                    customHeaders += REPLICA_TAG_HEADER + "=" + tag;
                }
                request.option(ClickHouseHttpOption.CUSTOM_HEADERS, customHeaders);
            } catch (Exception e) {
                LOGGER.error("Failed to set replica tag header", e);
            }
        }
        return request;
    }

    public void setReplicaTagHeaderV2(QuerySettings settings) {
        String tag = replicaTag.get();
        if (tag != null && settings != null) {
            settings.httpHeader(REPLICA_TAG_HEADER, tag);
        }
    }

    public void setReplicaTagHeaderV2(InsertSettings settings) {
        String tag = replicaTag.get();
        if (tag != null && settings != null) {
            settings.httpHeader(REPLICA_TAG_HEADER, tag);
        }
    }

    /**
     * Unpins replica for next operations.
     * Do not call it in main path.
     */
    public void unpinReplica() {
        replicaTag.remove();
    }

    @Override
    public void close() {
        if (client != null) {
            client.close();
        }
    }

    public static class ClickHouseClientBuilder {
        private String hostname = null;
        private int port = -1;
        private String username = "default";
        private String database = "default";
        private String password = "";
        private boolean sslEnabled = false;
        private String jdbcConnectionProperties = "";
        private int timeout = ClickHouseSinkConfig.timeoutSecondsDefault * ClickHouseSinkConfig.MILLI_IN_A_SEC;
        private int retry = ClickHouseSinkConfig.retryCountDefault;

        private ClickHouseProxyType proxyType = null;
        private String proxyHost = null;
        private int proxyPort = -1;
        private boolean useClientV2 = false;
        private String sslSocketSni = "";
        private String clusterClause = "";
        private boolean enableReplicaPinning = false;
        private boolean setCompressionMethod = ClickHouseSinkConfig.setCompressionMethodDefault;

        public ClickHouseClientBuilder(String hostname, int port, ClickHouseProxyType proxyType, String proxyHost, int proxyPort) {
            this.hostname = hostname;
            this.port = port;
            this.proxyType = proxyType;
            this.proxyHost = proxyHost;
            this.proxyPort = proxyPort;
        }

        /**
         * Copies the connector's already-parsed connection settings for both client builders.
         */
        public ClickHouseClientBuilder(ClickHouseSinkConfig config) {
            this(config.getHostname(), config.getPort(), config.getProxyType(), config.getProxyHost(), config.getProxyPort());
            this.username = config.getUsername();
            this.password = config.getPassword();
            this.database = config.getDatabase();
            this.sslEnabled = config.isSslEnabled();
            this.jdbcConnectionProperties = config.getJdbcConnectionProperties();
            this.timeout = config.getTimeout();
            this.retry = config.getRetry();
            this.useClientV2 = !"V1".equals(config.getClientVersion());
            this.sslSocketSni = config.getSslSocketSni();
            setClusterClause(config.getClusterName());
            this.enableReplicaPinning = config.isEnableReplicaPinning();
            this.setCompressionMethod = config.isSetCompressionMethod();
        }


        public ClickHouseClientBuilder setUsername(String username) {
            this.username = username;
            return this;
        }

        public ClickHouseClientBuilder setPassword(String password) {
            this.password = password;
            return this;
        }

        public ClickHouseClientBuilder setDatabase(String database) {
            this.database = database;
            return this;
        }

        public ClickHouseClientBuilder sslEnable(boolean sslEnabled) {
            this.sslEnabled = sslEnabled;
            return this;
        }

        public ClickHouseClientBuilder setJdbcConnectionProperties(String jdbcConnectionProperties) {
            this.jdbcConnectionProperties = jdbcConnectionProperties;
            return this;
        }

        public ClickHouseClientBuilder setTimeout(int timeout) {
            this.timeout = timeout;
            return this;
        }

        public ClickHouseClientBuilder setRetry(int retry) {
            this.retry = retry;
            return this;
        }

        public ClickHouseClientBuilder useClientV2(boolean useClientV2) {
            this.useClientV2 = useClientV2;
            return this;
        }

        public ClickHouseClientBuilder setSslSocketSni(String sni) {
            this.sslSocketSni = sni;
            return this;
        }

        public ClickHouseClientBuilder setClusterClause(String clusterName) {
            this.clusterClause = (clusterName == null || clusterName.isEmpty()) ? "" : " ON CLUSTER '" + clusterName + "' ";
            return this;
        }

        public ClickHouseClientBuilder enableReplicaPinning(boolean enableReplicaPinning) {
            this.enableReplicaPinning = enableReplicaPinning;
            return this;
        }

        public ClickHouseClientBuilder setCompressionMethod(boolean setCompressionMethod) {
            this.setCompressionMethod = setCompressionMethod;
            return this;
        }

        public ClickHouseHelperClient build() {
            return new ClickHouseHelperClient(this);
        }

    }
}
