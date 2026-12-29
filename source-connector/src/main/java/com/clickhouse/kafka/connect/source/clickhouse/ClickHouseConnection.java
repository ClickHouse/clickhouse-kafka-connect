package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientFaultCause;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The connector's connection to ClickHouse. Queries take server-side parameters ({@code
 * {name:Type}}) instead of literals. The client never retries on its own: the connector retries
 * whole reads, so a half-read result is never used.
 */
public final class ClickHouseConnection implements AutoCloseable {

    // Appended to every read, so a user profile can't shorten a result: LIMIT or an overflow mode
    // of "break" would silently drop rows (parts, columns, unit rows), so limits must throw.
    // Written into the SQL, so every query path carries them. All exist on 25.8, the minimum.
    static final String COMPLETE_RESULTS =
            " SETTINGS limit = 0, offset = 0, result_overflow_mode = 'throw',"
                    + " read_overflow_mode = 'throw', read_overflow_mode_leaf = 'throw',"
                    + " timeout_overflow_mode = 'throw', timeout_overflow_mode_leaf = 'throw',"
                    + " additional_table_filters = {}, additional_result_filter = '',"
                    + " enable_parallel_replicas = 0, max_parallel_replicas = 1";

    private final Client client;

    private ClickHouseConnection(Client client) {
        this.client = client;
    }

    public static ClickHouseConnection open(SourceConfig config) {
        return new ClickHouseConnection(builder(config).build());
    }

    // The URL's scheme decides whether TLS is used; the client's default SSL mode (STRICT)
    // checks the certificate chain and the hostname, and is never relaxed here.
    static Client.Builder builder(SourceConfig config) {
        Client.Builder builder =
                new Client.Builder()
                        .addEndpoint(config.url())
                        .setUsername(config.user())
                        .setPassword(config.password())
                        .setDefaultDatabase(config.database())
                        .setConnectTimeout(10, ChronoUnit.SECONDS)
                        .setSocketTimeout(config.socketTimeoutMs(), ChronoUnit.MILLIS)
                        .setMaxRetries(0)
                        .retryOnFailures(ClientFaultCause.None)
                        .compressServerResponse(true)
                        .setClientName("clickhouse-kafka-connect-source");
        config.trustStoreLocation()
                .ifPresent(
                        location ->
                                builder.setSSLTrustStore(location)
                                        .setSSLTrustStorePassword(config.trustStorePassword())
                                        .setSSLTrustStoreType(config.trustStoreType()));
        return builder;
    }

    /** Runs a small read and returns all its rows. */
    public List<GenericRecord> query(String sql, Map<String, Object> params) {
        return client.queryAll(sql + COMPLETE_RESULTS, params);
    }

    /** Runs a statement that returns no rows, e.g. DDL in tests. */
    public void execute(String sql) {
        client.queryAll(sql);
    }

    /**
     * Streams a query's rows in {@code RowBinaryWithNamesAndTypes} through {@code handler}. The
     * response is closed when the handler returns. A query error comes back as a {@code
     * ServerException} with its code before any row; a connection lost while reading the body
     * throws from the reader.
     */
    public <T> T stream(
            String sql,
            Map<String, Object> params,
            Map<String, String> serverSettings,
            Function<ClickHouseBinaryFormatReader, T> handler) {
        // wait_end_of_query: the server finishes the query before it sends the body, so an error
        // part-way through comes back as a coded ServerException instead of a cut-off stream. The
        // cost is that the server buffers one unit's result (spilling to disk past its buffer).
        QuerySettings settings =
                new QuerySettings()
                        .setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes)
                        .waitEndOfQuery(true);
        serverSettings.forEach(settings::serverSetting);
        QueryResponse response = client.query(sql + COMPLETE_RESULTS, params, settings).join();
        return closing(response, () -> handler.apply(client.newBinaryFormatReader(response)));
    }

    // Not try-with-resources: QueryResponse.close() may throw InterruptedException (-Xlint:try).
    static <T> T closing(AutoCloseable resource, Supplier<T> body) {
        Throwable failure = null;
        try {
            return body.get();
        } catch (Throwable e) { // also a checked exception some client paths throw sneakily
            failure = e;
            throw e;
        } finally {
            close(resource, failure);
        }
    }

    private static void close(AutoCloseable resource, Throwable failure) {
        try {
            resource.close();
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            if (failure != null) {
                failure.addSuppressed(e);
            } else {
                throw new IllegalStateException("closing the query response failed", e);
            }
        }
    }

    public String serverVersion() {
        return query("SELECT version() AS v", Map.of()).get(0).getString("v");
    }

    @Override
    public void close() {
        client.close();
    }
}
