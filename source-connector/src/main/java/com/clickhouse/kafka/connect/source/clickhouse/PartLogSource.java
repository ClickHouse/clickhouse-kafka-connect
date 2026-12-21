package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import com.clickhouse.kafka.connect.source.model.port.TableHistory;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads the table's history from {@code system.part_log} and {@code system.query_log}: on every
 * replica through {@code clusterAllReplicas} when the table is replicated (or a cluster is set),
 * else on this server. A log that doesn't exist yet reads as empty. When a replica can't be reached
 * the logs of this server are read instead, with a warning: the evidence is then partial.
 */
public final class PartLogSource implements TableHistory {

    private static final Logger LOG = LoggerFactory.getLogger(PartLogSource.class);

    /** {@code clickhouse.cluster} value that finds the cluster in {@code system.clusters}. */
    public static final String AUTO_CLUSTER = "auto";

    static final int UNKNOWN_TABLE = 60;

    private static final Map<String, PartEvent.Type> TYPES =
            Map.of(
                    "NewPart", PartEvent.Type.NEW_PART,
                    "MergeParts", PartEvent.Type.MERGE_PARTS,
                    "MutatePart", PartEvent.Type.MUTATE_PART,
                    "DownloadPart", PartEvent.Type.DOWNLOAD_PART);

    private final ClickHouseConnection connection;
    private final Map<String, Object> table;
    private final Optional<String> cluster;
    private boolean warned;

    private PartLogSource(
            ClickHouseConnection connection, Map<String, Object> table, Optional<String> cluster) {
        this.connection = connection;
        this.table = table;
        this.cluster = cluster;
    }

    /**
     * Finds the cluster to read the logs on: {@code clickhouse.cluster}, or with {@code auto} the
     * smallest cluster that holds every replica of a replicated table; none for a table of one
     * server.
     */
    public static PartLogSource open(ClickHouseConnection connection, SourceConfig config) {
        Map<String, Object> table = new HashMap<>();
        table.put("db", config.database());
        table.put("table", config.table());
        table.put("qualified", config.database() + "." + config.table());
        Optional<String> cluster =
                AUTO_CLUSTER.equals(config.cluster())
                        ? clusterOfReplicas(connection, table)
                        : Optional.of(config.cluster());
        return new PartLogSource(connection, Map.copyOf(table), cluster);
    }

    private static Optional<String> clusterOfReplicas(
            ClickHouseConnection connection, Map<String, Object> table) {
        Optional<Long> replicas =
                connection.query(MetadataSql.TABLE_REPLICAS, table).stream()
                        .findFirst()
                        .map(r -> r.getLong("replicas"));
        if (replicas.isEmpty()) {
            return Optional.empty();
        }
        Optional<String> cluster =
                connection
                        .query(MetadataSql.CLUSTER_OF_REPLICAS, Map.of("replicas", replicas.get()))
                        .stream()
                        .findFirst()
                        .map(r -> r.getString("cluster"));
        if (cluster.isEmpty()) {
            LOG.warn(
                    "no cluster in system.clusters holds all {} replicas of {}; the running checks"
                            + " read this server's logs only, so set clickhouse.cluster",
                    replicas.get(),
                    table.get("qualified"));
        }
        return cluster;
    }

    /** The cluster the logs are read on, if any. */
    public Optional<String> cluster() {
        return cluster;
    }

    @Override
    public List<PartEvent> partEvents(long lookbackSeconds) {
        return read(
                MetadataSql.PART_EVENTS,
                MetadataSql.PART_LOG,
                lookbackSeconds,
                PartLogSource::event);
    }

    @Override
    public List<LoggedStatement> statements(long lookbackSeconds) {
        return read(
                MetadataSql.TABLE_STATEMENTS,
                MetadataSql.QUERY_LOG,
                lookbackSeconds,
                r -> new LoggedStatement(r.getString("query"), r.getString("current_database")));
    }

    private static PartEvent event(GenericRecord r) {
        return new PartEvent(
                r.getString("part_name"),
                TYPES.getOrDefault(r.getString("event_type"), PartEvent.Type.OTHER),
                r.getLong("rows"),
                r.getLong("age"));
    }

    @Override
    public long uptimeSeconds() {
        return connection.query(MetadataSql.UPTIME, Map.of()).get(0).getLong("uptime");
    }

    private <T> List<T> read(
            String sql, String log, long lookbackSeconds, Function<GenericRecord, T> mapper) {
        Map<String, Object> params = new HashMap<>(table);
        params.put("lookback", lookbackSeconds);
        if (cluster.isPresent()) {
            params.put("cluster", cluster.get());
            try {
                return rows(
                        String.format(sql, String.format(MetadataSql.ON_CLUSTER, log)),
                        params,
                        mapper);
            } catch (RuntimeException e) {
                Optional<ServerException> server = serverException(e);
                if (server.isEmpty()) {
                    throw e;
                }
                warnOnce(log, server.get());
            }
        }
        try {
            return rows(
                    String.format(sql, String.format(MetadataSql.ON_SERVER, log)), params, mapper);
        } catch (RuntimeException e) {
            if (serverException(e).map(s -> s.getCode() == UNKNOWN_TABLE).orElse(false)) {
                return List.of();
            }
            throw e;
        }
    }

    private void warnOnce(String log, ServerException e) {
        if (!warned) {
            LOG.warn(
                    "system.{} of cluster {} can't be read ({}); the running checks read this"
                            + " server's logs instead, which may miss what other replicas did",
                    log,
                    cluster.orElseThrow(),
                    e.getMessage());
            warned = true;
        }
    }

    private <T> List<T> rows(
            String sql, Map<String, Object> params, Function<GenericRecord, T> mapper) {
        return connection.query(sql, params).stream().map(mapper).collect(Collectors.toList());
    }

    private static Optional<ServerException> serverException(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof ServerException) {
                return Optional.of((ServerException) t);
            }
        }
        return Optional.empty();
    }
}
