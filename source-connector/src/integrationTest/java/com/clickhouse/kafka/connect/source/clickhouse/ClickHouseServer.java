package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.testcontainers.clickhouse.ClickHouseContainer;

/** One ClickHouse server for all integration tests, and a fresh database for each test. */
public final class ClickHouseServer {

    static final String IMAGE =
            "clickhouse/clickhouse-server:" + System.getProperty("clickhouse.version", "25.8");

    private static final ClickHouseContainer CONTAINER = start();

    private ClickHouseServer() {}

    private static ClickHouseContainer start() {
        ClickHouseContainer container =
                new ClickHouseContainer(IMAGE).withEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1");
        container.start();
        return container;
    }

    public static String url() {
        return "http://" + CONTAINER.getHost() + ":" + CONTAINER.getMappedPort(8123);
    }

    /** Settings for a table in its own new database. */
    public static Map<String, String> props(String database, String table) {
        Map<String, String> props = new HashMap<>();
        props.put(SourceConfig.URL, url());
        props.put(SourceConfig.USER, CONTAINER.getUsername());
        props.put(SourceConfig.PASSWORD, CONTAINER.getPassword());
        props.put(SourceConfig.DATABASE, database);
        props.put(SourceConfig.TABLE, table);
        return props;
    }

    public static String newDatabase(ClickHouseConnection connection) {
        String database = "it_" + UUID.randomUUID().toString().replace("-", "");
        connection.execute("CREATE DATABASE " + database);
        return database;
    }

    public static ClickHouseConnection connect() {
        return ClickHouseConnection.open(new SourceConfig(props("default", "unused")));
    }
}
