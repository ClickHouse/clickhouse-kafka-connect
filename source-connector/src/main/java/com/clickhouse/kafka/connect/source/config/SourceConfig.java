package com.clickhouse.kafka.connect.source.config;

import static org.apache.kafka.common.config.ConfigDef.Importance.HIGH;
import static org.apache.kafka.common.config.ConfigDef.Importance.LOW;
import static org.apache.kafka.common.config.ConfigDef.Importance.MEDIUM;
import static org.apache.kafka.common.config.ConfigDef.NO_DEFAULT_VALUE;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Range;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.ValidString;
import org.apache.kafka.common.config.ConfigDef.Validator;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.apache.kafka.common.config.ConfigException;

/** The source connector's settings. Table-level checks need the server and run at start. */
public final class SourceConfig extends AbstractConfig {

    public static final String URL = "clickhouse.url";
    public static final String USER = "clickhouse.user";
    public static final String PASSWORD = "clickhouse.password";
    public static final String DATABASE = "clickhouse.database";
    public static final String TABLE = "clickhouse.table";
    public static final String CLUSTER = "clickhouse.cluster";
    public static final String SOCKET_TIMEOUT_MS = "clickhouse.socket.timeout.ms";
    public static final String SSL = "clickhouse.ssl";
    public static final String TRUST_STORE_LOCATION = "clickhouse.ssl.truststore.location";
    public static final String TRUST_STORE_PASSWORD = "clickhouse.ssl.truststore.password";
    public static final String TRUST_STORE_TYPE = "clickhouse.ssl.truststore.type";

    public static final String TOPIC = "topic";
    public static final String TOPIC_PREFIX = "topic.prefix";

    /** Kafka consumer settings of the total-loss tripwire, e.g. its {@code bootstrap.servers}. */
    public static final String TRIPWIRE_PREFIX = "tripwire.kafka.";

    public static final String TRIPWIRE_BOOTSTRAP_SERVERS = TRIPWIRE_PREFIX + "bootstrap.servers";

    public static final String MODE = "mode";
    public static final String MAX_ROWS_PER_TRANSACTION = "max.rows.per.transaction";
    public static final String POLL_INTERVAL_MS = "poll.interval.ms";
    public static final String COVERAGE_TIMEOUT_MS = "coverage.timeout.ms";
    public static final String TRANSIENT_RETRY_TIMEOUT_MS = "transient.retry.timeout.ms";
    public static final String READ_RETRIES = "read.retries";
    public static final String FAIL_ON_ATTACH_BELOW_VERSION = "fail.on.attach.below.version";
    public static final String EPOCH = "epoch";
    public static final String SLOW_POLL_WARN_MS = "slow.poll.warn.ms";
    public static final String READER_THREADS = "reader.threads";

    public static final String CATCH_UP_MIN_BLOCKS = "catchup.min.blocks";
    public static final String CATCH_UP_ROUND_MIN_ROWS = "catchup.round.min.rows";
    public static final String CATCH_UP_MIN_INTERVAL_MS = "catchup.min.interval.ms";
    public static final String CATCH_UP_CHECK_INTERVAL_MS = "catchup.check.interval.ms";

    public static final String RECORD_KEY_COLUMNS = "record.key.columns";
    public static final String SCHEMA_TYPE_LABELS = "schema.type.labels";
    public static final String BIGINT_MODE = "bigint.mode";
    public static final String MAP_MODE = "map.mode";

    public static final ConfigDef CONFIG_DEF = configDef();

    private static final String CONTROL_TOPIC_SUFFIX = ".control";

    public SourceConfig(Map<String, String> props) {
        super(CONFIG_DEF, props);
    }

    public String url() {
        return getString(URL);
    }

    public String user() {
        return getString(USER);
    }

    public String password() {
        return getPassword(PASSWORD).value();
    }

    public String database() {
        return getString(DATABASE);
    }

    public String table() {
        return getString(TABLE);
    }

    public String cluster() {
        return getString(CLUSTER);
    }

    public long socketTimeoutMs() {
        return getLong(SOCKET_TIMEOUT_MS);
    }

    /** Whether TLS is required: the URL must then be {@code https://}. */
    public boolean ssl() {
        return getBoolean(SSL);
    }

    /** The trust store the server certificate is checked against; empty means the JVM's. */
    public Optional<String> trustStoreLocation() {
        return Optional.ofNullable(getString(TRUST_STORE_LOCATION));
    }

    public String trustStorePassword() {
        return getPassword(TRUST_STORE_PASSWORD).value();
    }

    /** The trust store's type; empty means the JVM's default type. */
    public String trustStoreType() {
        return getString(TRUST_STORE_TYPE);
    }

    /** Prefix of the default topic and of the schema names; may be empty. */
    public String topicPrefix() {
        return getString(TOPIC_PREFIX);
    }

    /** The configured topic, or {@code <topic.prefix>.<database>.<table>}. */
    public String topic() {
        String topic = getString(TOPIC);
        if (topic != null) {
            return topic;
        }
        String prefix = topicPrefix();
        String name = database() + "." + table();
        return prefix.isEmpty() ? name : prefix + "." + name;
    }

    /**
     * The topic of the {@code incremental} mode's control record: {@link #topic()} with {@code
     * .control} appended.
     */
    public String controlTopic() {
        return topic() + CONTROL_TOPIC_SUFFIX;
    }

    /**
     * The consumer settings of the total-loss tripwire (every {@code tripwire.kafka.*} setting,
     * without the prefix), or empty when {@code tripwire.kafka.bootstrap.servers} isn't set and the
     * tripwire is off.
     */
    public Optional<Map<String, Object>> tripwireConsumer() {
        return getString(TRIPWIRE_BOOTSTRAP_SERVERS).isBlank()
                ? Optional.empty()
                : Optional.of(originalsWithPrefix(TRIPWIRE_PREFIX));
    }

    public Mode mode() {
        return Mode.of(getString(MODE));
    }

    public long maxRowsPerTransaction() {
        return getLong(MAX_ROWS_PER_TRANSACTION);
    }

    public long pollIntervalMs() {
        return getLong(POLL_INTERVAL_MS);
    }

    public long coverageTimeoutMs() {
        return getLong(COVERAGE_TIMEOUT_MS);
    }

    /** How long temporary errors are retried; -1 means forever. */
    public long transientRetryTimeoutMs() {
        return getLong(TRANSIENT_RETRY_TIMEOUT_MS);
    }

    public int readRetries() {
        return getInt(READ_RETRIES);
    }

    public String failOnAttachBelowVersion() {
        return getString(FAIL_ON_ATTACH_BELOW_VERSION);
    }

    public long epoch() {
        return getLong(EPOCH);
    }

    public long slowPollWarnMs() {
        return getLong(SLOW_POLL_WARN_MS);
    }

    public int readerThreads() {
        return getInt(READER_THREADS);
    }

    public long catchUpMinBlocks() {
        return getLong(CATCH_UP_MIN_BLOCKS);
    }

    public long catchUpRoundMinRows() {
        return getLong(CATCH_UP_ROUND_MIN_ROWS);
    }

    public long catchUpMinIntervalMs() {
        return getLong(CATCH_UP_MIN_INTERVAL_MS);
    }

    public long catchUpCheckIntervalMs() {
        return getLong(CATCH_UP_CHECK_INTERVAL_MS);
    }

    public List<String> recordKeyColumns() {
        return getList(RECORD_KEY_COLUMNS);
    }

    public TypeLabels typeLabels() {
        return TypeLabels.of(getString(SCHEMA_TYPE_LABELS));
    }

    public BigIntMode bigIntMode() {
        return BigIntMode.of(getString(BIGINT_MODE));
    }

    public MapMode mapMode() {
        return MapMode.of(getString(MAP_MODE));
    }

    private static ConfigDef configDef() {
        ConfigDef def = new ConfigDef();
        new Group(def, "ClickHouse")
                .define(
                        URL,
                        Type.STRING,
                        NO_DEFAULT_VALUE,
                        new HttpUrl(),
                        HIGH,
                        "ClickHouse HTTP(S) endpoint, e.g. https://ch.example.com:8443.")
                .define(
                        USER,
                        Type.STRING,
                        "default",
                        new ConfigDef.NonEmptyString(),
                        HIGH,
                        "ClickHouse user.")
                .define(PASSWORD, Type.PASSWORD, "", null, HIGH, "ClickHouse password.")
                .define(
                        DATABASE,
                        Type.STRING,
                        NO_DEFAULT_VALUE,
                        new ConfigDef.NonEmptyString(),
                        HIGH,
                        "Database of the source table.")
                .define(
                        TABLE,
                        Type.STRING,
                        NO_DEFAULT_VALUE,
                        new ConfigDef.NonEmptyString(),
                        HIGH,
                        "Source table. One table per connector.")
                .define(
                        CLUSTER,
                        Type.STRING,
                        "auto",
                        new ConfigDef.NonEmptyString(),
                        LOW,
                        "Cluster used to read the part and query logs of every replica;"
                                + " 'auto' finds it in system.clusters.")
                .define(
                        SOCKET_TIMEOUT_MS,
                        Type.LONG,
                        120_000L,
                        Range.atLeast(1_000),
                        LOW,
                        "HTTP socket read timeout.");
        new Group(def, "TLS")
                .define(
                        SSL,
                        Type.BOOLEAN,
                        false,
                        null,
                        MEDIUM,
                        "Require TLS: an http:// URL is then refused. An https:// URL always"
                                + " uses TLS, with full certificate and hostname checks.")
                .define(
                        TRUST_STORE_LOCATION,
                        Type.STRING,
                        null,
                        null,
                        MEDIUM,
                        "Trust store file the server certificate is checked against, for a"
                                + " private CA. Unset: the JVM's default trust store.")
                .define(
                        TRUST_STORE_PASSWORD,
                        Type.PASSWORD,
                        "",
                        null,
                        MEDIUM,
                        "Password of the trust store, if it has one.")
                .define(
                        TRUST_STORE_TYPE,
                        Type.STRING,
                        "",
                        null,
                        LOW,
                        "Trust store type, e.g. JKS or PKCS12. Empty: the JVM's default type.");
        new Group(def, "Kafka")
                .define(
                        TOPIC,
                        Type.STRING,
                        null,
                        TopicName.TOPIC,
                        MEDIUM,
                        "Target topic. Defaults to <topic.prefix>.<database>.<table>.")
                .define(
                        TOPIC_PREFIX,
                        Type.STRING,
                        "",
                        TopicName.PREFIX,
                        MEDIUM,
                        "Prefix of the default topic and of the record schema names.")
                .define(
                        TRIPWIRE_BOOTSTRAP_SERVERS,
                        Type.STRING,
                        "",
                        null,
                        MEDIUM,
                        "Kafka brokers of the topic, for the total-loss tripwire: at start, with no"
                                + " committed offsets, the connector reads the topic's last records"
                                + " and stops if they carry this epoch. Empty turns it off. Other"
                                + " tripwire.kafka.* settings (security, SASL) go to its consumer.");
        new Group(def, "Reading")
                .define(
                        MODE,
                        Type.STRING,
                        Mode.SNAPSHOT_THEN_INCREMENTAL.configValue(),
                        oneOf(Mode.values()),
                        HIGH,
                        "snapshot: existing rows only; incremental: rows inserted from now on;"
                                + " snapshot_then_incremental: both.")
                .define(
                        MAX_ROWS_PER_TRANSACTION,
                        Type.LONG,
                        100_000L,
                        Range.between(1_000, 10_000_000),
                        HIGH,
                        "Most rows in one unit of work and one Kafka transaction.")
                .define(
                        POLL_INTERVAL_MS,
                        Type.LONG,
                        250L,
                        Range.between(10, 60_000),
                        MEDIUM,
                        "How long a task sleeps when it has nothing to read.")
                .define(
                        COVERAGE_TIMEOUT_MS,
                        Type.LONG,
                        300_000L,
                        Range.atLeast(1_000),
                        MEDIUM,
                        "How long a read may keep failing its coverage check before the task stops.")
                .define(
                        TRANSIENT_RETRY_TIMEOUT_MS,
                        Type.LONG,
                        600_000L,
                        Range.atLeast(-1),
                        MEDIUM,
                        "How long temporary ClickHouse errors are retried; -1 means forever.")
                .define(
                        READ_RETRIES,
                        Type.INT,
                        5,
                        Range.between(0, 100),
                        LOW,
                        "Retries of one failed read inside a poll.")
                .define(
                        FAIL_ON_ATTACH_BELOW_VERSION,
                        Type.STRING,
                        "26.8",
                        new MajorMinor(),
                        LOW,
                        "Servers below this version stop the connector on ATTACH or REPLACE PARTITION.")
                .define(
                        EPOCH,
                        Type.LONG,
                        0L,
                        Range.atLeast(0),
                        LOW,
                        "Written to the ch.ep header. Raise it only together with an offset reset.")
                .define(
                        SLOW_POLL_WARN_MS,
                        Type.LONG,
                        60_000L,
                        Range.atLeast(1_000),
                        LOW,
                        "Log a warning when one poll takes longer than this.")
                .define(
                        READER_THREADS,
                        Type.INT,
                        2,
                        Range.between(1, 4),
                        MEDIUM,
                        "Units each task reads at once. Commits stay one transaction per unit, in"
                                + " the order the units were picked. A task holds about"
                                + " reader.threads x max.rows.per.transaction rows.");
        new Group(def, "Catch-up")
                .define(
                        CATCH_UP_MIN_BLOCKS,
                        Type.LONG,
                        64L,
                        Range.atLeast(1),
                        LOW,
                        "Undelivered blocks in a partition before a catch-up round is planned.")
                .define(
                        CATCH_UP_ROUND_MIN_ROWS,
                        Type.LONG,
                        5_000_000L,
                        Range.atLeast(1),
                        LOW,
                        "Undelivered rows in a partition before a catch-up round is planned.")
                .define(
                        CATCH_UP_MIN_INTERVAL_MS,
                        Type.LONG,
                        30_000L,
                        Range.atLeast(0),
                        LOW,
                        "Shortest time between two catch-up rounds.")
                .define(
                        CATCH_UP_CHECK_INTERVAL_MS,
                        Type.LONG,
                        5_000L,
                        Range.atLeast(1_000),
                        LOW,
                        "How often the connector checks the tasks' plans against the committed"
                                + " offsets, and for a backlog.");
        new Group(def, "Records")
                .define(
                        RECORD_KEY_COLUMNS,
                        Type.LIST,
                        "",
                        null,
                        MEDIUM,
                        "Columns that form the record key. Empty means a null key.")
                .define(
                        SCHEMA_TYPE_LABELS,
                        Type.STRING,
                        TypeLabels.DEBEZIUM.configValue(),
                        oneOf(TypeLabels.values()),
                        LOW,
                        "Logical-type names used in the record schemas.")
                .define(
                        BIGINT_MODE,
                        Type.STRING,
                        BigIntMode.DECIMAL.configValue(),
                        oneOf(BigIntMode.values()),
                        LOW,
                        "How UInt64 and 128/256-bit integers are sent.")
                .define(
                        MAP_MODE,
                        Type.STRING,
                        MapMode.STRICT.configValue(),
                        oneOf(MapMode.values()),
                        LOW,
                        "strict: a Map with duplicate keys fails; entries: send a list of entries.");
        return def;
    }

    private static Validator oneOf(Enum<?>[] values) {
        return ValidString.in(
                Arrays.stream(values)
                        .map(v -> v.name().toLowerCase(Locale.ROOT))
                        .toArray(String[]::new));
    }

    /** Defines keys in one display group, in order. */
    private static final class Group {
        private final ConfigDef def;
        private final String name;
        private int order;

        Group(ConfigDef def, String name) {
            this.def = def;
            this.name = name;
        }

        Group define(
                String key,
                Type type,
                Object defaultValue,
                Validator validator,
                Importance importance,
                String doc) {
            def.define(
                    key,
                    type,
                    defaultValue,
                    validator,
                    importance,
                    doc,
                    name,
                    ++order,
                    Width.MEDIUM,
                    key);
            return this;
        }
    }

    private static final class HttpUrl implements Validator {
        @Override
        public void ensureValid(String name, Object value) {
            // a missing required value is reported by ConfigDef itself
            if (value != null && !isHttpUrl((String) value)) {
                throw new ConfigException(name, value, "must be an http:// or https:// URL");
            }
        }

        private static boolean isHttpUrl(String url) {
            try {
                URI uri = new URI(url);
                return ("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))
                        && uri.getHost() != null;
            } catch (URISyntaxException e) {
                return false;
            }
        }

        @Override
        public String toString() {
            return "http:// or https:// URL";
        }
    }

    private static final class MajorMinor implements Validator {
        private static final Pattern VERSION = Pattern.compile("\\d+\\.\\d+");

        @Override
        public void ensureValid(String name, Object value) {
            if (value == null || !VERSION.matcher((String) value).matches()) {
                throw new ConfigException(name, value, "must be a major.minor version, e.g. 26.8");
            }
        }

        @Override
        public String toString() {
            return "major.minor, e.g. 26.8";
        }
    }

    private static final class TopicName implements Validator {
        static final TopicName TOPIC = new TopicName(false);
        static final TopicName PREFIX = new TopicName(true);

        private static final Pattern LEGAL = Pattern.compile("[a-zA-Z0-9._-]{1,249}");

        private final boolean prefix;

        private TopicName(boolean prefix) {
            this.prefix = prefix;
        }

        @Override
        public void ensureValid(String name, Object value) {
            String s = (String) value;
            if (s == null || (prefix && s.isEmpty())) {
                return;
            }
            boolean edgeDot = prefix && (s.startsWith(".") || s.endsWith("."));
            if (!LEGAL.matcher(s).matches() || edgeDot) {
                throw new ConfigException(name, value, "must be " + this);
            }
        }

        @Override
        public String toString() {
            return prefix
                    ? "letters, digits, '.', '_' or '-', not starting or ending with '.'"
                    : "a Kafka topic name: letters, digits, '.', '_' or '-'";
        }
    }
}
