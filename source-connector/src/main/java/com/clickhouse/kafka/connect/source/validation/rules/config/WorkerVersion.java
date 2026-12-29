package com.clickhouse.kafka.connect.source.validation.rules.config;

import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The Apache Kafka version of the Connect worker, read from its version string. */
final class WorkerVersion {

    private static final Pattern VERSION = Pattern.compile("(\\d+)\\.(\\d+)([.-].*)?");

    // Confluent Platform 7.y ships Apache Kafka 3.y, and 8.y ships 4.y.
    private static final int FIRST_CONFLUENT_MAJOR = 5;
    private static final int CONFLUENT_MAJOR_OFFSET = 4;

    private final int major;
    private final int minor;

    private WorkerVersion(int major, int minor) {
        this.major = major;
        this.minor = minor;
    }

    static Optional<WorkerVersion> parse(String raw) {
        if (raw == null) {
            return Optional.empty();
        }
        Matcher m = VERSION.matcher(raw);
        if (!m.matches()) {
            return Optional.empty();
        }
        int major = Integer.parseInt(m.group(1));
        int minor = Integer.parseInt(m.group(2));
        if (major >= FIRST_CONFLUENT_MAJOR) {
            major -= CONFLUENT_MAJOR_OFFSET;
        }
        return Optional.of(new WorkerVersion(major, minor));
    }

    /** False for a version that doesn't parse, so the stricter rules apply. */
    static boolean isAtLeast4(String raw) {
        return parse(raw).map(v -> v.major >= 4).orElse(false);
    }

    int major() {
        return major;
    }

    int minor() {
        return minor;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof WorkerVersion)) {
            return false;
        }
        WorkerVersion other = (WorkerVersion) o;
        return major == other.major && minor == other.minor;
    }

    @Override
    public int hashCode() {
        return 31 * major + minor;
    }

    @Override
    public String toString() {
        return major + "." + minor;
    }
}
