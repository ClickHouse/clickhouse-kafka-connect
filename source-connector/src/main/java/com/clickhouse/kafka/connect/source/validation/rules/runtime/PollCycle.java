package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * What one task sees of the table in one cycle of the running checks, read together: its
 * eligibility now, what the logs recorded since the last cycle, and what the task knew of it at
 * start.
 */
public final class PollCycle {

    private final String database;
    private final String tableName;
    private final TableSnapshot table;
    private final String uuidAtStart;
    private final String serverVersion;
    private final String attachSafeVersion;
    private final List<PartEvent> partEvents;
    private final List<LoggedStatement> statements;
    private final List<Part> activeParts;
    private final List<SlotProgress> slots;
    private final List<Plan> plans;
    private final Set<String> orphansHeldAgain;
    private final Set<String> fingerprintedBeforeRestart;
    private final long uptimeSeconds;

    private PollCycle(Builder b) {
        this.database = Objects.requireNonNull(b.database, "database");
        this.tableName = Objects.requireNonNull(b.tableName, "tableName");
        this.table = Objects.requireNonNull(b.table, "table");
        this.uuidAtStart = Objects.requireNonNull(b.uuidAtStart, "uuidAtStart");
        this.serverVersion = Objects.requireNonNull(b.serverVersion, "serverVersion");
        this.attachSafeVersion = Objects.requireNonNull(b.attachSafeVersion, "attachSafeVersion");
        this.partEvents = List.copyOf(b.partEvents);
        this.statements = List.copyOf(b.statements);
        this.activeParts = List.copyOf(b.activeParts);
        this.slots = List.copyOf(b.slots);
        this.plans = List.copyOf(b.plans);
        this.orphansHeldAgain = Set.copyOf(b.orphansHeldAgain);
        this.fingerprintedBeforeRestart = Set.copyOf(b.fingerprintedBeforeRestart);
        this.uptimeSeconds = b.uptimeSeconds;
    }

    /** A cycle of the table {@code database.tableName}. */
    public static Builder builder(String database, String tableName) {
        return new Builder(database, tableName);
    }

    public String database() {
        return database;
    }

    public String tableName() {
        return tableName;
    }

    /** The table as {@code MetadataSource.eligibility()} reads it now. */
    public TableSnapshot table() {
        return table;
    }

    /** The table's UUID when the task started. */
    public String uuidAtStart() {
        return uuidAtStart;
    }

    /** {@code version()} of the server the task reads, e.g. {@code 25.8.3.1}. */
    public String serverVersion() {
        return serverVersion;
    }

    /** {@code fail.on.attach.below.version}, as {@code major.minor}. */
    public String attachSafeVersion() {
        return attachSafeVersion;
    }

    /** Whether attached parts are checked for: the server is below the safe version. */
    public boolean attachChecked() {
        return attachChecked(serverVersion, attachSafeVersion);
    }

    /**
     * Whether a server of {@code serverVersion} (e.g. {@code 25.8.3.1}) is below {@code
     * attachSafeVersion} ({@code major.minor}), so attached parts are checked for.
     */
    public static boolean attachChecked(String serverVersion, String attachSafeVersion) {
        int[] have = majorMinor(serverVersion);
        int[] safe = majorMinor(attachSafeVersion);
        return have[0] != safe[0] ? have[0] < safe[0] : have[1] < safe[1];
    }

    private static int[] majorMinor(String version) {
        String[] fields = version.trim().split("\\.");
        return new int[] {
            Integer.parseInt(fields[0]), fields.length > 1 ? Integer.parseInt(fields[1]) : 0
        };
    }

    /** The table's part events since the last cycle; read only below the safe version. */
    public List<PartEvent> partEvents() {
        return partEvents;
    }

    /** The statements against the table logged since the last cycle. */
    public List<LoggedStatement> statements() {
        return statements;
    }

    /** The table's active parts; read only where block numbers can be reused. */
    public List<Part> activeParts() {
        return activeParts;
    }

    /** This task's slots' progress in the partitions of {@link #activeParts}. */
    public List<SlotProgress> slots() {
        return slots;
    }

    /** The plans this task holds, with the fingerprints of the parts each was made from. */
    public List<Plan> plans() {
        return plans;
    }

    /**
     * The fingerprinted parts an earlier cycle saw gone while their partition had other parts and
     * nothing held their block, whose block now has rows again: only a new insert can bring them.
     */
    public Set<String> orphansHeldAgain() {
        return orphansHeldAgain;
    }

    /**
     * The fingerprinted parts of the last cycle before the server restarted; empty when it didn't.
     * A {@code NewPart} of one of them since the restart is a new insert under the same number.
     */
    public Set<String> fingerprintedBeforeRestart() {
        return fingerprintedBeforeRestart;
    }

    /** The server's {@code uptime()}: part events younger than it came after the restart. */
    public long uptimeSeconds() {
        return uptimeSeconds;
    }

    /** Sets what a cycle reads; the logs and the blocks default to nothing. */
    public static final class Builder {
        private final String database;
        private final String tableName;
        private TableSnapshot table;
        private String uuidAtStart;
        private String serverVersion;
        private String attachSafeVersion;
        private List<PartEvent> partEvents = List.of();
        private List<LoggedStatement> statements = List.of();
        private List<Part> activeParts = List.of();
        private List<SlotProgress> slots = List.of();
        private List<Plan> plans = List.of();
        private Set<String> orphansHeldAgain = Set.of();
        private Set<String> fingerprintedBeforeRestart = Set.of();
        private long uptimeSeconds = Long.MAX_VALUE;

        private Builder(String database, String tableName) {
            this.database = database;
            this.tableName = tableName;
        }

        public Builder table(TableSnapshot table, String uuidAtStart) {
            this.table = table;
            this.uuidAtStart = uuidAtStart;
            return this;
        }

        public Builder server(String serverVersion, String attachSafeVersion) {
            this.serverVersion = serverVersion;
            this.attachSafeVersion = attachSafeVersion;
            return this;
        }

        public Builder partEvents(List<PartEvent> partEvents) {
            this.partEvents = partEvents;
            return this;
        }

        public Builder statements(List<LoggedStatement> statements) {
            this.statements = statements;
            return this;
        }

        public Builder blocks(List<Part> activeParts, List<SlotProgress> slots, List<Plan> plans) {
            this.activeParts = activeParts;
            this.slots = slots;
            this.plans = plans;
            return this;
        }

        public Builder reuseHistory(
                Set<String> orphansHeldAgain,
                Set<String> fingerprintedBeforeRestart,
                long uptimeSeconds) {
            this.orphansHeldAgain = orphansHeldAgain;
            this.fingerprintedBeforeRestart = fingerprintedBeforeRestart;
            this.uptimeSeconds = uptimeSeconds;
            return this;
        }

        public PollCycle build() {
            return new PollCycle(this);
        }
    }
}
