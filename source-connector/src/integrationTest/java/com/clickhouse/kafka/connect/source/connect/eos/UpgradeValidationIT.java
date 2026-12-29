package com.clickhouse.kafka.connect.source.connect.eos;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Gate G-F's upgrade between two builds on the same offsets and topic: the older build (before key
 * slices, {@value #FROM_JAR}) copies part of a table, the connector stops, a huge insert lands, and
 * the newer build ({@value #TO_JAR}) resumes from those offsets to an exact copy, reading the huge
 * block in key slices. Then down again: the newer build commits key slices, and the older build
 * started on those offsets must either refuse clearly or still copy exactly; going up once more
 * finishes the copy exactly. Both jars are built by {@code phase-12/build-upgrade-jars.sh}.
 */
@Tag(Validation.TAG)
class UpgradeValidationIT {

    static final String FROM_JAR = "upgrade.from.jar";
    static final String TO_JAR = "upgrade.to.jar";

    private static final String W = "100000";
    private static final long HUGE_ROWS = 2_000_000;
    private static final Duration INSERT_PAUSE = Duration.ofMillis(200);
    private static final Duration DOWNGRADE_WATCH = Duration.ofMinutes(3);
    private static final String UNKNOWN_FIELD = "unknown offset field ks";

    private static Path fromJar;
    private static Path toJar;
    private static ConnectStack stack;
    private static ClickHouseConnection clickhouse;

    @BeforeAll
    static void startStack() {
        fromJar = jar(FROM_JAR);
        toJar = jar(TO_JAR);
        stack = new ConnectStack(Validation.stackOptions().withPluginJar(fromJar));
        clickhouse = stack.clickhouseFromHost();
    }

    // fails, never skips: G-F needs this run
    private static Path jar(String property) {
        String path = System.getProperty(property);
        assertTrue(
                path != null && Files.isRegularFile(Path.of(path)),
                "-P"
                        + property
                        + " must name a plugin jar; build both with phase-12/build-upgrade-jars.sh");
        return Path.of(path);
    }

    @AfterAll
    static void stopStack() {
        if (clickhouse != null) {
            clickhouse.close();
        }
        if (stack != null) {
            stack.close();
        }
    }

    private static void runBuild(Path jar) {
        if (!jar.toAbsolutePath().equals(stack.pluginJar())) {
            stack.replaceWorker(jar);
        }
    }

    @Test
    void theNewerBuildResumesTheOlderBuildsOffsetsExactlyOnce() {
        String name = "upgrade_up";
        long half = Validation.rows() / 2;
        try (ValidationRun run =
                new ValidationRun(stack, clickhouse, name, " PARTITION BY intDiv(id, 1000000)")) {
            runBuild(fromJar);
            for (long from = 0; from < half; from += 1_000_000) {
                run.insert(from, Math.min(1_000_000, half - from), 250_000);
            }
            run.configure(Map.of("tasks.max", "4", "max.rows.per.transaction", W));
            long atStop;
            try (BackgroundInserts inserts =
                    new BackgroundInserts(run, 1_000_000_000L, half, 50_000, INSERT_PAUSE)) {
                run.awaitRecords(half / 2);
                run.stop();
                atStop = run.records();
                inserts.awaitDone(Duration.ofMinutes(20));
            }
            // one block above W the older build never saw: the newer one reads it in key slices
            run.insert(3_000_000_000L, HUGE_ROWS, HUGE_ROWS);
            runBuild(toJar);
            run.note("older build stopped at " + atStop + " records; newer build resumes");
            run.resume();
            run.awaitExactCopy(name);
            assertTrue(atStop < 2 * half, "the older build had copied everything: " + atStop);
        }
    }

    @Test
    void theOlderBuildOnOffsetsWithKeySlicesRefusesOrCopiesExactly() {
        String name = "upgrade_down";
        try (ValidationRun run = new ValidationRun(stack, clickhouse, name, "")) {
            runBuild(toJar);
            run.insert(0, 10_000, 10_000);
            run.configure(Map.of("tasks.max", "2", "max.rows.per.transaction", W));
            run.awaitRecords(10_000);
            clickhouse.execute("SYSTEM STOP MERGES " + run.table());
            run.insert(1_000_000_000L, HUGE_ROWS, HUGE_ROWS);
            run.awaitRecords(10_000 + HUGE_ROWS / 4);
            run.stop();
            long atStop = run.records();
            Map<JsonNode, JsonNode> offsets =
                    OffsetsTopic.latest(stack.bootstrapServersFromHost(), name);
            boolean slicing = offsets.values().stream().anyMatch(v -> v != null && v.has("ks"));
            run.note(
                    "newer build stopped at "
                            + atStop
                            + " records; ks in a slot value: "
                            + slicing
                            + "; REST shows "
                            + restNullValues(name)
                            + " of "
                            + offsets.size()
                            + " offsets as null");
            assertTrue(slicing, "no slot value held key slices at the stop: " + offsets);

            runBuild(fromJar);
            run.resume();
            Optional<String> refusal = awaitRefusalOrCopy(run, 10_000 + HUGE_ROWS);
            run.note(
                    "older build on those offsets: "
                            + refusal.map(t -> "refused: " + firstLine(t)).orElse("copied on")
                            + " at "
                            + run.records()
                            + " records");
            refusal.ifPresent(
                    trace ->
                            assertTrue(
                                    trace.contains(UNKNOWN_FIELD),
                                    "refused, but not clearly: " + firstLine(trace)));

            // up again: the newer build finishes from the same offsets
            run.stop();
            runBuild(toJar);
            run.resume();
            clickhouse.execute("SYSTEM START MERGES " + run.table());
            run.awaitExactCopy(name);
        }
    }

    // what GET /offsets shows of the same offsets
    private static long restNullValues(String name) {
        long nulls = 0;
        for (JsonNode entry : stack.get("/connectors/" + name + "/offsets").path("offsets")) {
            nulls += entry.path("offset").isNull() ? 1 : 0;
        }
        return nulls;
    }

    // a failure trace if the connector or a task failed, empty once every row is in the topic
    private static Optional<String> awaitRefusalOrCopy(ValidationRun run, long rows) {
        AtomicReference<Optional<String>> failure = new AtomicReference<>(Optional.empty());
        ConnectStack.await(
                DOWNGRADE_WATCH,
                () -> {
                    failure.set(run.failure());
                    return failure.get().isPresent() || run.records() >= rows;
                },
                "the older build to refuse or finish");
        return failure.get();
    }

    private static String firstLine(String trace) {
        int end = trace.indexOf('\n');
        return end < 0 ? trace : trace.substring(0, end);
    }
}
