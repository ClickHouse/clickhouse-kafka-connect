package com.clickhouse.kafka.connect.source;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Packages depend only downwards. A package is named by its path under the root ({@code
 * connect.offsets}), and the root itself, the connector and task, by {@code (root)}. Every package
 * has its own rule, and a rule names each package it allows: allowing {@code validation} doesn't
 * allow {@code validation.rules.config}, nor does a package's rule cover its subpackages. The
 * external libraries stay behind their boundary: the ClickHouse client in its adapters, the retry
 * library in clickhouse, the Kafka Connect API out of the packages that don't talk to Connect, and
 * util on the JDK alone.
 */
class PackageDependenciesTest {

    private static final String ROOT = "com.clickhouse.kafka.connect.source";
    private static final String ROOT_PACKAGE = "(root)";
    private static final Path SOURCES = Path.of("src/main/java", ROOT.replace('.', '/'));
    private static final Pattern IMPORT =
            Pattern.compile(
                    "^import (?:static )?" + Pattern.quote(ROOT) + "\\.([\\w.]+?)\\.[A-Z]",
                    Pattern.MULTILINE);
    private static final Pattern ANY_IMPORT =
            Pattern.compile("^import (?:static )?([\\w.]+)", Pattern.MULTILINE);

    // the ClickHouse client libraries (com.clickhouse.client.*, com.clickhouse.data.*…), not the
    // connector's own com.clickhouse.kafka.* packages
    private static final String CLICKHOUSE_CLIENT = "com.clickhouse.";
    private static final String CONNECTOR_OWN = "com.clickhouse.kafka.";
    private static final String KAFKA_CONNECT = "org.apache.kafka.connect.";
    private static final String FAILSAFE = "dev.failsafe.";
    private static final String JDK = "java.";

    private static final Set<String> CLICKHOUSE_CLIENT_ALLOWED = Set.of("clickhouse", "convert");

    // the retry library stays behind clickhouse.Retries
    private static final Set<String> FAILSAFE_ALLOWED = Set.of("clickhouse");

    // packages that import nothing but the JDK
    private static final Set<String> JDK_ONLY = Set.of("util");

    private static final Set<String> KAFKA_CONNECT_FORBIDDEN =
            Set.of(
                    "model",
                    "model.port",
                    "plan",
                    "task.unit",
                    "task.unit.tile",
                    "task.unit.slot",
                    "clickhouse",
                    "util",
                    "metrics",
                    "validation",
                    "validation.rule",
                    "validation.rules.config",
                    "validation.rules.plan",
                    "validation.rules.read",
                    "validation.rules.runtime");

    // what each package may import besides itself; nothing outside validation reaches past its
    // front door into validation.rules.*
    private static final Map<String, Set<String>> ALLOWED =
            Map.ofEntries(
                    Map.entry(
                            ROOT_PACKAGE,
                            Set.of("connect", "connect.planning", "config", "metrics", "error")),
                    Map.entry("error", Set.of()),
                    Map.entry("util", Set.of()),
                    Map.entry("config", Set.of()),
                    // model holds the values, model.port the interfaces over them: values never
                    // name a port
                    Map.entry("model", Set.of("error")),
                    Map.entry("model.port", Set.of("model", "error")),
                    Map.entry("metrics", Set.of("model.port", "model")),
                    Map.entry("plan", Set.of("model.port", "model", "error")),
                    // the unit contract; the tiles and the slots each build their own policies on
                    // it, and neither knows the other
                    Map.entry("task.unit", Set.of("model", "error")),
                    Map.entry(
                            "task.unit.tile",
                            Set.of("task.unit", "plan", "model.port", "model", "error")),
                    Map.entry(
                            "task.unit.slot",
                            Set.of("task.unit", "plan", "model.port", "model", "error")),
                    Map.entry("convert", Set.of("model", "config", "error")),
                    Map.entry("clickhouse", Set.of("config", "model.port", "model", "error")),
                    Map.entry(
                            "connect",
                            Set.of(
                                    "connect.guard",
                                    "connect.planning",
                                    "connect.offsets",
                                    "connect.record",
                                    "task.unit",
                                    "task.unit.tile",
                                    "task.unit.slot",
                                    "validation",
                                    "metrics",
                                    "plan",
                                    "clickhouse",
                                    "convert",
                                    "config",
                                    "model.port",
                                    "model",
                                    "error",
                                    "util")),
                    // what the connector decides about plans: no part of the loop, the guards,
                    // the ClickHouse adapter or the records
                    Map.entry(
                            "connect.planning",
                            Set.of(
                                    "connect.offsets",
                                    "validation",
                                    "plan",
                                    "config",
                                    "model.port",
                                    "model",
                                    "error",
                                    "util")),
                    // the checks that stop the connector or a task: no part of the loop, the
                    // planning or the ClickHouse adapter; the record headers name what the
                    // tripwire reads back
                    Map.entry(
                            "connect.guard",
                            Set.of(
                                    "connect.offsets",
                                    "connect.record",
                                    "validation",
                                    "config",
                                    "model.port",
                                    "model",
                                    "error",
                                    "util")),
                    Map.entry("connect.offsets", Set.of("plan", "model", "error")),
                    Map.entry("connect.record", Set.of("model", "config", "error", "convert")),
                    Map.entry(
                            "validation",
                            Set.of(
                                    "validation.rule",
                                    "validation.rules.config",
                                    "validation.rules.plan",
                                    "validation.rules.read",
                                    "validation.rules.runtime",
                                    "validation.rules.table",
                                    "model.port",
                                    "model",
                                    "config",
                                    "convert",
                                    "error")),
                    Map.entry("validation.rule", Set.of("error")),
                    Map.entry("validation.rules.read", Set.of("validation.rule", "model", "error")),
                    Map.entry("validation.rules.plan", Set.of("validation.rule", "model", "error")),
                    Map.entry(
                            "validation.rules.runtime",
                            Set.of("validation.rule", "model", "error")),
                    Map.entry(
                            "validation.rules.config",
                            Set.of("validation.rule", "config", "error")),
                    Map.entry(
                            "validation.rules.table",
                            Set.of(
                                    "validation.rule",
                                    "model.port",
                                    "model",
                                    "config",
                                    "error",
                                    "convert")));

    @Test
    void packagesDependOnlyDownwards() throws IOException {
        List<String> violations = new ArrayList<>();
        for (Path file : sources()) {
            String pkg = packageOf(file);
            Set<String> allowed = ALLOWED.get(pkg);
            if (allowed == null) {
                violations.add(pkg + " is a new package: add its rule here");
                continue;
            }
            Matcher m = IMPORT.matcher(Files.readString(file));
            while (m.find()) {
                String target = m.group(1);
                if (!target.equals(pkg) && !allowed.contains(target)) {
                    violations.add(SOURCES.relativize(file) + " imports " + target);
                }
            }
        }
        assertEquals(List.of(), violations);
    }

    @Test
    void onlyTheAdaptersImportTheClickHouseClient() throws IOException {
        List<String> violations = new ArrayList<>();
        for (Path file : sources()) {
            if (CLICKHOUSE_CLIENT_ALLOWED.contains(packageOf(file))) {
                continue;
            }
            for (String imported : imports(file)) {
                if (imported.startsWith(CLICKHOUSE_CLIENT) && !imported.startsWith(CONNECTOR_OWN)) {
                    violations.add(SOURCES.relativize(file) + " imports " + imported);
                }
            }
        }
        assertEquals(List.of(), violations);
    }

    @Test
    void onlyClickhouseImportsTheRetryLibrary() throws IOException {
        List<String> violations = new ArrayList<>();
        for (Path file : sources()) {
            if (FAILSAFE_ALLOWED.contains(packageOf(file))) {
                continue;
            }
            for (String imported : imports(file)) {
                if (imported.startsWith(FAILSAFE)) {
                    violations.add(SOURCES.relativize(file) + " imports " + imported);
                }
            }
        }
        assertEquals(List.of(), violations);
    }

    @Test
    void theJdkOnlyPackagesImportOnlyTheJdk() throws IOException {
        List<String> violations = new ArrayList<>();
        for (Path file : sources()) {
            if (!JDK_ONLY.contains(packageOf(file))) {
                continue;
            }
            for (String imported : imports(file)) {
                if (!imported.startsWith(JDK)) {
                    violations.add(SOURCES.relativize(file) + " imports " + imported);
                }
            }
        }
        assertEquals(List.of(), violations);
    }

    @Test
    void theKafkaConnectApiStaysOutOfThePipelinePackages() throws IOException {
        List<String> violations = new ArrayList<>();
        for (Path file : sources()) {
            if (!KAFKA_CONNECT_FORBIDDEN.contains(packageOf(file))) {
                continue;
            }
            for (String imported : imports(file)) {
                if (imported.startsWith(KAFKA_CONNECT)) {
                    violations.add(SOURCES.relativize(file) + " imports " + imported);
                }
            }
        }
        assertEquals(List.of(), violations);
    }

    private static List<Path> sources() throws IOException {
        try (Stream<Path> files = Files.walk(SOURCES)) {
            return files.filter(f -> f.toString().endsWith(".java")).collect(Collectors.toList());
        }
    }

    private static String packageOf(Path file) {
        Path parent = SOURCES.relativize(file).getParent();
        return parent == null ? ROOT_PACKAGE : parent.toString().replace('/', '.');
    }

    private static List<String> imports(Path file) throws IOException {
        List<String> found = new ArrayList<>();
        Matcher m = ANY_IMPORT.matcher(Files.readString(file));
        while (m.find()) {
            found.add(m.group(1));
        }
        return found;
    }
}
