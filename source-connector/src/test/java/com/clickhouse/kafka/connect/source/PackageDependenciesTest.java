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

/** Packages depend only downwards; the connector and task at the top may use everything. */
class PackageDependenciesTest {

    private static final String ROOT = "com.clickhouse.kafka.connect.source";
    private static final Pattern IMPORT =
            Pattern.compile(
                    "^import (?:static )?" + Pattern.quote(ROOT) + "\\.(\\w+)\\.",
                    Pattern.MULTILINE);

    private static final Map<String, Set<String>> ALLOWED =
            Map.of(
                    "error", Set.of(),
                    "util", Set.of(),
                    "model", Set.of("error"),
                    "config", Set.of(),
                    "plan", Set.of("model", "error"),
                    "offsets", Set.of("model", "error"),
                    "clickhouse", Set.of("config", "model", "error", "util"),
                    "guard", Set.of("model", "config", "error", "record"),
                    "record", Set.of("model", "config", "error"));

    @Test
    void packagesDependOnlyDownwards() throws IOException {
        Path sources = Path.of("src/main/java", ROOT.replace('.', '/'));
        List<String> violations = new ArrayList<>();
        try (Stream<Path> files = Files.walk(sources)) {
            for (Path file :
                    files.filter(f -> f.toString().endsWith(".java"))
                            .collect(Collectors.toList())) {
                Path relative = sources.relativize(file);
                if (relative.getNameCount() == 1) {
                    continue; // the connector and task
                }
                String pkg = relative.getName(0).toString();
                Set<String> allowed = ALLOWED.get(pkg);
                if (allowed == null) {
                    violations.add(pkg + " is a new package: add its rule here");
                    continue;
                }
                Matcher m = IMPORT.matcher(Files.readString(file));
                while (m.find()) {
                    String target = m.group(1);
                    if (!target.equals(pkg) && !allowed.contains(target)) {
                        violations.add(relative + " imports " + target);
                    }
                }
            }
        }
        assertEquals(List.of(), violations);
    }
}
