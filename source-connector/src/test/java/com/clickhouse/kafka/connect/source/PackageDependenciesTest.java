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
 * Packages depend only downwards; the connector and task at the root may use everything. A package
 * is named by its path under the root ({@code connect.offsets}); a rule for a package also covers
 * its subpackages unless they have their own.
 */
class PackageDependenciesTest {

    private static final String ROOT = "com.clickhouse.kafka.connect.source";
    private static final Pattern IMPORT =
            Pattern.compile(
                    "^import (?:static )?" + Pattern.quote(ROOT) + "\\.([\\w.]+?)\\.[A-Z]",
                    Pattern.MULTILINE);

    // what each package may import, besides itself and its own subpackages
    private static final Map<String, Set<String>> ALLOWED =
            Map.ofEntries(
                    Map.entry("error", Set.of()),
                    Map.entry("util", Set.of()),
                    Map.entry("config", Set.of()),
                    Map.entry("model", Set.of("error")),
                    Map.entry("metrics", Set.of("model")),
                    Map.entry("plan", Set.of("model", "error")),
                    Map.entry("task", Set.of()),
                    Map.entry("task.unit", Set.of("plan", "model", "config", "error")),
                    Map.entry("convert", Set.of("model", "config", "error")),
                    Map.entry("clickhouse", Set.of("config", "model", "error", "util")),
                    Map.entry(
                            "connect",
                            Set.of(
                                    "task",
                                    "validation",
                                    "metrics",
                                    "plan",
                                    "clickhouse",
                                    "convert",
                                    "config",
                                    "model",
                                    "error",
                                    "util")),
                    Map.entry("connect.offsets", Set.of("plan", "model", "error")),
                    Map.entry("connect.record", Set.of("model", "config", "error", "convert")),
                    Map.entry("validation", Set.of("model", "error")),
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
                            Set.of("validation.rule", "model", "config", "error", "convert")));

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
                String pkg = relative.getParent().toString().replace('/', '.');
                Set<String> allowed = rule(pkg);
                if (allowed == null) {
                    violations.add(pkg + " is a new package: add its rule here");
                    continue;
                }
                Matcher m = IMPORT.matcher(Files.readString(file));
                while (m.find()) {
                    String target = m.group(1);
                    boolean own = target.equals(pkg) || target.startsWith(pkg + ".");
                    if (!own
                            && allowed.stream()
                                    .noneMatch(
                                            a -> target.equals(a) || target.startsWith(a + "."))) {
                        violations.add(relative + " imports " + target);
                    }
                }
            }
        }
        assertEquals(List.of(), violations);
    }

    // the rule of the package, or of its nearest parent that has one
    private static Set<String> rule(String pkg) {
        for (String p = pkg;
                !p.isEmpty();
                p = p.contains(".") ? p.substring(0, p.lastIndexOf('.')) : "") {
            if (ALLOWED.containsKey(p)) {
                return ALLOWED.get(p);
            }
        }
        return null;
    }
}
