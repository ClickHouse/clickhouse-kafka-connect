package com.clickhouse.kafka.connect.source;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The rule ids listed in {@code docs/rules.md}, by section. */
public final class RulesPage {

    private static final Pattern ROW = Pattern.compile("^\\| `([a-z0-9.-]+)` \\|");

    private RulesPage() {}

    /** The ids of the table under {@code ## section}, in order. */
    public static List<String> ids(String section) {
        List<String> ids = new ArrayList<>();
        boolean inSection = false;
        try {
            for (String line : Files.readAllLines(Path.of("docs/rules.md"))) {
                if (line.startsWith("## ")) {
                    inSection = line.equals("## " + section);
                    continue;
                }
                Matcher m = ROW.matcher(line);
                if (inSection && m.find()) {
                    ids.add(m.group(1));
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return ids;
    }
}
