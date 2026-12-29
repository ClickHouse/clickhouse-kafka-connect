package com.clickhouse.kafka.connect.source;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.error.Stops;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.Rule;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** The hand-written runbook keeps up with the code: every stop and every rule it names exist. */
class RunbookTest {

    private static final Path RUNBOOK = Path.of("docs/runbook.md");
    private static final Pattern RULE_ID =
            Pattern.compile("`((?:config|table|column|planning|plan|result|row)\\.[a-z-]+)`");

    private static String runbook() throws IOException {
        return Files.readString(RUNBOOK);
    }

    @Test
    void everyStopReasonHasItsSectionAndException() throws IOException {
        String text = runbook();
        List<String> missing = new ArrayList<>();
        for (ReasonCode reason : ReasonCode.values()) {
            if (!reason.isStop()) {
                continue;
            }
            String heading = "#### `" + reason + "`\n`" + exceptionOf(reason) + "`";
            if (!text.contains(heading)) {
                missing.add(heading);
            }
        }
        assertEquals(List.of(), missing);
    }

    @Test
    void everyCheckTheRunbookNamesExists() throws IOException {
        Validators builtIn = Validators.builtIn();
        List<String> ids = new ArrayList<>();
        for (ValidatorKey<?> key : builtIn.keys()) {
            for (Rule<?> rule : builtIn.get(key).rules()) {
                ids.add(rule.id());
            }
        }
        List<String> unknown = new ArrayList<>();
        Matcher m = RULE_ID.matcher(runbook());
        while (m.find()) {
            if (!ids.contains(m.group(1))) {
                unknown.add(m.group(1));
            }
        }
        assertEquals(List.of(), unknown);
    }

    private static String exceptionOf(ReasonCode reason) {
        return Stops.of(reason, "").getClass().getSimpleName();
    }
}
