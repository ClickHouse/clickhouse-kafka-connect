package com.clickhouse.kafka.connect.source.connect.eos;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * ClickHouse killed for a few seconds while the tasks read: every ClickHouse call a task makes
 * (unit reads, the part lists and marks it plans from, the guards) is retried as temporary, so no
 * task fails and every row still arrives exactly once.
 */
class ClickHouseOutageEosIT {

    private static final long ROWS = 400_000;
    private static final Duration DOWN = Duration.ofSeconds(5);

    private static ConnectStack stack;
    private static ClickHouseConnection clickhouse;

    @BeforeAll
    static void startStack() {
        stack = new ConnectStack();
        clickhouse = stack.clickhouseFromHost();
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

    @Test
    void aClickHouseRestartWhileTasksReadFailsNoTaskAndLosesNothing() {
        String name = "outage_restart";
        try (ValidationRun run =
                new ValidationRun(stack, clickhouse, name, " PARTITION BY intDiv(id, 100000)")) {
            run.insert(0, ROWS, 20_000);
            // small units and two tasks, so ClickHouse is called all through the outage
            run.configure(Map.of("tasks.max", "2", "max.rows.per.transaction", "5000"));
            run.awaitRecords(ROWS / 10);
            stack.restartClickHouse(DOWN);
            run.insert(1_000_000, ROWS / 4, 20_000);
            run.awaitExactCopy(name);
        }
    }
}
