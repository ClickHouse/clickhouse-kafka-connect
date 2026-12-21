package com.clickhouse.kafka.connect.source.model.port;

import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import java.util.List;

/**
 * What ClickHouse logged about the source table lately, on every replica it can reach; the
 * ClickHouse adapter reads {@code system.part_log} and {@code system.query_log}. A log that doesn't
 * exist (logging is off, or nothing was flushed yet) reads as no events: the checks act on positive
 * evidence only.
 */
public interface TableHistory {

    /**
     * The table's {@code NewPart}, {@code MergeParts}, {@code MutatePart} and {@code DownloadPart}
     * events of the last {@code lookbackSeconds}.
     *
     * @throws RuntimeException a read failure other than a missing log, which the caller retries if
     *     it is temporary
     */
    List<PartEvent> partEvents(long lookbackSeconds);

    /**
     * The finished {@code ALTER} and {@code TRUNCATE}/{@code DROP} statements of the last {@code
     * lookbackSeconds} that name the table and mention a partition, a part or a truncation.
     *
     * @throws RuntimeException as {@link #partEvents}
     */
    List<LoggedStatement> statements(long lookbackSeconds);

    /**
     * How long the server has run ({@code uptime()}); a smaller value than before means it
     * restarted.
     *
     * @throws RuntimeException as {@link #partEvents}
     */
    long uptimeSeconds();
}
