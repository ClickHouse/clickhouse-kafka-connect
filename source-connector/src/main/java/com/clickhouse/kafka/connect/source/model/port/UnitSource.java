package com.clickhouse.kafka.connect.source.model.port;

import com.clickhouse.kafka.connect.source.model.ConvertedRead;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import java.util.function.Function;

/** Reads units of work; the ClickHouse adapter implements it. */
public interface UnitSource {

    /**
     * Reads a unit whole, checking it as it streams in through a {@link ReadGuard}: every row
     * returned is in the unit's partition and in a required block, and comes back once. A result
     * with missing blocks is retried by the caller.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException to stop the task:
     *     a row breaks a range or identity rule, the stored plan doesn't match the table, or a
     *     column changed since the task started; never retried
     * @throws RuntimeException any other failure; retried only if it is temporary ({@code
     *     clickhouse.ReadRetries})
     */
    ReadResult read(ReadUnit unit);

    /**
     * Reads a unit as {@link #read(ReadUnit)} does, handing each row to {@code convert} once its
     * checks passed; only what {@code convert} returns is kept. A read cut off or failed drops what
     * was converted with it. By default the rows are converted after the read.
     *
     * @throws RuntimeException as {@link #read(ReadUnit)}, or whatever {@code convert} throws,
     *     which ends the read
     */
    default <T> ConvertedRead<T> read(ReadUnit unit, Function<ReadRow, T> convert) {
        return ConvertedRead.of(read(unit), convert);
    }
}
