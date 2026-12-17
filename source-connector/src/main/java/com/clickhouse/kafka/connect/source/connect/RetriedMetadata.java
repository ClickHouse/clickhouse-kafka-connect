package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import dev.failsafe.FailsafeExecutor;
import java.util.Collection;
import java.util.List;

/**
 * A task's metadata reads, each retried as a unit read is: the part lists, marks and block counts a
 * task plans its next unit from are read in {@code poll()}, so a ClickHouse restart there must not
 * fail the task. A read is a query with no effect, so reading it again is always safe.
 *
 * <p>The first answer is taken whole: a server that has just restarted, still loading its tables,
 * holds a read of {@code system.parts} until the table is loaded, and never answers with the parts
 * loaded so far ({@code ClickHouseRestartMetadataIT}).
 *
 * <p>Throws as the decorated source does, after the retries: a stop and any failure that isn't
 * temporary at once, a temporary one once the retry budget is spent.
 */
final class RetriedMetadata implements MetadataSource {

    private final MetadataSource metadata;
    private final FailsafeExecutor<Object> retries;

    private RetriedMetadata(MetadataSource metadata, FailsafeExecutor<Object> retries) {
        this.metadata = metadata;
        this.retries = retries;
    }

    /** {@code metadata} with each read run through {@code retries}. */
    static MetadataSource of(MetadataSource metadata, FailsafeExecutor<Object> retries) {
        return new RetriedMetadata(metadata, retries);
    }

    @Override
    public TableSnapshot snapshot() {
        return retries.get(metadata::snapshot);
    }

    @Override
    public TableSnapshot eligibility() {
        return retries.get(metadata::eligibility);
    }

    @Override
    public List<Part> activeParts() {
        return retries.get(metadata::activeParts);
    }

    @Override
    public long rowsInBlock(String partition, long block) {
        return retries.get(() -> metadata.rowsInBlock(partition, block));
    }

    @Override
    public List<List<String>> sortKey() {
        return retries.get(metadata::sortKey);
    }

    @Override
    public List<Mark> marks(Collection<Part> parts, int keyColumns) {
        return retries.get(() -> metadata.marks(parts, keyColumns));
    }
}
