package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PublishedRecords;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.util.Sleeper;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.FreshStart;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The total-loss tripwire at connector start: reads the end of the connector's topics first, and
 * only when they hold records of the configured epoch, the offsets. Records the topics show were
 * committed with their offsets, in one transaction, but the offsets topic has several partitions
 * whose commit markers land one by one, so an empty read is read again before it counts.
 */
final class TotalLossCheck {

    private static final Logger LOG = LoggerFactory.getLogger(TotalLossCheck.class);

    private TotalLossCheck() {}

    /**
     * @throws com.clickhouse.kafka.connect.source.error.IdentityConflictException if the offsets
     *     hold no progress of the table while its topics hold records of this epoch
     */
    static void atStart(
            SourceConfig config,
            Validators validators,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            PublishedRecords published,
            Sleeper sleeper) {
        String topic = config.topic();
        OptionalLong latest =
                max(
                        published.latestEpoch(topic),
                        published.latestEpoch(topic + StartRecord.CONTROL_TOPIC_SUFFIX));
        boolean evidence = latest.isPresent() && latest.getAsLong() >= config.epoch();
        boolean committed = evidence && committedSettled(config, metadata, offsets, sleeper);
        LOG.info(
                "total-loss tripwire: the end of {} holds epoch {} (configured {}); committed"
                        + " progress {}",
                topic,
                latest.isPresent() ? Long.toString(latest.getAsLong()) : "none",
                config.epoch(),
                evidence ? Boolean.toString(committed) : "not read");
        Enforcer.atStart()
                .enforce(
                        validators
                                .get(ValidatorKey.FRESH_START)
                                .validate(
                                        new FreshStart(topic, config.epoch(), latest, committed)));
    }

    private static boolean committedSettled(
            SourceConfig config,
            MetadataSource metadata,
            OffsetStorageReader offsets,
            Sleeper sleeper) {
        String table = OffsetKeys.table(config.database(), config.table());
        Set<String> partitions =
                metadata.activeParts().stream()
                        .map(Part::partitionId)
                        .collect(Collectors.toCollection(TreeSet::new));
        for (int read = 1; ; read++) {
            if (committed(offsets, table, partitions)) {
                return true;
            }
            if (read == PlanAdoption.SETTLE_READS) {
                return false;
            }
            try {
                sleeper.sleep(PlanAdoption.SETTLE_PAUSE_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ConnectException("interrupted while the offsets were read again", e);
            }
        }
    }

    // the start entry, or any partition's snapshot units or slot progress
    private static boolean committed(
            OffsetStorageReader offsets, String table, Set<String> partitions) {
        if (offsets.offset(OffsetKeys.start(table)) != null) {
            LOG.info("total-loss tripwire: the start entry of {} is committed", table);
            return true;
        }
        for (String partition : partitions) {
            if (OffsetStore.anyCommitted(offsets, table, partition, Plan.SNAPSHOT_SWEEP)) {
                LOG.info(
                        "total-loss tripwire: partition {} has committed snapshot units",
                        partition);
                return true;
            }
            for (SlotProgress slot : OffsetStore.slots(offsets, table, partition)) {
                if (!slot.positions().isEmpty() || !slot.slicing().isEmpty()) {
                    LOG.info("total-loss tripwire: {} is committed", slot);
                    return true;
                }
            }
        }
        return false;
    }

    private static OptionalLong max(OptionalLong a, OptionalLong b) {
        if (a.isEmpty()) {
            return b;
        }
        return b.isEmpty() ? a : OptionalLong.of(Math.max(a.getAsLong(), b.getAsLong()));
    }
}
