package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;

/**
 * On plain MergeTree a part lost before it reached disk leaves its block number free, and the next
 * insert gets it under the same part name with another {@code hash_of_all_files}. A huge block's
 * slices done before that (empty ones are done in memory only) were read from the lost insert, so
 * reading the rest from the new one would send part of it and never the rest. Each slice read from
 * a part as inserted must therefore read the very part its slice plan was cut from.
 *
 * <p>A part a merge or a mutation wrote can't be compared with the plan's fingerprint: its name and
 * hash are its own. It isn't checked here: the slices found empty are read again from it, and the
 * slot entry keeps the plan's fingerprint while the block is being sliced, for {@code
 * runtime.block-reuse}.
 */
final class SlicePartRule extends AbstractRule<SliceRead> {

    SlicePartRule() {
        super(
                "runtime.slice-part-as-planned",
                Checkpoint.BEFORE_READ,
                Severity.STOP,
                ReasonCode.REUSE,
                "on plain MergeTree, a key slice read from a part as inserted reads the part its"
                        + " slice plan was cut from (`hash_of_all_files` in the plan's `fp`)");
    }

    @Override
    public Optional<Violation> check(SliceRead read) {
        Part part = read.part();
        if (!part.isAsInserted()) {
            return Optional.empty();
        }
        String planned = read.slicePlan().partFingerprints().get(part.name());
        if (part.hashOfAllFiles().equals(planned)) {
            return Optional.empty();
        }
        String why =
                planned == null
                        ? "its slice plan was cut from another part"
                        : "its slice plan was cut from hash "
                                + planned
                                + ", the part now has "
                                + part.hashOfAllFiles();
        return violation(
                "block "
                        + read.block()
                        + " of partition "
                        + part.partitionId()
                        + " was given to a new insert after its part was lost while its key slices"
                        + " were being read: part "
                        + part.name()
                        + " isn't the one sliced ("
                        + why
                        + "), so its rows would be sent only in part. Reset the connector's offsets"
                        + " and raise epoch to send the table again");
    }
}
