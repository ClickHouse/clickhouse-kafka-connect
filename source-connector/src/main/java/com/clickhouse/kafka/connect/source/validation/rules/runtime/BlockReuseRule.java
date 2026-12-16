package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * On plain MergeTree a part lost before it reached disk leaves its block number free, and the next
 * insert gets it (hld-v4 §10; on 25.8 a dropped highest part followed by a table reload gives the
 * next insert the same number, under the same part name with another {@code hash_of_all_files}).
 * The task already counts that block as delivered, so the new rows would never be sent.
 *
 * <p>Each part as inserted (fresh, never mutated) at a block this task already delivered must be
 * the part it read: a slot's fingerprint, or the fingerprints of the plan whose closed set holds
 * the block. A changed hash, or a part where the slot read a merge or the plan saw none, stops the
 * task. Blocks below a slot's capped fingerprint list aren't checked.
 */
final class BlockReuseRule extends AbstractRule<PollCycle> {

    BlockReuseRule() {
        super(
                "runtime.block-reuse",
                Checkpoint.EACH_POLL,
                Severity.STOP,
                ReasonCode.REUSE,
                "on plain MergeTree, every part as inserted at a block this task delivered is the"
                        + " part it read (`hash_of_all_files`, kept in the slot's `fp` and the"
                        + " plan's `fp`)");
    }

    @Override
    public Optional<Violation> check(PollCycle cycle) {
        if (!cycle.table().table().map(TableInfo::reusesBlockNumbers).orElse(false)) {
            return Optional.empty();
        }
        Map<String, SlotProgress> slots = new HashMap<>();
        cycle.slots().forEach(s -> slots.put(s.partition() + "/" + s.slot(), s));
        for (Part part : cycle.activeParts()) {
            if (!part.isAsInserted()) {
                continue;
            }
            Optional<Violation> problem =
                    closedSetProblem(cycle, part)
                            .or(() -> slotProblem(slots, part))
                            .flatMap(why -> stop(part, why));
            if (problem.isPresent()) {
                return problem;
            }
        }
        return Optional.empty();
    }

    // empty when no held plan's closed set holds the block, or the plan saw this very part
    private static Optional<String> closedSetProblem(PollCycle cycle, Part part) {
        for (Plan plan : cycle.plans()) {
            if (plan.partition().equals(part.partitionId())
                    && plan.closedSet().contains(part.minBlock())) {
                String known = plan.partFingerprints().get(part.name());
                if (known == null) {
                    return Optional.of(
                            "it is in the snapshot's closed set, but the snapshot was planned"
                                    + " without this part");
                }
                return known.equals(part.hashOfAllFiles())
                        ? Optional.empty()
                        : Optional.of(changed("the snapshot was planned with", known, part));
            }
        }
        return Optional.empty();
    }

    private static Optional<String> slotProblem(Map<String, SlotProgress> slots, Part part) {
        long block = part.minBlock();
        SlotProgress slot = slots.get(part.partitionId() + "/" + Slots.slotOf(block));
        if (slot == null || !slot.contains(block)) {
            return Optional.empty();
        }
        String known = slot.fingerprints().get(part.name());
        if (known != null) {
            return known.equals(part.hashOfAllFiles())
                    ? Optional.empty()
                    : Optional.of(changed("slot " + slot.slot() + " read", known, part));
        }
        if (slot.fingerprintsAreCapped()
                && block < slot.lowestFingerprintedBlock().orElse(Long.MIN_VALUE)) {
            return Optional.empty();
        }
        return Optional.of("slot " + slot.slot() + " delivered it from another part than this one");
    }

    private static String changed(String reader, String known, Part part) {
        return reader + " hash " + known + ", the part now has " + part.hashOfAllFiles();
    }

    private Optional<Violation> stop(Part part, String why) {
        return violation(
                "block "
                        + part.minBlock()
                        + " of partition "
                        + part.partitionId()
                        + " was given to a new insert after its part was lost: part "
                        + part.name()
                        + " isn't the one already sent ("
                        + why
                        + "), so its rows would never be sent. Reset the connector's offsets and"
                        + " raise epoch to send the table again");
    }
}
