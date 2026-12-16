package com.clickhouse.kafka.connect.source.connect.offsets;

import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/**
 * Reads a task's committed progress once, on its first poll, when Connect has fenced the previous
 * tasks and the offsets are final. Every unit key of each of its plans is probed, so a plan
 * committed by another generation is found even where this task's plan has no unit.
 */
public final class OffsetStore {

    private OffsetStore() {}

    /**
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an offset is
     *     unreadable, or a committed partial value says a transaction ended mid-unit
     */
    public static OffsetsView read(
            OffsetStorageReader reader, String table, TaskAssignment assignment) {
        Set<UnitRef> done = new HashSet<>();
        List<String> mismatches = new ArrayList<>();
        for (Plan plan : assignment.plans()) {
            String hash = StoredPlan.of(plan).hash();
            List<Map<String, Object>> keys = new ArrayList<>();
            for (int unit = 0; unit < Plan.MAX_UNITS; unit++) {
                keys.add(
                        OffsetKeys.unit(table, plan.partition(), plan.sweep(), plan.index(), unit));
            }
            Map<Map<String, Object>, Map<String, Object>> found = reader.offsets(keys);
            for (int unit = 0; unit < keys.size(); unit++) {
                Map<String, Object> value = found.get(keys.get(unit));
                if (value == null) {
                    continue;
                }
                String committed = OffsetCodec.decodeUnit(keys.get(unit), value).unit().planHash();
                if (!committed.equals(hash)) {
                    mismatches.add(
                            "unit "
                                    + unit
                                    + " of "
                                    + plan
                                    + " was committed under plan "
                                    + committed
                                    + ", this task's is "
                                    + hash);
                } else if (unit < plan.units().size()) {
                    done.add(new UnitRef(plan, unit));
                }
            }
        }
        return new OffsetsView(done, mismatches);
    }
}
