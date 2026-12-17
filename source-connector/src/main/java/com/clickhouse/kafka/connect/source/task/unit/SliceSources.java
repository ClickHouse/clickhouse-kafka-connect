package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.CommittedSlices;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.List;

/** What key slicing reads beyond the slots' sources: the table's index and the offsets. */
public interface SliceSources {

    /**
     * The sort-key prefix slices are cut on, as {@code [expression as the table prints it, type]};
     * empty when no column can be cut on.
     */
    List<List<String>> keyColumns();

    /** The index marks of {@code part} in key order, cut over its first {@code keyColumns}. */
    List<Mark> marks(Part part, int keyColumns);

    /** The hash a slice plan is stored and named by. */
    String hash(Plan slicePlan);

    /**
     * The slices committed for a block its slot entry says is being sliced by {@code
     * slicePlanHash}, with that plan.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if the plan isn't
     *     committed, a slice is committed under another plan, or an offset is unreadable
     */
    CommittedSlices committed(String partition, int slot, long block, String slicePlanHash);
}
