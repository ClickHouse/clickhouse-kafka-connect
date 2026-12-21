package com.clickhouse.kafka.connect.source.connect.guard;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.FakeOffsets;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.StartSet;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

class TotalLossCheckTest {

    private static final String TABLE = "shop.orders";

    private final FakeOffsets offsets = new FakeOffsets();
    private final FakeMetadata metadata = new FakeMetadata();
    private final Map<String, OptionalLong> topics = new HashMap<>();
    private final List<String> topicsRead = new ArrayList<>();
    private final List<Long> sleeps = new ArrayList<>();

    TotalLossCheckTest() {
        metadata.parts.add(new Part("202611_1_1_0", "202611", 1, 1, 0, 5, "h"));
    }

    private void start() {
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "http://localhost:8123");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        props.put("topic", "orders");
        props.put("epoch", "2");
        props.put("tripwire.kafka.bootstrap.servers", "kafka:9092");
        TotalLossCheck.atStart(
                new SourceConfig(props),
                Validators.builtIn(),
                metadata,
                offsets,
                topic -> {
                    topicsRead.add(topic);
                    return topics.getOrDefault(topic, OptionalLong.empty());
                },
                sleeps::add);
    }

    @Test
    void lostOffsetsUnderThisEpochsRecordsStopTheConnector() {
        topics.put("orders", OptionalLong.of(2));
        IdentityConflictException stop = assertThrows(IdentityConflictException.class, this::start);
        assertTrue(stop.getMessage().contains("topic orders"), stop.getMessage());
        assertEquals(2, sleeps.size(), "an empty read is read again before it counts");
    }

    @Test
    void theControlTopicCounts() {
        topics.put("orders.control", OptionalLong.of(2));
        assertThrows(IdentityConflictException.class, this::start);
        assertEquals(List.of("orders", "orders.control"), topicsRead);
    }

    @Test
    void anEmptyTopicIsAFirstStartAndTheOffsetsArentRead() {
        assertDoesNotThrow(this::start);
        assertEquals(0, offsets.reads);
    }

    @Test
    void committedSlotProgressPasses() {
        topics.put("orders", OptionalLong.of(2));
        offsets.commit(
                OffsetKeys.slot(TABLE, "202611", 1),
                OffsetCodec.encode(
                        SlotProgress.empty("202611", 1).withBlock(1, IntervalSet.empty())));
        assertDoesNotThrow(this::start);
    }

    // only the first slices of a huge block are committed: progress all the same
    @Test
    void committedSlicesOfABlockPass() {
        topics.put("orders", OptionalLong.of(2));
        offsets.commit(
                OffsetKeys.slot(TABLE, "202611", 1),
                OffsetCodec.encode(
                        SlotProgress.empty("202611", 1)
                                .withSlicing(
                                        1,
                                        "0123456789abcdef0123456789abcdef",
                                        IntervalSet.empty())));
        assertDoesNotThrow(this::start);
    }

    @Test
    void aCommittedStartEntryPasses() {
        topics.put("orders.control", OptionalLong.of(2));
        offsets.commit(OffsetKeys.start(TABLE), OffsetCodec.encode(StartSet.of(Map.of())));
        assertDoesNotThrow(this::start);
    }

    @Test
    void aResetThatRaisedTheEpochPasses() {
        topics.put("orders", OptionalLong.of(1));
        assertDoesNotThrow(this::start);
        assertEquals(0, offsets.reads);
    }
}
