package com.clickhouse.kafka.connect.source.metrics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class ProgressViewTest {

    private final AtomicLong now = new AtomicLong(1_000);
    private final ProgressView view = new ProgressView(now::get);

    @Test
    void tilesDoneCountFromWhatWasCommittedAtStart() {
        view.tiles(10, 4);
        view.tileDone();
        assertEquals(10, view.tilesAssigned());
        assertEquals(5, view.tilesDone());
        assertEquals(50, view.snapshotPercentDone());
    }

    @Test
    void aTaskWithoutTilesIsDone() {
        assertEquals(100, view.snapshotPercentDone());
    }

    @Test
    void theOldestBlockAgesFromWhenThisTaskFirstSawIt() {
        view.backlog("202401", 3, 17);
        now.addAndGet(5_000);
        view.backlog("202401", 2, 17);
        ProgressView.Backlog backlog = view.backlog("202401").orElseThrow();
        assertEquals(2, backlog.undeliveredBlocks());
        assertEquals(17, backlog.oldestUndeliveredBlock());
        assertEquals(5_000, view.oldestUndeliveredAgeMs("202401"));
        // a newer oldest block starts its own age
        view.backlog("202401", 1, 21);
        assertEquals(0, view.oldestUndeliveredAgeMs("202401"));
        now.addAndGet(250);
        assertEquals(250, view.oldestUndeliveredAgeMs("202401"));
    }

    @Test
    void aDeliveredPartitionHasNoAge() {
        view.backlog("all", 4, 9);
        now.addAndGet(1_000);
        view.backlog("all", 0, -1);
        assertEquals(0, view.oldestUndeliveredAgeMs("all"));
        assertEquals(-1, view.backlog("all").orElseThrow().oldestUndeliveredBlock());
        assertEquals(Set.of("all"), view.partitions());
    }

    @Test
    void staleKeepsItsReason() {
        assertFalse(view.isStale());
        view.stale("plans differ");
        assertTrue(view.isStale());
        assertEquals("plans differ", view.staleReason());
    }
}
