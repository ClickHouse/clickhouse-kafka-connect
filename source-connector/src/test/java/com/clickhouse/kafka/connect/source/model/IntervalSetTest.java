package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Random;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class IntervalSetTest {

    @Test
    void parseRoundTrip() {
        String closedSet = "1-65,67-131,134-195,197,199";
        assertEquals(closedSet, IntervalSet.parse(closedSet).toString());
    }

    @Test
    void adjacentRangesAreJoined() {
        assertEquals("1-3,5", IntervalSet.of(3, 1, 2, 5, 2).toString());
        assertEquals("1-10", IntervalSet.range(1, 4).union(IntervalSet.range(5, 10)).toString());
    }

    @Test
    void emptyStringIsTheEmptySet() {
        IntervalSet empty = IntervalSet.parse("");
        assertTrue(empty.isEmpty());
        assertEquals("", empty.toString());
        assertEquals(IntervalSet.empty(), empty);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "5-3", "1,1", " 1-3", "1--3", "1-3,2-4", "1-3,4", "3,1", "a", "1,", "-1", "07",
                "5-5", "1-03"
            })
    void parseRejectsNonCanonicalInput(String text) {
        assertThrows(IllegalArgumentException.class, () -> IntervalSet.parse(text));
    }

    @Test
    void minusReturnsTheGaps() {
        IntervalSet closed = IntervalSet.parse("1-65,67-131");
        IntervalSet covered = IntervalSet.parse("1-65,67-100");
        assertEquals("101-131", closed.minus(covered).toString());
    }

    @Test
    void countsAndBounds() {
        IntervalSet set = IntervalSet.parse("1-3,10,20-21");
        assertEquals(6, set.count());
        assertEquals(3, set.rangeCount());
        assertEquals(1, set.min().getAsLong());
        assertEquals(21, set.max().getAsLong());
        assertTrue(set.contains(10));
        assertFalse(set.contains(11));
        assertFalse(IntervalSet.empty().min().isPresent());
    }

    @Test
    void unionIntersectMinusMatchASetModel() {
        Random random = new Random(42);
        for (int round = 0; round < 1_000; round++) {
            TreeSet<Long> a = randomSet(random);
            TreeSet<Long> b = randomSet(random);
            IntervalSet x = fromModel(a);
            IntervalSet y = fromModel(b);

            TreeSet<Long> union = new TreeSet<>(a);
            union.addAll(b);
            TreeSet<Long> intersection = new TreeSet<>(a);
            intersection.retainAll(b);
            TreeSet<Long> difference = new TreeSet<>(a);
            difference.removeAll(b);

            assertEquals(fromModel(union), x.union(y), "union, round " + round);
            assertEquals(fromModel(intersection), x.intersect(y), "intersect, round " + round);
            assertEquals(fromModel(difference), x.minus(y), "minus, round " + round);
            assertEquals(x, IntervalSet.parse(x.toString()), "parse, round " + round);
        }
    }

    @Test
    void containsMatchesASetModel() {
        Random random = new Random(42);
        for (int round = 0; round < 1_000; round++) {
            TreeSet<Long> model = randomSet(random);
            IntervalSet set = fromModel(model);
            for (long v = -1; v <= 510; v++) {
                assertEquals(model.contains(v), set.contains(v), "value " + v + ", round " + round);
            }
        }
        IntervalSet top = IntervalSet.range(Long.MAX_VALUE - 2, Long.MAX_VALUE - 1);
        assertTrue(top.contains(Long.MAX_VALUE - 1));
        assertFalse(top.contains(Long.MAX_VALUE));
        assertFalse(top.contains(Long.MAX_VALUE - 3));
        assertFalse(IntervalSet.empty().contains(0));
    }

    @Test
    void joinsRangesAtTheEdgesOfLong() {
        IntervalSet top = IntervalSet.range(Long.MAX_VALUE - 1, Long.MAX_VALUE);
        assertEquals(top, top.with(Long.MAX_VALUE));
        assertEquals(2, top.count());
        assertEquals("0-2", IntervalSet.of(0).union(IntervalSet.range(1, 2)).toString());
        assertEquals(
                "9223372036854775806-9223372036854775807",
                IntervalSet.of(Long.MAX_VALUE).with(Long.MAX_VALUE - 1).toString());
    }

    @Test
    void minusWorksAtTheTopOfLong() {
        IntervalSet top = IntervalSet.range(Long.MAX_VALUE - 2, Long.MAX_VALUE);
        assertEquals(
                IntervalSet.of(Long.MAX_VALUE - 2, Long.MAX_VALUE),
                top.minus(IntervalSet.of(Long.MAX_VALUE - 1)));
        assertTrue(top.minus(top).isEmpty());
    }

    @Test
    void rangeRejectsInvertedBounds() {
        assertThrows(IllegalArgumentException.class, () -> IntervalSet.range(5, 3));
        assertThrows(IllegalArgumentException.class, () -> IntervalSet.of(-1));
    }

    @Test
    void rangesAreCopies() {
        IntervalSet set = IntervalSet.range(1, 3);
        set.ranges().get(0)[1] = 99;
        assertEquals("1-3", set.toString());
    }

    @Test
    void equalSetsAreEqual() {
        assertEquals(IntervalSet.of(1, 2, 3), IntervalSet.range(1, 3));
        assertEquals(IntervalSet.of(1, 2, 3).hashCode(), IntervalSet.range(1, 3).hashCode());
    }

    private static TreeSet<Long> randomSet(Random random) {
        TreeSet<Long> set = new TreeSet<>();
        int n = random.nextInt(40);
        for (int i = 0; i < n; i++) {
            long start = random.nextInt(500);
            int length = random.nextInt(6);
            for (long v = start; v <= start + length; v++) {
                set.add(v);
            }
        }
        return set;
    }

    private static IntervalSet fromModel(TreeSet<Long> values) {
        IntervalSet set = IntervalSet.empty();
        for (long v : values) {
            set = set.with(v);
        }
        return set;
    }

    @Test
    void manySeparateValuesBuildOneRangeEach() {
        for (int n : new int[] {1, 3, 1001}) {
            long[] values = new long[n];
            for (int i = 0; i < n; i++) {
                values[i] = 2L * i;
            }
            assertEquals(n, IntervalSet.of(values).rangeCount());
        }
    }

    @Test
    void theBuilderJoinsAscendingRangesAndRefusesOthers() {
        assertEquals(
                IntervalSet.parse("1-5,9"),
                IntervalSet.builder().add(1, 3).add(2, 4).add(5, 5).add(9, 9).build());
        IntervalSet.Builder builder = IntervalSet.builder().add(5, 6);
        assertThrows(IllegalArgumentException.class, () -> builder.add(4, 9));
        assertThrows(IllegalArgumentException.class, () -> IntervalSet.builder().add(3, 2));
    }

    @Test
    void withinCutsTheSetToARange() {
        IntervalSet set = IntervalSet.parse("1-5,9,12-20,40");
        assertEquals(IntervalSet.parse("4-5,9,12-13"), set.within(4, 13));
        assertEquals(IntervalSet.empty(), set.within(6, 8));
        assertEquals(set, set.within(0, 100));
        assertEquals(IntervalSet.of(40), set.within(21, 40));
        assertEquals(IntervalSet.empty(), IntervalSet.empty().within(0, 9));
        java.util.Random random = new java.util.Random(7);
        for (int n = 0; n < 200; n++) {
            long from = random.nextInt(45);
            long to = from + random.nextInt(10);
            assertEquals(set.intersect(IntervalSet.range(from, to)), set.within(from, to));
        }
    }
}
