package com.clickhouse.kafka.connect.source.connect.eos;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Row identities ({@code ch.id} = {@code partition:block:offset}) packed into one {@code long}
 * each, so a table of tens of millions of rows and its topic compare in a few hundred MB: 12 bits
 * for the partition (an index into a dictionary both sides share), 26 bits for the block number and
 * 26 for the offset in the block. An identity out of those ranges fails the test, never passes it.
 */
final class PackedRowIdentities {

    private static final int PARTITION_BITS = 12;
    private static final int BLOCK_BITS = 26;
    private static final int OFFSET_BITS = 26;
    private static final long BLOCK_LIMIT = 1L << BLOCK_BITS;
    private static final long OFFSET_LIMIT = 1L << OFFSET_BITS;
    private static final int PARTITION_LIMIT = 1 << PARTITION_BITS;
    private static final int SAMPLES = 3;
    private static final String TABLE_IDENTITIES =
            "SELECT _partition_id AS p, toInt64(_block_number) AS b, toInt64(_block_offset) AS o"
                    + " FROM ";

    private final Map<String, Integer> partitionIndex = new HashMap<>();
    private final List<String> partitions = new ArrayList<>();

    /** The packed form of a {@code ch.id} header value. */
    long pack(String identity) {
        int second = identity.lastIndexOf(':');
        int first = identity.lastIndexOf(':', second - 1);
        if (first < 0) {
            throw new AssertionError("not a row identity: " + identity);
        }
        return pack(
                identity.substring(0, first),
                Long.parseLong(identity.substring(first + 1, second)),
                Long.parseLong(identity.substring(second + 1)));
    }

    long pack(String partition, long block, long offset) {
        if (block < 0 || block >= BLOCK_LIMIT || offset < 0 || offset >= OFFSET_LIMIT) {
            throw new AssertionError(
                    "identity out of the packed range: " + partition + ":" + block + ":" + offset);
        }
        long index = partitionIndex.computeIfAbsent(partition, this::newPartition);
        return (index << (BLOCK_BITS + OFFSET_BITS)) | (block << OFFSET_BITS) | offset;
    }

    private int newPartition(String partition) {
        if (partitions.size() == PARTITION_LIMIT) {
            throw new AssertionError("more than " + PARTITION_LIMIT + " partitions");
        }
        partitions.add(partition);
        return partitions.size() - 1;
    }

    String unpack(long packed) {
        int index = (int) (packed >>> (BLOCK_BITS + OFFSET_BITS));
        long block = (packed >>> OFFSET_BITS) & (BLOCK_LIMIT - 1);
        long offset = packed & (OFFSET_LIMIT - 1);
        return partitions.get(index) + ":" + block + ":" + offset;
    }

    /** Every row of the table, packed and sorted, streamed so the table never sits in memory. */
    long[] table(ClickHouseConnection clickhouse, String table) {
        LongList rows = new LongList();
        clickhouse.stream(
                TABLE_IDENTITIES + table,
                Map.of(),
                Map.of(),
                reader -> {
                    while (reader.hasNext()) {
                        reader.next();
                        rows.add(
                                pack(
                                        reader.getString("p"),
                                        reader.getLong("b"),
                                        reader.getLong("o")));
                    }
                    return null;
                });
        long[] sorted = rows.toArray();
        Arrays.sort(sorted);
        return sorted;
    }

    /** The topic's identities, each as often as it was committed, against the table's. */
    Result compare(long[] tableSorted, long[] topic) {
        long[] sent = topic.clone();
        Arrays.sort(sent);
        Counts missing = new Counts();
        Counts duplicated = new Counts();
        Counts extra = new Counts();
        int t = 0;
        int s = 0;
        while (t < tableSorted.length || s < sent.length) {
            if (s == sent.length || (t < tableSorted.length && tableSorted[t] < sent[s])) {
                missing.add(tableSorted[t++]);
                continue;
            }
            long id = sent[s];
            int copies = 0;
            while (s < sent.length && sent[s] == id) {
                copies++;
                s++;
            }
            if (copies > 1) {
                duplicated.add(id);
            }
            if (t < tableSorted.length && tableSorted[t] == id) {
                t++;
            } else {
                extra.add(id);
            }
        }
        return new Result(this, sent.length, missing, duplicated, extra);
    }

    /** How many identities fell in one bucket, with the first few as examples. */
    static final class Counts {
        private long count;
        private final List<Long> samples = new ArrayList<>();

        void add(long id) {
            count++;
            if (samples.size() < SAMPLES) {
                samples.add(id);
            }
        }

        long count() {
            return count;
        }
    }

    /** What a topic holds against its table, in counts. */
    static final class Result {
        private final PackedRowIdentities codec;
        final long records;
        final Counts missing;
        final Counts duplicated;
        final Counts extra;

        Result(
                PackedRowIdentities codec,
                long records,
                Counts missing,
                Counts duplicated,
                Counts extra) {
            this.codec = codec;
            this.records = records;
            this.missing = missing;
            this.duplicated = duplicated;
            this.extra = extra;
        }

        boolean exact() {
            return missing.count == 0 && duplicated.count == 0 && extra.count == 0;
        }

        @Override
        public String toString() {
            return records
                    + " records; missing "
                    + describe(missing)
                    + ", duplicated "
                    + describe(duplicated)
                    + ", extra "
                    + describe(extra);
        }

        private String describe(Counts counts) {
            StringBuilder text = new StringBuilder(Long.toString(counts.count));
            if (!counts.samples.isEmpty()) {
                text.append(" e.g.");
                counts.samples.forEach(id -> text.append(' ').append(codec.unpack(id)));
            }
            return text.toString();
        }
    }

    /** A growable {@code long[]}: no boxing for tens of millions of identities. */
    static final class LongList {
        private long[] values = new long[1 << 16];
        private int size;

        void add(long value) {
            if (size == values.length) {
                values = Arrays.copyOf(values, values.length * 2);
            }
            values[size++] = value;
        }

        int size() {
            return size;
        }

        long[] toArray() {
            return Arrays.copyOf(values, size);
        }
    }
}
