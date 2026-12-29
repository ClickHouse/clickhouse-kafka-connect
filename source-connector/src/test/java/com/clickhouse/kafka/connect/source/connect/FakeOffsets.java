package com.clickhouse.kafka.connect.source.connect;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/**
 * The committed offsets, as Connect's reader hands them out: {@code offsets()} returns an entry for
 * every key asked for, with a null value when nothing is committed under it (connect-runtime 3.9.1,
 * {@code OffsetStorageReaderImpl.offsets}).
 */
public final class FakeOffsets implements OffsetStorageReader {

    public final Map<Map<String, ?>, Map<String, Object>> committed = new HashMap<>();
    public int reads;
    public long keysAsked;

    public void commit(Map<String, ?> key, Map<String, Object> value) {
        committed.put(key, value);
    }

    @Override
    public <T> Map<String, Object> offset(Map<String, T> partition) {
        reads++;
        keysAsked++;
        return committed.get(partition);
    }

    @Override
    public <T> Map<Map<String, T>, Map<String, Object>> offsets(
            Collection<Map<String, T>> partitions) {
        reads++;
        keysAsked += partitions.size();
        Map<Map<String, T>, Map<String, Object>> found = new HashMap<>();
        for (Map<String, T> key : partitions) {
            found.put(key, committed.get(key));
        }
        return found;
    }
}
