package com.clickhouse.kafka.connect.source.model;

import java.util.Optional;

/**
 * One named check. Its id is stable: it appears in the rules page, in logs and in tests. The stage
 * list a rule belongs to decides which stop a failed check raises.
 *
 * @param <T> what the rule checks
 */
public interface Rule<T> {

    String id();

    /** Empty when {@code subject} passes; otherwise one sentence that names the fix. */
    Optional<String> check(T subject);
}
