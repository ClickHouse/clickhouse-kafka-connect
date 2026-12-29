package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.client.api.ConnectionInitiationException;
import com.clickhouse.client.api.DataTransferException;
import com.clickhouse.client.api.ServerException;
import java.io.EOFException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Decides whether a ClickHouse failure is temporary, so the task retries it instead of failing:
 * network trouble, an unreachable replica, an overloaded server or proxy. Query and data errors are
 * not, and neither are TLS problems (the client reports those as TransportException).
 */
final class TransientErrors {

    // The sink's retriable codes, without the ones that only apply to inserts. The client's own
    // retryable flag is honoured as well; it may add a few insert codes, harmless for reads.
    private static final Set<Integer> RETRIABLE_CODES =
            Set.of(
                    3, // UNEXPECTED_END_OF_FILE
                    159, // TIMEOUT_EXCEEDED
                    202, // TOO_MANY_SIMULTANEOUS_QUERIES
                    203, // NO_FREE_CONNECTION
                    209, // SOCKET_TIMEOUT
                    210, // NETWORK_ERROR
                    279, // ALL_CONNECTION_TRIES_FAILED
                    425, // SYSTEM_ERROR
                    999 // KEEPER_EXCEPTION
                    );

    private static final Set<Integer> GATEWAY_STATUSES = Set.of(502, 503, 504);

    // Retried on its own short budget (ReadRetries), not for the whole transient timeout: a unit
    // too large for the server's memory limit would otherwise never finish.
    static final int MEMORY_LIMIT_EXCEEDED = 241;

    private TransientErrors() {}

    /**
     * @param stops failures that are never retried, whatever they wrap (the task's stop exceptions,
     *     passed in by the caller)
     */
    static boolean isTransient(Throwable failure, Class<? extends Throwable> stops) {
        Map<Throwable, Boolean> seen = new IdentityHashMap<>();
        for (Throwable t = failure; t != null && seen.put(t, true) == null; t = t.getCause()) {
            if (stops.isInstance(t)) {
                return false; // a stop is final, even when a network failure caused it
            }
            if (t instanceof ServerException) {
                ServerException e = (ServerException) t;
                if (e.getCode() == MEMORY_LIMIT_EXCEEDED) {
                    return false; // before isRetryable(): the client counts 241 as retryable
                }
                // code 0: the HTTP response had no ClickHouse error, e.g. from a proxy
                boolean gateway =
                        e.getCode() == 0 && GATEWAY_STATUSES.contains(e.getTransportProtocolCode());
                return gateway || e.isRetryable() || RETRIABLE_CODES.contains(e.getCode());
            }
            if (t instanceof ConnectionInitiationException
                    || t instanceof DataTransferException
                    || t instanceof SocketException
                    || t instanceof SocketTimeoutException
                    || t instanceof UnknownHostException
                    || t instanceof EOFException) {
                return true;
            }
        }
        return false;
    }

    /** Whether the failure is the server's memory limit, and not inside a stop. */
    static boolean isMemoryLimit(Throwable failure, Class<? extends Throwable> stops) {
        Map<Throwable, Boolean> seen = new IdentityHashMap<>();
        for (Throwable t = failure; t != null && seen.put(t, true) == null; t = t.getCause()) {
            if (stops.isInstance(t)) {
                return false;
            }
            if (t instanceof ServerException) {
                return ((ServerException) t).getCode() == MEMORY_LIMIT_EXCEEDED;
            }
        }
        return false;
    }
}
