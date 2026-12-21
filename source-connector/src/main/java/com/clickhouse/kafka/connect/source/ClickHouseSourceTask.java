package com.clickhouse.kafka.connect.source;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.TaskFactory;
import com.clickhouse.kafka.connect.source.connect.TaskLoop;
import com.clickhouse.kafka.connect.source.connect.TaskParts;
import com.clickhouse.kafka.connect.source.connect.planning.TaskConfigs;
import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.metrics.SourceMetrics;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.source.TransactionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Reads the units of work assigned to it and sends their rows. */
public final class ClickHouseSourceTask extends SourceTask {

    private static final Logger LOG = LoggerFactory.getLogger(ClickHouseSourceTask.class);

    // Connect puts the connector's name in its config, and the config in every task's
    static final String CONNECTOR_NAME = "name";

    private SourceMetrics metrics;
    private TaskParts parts;
    private volatile TaskLoop loop;

    @Override
    public String version() {
        return Version.ARTIFACT_VERSION;
    }

    /**
     * @throws com.clickhouse.kafka.connect.source.error.IneligibleTableException if the worker
     *     doesn't run exactly-once, or the table can't be read exactly once
     */
    @Override
    public void start(Map<String, String> props) {
        SourceConfig config = new SourceConfig(props);
        TransactionContext transactions = context.transactionContext();
        if (transactions == null) {
            throw new IneligibleTableException(
                    "the worker must run with exactly.once.source.support=enabled and this"
                            + " connector with transaction.boundary=connector");
        }
        metrics =
                SourceMetrics.register(
                        props.getOrDefault(CONNECTOR_NAME, config.table()),
                        Integer.parseInt(props.getOrDefault(TaskConfigs.TASK_ID, "0")),
                        System::currentTimeMillis);
        try {
            parts = TaskFactory.create(config, metrics);
            loop = TaskFactory.loop(config, props, parts, context, transactions, metrics);
        } catch (RuntimeException e) {
            stop();
            throw e;
        }
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        return loop.poll();
    }

    // no metadata: a transform dropped the record, so its row would never arrive
    @Override
    public void commitRecord(SourceRecord record, RecordMetadata metadata) {
        if (metadata == null) {
            loop.dropped(record);
        }
    }

    // the reads in flight are cancelled before their connection closes
    @Override
    public void stop() {
        if (loop != null) {
            loop.stop();
        }
        if (parts != null) {
            try {
                parts.close();
            } catch (RuntimeException e) {
                LOG.warn("closing the ClickHouse connection failed", e);
            }
            parts = null;
        }
        if (metrics != null) {
            metrics.close();
            metrics = null;
        }
    }
}
