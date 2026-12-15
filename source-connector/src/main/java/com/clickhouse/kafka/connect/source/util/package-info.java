/**
 * Cross-cutting helpers that no single feature package owns, such as which ClickHouse failures are
 * temporary and how they are retried. Nothing here knows about the connector's own model, and this
 * package depends on no other package of the connector.
 */
package com.clickhouse.kafka.connect.source.util;
