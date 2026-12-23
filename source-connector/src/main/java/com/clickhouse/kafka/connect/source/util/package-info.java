/**
 * Cross-cutting helpers that no single feature package owns: waiting between two tries, and the
 * pool of reader threads. Nothing here knows about the connector's own model, and this package
 * depends on no other package of the connector, and on no library besides the JDK.
 */
package com.clickhouse.kafka.connect.source.util;
