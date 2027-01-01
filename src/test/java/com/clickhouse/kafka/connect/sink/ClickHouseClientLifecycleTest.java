package com.clickhouse.kafka.connect.sink;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.clickhouse.kafka.connect.sink.db.ClickHouseWriter;
import com.clickhouse.kafka.connect.sink.db.DBWriter;
import com.clickhouse.kafka.connect.sink.db.helper.ClickHouseHelperClient;
import com.clickhouse.kafka.connect.sink.db.mapping.Table;
import com.clickhouse.kafka.connect.util.jmx.SinkTaskStatistics;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.management.JMException;
import javax.management.ObjectName;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

class ClickHouseClientLifecycleTest {

  private static final String SUPPORTED_VERSION = "25.3.1.1";

  private final List<ClickHouseHelperClient> clients = new ArrayList<>();
  private boolean pingResult = true;
  private String serverVersion = SUPPORTED_VERSION;
  private List<Table> tables = List.of(new Table("default", "events", false, List.of(), 0));
  private MockedConstruction<ClickHouseHelperClient.ClickHouseClientBuilder> builders;

  @BeforeEach
  void replaceClients() {
    builders =
        mockConstruction(
            ClickHouseHelperClient.ClickHouseClientBuilder.class,
            (builder, context) -> when(builder.build()).thenAnswer(invocation -> newClient()));
  }

  @AfterEach
  void restoreClients() {
    builders.close();
  }

  private ClickHouseHelperClient newClient() {
    ClickHouseHelperClient client = mock(ClickHouseHelperClient.class);
    when(client.isUseClientV2()).thenReturn(true);
    when(client.ping()).thenReturn(pingResult);
    when(client.version()).thenReturn(serverVersion);
    when(client.extractTablesMapping(any(), any())).thenReturn(tables);
    clients.add(client);
    return client;
  }

  private static ClickHouseSinkConfig config(boolean exactlyOnce) {
    return new ClickHouseSinkConfig(
        Map.of(
            ClickHouseSinkConfig.HOSTNAME,
            "localhost",
            ClickHouseSinkConfig.EXACTLY_ONCE,
            String.valueOf(exactlyOnce)));
  }

  @Test
  void writerKeepsClientOpenUntilStop() {
    ClickHouseWriter writer = new ClickHouseWriter(new SinkTaskStatistics(0));

    assertTrue(writer.start(config(false)));
    assertEquals(1, clients.size());
    verify(clients.get(0), never()).close();

    writer.stop();
    verify(clients.get(0)).close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void taskClosesClientsWhenPingFails(boolean exactlyOnce) {
    pingResult = false;
    assertFailedStartClosesClients(exactlyOnce);
  }

  @ParameterizedTest
  @ValueSource(strings = {"22.8.1.1", "23", "not.a.version"})
  void taskClosesClientsWhenServerVersionIsNotUsable(String version) {
    serverVersion = version;
    assertFailedStartClosesClients(true);
  }

  @Test
  void taskClosesClientsWhenNoTablesAreFound() {
    tables = List.of();
    assertFailedStartClosesClients(true);
  }

  @Test
  void taskClosesClientsWhenTableLookupThrows() {
    tables = null;
    assertFailedStartClosesClients(true);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void stoppedTaskLeavesNoClientOpen(boolean exactlyOnce) {
    ProxySinkTask task = new ProxySinkTask(config(exactlyOnce), null);
    task.start();
    assertEquals(exactlyOnce ? 2 : 1, clients.size());

    task.stop();
    clients.forEach(client -> verify(client).close());
  }

  @Test
  void stopReleasesEverythingWhenWriterFailsToClose() throws JMException {
    DBWriter writer = mock(DBWriter.class);
    when(writer.start(any())).thenReturn(true);
    RuntimeException writerError = new IllegalStateException("writer close failed");
    doThrow(writerError).when(writer).stop();
    ProxySinkTask task = new ProxySinkTask(config(true), null, writer);
    task.start();
    assertTrue(isMBeanRegistered(task));
    RuntimeException stateError = new IllegalStateException("state close failed");
    doThrow(stateError).when(clients.get(0)).close();

    assertSame(writerError, assertThrows(RuntimeException.class, task::stop));
    assertArrayEquals(new Throwable[] {stateError}, writerError.getSuppressed());
    verify(clients.get(0)).close();
    assertFalse(isMBeanRegistered(task));
  }

  @Test
  void failedStartKeepsOriginalErrorWhenWriterFailsToClose() throws JMException {
    DBWriter writer = mock(DBWriter.class);
    RuntimeException startError = new RuntimeException("start failed");
    when(writer.start(any())).thenThrow(startError);
    RuntimeException writerError = new IllegalStateException("writer close failed");
    doThrow(writerError).when(writer).stop();
    ProxySinkTask task = new ProxySinkTask(config(true), null, writer);

    assertSame(startError, assertThrows(RuntimeException.class, task::start));
    assertArrayEquals(new Throwable[] {writerError}, startError.getSuppressed());
    verify(clients.get(0)).close();
    assertFalse(isMBeanRegistered(task));
  }

  private static boolean isMBeanRegistered(ProxySinkTask task) throws JMException {
    return ManagementFactory.getPlatformMBeanServer()
        .isRegistered(new ObjectName(SinkTaskStatistics.getMBeanName(task.getId())));
  }

  private void assertFailedStartClosesClients(boolean exactlyOnce) {
    ProxySinkTask task = new ProxySinkTask(config(exactlyOnce), null);

    assertThrows(RuntimeException.class, task::start);
    // Kafka Connect still calls stop() on a task whose start() failed
    task.stop();
    assertEquals(exactlyOnce ? 2 : 1, clients.size());
    clients.forEach(client -> verify(client).close());
  }
}
