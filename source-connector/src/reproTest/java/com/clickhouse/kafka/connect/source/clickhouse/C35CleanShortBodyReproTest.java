package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.clickhouse.client.api.internal.CompressedBlockOutputStream;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.validation.Validated;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import net.jpountz.lz4.LZ4Factory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * C35: a unit read is accepted as complete when the HTTP body ends cleanly, so a body cut short
 * between rows and re-framed cleanly by an intermediary loses the rest of the unit's rows.
 *
 * <p>Scenario: a fake ClickHouse HTTP endpoint answers a fresh-part read of {@code 202610_9_9_0} (5
 * rows) with {@code X-ClickHouse-Summary: result_rows=6} (5 data rows and the part's marker) and a
 * {@code Content-Length}-framed, LZ4-compressed {@code RowBinaryWithNamesAndTypes} body. The
 * control read gets the whole body; the cut read gets the marker and the first 2 data rows only,
 * ending exactly on a row boundary, the way a close-delimited or re-framing proxy delivers it.
 *
 * <p>Fails until C35 is fixed.
 */
class C35CleanShortBodyReproTest {

    private static final String PARTITION = "202610";
    private static final String PART = "202610_9_9_0";
    private static final long BLOCK = 9;
    private static final int PART_ROWS = 5;
    private static final int ROWS_BEFORE_THE_CUT = 2;
    private static final String SETTING_QUERY = "system.settings";
    private static final String HEADER_SUMMARY = "X-ClickHouse-Summary";
    private static final String HEADER_FORMAT = "X-ClickHouse-Format";
    private static final String FORMAT = "RowBinaryWithNamesAndTypes";

    private static final ReadShape SHAPE =
            ReadShape.of(List.of(new Column("id", "UInt64", "", "", true)));
    private static final TableInfo TABLE = new TableInfo("MergeTree", "MergeTree", "id", "u");

    private HttpServer server;
    private final AtomicInteger dataRowsSent = new AtomicInteger(PART_ROWS);
    private ClickHouseConnection connection;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::answer);
        server.start();
        connection =
                ClickHouseConnection.open(
                        new SourceConfig(
                                props("http://localhost:" + server.getAddress().getPort())));
    }

    private static Map<String, String> props(String url) {
        return Map.of(
                "clickhouse.url", url, "clickhouse.database", "shop", "clickhouse.table", "events");
    }

    @AfterEach
    void stop() {
        connection.close();
        server.stop(0);
    }

    @Test
    void aCleanlyFramedBodyEndingBetweenRowsIsNotAcceptedAsACompleteRead() {
        ClickHouseUnitSource source =
                ClickHouseUnitSource.open(
                        connection,
                        new SourceConfig(props("http://localhost")),
                        SHAPE,
                        TABLE,
                        Validated.reads(Validators.builtIn(), TABLE.sortingKeyExpressions()));
        ReadUnit unit = ReadUnit.freshPart(PARTITION, PART, BLOCK);

        // control: the fake answers like ClickHouse, so the whole body reads as the whole part
        ReadResult whole = source.read(unit);
        assertEquals(PART_ROWS, whole.rows().size(), "control read of the whole body");
        assertTrue(whole.isComplete(), "control read of the whole body");

        dataRowsSent.set(ROWS_BEFORE_THE_CUT);
        ReadResult cut;
        try {
            cut = source.read(unit);
        } catch (RuntimeException expected) {
            return; // once fixed: the read fails, and the task reads the unit again
        }
        fail(
                "C35: a cleanly framed body cut between rows was accepted as a complete read: "
                        + cut.rows().size()
                        + " of "
                        + PART_ROWS
                        + " rows of "
                        + PART
                        + ", complete="
                        + cut.isComplete()
                        + ", while the server's summary said result_rows="
                        + (PART_ROWS + 1));
    }

    private void answer(HttpExchange exchange) throws IOException {
        String request =
                new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        String query = exchange.getRequestURI().getRawQuery();
        String sql = request + " " + (query == null ? "" : query);
        byte[] rowBinary;
        long resultRows;
        if (sql.contains(SETTING_QUERY)) {
            rowBinary = header(List.of("1"), List.of("UInt8"));
            resultRows = 0;
        } else {
            rowBinary = partRead(dataRowsSent.get());
            resultRows = PART_ROWS + 1;
        }
        byte[] body = compressed(rowBinary);
        exchange.getResponseHeaders().add(HEADER_FORMAT, FORMAT);
        exchange.getResponseHeaders()
                .add(
                        HEADER_SUMMARY,
                        "{\"read_rows\":\""
                                + resultRows
                                + "\",\"result_rows\":\""
                                + resultRows
                                + "\"}");
        exchange.sendResponseHeaders(200, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    // the marker row first, then the data rows; every row ends where the next begins
    private static byte[] partRead(int dataRows) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(
                header(
                        List.of("id", "__p", "__b", "__o", "__part", "__s"),
                        List.of("UInt64", "String", "UInt64", "UInt64", "String", "UInt8")));
        row(out, 0, 0, 0, 0);
        for (int offset = 0; offset < dataRows; offset++) {
            row(out, 100 + offset, BLOCK, offset, 1);
        }
        return out.toByteArray();
    }

    private static void row(ByteArrayOutputStream out, long id, long block, long offset, int data) {
        uint64(out, id);
        string(out, PARTITION);
        uint64(out, block);
        uint64(out, offset);
        string(out, PART);
        out.write(data);
    }

    private static byte[] header(List<String> names, List<String> types) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        varint(out, names.size());
        names.forEach(n -> string(out, n));
        types.forEach(t -> string(out, t));
        return out.toByteArray();
    }

    private static void uint64(ByteArrayOutputStream out, long value) {
        for (int i = 0; i < Long.BYTES; i++) {
            out.write((int) (value >>> (8 * i)) & 0xFF);
        }
    }

    private static void string(ByteArrayOutputStream out, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        varint(out, bytes.length);
        out.writeBytes(bytes);
    }

    private static void varint(ByteArrayOutputStream out, long value) {
        long v = value;
        while ((v & ~0x7FL) != 0) {
            out.write((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        out.write((int) v);
    }

    // ClickHouse's native block compression (compress=1), as the server sends it
    private static byte[] compressed(byte[] plain) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (OutputStream lz4 =
                new CompressedBlockOutputStream.LZ4OutputStream(
                        out,
                        LZ4Factory.fastestInstance().fastCompressor(),
                        CompressedBlockOutputStream.UNCOMPRESSED_BUFF_SIZE)) {
            lz4.write(plain);
        }
        return out.toByteArray();
    }
}
