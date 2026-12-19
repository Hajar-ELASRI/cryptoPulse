package com.cryptopulse.api;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Map;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(HistoryController.class)
@Import({HistoryRepository.class, WebConfiguration.class})
class HistoryApiTest {
    private static final String PERIOD = "symbol=BTCUSDT&from=2026-07-01T13:00:00Z&to=2026-07-01T14:00:00Z";

    @Autowired MockMvc mvc;
    @MockitoBean Connection connection;

    @Test void hourlyCandlesMatchDashboardContractAndScanBounds() throws Exception {
        Table table = scan("candles", row("BTCUSDT#1h#2026070113", Map.of(
                "p:open", "67010.20", "p:close", "67288.40", "v:base", "6123.418200",
                "v:quote", "411235610.55", "v:trades", "104233", "a:large_trade", "2")));

        mvc.perform(get("/api/history/candles?" + PERIOD + "&interval=1h")
                        .header("Origin", "http://localhost:5173"))
                .andExpect(status().isOk())
                .andExpect(header().string("Access-Control-Allow-Origin", "http://localhost:5173"))
                .andExpect(jsonPath("$[0].row_key").value("BTCUSDT#1h#2026070113"))
                .andExpect(jsonPath("$[0].symbol").value("BTCUSDT"))
                .andExpect(jsonPath("$[0].interval").value("1h"))
                .andExpect(jsonPath("$[0].period_start").value("2026-07-01T13:00:00Z"))
                .andExpect(jsonPath("$[0].period_end").value("2026-07-01T14:00:00Z"))
                .andExpect(jsonPath("$[0].open").value("67010.20"))
                .andExpect(jsonPath("$[0].base_volume").value("6123.418200"))
                .andExpect(jsonPath("$[0].quote_volume").value("411235610.55"))
                .andExpect(jsonPath("$[0].trade_count").value(104233))
                .andExpect(jsonPath("$[0].alerts.large_trade").value(2))
                .andExpect(jsonPath("$[0].alerts.volume_spike").value(0));

        Scan scan = captured(table);
        assertEquals("BTCUSDT#1h#2026070113", Bytes.toString(scan.getStartRow()));
        assertEquals("BTCUSDT#1h#2026070114", Bytes.toString(scan.getStopRow()));
        assertTrue(scan.includeStartRow());
        assertFalse(scan.includeStopRow());
    }

    @Test void dailyCandlesUseUtcAndIncludePartialRowsFromMapReduce() throws Exception {
        Table table = scan("candles", row("ETHUSDT#1d#20260702", Map.of("v:quote", "0.30", "v:trades", "2")));
        mvc.perform(get("/api/history/candles?symbol=ethusdt&interval=1d"
                        + "&from=2026-07-01T00:00:00.001Z&to=2026-07-02T12:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].period_start").value("2026-07-02T00:00:00Z"))
                .andExpect(jsonPath("$[0].period_end").value("2026-07-03T00:00:00Z"))
                .andExpect(jsonPath("$[0].quote_volume").value("0.30"))
                .andExpect(jsonPath("$[0].open").isEmpty());
        Scan scan = captured(table);
        assertEquals("ETHUSDT#1d#20260702", Bytes.toString(scan.getStartRow()));
        assertEquals("ETHUSDT#1d#20260703", Bytes.toString(scan.getStopRow()));
    }

    @Test void tradesUsePaddedBoundsAndExposeExactDecimalsAndNumericTradeId() throws Exception {
        Table table = scan("trades", row("BTCUSDT#1782910800064#003651234567", Map.of(
                "t:event_id", "binance:BTCUSDT:3651234567", "t:price", "67012.40",
                "t:quantity", "0.00976", "t:quote_volume", "654.04", "t:is_buyer_maker", "false")));
        mvc.perform(get("/api/history/trades?" + PERIOD + "&limit=1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].event_id").value("binance:BTCUSDT:3651234567"))
                .andExpect(jsonPath("$[0].trade_id").value(3651234567L))
                .andExpect(jsonPath("$[0].trade_time").value("2026-07-01T13:00:00.064Z"))
                .andExpect(jsonPath("$[0].price").value("67012.40"))
                .andExpect(jsonPath("$[0].quantity").value("0.00976"))
                .andExpect(jsonPath("$[0].quote_volume").value("654.04"))
                .andExpect(jsonPath("$[0].is_buyer_maker").value(false));
        Scan scan = captured(table);
        assertEquals("BTCUSDT#1782910800000#", Bytes.toString(scan.getStartRow()));
        assertEquals("BTCUSDT#1782914400000#", Bytes.toString(scan.getStopRow()));
        assertEquals(1, scan.getLimit());
        var filter = (org.apache.hadoop.hbase.filter.SingleColumnValueFilter) scan.getFilter();
        assertEquals(org.apache.hadoop.hbase.CompareOperator.NOT_EQUAL, filter.getCompareOperator());
        assertEquals("demo-burst", Bytes.toString(filter.getComparator().getValue()));
    }

    @Test void emptyScansReturnArraysAndUseDefaultTradeLimit() throws Exception {
        Table table = scan("trades");
        mvc.perform(get("/api/history/trades?" + PERIOD)).andExpect(status().isOk()).andExpect(content().json("[]"));
        assertEquals(50, captured(table).getLimit());
        scan("candles");
        mvc.perform(get("/api/history/candles?" + PERIOD + "&interval=1h"))
                .andExpect(status().isOk()).andExpect(content().json("[]"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"candles?" + PERIOD + "&interval=5m", "trades?" + PERIOD + "&limit=501",
            "trades?" + PERIOD + "&limit=0", "trades?symbol=BTCUSDT&from=invalid&to=2026-07-01T14:00:00Z",
            "trades?symbol=BTCUSDT&from=2026-07-02T00:00:00Z&to=2026-07-01T00:00:00Z", "candles?interval=1d"})
    void rejectsInvalidParametersBeforeConnecting(String request) throws Exception {
        mvc.perform(get("/api/history/" + request)).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_ARGUMENT"));
        verifyNoInteractions(connection);
    }

    @Test void reportsUnavailableOnAReadFailureAndClosesScannerAndTable() throws Exception {
        Table table = mock(Table.class);
        ResultScanner scanner = mock(ResultScanner.class);
        when(connection.getTable(TableName.valueOf("trades"))).thenReturn(table);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);
        when(scanner.next()).thenThrow(new IOException("Private HBase host"));

        mvc.perform(get("/api/history/trades?" + PERIOD)).andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("DATA_UNAVAILABLE"))
                .andExpect(jsonPath("$.message").value("Historical data is temporarily unavailable"));
        verify(scanner).close();
        verify(table).close();
    }

    @Test void healthTracksTableAvailabilityAndReadFailures() throws Exception {
        HistoryRepository history = mock(HistoryRepository.class);
        var indicator = new HistoryConfiguration().hbaseHealthIndicator(history);
        when(history.tablesAvailable()).thenReturn(true, false).thenThrow(new IOException("HBase unavailable"));

        assertEquals(Status.UP, indicator.health().getStatus());
        assertEquals(Status.DOWN, indicator.health().getStatus());
        assertEquals(Status.DOWN, indicator.health().getStatus());
    }

    private Table scan(String tableName, Result... rows) throws IOException {
        Table table = mock(Table.class);
        ResultScanner scanner = mock(ResultScanner.class);
        when(connection.getTable(TableName.valueOf(tableName))).thenReturn(table);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);
        var next = when(scanner.next());
        for (Result row : rows) next = next.thenReturn(row);
        next.thenReturn(null);
        return table;
    }

    static Result row(String rowKey, Map<String, String> columns) {
        var cells = new ArrayList<Cell>();
        columns.forEach((key, value) -> {
            String[] address = key.split(":");
            cells.add(new KeyValue(Bytes.toBytes(rowKey), Bytes.toBytes(address[0]), Bytes.toBytes(address[1]), Bytes.toBytes(value)));
        });
        cells.sort(CellComparator.getInstance());
        return Result.create(cells);
    }

    private static Scan captured(Table table) throws IOException {
        var scan = ArgumentCaptor.forClass(Scan.class);
        verify(table).getScanner(scan.capture());
        return scan.getValue();
    }
}
