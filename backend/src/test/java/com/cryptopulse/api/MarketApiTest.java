package com.cryptopulse.api;

import java.util.List;
import java.util.Map;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static com.cryptopulse.api.HistoryApiTest.row;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(MarketController.class)
@Import({MarketService.class, MarketRepository.class, WebConfiguration.class})
class MarketApiTest {
    @Autowired MockMvc mvc;
    @MockitoBean Connection connection;

    private Table table(String name, Result... rows) throws Exception {
        Table table = mock(Table.class);
        when(connection.getTable(TableName.valueOf(name))).thenReturn(table);
        when(table.getScanner(any(Scan.class))).thenAnswer(call -> {
            ResultScanner scanner = mock(ResultScanner.class);
            var next = when(scanner.next());
            for (Result row : rows) next = next.thenReturn(row);
            next.thenReturn(null);
            return scanner;
        });
        return table;
    }

    @ParameterizedTest
    @ValueSource(strings={"/api/live","/api/alerts","/api/sentiment","/api/replay/runs"})
    void emptyLists(String route) throws Exception {
        for (String name : List.of("indicators","alerts","news_by_symbol","runs")) table(name);
        mvc.perform(get(route)).andExpect(status().isOk()).andExpect(content().json("[]"));
        verify(connection, never()).getTable(TableName.valueOf("articles"));
    }

    @Test void livePreservesPrecisionAndNulls() throws Exception {
        table("indicators", row("live#BTCUSDT#202607012359", Map.of("i:trade_count","17",
                "i:close_price","67000.123456789123456789", "i:change_pct","", "i:prev_window_start","")));
        mvc.perform(get("/api/live")).andExpect(status().isOk())
                .andExpect(jsonPath("$[0].mode").value("live"))
                .andExpect(jsonPath("$[0].trade_count").value(17))
                .andExpect(jsonPath("$[0].close_price").value("67000.123456789123456789"))
                .andExpect(jsonPath("$[0].window_end").value("2026-07-02T00:00:00Z"))
                .andExpect(jsonPath("$[0].change_pct").isEmpty())
                .andExpect(jsonPath("$[0].prev_window_start").isEmpty());
    }

    @Test void analyticsUsesSelectedReplay() throws Exception {
        Table indicators = table("indicators", row("replay-x#ETHUSDT#202607010001", Map.of("i:trade_count","2")));
        mvc.perform(get("/api/analytics?symbol=ETHUSDT&run_id=replay-x&from=2026-07-01T00:00:01Z&to=2026-07-01T00:02:00Z"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.indicators[0].mode").value("replay"));
        verify(indicators).getScanner(argThat((Scan scan) -> !scan.isReversed()
                && Bytes.toString(scan.getStartRow()).equals("replay-x#ETHUSDT#202607010001")
                && Bytes.toString(scan.getStopRow()).equals("replay-x#ETHUSDT#202607010002")));
    }

    @ParameterizedTest @ValueSource(strings={"VOLUME_SPIKE","PRICE_MOVE","LARGE_TRADE"})
    void alertFieldsAndFilters(String type) throws Exception {
        Table alerts = table("alerts", row("live#BTCUSDT#1782910800064#" + type + "#000000000000",
                Map.of("a:type",type,"a:severity","critical","a:reason","Synthetic","a:baseline","",
                       "a:event_time","2026-07-01T13:00:00.064Z","a:observed_value","-1.2")));
        mvc.perform(get("/api/alerts?symbol=BTCUSDT&type="+type+"&severity=critical"))
                .andExpect(status().isOk()).andExpect(jsonPath("$[0].reason").value("Synthetic"))
                .andExpect(jsonPath("$[0].baseline").isEmpty()).andExpect(jsonPath("$[0].observed_value").value("-1.2"));
        verify(alerts).getScanner(argThat((Scan scan) -> scan.isReversed()
                && ((org.apache.hadoop.hbase.filter.FilterList) scan.getFilter()).getFilters().stream()
                .allMatch(filter -> ((org.apache.hadoop.hbase.filter.SingleColumnValueFilter) filter).getFilterIfMissing())));
    }

    @Test void sentimentUsesOneOrderedBatchAndHandlesMissingContent() throws Exception {
        Table index = table("news_by_symbol",
                row("ALL#1782910800064#rss:1", Map.of("n:label","positive","n:score","0.6")),
                row("ALL#1782910800000#reddit:2", Map.of("n:label","positive","n:score","0.2")));
        Table articles = table("articles");
        when(articles.get(anyList())).thenReturn(new Result[]{
            row("rss:1", Map.of("c:title","News","c:url","https://example.org","c:topic","crypto-news",
                    "s:trade_symbols","BTCUSDT,ETHUSDT","s:symbols","BTC,ETH","s:event_id","sentiment:rss:1")),
            Result.EMPTY_RESULT});
        mvc.perform(get("/api/sentiment?label=positive")).andExpect(status().isOk())
                .andExpect(jsonPath("$[0].title").value("News")).andExpect(jsonPath("$[0].url").value("https://example.org"))
                .andExpect(jsonPath("$[0].trade_symbols[1]").value("ETHUSDT"))
                .andExpect(jsonPath("$[1].source_event_id").value("reddit:2"))
                .andExpect(jsonPath("$[1].symbols").isEmpty()).andExpect(jsonPath("$[1].score").value("0.2"));
        verify(index).getScanner(argThat((Scan scan) -> Bytes.toString(scan.getStartRow()).equals("ALL$")
                && ((org.apache.hadoop.hbase.filter.SingleColumnValueFilter) scan.getFilter()).getFilterIfMissing()));
        verify(articles).get(argThat((List<Get> gets) -> gets.size()==2 && Bytes.toString(gets.get(1).getRow()).equals("reddit:2")));
    }

    @Test void runsExcludeLiveAndKeepUnfinishedJobs() throws Exception {
        table("runs", row("live", Map.of("r:threshold","2")),
                row("replay-a", Map.of("r:status","running","r:data_start","","r:symbols","")),
                row("replay-b", Map.of("r:status","complete","r:data_start","2026-07-01T00:00:00Z",
                        "r:indicator_count","42","r:alert_count","3","r:symbols","ETHUSDT,BTCUSDT")));
        mvc.perform(get("/api/replay/runs")).andExpect(status().isOk()).andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].indicator_count").value(42)).andExpect(jsonPath("$[0].symbols[0]").value("BTCUSDT"))
                .andExpect(jsonPath("$[1].status").value("running")).andExpect(jsonPath("$[1].start").isEmpty());
    }

    @Test void replayPagesBothSymbolsInChronologicalOrder() throws Exception {
        Table indicators = table("indicators");
        when(indicators.getScanner(any(Scan.class))).thenAnswer(call -> {
            Scan scan = call.getArgument(0);
            String prefix = Bytes.toString(scan.getStartRow());
            String minute = prefix.contains("BTC") ? "03" : "01";
            ResultScanner scanner = mock(ResultScanner.class);
            when(scanner.next()).thenReturn(row(prefix+"2026070100"+minute, Map.of("i:trade_count","1")), (Result)null);
            return scanner;
        });
        table("alerts");
        mvc.perform(get("/api/replay/replay-btc?page=1&limit=1")).andExpect(status().isOk())
                .andExpect(jsonPath("$.indicators[0].symbol").value("BTCUSDT"))
                .andExpect(jsonPath("$.indicators[0].run_id").value("replay-btc")).andExpect(jsonPath("$.alerts").isEmpty());
        verify(indicators,times(2)).getScanner(argThat((Scan scan) -> scan.getLimit()==2 && !scan.isReversed()));
    }

    @Test void malformedDataIsServerError() throws Exception {
        table("indicators", row("live#BTCUSDT#202607010000", Map.of("i:trade_count","invalid")));
        mvc.perform(get("/api/live")).andExpect(status().isInternalServerError());
    }
    @ParameterizedTest
    @ValueSource(strings={"/api/live?limit=0","/api/live?limit=501","/api/live?page=-1","/api/live?page=20",
        "/api/live?limit=abc","/api/live?symbol=XYZ","/api/alerts?from=yesterday",
        "/api/alerts?from=2026-10-16T00:00:00","/api/alerts?from=2026-10-17T00:00:00Z&to=2026-10-16T00:00:00Z",
        "/api/alerts?type=volume_spike","/api/alerts?severity=unknown","/api/sentiment?label=unknown",
        "/api/alerts?run_id=$ne","/api/analytics","/api/analytics?symbol=BTCUSDT",
        "/api/replay/live"})
    void invalidInputsNeverQueryHBase(String route) throws Exception {
        mvc.perform(get(route)).andExpect(status().isBadRequest()).andExpect(jsonPath("$.code").value("INVALID_ARGUMENT"));
        verifyNoInteractions(connection);
    }
    @Test void cors() throws Exception {
        mvc.perform(options("/api/live").header("Origin","http://localhost:5173").header("Access-Control-Request-Method","GET"))
            .andExpect(status().isOk()).andExpect(header().string("Access-Control-Allow-Origin","http://localhost:5173"));
        mvc.perform(options("/api/live").header("Origin","https://unknown.example").header("Access-Control-Request-Method","GET"))
            .andExpect(status().isForbidden());
    }
}

