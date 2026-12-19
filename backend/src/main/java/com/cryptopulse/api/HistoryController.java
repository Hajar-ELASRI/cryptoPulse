package com.cryptopulse.api;

import io.swagger.v3.oas.annotations.Operation;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import static com.cryptopulse.api.HistoryRepository.Interval;

@RestController
@RequestMapping("/api/history")
class HistoryController {
    private final HistoryRepository history;

    HistoryController(HistoryRepository history) {
        this.history = history;
    }

    @GetMapping("/candles")
    @Operation(summary = "HBase candles by UTC period start, oldest first")
    List<HistoryRepository.Candle> candles(@RequestParam String symbol, @RequestParam String interval,
            @RequestParam String from, @RequestParam String to) {
        MarketFilter range = range(symbol, from, to, 1);
        return history.candles(range.symbol(), Interval.parse(interval), range.from(), range.to());
    }

    @GetMapping("/trades")
    @Operation(summary = "HBase trades by UTC event time, oldest first, up to 500")
    List<HistoryRepository.Trade> trades(@RequestParam String symbol, @RequestParam String from,
            @RequestParam String to, @RequestParam(defaultValue = "50") int limit) {
        MarketFilter range = range(symbol, from, to, limit);
        return history.trades(range.symbol(), range.from(), range.to(), range.limit());
    }

    private static MarketFilter range(String symbol, String from, String to, int limit) {
        return MarketFilter.parse(symbol, from, to, 0, limit, null, null, null, null, true);
    }
}
