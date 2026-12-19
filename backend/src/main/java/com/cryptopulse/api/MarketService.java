package com.cryptopulse.api;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.apache.hadoop.hbase.client.Result;
import org.springframework.stereotype.Service;

import static com.cryptopulse.api.ApiModels.*;
import static com.cryptopulse.api.HistoryRepository.value;
import static com.cryptopulse.api.MarketRepository.key;

@Service
class MarketService {
    private final MarketRepository repository;

    MarketService(MarketRepository repository) { this.repository = repository; }

    List<Indicator> indicators(MarketFilter f) {
        return repository.market("indicators", f).stream().map(row -> {
            String[] parts = key(row).split("#");
            Instant start = LocalDateTime.parse(parts[2], MarketRepository.MINUTE).toInstant(ZoneOffset.UTC);
            return new Indicator(parts[1], parts[0], mode(parts[0]), start, start.plusSeconds(60),
                    count(row, "i", "trade_count"), value(row, "i", "base_volume"), value(row, "i", "quote_volume"),
                    value(row, "i", "min_price"), value(row, "i", "max_price"), value(row, "i", "avg_price"),
                    value(row, "i", "open_price"), value(row, "i", "close_price"), value(row, "i", "change_pct"),
                    time(row, "i", "prev_window_start"), time(row, "i", "updated_at"));
        }).toList();
    }

    List<Alert> alerts(MarketFilter f) {
        return repository.market("alerts", f).stream().map(row -> {
            String[] parts = key(row).split("#", 4);
            return new Alert(parts[1], parts[0], mode(parts[0]), value(row, "a", "type"), value(row, "a", "severity"),
                    time(row, "a", "event_time"), time(row, "a", "window_start"), value(row, "a", "observed_value"),
                    value(row, "a", "threshold"), value(row, "a", "baseline"), value(row, "a", "unit"),
                    value(row, "a", "reason"), value(row, "a", "ref_event_id"), time(row, "a", "created_at"));
        }).toList();
    }

    List<Sentiment> sentiment(MarketFilter f) {
        var index = repository.news(f);
        var ids = index.stream().map(row -> key(row).split("#", 3)[2]).toList();
        // Table.get(List) preserves request order, including empty results for missing articles.
        Result[] articles = repository.articles(ids);
        var result = new ArrayList<Sentiment>();
        for (int j = 0; j < articles.length; j++) {
            Result row = articles[j];
            Result ref = index.get(j);
            Instant eventTime = time(row, "c", "event_time");
            if (eventTime == null) eventTime = Instant.ofEpochMilli(number(key(ref).split("#", 3)[1]));
            result.add(new Sentiment(value(row, "s", "event_id"), ids.get(j), value(row, "c", "topic"),
                    value(row, "c", "source"), value(row, "c", "title"), value(row, "c", "url"),
                    list(row, "s", "symbols"), list(row, "s", "trade_symbols"), value(ref, "n", "label"),
                    value(ref, "n", "score"), value(row, "s", "model"), eventTime,
                    time(row, "s", "processed_at"), time(row, "s", "stored_at")));
        }
        return result;
    }

    List<Run> runs(int page, int limit) {
        return repository.runs().stream().filter(row -> !"live".equals(key(row)))
                .map(row -> new Run(key(row), list(row, "r", "symbols").stream().sorted().toList(),
                        time(row, "r", "data_start"), time(row, "r", "data_end"),
                        count(row, "r", "indicator_count"), count(row, "r", "alert_count"), value(row, "r", "status")))
                .sorted(Comparator.comparing(Run::start, Comparator.nullsLast(Comparator.reverseOrder()))
                        .thenComparing(Run::runId))
                .skip((long) page * limit).limit(limit).toList();
    }

    private static String mode(String run) { return "live".equals(run) ? "live" : "replay"; }

    private static Instant time(Result row, String family, String column) {
        String raw = value(row, family, column);
        return raw == null ? null : Instant.parse(raw);
    }

    private static List<String> list(Result row, String family, String column) {
        String raw = value(row, family, column);
        return raw == null ? List.of() : List.of(raw.split(","));
    }

    private static long count(Result row, String family, String column) {
        String raw = value(row, family, column);
        if (raw == null && family.equals("r")) return 0;
        return number(raw);
    }

    private static long number(String raw) {
        try { return Long.parseLong(raw); }
        catch (NumberFormatException e) { throw new IllegalStateException("Invalid HBase integer", e); }
    }
}

