package com.cryptopulse.api;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;

import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.filter.SingleColumnValueFilter;
import org.apache.hadoop.hbase.util.Bytes;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Repository;

@Repository
class MarketRepository {
    static final DateTimeFormatter MINUTE = DateTimeFormatter.ofPattern("uuuuMMddHHmm", Locale.ROOT)
            .withZone(ZoneOffset.UTC);
    private final ObjectProvider<Connection> connections;

    MarketRepository(ObjectProvider<Connection> connections) {
        this.connections = connections;
    }

    List<Result> market(String table, MarketFilter f) {
        boolean minutes = table.equals("indicators");
        var rows = new ArrayList<Result>();
        var symbols = f.symbol() == null ? MarketFilter.SYMBOLS : List.of(f.symbol());
        for (String symbol : symbols) {
            String prefix = f.runId() + "#" + symbol + "#";
            Scan scan = range(prefix, minutes, f);
            if (scan == null) continue;
            if (!minutes) {
                FilterList filters = new FilterList();
                if (f.type() != null) filters.addFilter(equal("a", "type", f.type()));
                if (f.severity() != null) filters.addFilter(equal("a", "severity", f.severity()));
                if (!filters.getFilters().isEmpty()) scan.setFilter(filters);
            }
            rows.addAll(scan(table, scan));
        }
        // Within a run the fixed-width time is the third key part. Tie-break by the full key.
        if (symbols.size() > 1) {
            Comparator<Result> order = Comparator.comparing((Result r) -> key(r).split("#", 4)[2])
                    .thenComparing(MarketRepository::key);
            rows.sort(f.ascending() ? order : order.reversed());
        }
        return page(rows, f);
    }

    List<Result> news(MarketFilter f) {
        String prefix = (f.symbol() == null ? "ALL" : f.symbol()) + "#";
        Scan scan = range(prefix, false, f);
        if (scan == null) return List.of();
        if (f.label() != null) scan.setFilter(equal("n", "label", f.label()));
        return page(scan("news_by_symbol", scan), f);
    }

    Result[] articles(List<String> ids) {
        if (ids.isEmpty()) return new Result[0];
        var gets = ids.stream().map(id -> new Get(Bytes.toBytes(id))).toList();
        try (var table = connections.getObject().getTable(TableName.valueOf("articles"))) {
            return table.get(gets);
        } catch (IOException | BeanCreationException e) {
            throw new Unavailable(e);
        }
    }

    List<Result> runs() {
        return scan("runs", new Scan().addFamily(Bytes.toBytes("r")));
    }

    private List<Result> scan(String name, Scan scan) {
        try (var table = connections.getObject().getTable(TableName.valueOf(name));
             var scanner = table.getScanner(scan)) {
            var rows = new ArrayList<Result>();
            for (Result row; (row = scanner.next()) != null;) rows.add(row);
            return rows;
        } catch (IOException | BeanCreationException e) {
            throw new Unavailable(e);
        }
    }

    static String key(Result row) {
        return Bytes.toString(row.getRow());
    }

    private static List<Result> page(List<Result> rows, MarketFilter f) {
        return rows.stream().skip((long) f.page() * f.limit()).limit(f.limit()).toList();
    }

    private static SingleColumnValueFilter equal(String family, String column, String value) {
        var filter = new SingleColumnValueFilter(Bytes.toBytes(family), Bytes.toBytes(column),
                CompareOperator.EQUAL, Bytes.toBytes(value));
        filter.setFilterIfMissing(true);
        return filter;
    }

    static Scan range(String prefix, boolean minutes, MarketFilter f) {
        String lower = f.from() == null ? prefix : prefix + bound(f.from(), minutes);
        // All prefixes end in '#'. Its successor '$' is the exclusive end of this prefix.
        String upper = f.to() == null ? prefix.substring(0, prefix.length() - 1) + "$" : prefix + bound(f.to(), minutes);
        if (lower.compareTo(upper) >= 0) return null;
        Scan scan = new Scan().setLimit((f.page() + 1) * f.limit());
        if (f.ascending()) return scan.withStartRow(Bytes.toBytes(lower), true).withStopRow(Bytes.toBytes(upper), false);
        return scan.setReversed(true).withStartRow(Bytes.toBytes(upper), false).withStopRow(Bytes.toBytes(lower), true);
    }

    private static String bound(Instant time, boolean minutes) {
        var unit = minutes ? ChronoUnit.MINUTES : ChronoUnit.MILLIS;
        Instant floor = time.truncatedTo(unit);
        Instant ceil = floor.equals(time) ? floor : floor.plus(1, unit);
        return minutes ? MINUTE.format(ceil) : String.format(Locale.ROOT, "%013d#", ceil.toEpochMilli());
    }

    static class Unavailable extends RuntimeException {
        Unavailable(Throwable cause) { super(cause); }
    }
}

