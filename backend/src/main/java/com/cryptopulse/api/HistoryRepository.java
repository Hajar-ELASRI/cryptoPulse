package com.cryptopulse.api;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Repository;

@Repository
class HistoryRepository {
    private static final TableName CANDLES = TableName.valueOf("candles");
    private static final TableName TRADES = TableName.valueOf("trades");
    private final ObjectProvider<Connection> connections;

    HistoryRepository(ObjectProvider<Connection> connections) {
        this.connections = connections;
    }

    List<Candle> candles(String symbol, Interval interval, Instant from, Instant to) {
        String prefix = symbol + "#" + interval.value + "#";
        String start = interval.bound(from);
        String stop = interval.bound(to);
        if (start.equals(stop)) return List.of();

        Scan scan = range(prefix + start, prefix + stop)
                .addFamily(Bytes.toBytes("p"))
                .addFamily(Bytes.toBytes("v"))
                .addFamily(Bytes.toBytes("a"));
        return read(CANDLES, scan, row -> {
            String key = Bytes.toString(row.getRow());
            Instant period = interval.period(key.substring(prefix.length()));
            return new Candle(key, symbol, interval.value, period, period.plus(1, interval.unit),
                    value(row, "p", "open"), value(row, "p", "high"), value(row, "p", "low"),
                    value(row, "p", "close"), value(row, "v", "base"), value(row, "v", "quote"),
                    count(row, "v", "trades"), new AlertCounts(countOrZero(row, "volume_spike"),
                            countOrZero(row, "price_move"), countOrZero(row, "large_trade")));
        });
    }

    List<Trade> trades(String symbol, Instant from, Instant to, int limit) {
        Scan scan = range(tradeBound(symbol, from), tradeBound(symbol, to))
                .addFamily(Bytes.toBytes("t"))
                .setFilter(new org.apache.hadoop.hbase.filter.SingleColumnValueFilter(
                        Bytes.toBytes("t"), Bytes.toBytes("source"),
                        org.apache.hadoop.hbase.CompareOperator.NOT_EQUAL, Bytes.toBytes("demo-burst")))
                .setLimit(limit);
        return read(TRADES, scan, row -> {
            String key = Bytes.toString(row.getRow());
            String[] parts = key.split("#");
            String buyerMaker = value(row, "t", "is_buyer_maker");
            return new Trade(key, value(row, "t", "event_id"), symbol, Long.parseLong(parts[2]),
                    Instant.ofEpochMilli(Long.parseLong(parts[1])), value(row, "t", "price"),
                    value(row, "t", "quantity"), value(row, "t", "quote_volume"),
                    buyerMaker == null ? null : Boolean.valueOf(buyerMaker));
        });
    }

    boolean tablesAvailable() throws IOException {
        try (Admin admin = connection().getAdmin()) {
            for (String name : List.of("candles", "trades", "indicators", "alerts", "news_by_symbol", "articles", "runs")) {
                if (!admin.isTableAvailable(TableName.valueOf(name))) return false;
            }
            return true;
        }
    }

    private Connection connection() {
        try {
            Connection connection = connections.getIfAvailable();
            if (connection != null) return connection;
        } catch (BeanCreationException e) {
            throw new Unavailable(e);
        }
        throw new Unavailable(null);
    }

    private <T> List<T> read(TableName name, Scan scan, Function<Result, T> decode) {
        try (Table table = connection().getTable(name); ResultScanner rows = table.getScanner(scan)) {
            List<T> results = new ArrayList<>();
            for (Result row = rows.next(); row != null; row = rows.next()) {
                try {
                    results.add(decode.apply(row));
                } catch (RuntimeException malformed) {
                    throw new IllegalStateException("Invalid history row", malformed);
                }
            }
            return results;
        } catch (IOException e) {
            throw new Unavailable(e);
        }
    }

    private static Scan range(String start, String stop) {
        return new Scan().withStartRow(Bytes.toBytes(start), true).withStopRow(Bytes.toBytes(stop), false);
    }

    private static String tradeBound(String symbol, Instant instant) {
        long millis = instant.truncatedTo(ChronoUnit.MILLIS).equals(instant)
                ? instant.toEpochMilli() : instant.toEpochMilli() + 1;
        return String.format(Locale.ROOT, "%s#%013d#", symbol, millis);
    }

    static String value(Result row, String family, String column) {
        byte[] bytes = row.getValue(Bytes.toBytes(family), Bytes.toBytes(column));
        return bytes == null || bytes.length == 0 ? null : Bytes.toString(bytes);
    }

    private static Long count(Result row, String family, String column) {
        String value = value(row, family, column);
        return value == null ? null : Long.valueOf(value);
    }

    private static long countOrZero(Result row, String column) {
        Long count = count(row, "a", column);
        return count == null ? 0 : count;
    }

    enum Interval {
        HOUR("1h", ChronoUnit.HOURS, "uuuuMMddHH"),
        DAY("1d", ChronoUnit.DAYS, "uuuuMMdd");

        private final String value;
        private final ChronoUnit unit;
        private final DateTimeFormatter formatter;

        Interval(String value, ChronoUnit unit, String pattern) {
            this.value = value;
            this.unit = unit;
            this.formatter = DateTimeFormatter.ofPattern(pattern, Locale.ROOT).withZone(ZoneOffset.UTC);
        }

        static Interval parse(String value) {
            return switch (value) {
                case "1h" -> HOUR;
                case "1d" -> DAY;
                default -> throw new IllegalArgumentException("interval must be 1h or 1d");
            };
        }

        String bound(Instant instant) {
            Instant floor = instant.truncatedTo(unit);
            return formatter.format(floor.equals(instant) ? floor : floor.plus(1, unit));
        }

        Instant period(String key) {
            return unit == ChronoUnit.DAYS ? LocalDate.parse(key, formatter).atStartOfDay().toInstant(ZoneOffset.UTC)
                    : LocalDateTime.parse(key, formatter).toInstant(ZoneOffset.UTC);
        }
    }

    record Candle(String rowKey, String symbol, String interval, Instant periodStart, Instant periodEnd,
            String open, String high, String low, String close, String baseVolume, String quoteVolume,
            Long tradeCount, AlertCounts alerts) {}

    record AlertCounts(long volumeSpike, long priceMove, long largeTrade) {}

    record Trade(String rowKey, String eventId, String symbol, long tradeId, Instant tradeTime,
            String price, String quantity, String quoteVolume, Boolean isBuyerMaker) {}

    static class Unavailable extends RuntimeException {
        Unavailable(Throwable cause) {
            super("Historical data is temporarily unavailable", cause);
        }
    }
}
