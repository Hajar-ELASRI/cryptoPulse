package com.cryptopulse.api;

import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class MarketRepositoryTest {
    @Test void reversedScanExcludesUpperMinuteAndIncludesLower() {
        var f = MarketFilter.parse(null, "2026-07-01T00:00:00Z", "2026-07-01T01:00:00Z",
                19, 500, null, null, null, "replay-btc", false);
        var scan = MarketRepository.range("replay-btc#BTCUSDT#", true, f);
        assertEquals("replay-btc#BTCUSDT#202607010100", Bytes.toString(scan.getStartRow()));
        assertEquals("replay-btc#BTCUSDT#202607010000", Bytes.toString(scan.getStopRow()));
        assertFalse(scan.includeStartRow());
        assertTrue(scan.includeStopRow());
        assertTrue(scan.isReversed());
        assertEquals(10000, scan.getLimit());
    }

    @Test void roundsSubMillisecondBoundsUpAndAvoidsEmptyMinuteScan() {
        var f = MarketFilter.parse(null, "1970-01-01T00:00:00.000001Z", "1970-01-01T00:00:00.002Z",
                0, 10, null, null, null, null, false);
        var scan = MarketRepository.range("ALL#", false, f);
        assertEquals("ALL#0000000000002#", Bytes.toString(scan.getStartRow()));
        assertEquals("ALL#0000000000001#", Bytes.toString(scan.getStopRow()));
        assertNull(MarketRepository.range("live#BTCUSDT#", true, f));
    }
}

