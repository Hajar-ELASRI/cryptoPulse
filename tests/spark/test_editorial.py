"""News, social and sentiment shaping checks."""

import json
import unittest
from unittest import mock
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from types import SimpleNamespace

from cryptopulse_spark import editorial, hbase, hbase_sink
from tests.spark.fake_hbase import FakeConnection

KAFKA_TIME = datetime(2026, 10, 16, 9, 1, tzinfo=timezone.utc)

NEWS = {"event_id": "rss:abc", "source": "coindesk", "title": " Bitcoin rallies ", "summary": "s",
        "url": "https://x", "event_time": "2026-10-16T09:00:00Z", "published_at": "2026-10-16T09:00:00Z",
        "ingested_at": "2026-10-16T09:00:05Z"}
SOCIAL = {"event_id": "reddit:p1", "source": "reddit", "subreddit": "Bitcoin", "title": "moon?", "text": "",
          "url": "https://r", "score": 12, "num_comments": 3, "event_time": "2026-10-16T09:00:00Z",
          "ingested_at": "2026-10-16T09:00:05Z"}
SENTIMENT = {"event_id": "sentiment:rss:abc", "source_event_id": "rss:abc", "source_topic": "crypto-news",
             "source": "coindesk", "symbols": ["BTC", "ETH"], "label": "positive", "score": 0.62,
             "model": "VADER-3.3.2-en", "event_time": "2026-10-16T09:00:00Z", "processed_at": "2026-10-16T09:00:06Z"}


class EditorialTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("editorial-tests")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def parsed(self, *messages):
        rows = [(m if isinstance(m, str) else json.dumps(m), topic, 0, i, KAFKA_TIME)
                for i, (topic, m) in enumerate(messages)]
        raw = self.spark.createDataFrame(rows, "value string, topic string, partition int, offset long, timestamp timestamp")
        return editorial.parse_editorial(raw)

    def test_news_is_typed_and_trimmed(self):
        row = editorial.typed(self.parsed(("crypto-news", NEWS)), "crypto-news").collect()[0]
        self.assertEqual(row.title, "Bitcoin rallies")
        self.assertEqual(row.event_time, datetime(2026, 10, 16, 9, 0, 0))
        self.assertEqual(row.ingested_at, datetime(2026, 10, 16, 9, 0, 5))
        self.assertIsNotNone(row.stored_at)

    def test_social_counts_stay_integers(self):
        row = editorial.typed(self.parsed(("crypto-social", SOCIAL)), "crypto-social").collect()[0]
        self.assertEqual((row.subreddit, row.score, row.num_comments), ("Bitcoin", 12, 3))

    def test_sentiment_gets_trade_symbols(self):
        row = editorial.typed(self.parsed(("crypto-sentiment", SENTIMENT)), "crypto-sentiment").collect()[0]
        self.assertEqual(row.symbols, ["BTC", "ETH"])
        self.assertEqual(row.trade_symbols, ["BTCUSDT", "ETHUSDT"])
        self.assertEqual((row.label, row.score), ("positive", 0.62))

    def test_sentiment_without_symbols_is_kept_with_empty_lists(self):
        row = editorial.typed(self.parsed(("crypto-sentiment", dict(SENTIMENT, symbols=[]))), "crypto-sentiment").collect()[0]
        self.assertEqual((row.symbols, row.trade_symbols), ([], []))

    def test_rejections(self):
        parsed = self.parsed(
            ("crypto-news", "not json"),
            ("crypto-news", {k: v for k, v in NEWS.items() if k != "event_id"}),
            ("crypto-news", dict(NEWS, event_time="soon")),
            ("crypto-news", {k: v for k, v in NEWS.items() if k != "event_time"}))
        reasons = [r.reason for r in parsed.orderBy("offset").collect()]
        self.assertEqual(reasons, ["invalid_json", "missing_field:event_id", "bad_timestamp", "missing_field:event_time"])
        self.assertEqual(editorial.rejected(parsed).count(), 4)

    def test_invalid_payloads_do_not_become_documents(self):
        parsed = self.parsed(
            ("crypto-news", dict(NEWS, title="  ")),
            ("crypto-sentiment", dict(SENTIMENT, label="great")),
            ("crypto-sentiment", dict(SENTIMENT, score=3)))
        self.assertEqual(editorial.typed(parsed, "crypto-news").count(), 0)
        self.assertEqual(editorial.typed(parsed, "crypto-sentiment").count(), 0)

    def test_topics_are_not_mixed(self):
        parsed = self.parsed(("crypto-news", NEWS), ("crypto-social", SOCIAL), ("crypto-sentiment", SENTIMENT))
        self.assertEqual([editorial.typed(parsed, t).count() for t in editorial.TOPICS], [1, 1, 1])



class EditorialHBaseTests(unittest.TestCase):
    """`articles`, `news_by_symbol` and `rejected`, on an in-memory HBase."""

    setUpClass = classmethod(EditorialTests.setUpClass.__func__)
    tearDownClass = classmethod(EditorialTests.tearDownClass.__func__)
    parsed = EditorialTests.parsed

    def write(self, fake, *messages):
        settings = SimpleNamespace(hbase_batch_size=2)
        return hbase_sink.write_editorial_batch(settings, self.parsed(*messages), fake.connect)

    def test_article_sentiment_and_index_rows(self):
        fake = FakeConnection()
        counts = self.write(fake, ("crypto-news", NEWS), ("crypto-social", SOCIAL), ("crypto-sentiment", SENTIMENT),
                            ("crypto-news", "not json"))
        self.assertEqual(counts["articles"], 3)
        article = fake.data(hbase.ARTICLES_TABLE)[b"rss:abc"]
        self.assertEqual(article[b"c:title"], b"Bitcoin rallies")
        self.assertEqual(article[b"c:topic"], b"crypto-news")
        self.assertEqual(article[b"c:event_time"], b"2026-10-16T09:00:00.000Z")
        self.assertEqual(article[b"s:label"], b"positive")
        self.assertEqual(article[b"s:score"], b"0.62")
        self.assertEqual(article[b"s:symbols"], b"BTC,ETH")
        self.assertEqual(article[b"s:trade_symbols"], b"BTCUSDT,ETHUSDT")
        self.assertEqual(fake.data(hbase.ARTICLES_TABLE)[b"reddit:p1"][b"c:num_comments"], b"3")
        ms = hbase.epoch_ms(datetime(2026, 10, 16, 9))
        self.assertEqual(sorted(fake.data(hbase.NEWS_TABLE)), sorted(
            f"{s}#{ms}#rss:abc".encode() for s in ("ALL", "BTCUSDT", "ETHUSDT")))
        self.assertEqual(fake.data(hbase.NEWS_TABLE)[f"ALL#{ms}#rss:abc".encode()],
                         {b"n:label": b"positive", b"n:score": b"0.62"})
        (rejected,) = fake.data(hbase.REJECTED_TABLE).values()
        self.assertEqual(rejected[b"e:reason"], b"invalid_json")

    def test_first_time_wins_and_dropped_symbols_leave_the_index(self):
        fake = FakeConnection()
        self.write(fake, ("crypto-news", NEWS), ("crypto-sentiment", SENTIMENT))
        # After a restart, RSS gives the same article a new time, and the sentiment now names BTC only.
        later = dict(NEWS, event_time="2026-10-16T11:00:00Z")
        btc_only = dict(SENTIMENT, event_time="2026-10-16T11:00:00Z", symbols=["BTC"],
                        processed_at="2026-10-16T11:00:06Z")
        self.write(fake, ("crypto-news", later), ("crypto-sentiment", btc_only))
        self.assertEqual(fake.data(hbase.ARTICLES_TABLE)[b"rss:abc"][b"c:event_time"], b"2026-10-16T09:00:00.000Z")
        ms = hbase.epoch_ms(datetime(2026, 10, 16, 9))
        self.assertEqual(sorted(fake.data(hbase.NEWS_TABLE)),
                         [f"ALL#{ms}#rss:abc".encode(), f"BTCUSDT#{ms}#rss:abc".encode()])

    def test_a_retry_after_a_crash_still_removes_dropped_symbols(self):
        fake = FakeConnection()
        self.write(fake, ("crypto-news", NEWS), ("crypto-sentiment", SENTIMENT))
        btc_only = dict(SENTIMENT, symbols=["BTC"], processed_at="2026-10-16T11:00:06Z")
        real_put, calls = hbase_sink._put, []

        def crash_on_articles(settings, table, rows, connect_to):
            calls.append(table)
            if table == hbase.ARTICLES_TABLE and len(calls) == 1:
                raise RuntimeError("thrift went away")
            return real_put(settings, table, rows, connect_to)

        with mock.patch.object(hbase_sink, "_put", crash_on_articles):
            with self.assertRaises(RuntimeError):
                self.write(fake, ("crypto-sentiment", btc_only))
            self.write(fake, ("crypto-sentiment", btc_only))  # the retried batch
        ms = hbase.epoch_ms(datetime(2026, 10, 16, 9))
        self.assertEqual(sorted(fake.data(hbase.NEWS_TABLE)),
                         [f"ALL#{ms}#rss:abc".encode(), f"BTCUSDT#{ms}#rss:abc".encode()])

    def test_sentiment_before_its_article(self):
        fake = FakeConnection()
        self.write(fake, ("crypto-sentiment", SENTIMENT))
        article = fake.data(hbase.ARTICLES_TABLE)[b"rss:abc"]
        self.assertEqual((article[b"c:topic"], article[b"c:source"]), (b"crypto-news", b"coindesk"))
        self.write(fake, ("crypto-news", dict(NEWS, event_time="2026-10-16T10:00:00Z")))
        article = fake.data(hbase.ARTICLES_TABLE)[b"rss:abc"]
        self.assertEqual(article[b"c:event_time"], b"2026-10-16T09:00:00.000Z")
        self.assertEqual(article[b"c:title"], b"Bitcoin rallies")
        self.assertEqual(article[b"s:label"], b"positive")
        self.assertEqual(len(fake.data(hbase.NEWS_TABLE)), 3)


if __name__ == "__main__":
    unittest.main()
