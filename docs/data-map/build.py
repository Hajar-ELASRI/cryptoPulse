"""Builds docs/data-map.svg: the 8 HBase tables, their keys and links (docs/hbase-only.md §3 and §4).

Run: python docs/data-map/build.py
"""
from pathlib import Path
from xml.sax.saxutils import escape

W, H = 1560, 960
out = []


def text(x, y, s, cls, anchor="start"):
    out.append(f'<text x="{x}" y="{y}" class="{cls}" text-anchor="{anchor}">{escape(s)}</text>')


def rect(x, y, w, h, cls, r=10):
    out.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{r}" class="{cls}"/>')


def panel(x, y, w, h, name, role):
    rect(x, y, w, h, "panel", 14)
    out.append(f'<text x="{x + 20}" y="{y + 28}"><tspan class="t-head">{escape(name)}</tspan>'
               f'<tspan class="t-sub" dx="10">{escape(role)}</tspan></text>')


def card(x, y, w, h, title, lines):
    """lines: list of (text, kind): 'f' field, 'k' row key, 'a' the shared event_id."""
    rect(x, y, w, h, "card", 8)
    text(x + 12, y + 20, title, "t-title")
    for i, (s, kind) in enumerate(lines):
        text(x + 12, y + 40 + i * 17, s, {"f": "t-field", "k": "t-key", "a": "t-key acc"}[kind])


def path(points, accent=False, dashed=False, both=False):
    d = "M" + " L".join(f"{x} {y}" for x, y in points)
    cls = "ln" + (" acc" if accent else "") + (" dash" if dashed else "")
    marker = "ah-acc" if accent else "ah"
    start = f' marker-start="url(#{marker}-s)"' if both else ""
    out.append(f'<path d="{d}" class="{cls}" marker-end="url(#{marker})"{start}/>')


def label(x, y, lines, accent=False, anchor="start"):
    for i, s in enumerate(lines):
        text(x, y + i * 14, s, "lbl acc" if accent else "lbl", anchor)


# ---- Title and legend ----
text(40, 40, "CryptoPulse data map", "t-title-lg")
text(40, 60, "HBase is the only database. A reference is a row key, or part of one.", "t-sub")
for x, cls, name in ((900, "ln acc", "reference to another row"), (1110, "ln", "written or loaded from"),
                     (1320, "ln dash", "same period")):
    out.append(f'<line x1="{x}" y1="40" x2="{x + 36}" y2="40" class="{cls}"/>')
    text(x + 44, 44, name, "lbl")

# ---- Kafka ----
panel(40, 90, 300, 250, "Kafka", "transport")
card(60, 130, 260, 62, "crypto-trades", [("key = binance:SYM:trade_id", "a")])
card(60, 200, 260, 44, "crypto-news · crypto-social", [("key = rss:… · reddit:…", "k")])
card(60, 266, 260, 62, "crypto-sentiment", [("source_event_id · label · score", "f")])

# ---- HDFS ----
panel(40, 420, 300, 510, "HDFS", "keeps everything")
card(60, 462, 260, 80, "raw/trades/", [("event_id", "a"), ("topic · partition · offset", "k")])
card(60, 554, 260, 62, "raw/news · social · sentiment/", [("same columns", "f")])
card(60, 628, 260, 62, "history/archives · history/csv", [("Binance monthly files", "f")])
card(60, 702, 260, 62, "history/trades/", [("Parquet, typed trades", "f")])
card(60, 826, 260, 80, "mapreduce/daily_volume/", [("SYM#1d#yyyyMMdd", "k"), ("quote volume · trade count", "f")])

# ---- HBase: 8 tables ----
panel(430, 90, 1100, 840, "HBase", "8 tables, rows sorted by key")
card(460, 150, 260, 130, "runs", [("run  (live | replay-…)", "k"), ("r: status · symbols", "f"),
                                  ("r: counts · thresholds", "f")])
card(880, 150, 260, 130, "alerts", [("run#SYM#ms#TYPE#trade_id", "k"), ("a: type · severity · reason", "f"),
                                    ("a: ref_trade · ref_indicator", "f"), ("a: observed_value · threshold", "f")])
card(1250, 150, 260, 130, "news_by_symbol", [("SYM#ms#event_id", "k"), ("ALL#ms#event_id", "k"),
                                             ("n: label · score", "f")])
card(460, 420, 260, 200, "indicators", [("run#SYM#yyyyMMddHHmm", "k"), ("i: trade_count", "f"),
                                        ("i: base_volume · quote_volume", "f"), ("i: open · close · min · max", "f"),
                                        ("i: change_pct", "f"), ("one row per minute", "f")])
card(880, 420, 260, 200, "trades", [("SYM#ms#trade_id", "k"), ("t: event_id", "a"),
                                    ("t: price · quantity", "f"), ("t: quote_volume", "f"), ("t: source", "f"),
                                    ("live and archive copies of a", "f"), ("trade land on the same row", "f")])
card(1250, 420, 260, 200, "articles", [("event_id  (rss:… | reddit:…)", "k"), ("c: title · url · event_time", "f"),
                                       ("s: label · score", "f"), ("s: symbols · trade_symbols", "f")])
card(880, 750, 260, 150, "candles", [("SYM#1h#yyyyMMddHH", "k"), ("SYM#1d#yyyyMMdd", "k"),
                                     ("p: open · high · low · close", "f"), ("v: base · quote · trades", "f"),
                                     ("a: alert counts", "f")])
card(1250, 750, 260, 150, "rejected", [("topic#partition#offset", "k"), ("e: reason · raw", "f"),
                                       ("same trio as HDFS raw/", "f"), ("expires after 30 days", "f")])

# ---- Links between tables (hbase-only.md §4) ----
path([(880, 190), (720, 190)], accent=True)
label(800, 180, ["run (start of key)"], accent=True, anchor="middle")
path([(520, 420), (520, 280)], accent=True)
label(530, 316, ["run (start of key)"], accent=True)
path([(930, 280), (930, 340), (660, 340), (660, 420)], accent=True)
label(672, 358, ["a:ref_indicator", "volume spike, price move"], accent=True)
path([(1060, 280), (1060, 420)], accent=True)
label(1050, 358, ["a:ref_trade", "large trade"], accent=True, anchor="end")
path([(1380, 280), (1380, 420)], accent=True)
label(1390, 345, ["event_id", "(end of key)"], accent=True)
path([(880, 470), (720, 470)])
label(800, 438, ["replay.py", "→ run replay-…"], anchor="middle")
path([(1010, 750), (1010, 620)], dashed=True, both=True)
label(1020, 682, ["same trades,", "same period"])
path([(1140, 240), (1195, 240), (1195, 790), (1140, 790)])
label(1205, 682, ["live alerts", "counted in a:*"])

# ---- Into the stores ----
path([(190, 340), (190, 420)])
label(200, 376, ["Spark raw_stream, every 2 min"])
path([(340, 160), (430, 160)])
label(386, 120, ["Spark", "Streaming"], anchor="middle")
label(386, 178, ["all tables", "except", "candles", "and runs*"], anchor="middle")
path([(320, 720), (800, 720), (800, 570), (880, 570)])
label(444, 712, ["Spark history_load → trades"])
path([(320, 748), (800, 748), (800, 780), (880, 780)])
label(444, 764, ["Spark candles → p · v"])
path([(320, 866), (880, 866)])
label(444, 858, ["MapReduce + ImportTsv → v:quote · v:trades (1d)"])
text(460, 916, "* Spark Streaming writes only the 'live' row of runs; replay.py writes the others.", "lbl")

DEFS = """<defs>
<marker id="ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0 0 L10 5 L0 10 z" class="mk"/></marker>
<marker id="ah-s" viewBox="0 0 10 10" refX="1" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M10 0 L0 5 L10 10 z" class="mk"/></marker>
<marker id="ah-acc" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0 0 L10 5 L0 10 z" class="mk acc"/></marker>
</defs>"""

STYLE = """<style>
.bg{fill:#ffffff}
.panel{fill:#f4f6fa;stroke:#d5dbe6}
.card{fill:#ffffff;stroke:#d5dbe6}
text{font-family:'IBM Plex Sans','Segoe UI',system-ui,sans-serif}
.t-title-lg{font-size:20px;font-weight:600;fill:#131925}
.t-head{font-size:17px;font-weight:600;fill:#131925}
.t-sub{font-size:12.5px;fill:#566173}
.t-title{font-family:'IBM Plex Mono',Consolas,monospace;font-size:13px;font-weight:600;fill:#131925}
.t-key{font-family:'IBM Plex Mono',Consolas,monospace;font-size:11.5px;fill:#131925}
.t-field{font-size:12px;fill:#566173}
.lbl{font-size:11.5px;fill:#566173}
.acc{fill:#3450d6}
.ln{fill:none;stroke:#7d8798;stroke-width:1.4}
.ln.acc{stroke:#3450d6;stroke-width:2;fill:none}
.ln.dash{stroke-dasharray:5 4}
.mk{fill:#7d8798}
.mk.acc{fill:#3450d6}
</style>"""

ARIA = ("Data map of CryptoPulse. Kafka feeds HBase through Spark Streaming and HDFS through the raw job. "
        "HBase has 8 tables. alerts points to trades, indicators and runs; news_by_symbol points to articles; "
        "candles summarise the same trades and count live alerts. HDFS history feeds trades and candles.")

target = Path(__file__).resolve().parent.parent / "data-map.svg"
target.write_text(f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" '
                  f'role="img" aria-label="{escape(ARIA)}">\n{STYLE}\n{DEFS}\n<rect width="{W}" height="{H}" class="bg"/>\n'
                  + "\n".join(out) + "\n</svg>\n", encoding="utf-8")
print(f"wrote {target}")
