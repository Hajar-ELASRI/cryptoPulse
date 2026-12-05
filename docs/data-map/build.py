"""Builds docs/data-map.svg from one description of the stores and links (docs/hadoop-hbase.md §6).

Run: python docs/data-map/build.py
Writes docs/data-map.svg (standalone, light) and docs/data-map/figure.svg (themeable, no colours:
the page that embeds it styles the classes).
"""
from pathlib import Path
from xml.sax.saxutils import escape

W, H = 1440, 960
out = []


def text(x, y, s, cls, anchor="start"):
    out.append(f'<text x="{x}" y="{y}" class="{cls}" text-anchor="{anchor}">{escape(s)}</text>')


def rect(x, y, w, h, cls, r=10):
    out.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{r}" class="{cls}"/>')


def panel(x, y, w, h, name, role):
    rect(x, y, w, h, "panel", 14)
    out.append(f'<text x="{x + 20}" y="{y + 28}"><tspan class="t-head">{escape(name)}</tspan>'
               f'<tspan class="t-sub" dx="10">{escape(role)}</tspan></text>')


# Ids used by the interactive page (data-node / data-link); the standalone SVG just carries them.
NODE_IDS = {
    "crypto-trades": "k-trades", "crypto-news": "k-news", "crypto-social": "k-social", "crypto-sentiment": "k-sent",
    "/raw/trades/date=…/symbol=…/": "h-raw", "/raw/news · social · sentiment/": "h-rawo",
    "/history/archives/SYM-trades-YYYY-MM.zip": "h-arch", "/history/csv/symbol=SYM/": "h-csv",
    "/history/trades/symbol=…/month=…/": "h-trades", "/mapreduce/daily_volume/run=…/": "h-dv",
    "news": "m-news", "social_posts": "m-social", "sentiment": "m-sent", "trades_rejected": "m-rej",
    "trades": "m-trades", "indicators": "m-ind", "alerts": "m-alerts",
    "trades_history": "b-th", "candles": "b-candles",
}


def card(x, y, w, h, title, lines):
    """lines: list of (text, kind) where kind is 'f' (field), 'k' (key), 'a' (event_id key)."""
    nid = NODE_IDS[title]
    out.append(f'<g data-node="{nid}" tabindex="0" role="button" aria-label="{escape(title)}">')
    rect(x, y, w, h, "card", 8)
    text(x + 12, y + 19, title, "t-title")
    for i, (s, kind) in enumerate(lines):
        cls = {"f": "t-field", "k": "t-key", "a": "t-key acc"}[kind]
        text(x + 12, y + 36 + i * 16, s, cls)
    out.append("</g>")


LINK = [None]  # id of the link being drawn, set by link()


def link(lid):
    LINK[0] = lid


def path(points, accent=False, dashed=False, both=False):
    d = "M" + " L".join(f"{x} {y}" for x, y in points)
    cls = "ln" + (" acc" if accent else "") + (" dash" if dashed else "")
    m = "ah-acc" if accent else "ah"
    start = f' marker-start="url(#{m}-s)"' if both else ""
    lid = LINK[0]
    out.append(f'<g data-link="{lid}" tabindex="0" role="button" aria-label="link {lid}">'
               f'<path d="{d}" class="hit"/>'
               f'<path d="{d}" class="{cls}" marker-end="url(#{m})"{start}/></g>')


def label(x, y, lines, accent=False, anchor="start"):
    for i, s in enumerate(lines):
        out.append(f'<text x="{x}" y="{y + i * 14}" class="lbl{" acc" if accent else ""}" text-anchor="{anchor}" '
                   f'data-link="{LINK[0]}">{escape(s)}</text>')


# ---- Title and legend ----
text(40, 40, "CryptoPulse data map", "t-title-lg")
text(40, 58, "Which field in one store points to which field in another (docs/hadoop-hbase.md §6)", "t-sub t-intro")
lx = 900
out.append(f'<line x1="{lx}" y1="36" x2="{lx + 36}" y2="36" class="ln acc"/>')
text(lx + 44, 40, "same event_id value", "lbl")
out.append(f'<line x1="{lx + 180}" y1="36" x2="{lx + 216}" y2="36" class="ln"/>')
text(lx + 224, 40, "written or loaded from", "lbl")
out.append(f'<line x1="{lx + 370}" y1="36" x2="{lx + 406}" y2="36" class="ln dash"/>')
text(lx + 414, 40, "same period, compared", "lbl")
text(lx, 58, "Inside MongoDB a field names the document it refers to (→); the application follows it.", "lbl")

# ---- Kafka ----
panel(40, 70, 360, 330, "Kafka", "transport, a few days")
card(60, 110, 320, 62, "crypto-trades", [("key = event_id", "a"), ("binance:SYM:trade_id", "k")])
card(60, 180, 320, 62, "crypto-news", [("key = rss:<sha256 of url>", "k"), ("title · summary · url", "f")])
card(60, 250, 320, 62, "crypto-social", [("key = reddit:<post_id>", "k"), ("subreddit · title · score", "f")])
card(60, 320, 320, 62, "crypto-sentiment", [("key = sentiment:<source_event_id>", "k"), ("label · score · symbols", "f")])

# ---- HDFS ----
panel(40, 540, 360, 410, "HDFS", "source of truth, append-only")
card(60, 584, 320, 64, "/raw/trades/date=…/symbol=…/", [("event_id", "a"), ("topic · partition · offset · raw (JSON)", "f")])
card(60, 656, 320, 44, "/raw/news · social · sentiment/", [("same columns as raw/trades", "f")])
card(60, 708, 320, 44, "/history/archives/SYM-trades-YYYY-MM.zip", [("Binance monthly archive, as downloaded", "f")])
card(60, 760, 320, 44, "/history/csv/symbol=SYM/", [("csv.gz copy, read by MapReduce and history_load", "f")])
card(60, 812, 320, 44, "/history/trades/symbol=…/month=…/", [("Parquet, typed trades", "f")])
card(60, 864, 320, 64, "/mapreduce/daily_volume/run=…/", [("SYM#1d#yyyyMMdd ⇥ quote ⇥ count", "k"), ("MapReduce on YARN: sum per symbol and day", "f")])

# ---- MongoDB ----
panel(600, 70, 800, 390, "MongoDB", "live serving store")
card(620, 120, 242, 106, "news", [("_id = rss:<sha256 of url>", "k"), ("title · url · event_time", "f")])
card(878, 120, 242, 106, "social_posts", [("_id = reddit:<post_id>", "k"), ("subreddit · title · score", "f")])
card(1136, 120, 242, 106, "sentiment", [("source_event_id →", "k"), ("   news._id or social_posts._id", "f"), ("trade_symbols → indicators.symbol", "k"), ("label · score", "f")])
card(620, 262, 178, 178, "trades_rejected", [("_id = topic:", "k"), ("partition:offset", "k"), ("reason · raw", "f")])
card(814, 262, 178, 178, "trades", [("_id = event_id", "a"), ("binance:SYM:trade_id", "k"), ("price · quantity", "f"), ("event_time", "f")])
card(1008, 262, 178, 178, "indicators", [("_id = run_id:symbol:", "k"), ("window_start", "k"), ("run_id = live", "f"), ("or replay-…", "f"), ("one row per minute", "f")])
card(1202, 262, 178, 178, "alerts", [("ref_event_id →", "k"), ("trades._id", "f"), ("run_id · symbol · type", "f"), ("event_time", "f")])

# ---- HBase ----
panel(600, 620, 800, 330, "HBase", "history, read by symbol and time range")
card(620, 670, 470, 190, "trades_history", [
    ("row key = SYM#<epoch_ms 13 digits>#<trade_id 12 digits>", "k"),
    ("BTCUSDT#1751328006739#000123456789", "f"),
    ("", "f"),
    ("family t:", "k"),
    ("t:event_id = binance:SYM:trade_id", "a"),
    ("t:price · t:quantity · t:quote_volume", "f"),
    ("t:is_buyer_maker · t:is_best_match", "f"),
    ("", "f"),
    ("scan SYM#<t0> → SYM#<t1>", "k"),
])
card(1106, 670, 274, 190, "candles", [
    ("row key = SYM#1h#yyyyMMddHH", "k"),
    ("or SYM#1d#yyyyMMdd", "k"),
    ("", "f"),
    ("p: open · high · low · close", "f"),
    ("v: base · quote · trades", "f"),
    ("a: volume_spike · price_move", "f"),
    ("   · large_trade (counts)", "f"),
    ("", "f"),
    ("scan SYM#1h#<from> → <to>", "k"),
])

# ---- Links ----
# Inside HDFS: MapReduce reads history/csv and writes daily_volume (lane left of the cards)
link("M")
path([(60, 782), (50, 782), (50, 896), (60, 896)])
# Kafka crypto-trades key → Mongo trades._id
link("A")
path([(380, 141), (540, 141), (540, 244), (903, 244), (903, 262)], accent=True)
label(392, 133, ["key = trades._id"], accent=True)
# Kafka → HDFS raw (Spark raw_stream)
link("B")
path([(220, 400), (220, 540)])
label(212, 462, ["Spark raw_stream", "every 2 min,", "all four topics"], anchor="end")
label(228, 476, ["event_id kept"], accent=True)
# HDFS raw/trades offset → trades_rejected._id
link("D")
path([(380, 606), (560, 606), (560, 351), (620, 351)])
label(552, 404, ["topic:partition:offset", "= trades_rejected._id"], anchor="end")
# HDFS raw/trades event_id → Mongo trades._id
link("C")
path([(380, 632), (580, 632), (580, 482), (850, 482), (850, 440)], accent=True)
label(596, 476, ["event_id = trades._id"], accent=True)
# Mongo trades ↔ HBase trades_history (same id)
link("H")
path([(903, 440), (903, 670)], accent=True, both=True)
label(911, 540, ["t:event_id = _id", "same trade id"], accent=True)
# HBase trades_history → Mongo indicators (replay)
link("K")
path([(1050, 670), (1050, 440)])
label(1058, 540, ["replay.py", "--source hbase", "→ run_id replay-…"])
# HBase candles ↔ Mongo indicators (cross-check)
link("I")
path([(1150, 670), (1150, 440)], dashed=True, both=True)
label(1158, 540, ["1 h candle =", "60 live minutes"])
# Mongo alerts → HBase candles a:*
link("J")
path([(1291, 440), (1291, 670)])
label(1299, 540, ["counted into a:*", "run_id = live"])
# HDFS history/trades → HBase trades_history
link("E")
path([(380, 826), (620, 826)])
label(396, 806, ["Spark history_load", "symbol=SYM/ → row key SYM#"])
# HDFS history/trades → HBase candles p:* v:*
link("G")
path([(380, 848), (500, 848), (500, 890), (1243, 890), (1243, 860)])
label(516, 884, ["Spark candles job → p:* · v:* (1 h and 1 d)"])
# HDFS mapreduce output → HBase candles v:quote v:trades
link("F")
path([(380, 896), (460, 896), (460, 920), (1330, 920), (1330, 860)])
label(516, 914, ["ImportTsv → v:quote · v:trades of the 1 d rows, same row key"])

DEFS = """<defs>
<marker id="ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0 0 L10 5 L0 10 z" class="mk"/></marker>
<marker id="ah-s" viewBox="0 0 10 10" refX="1" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M10 0 L0 5 L10 10 z" class="mk"/></marker>
<marker id="ah-acc" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0 0 L10 5 L0 10 z" class="mk acc"/></marker>
<marker id="ah-acc-s" viewBox="0 0 10 10" refX="1" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M10 0 L0 5 L10 10 z" class="mk acc"/></marker>
</defs>"""

ARIA = ("Data map of CryptoPulse. The trade event_id is the Kafka key of crypto-trades, the _id of MongoDB trades, "
        "a column of HDFS raw/trades and t:event_id in HBase trades_history. HDFS raw offsets give trades_rejected._id. "
        "HBase row keys start with the symbol like the HDFS symbol= folders. HBase candles are compared with MongoDB "
        "indicators, count MongoDB alerts in a:*, and receive daily volume from the MapReduce output through ImportTsv. "
        "replay.py --source hbase builds replay indicators from trades_history.")

body = "\n".join(out)
here = Path(__file__).resolve().parent

figure = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" role="img" aria-label="{escape(ARIA)}" class="datamap">\n'
          f"{DEFS}\n{body}\n</svg>\n")
(here / "figure.svg").write_text(figure, encoding="utf-8")

STYLE = """<style>
.bg{fill:#ffffff}
.panel{fill:#f4f6fa;stroke:#d5dbe6}
.card{fill:#ffffff;stroke:#d5dbe6}
text{font-family:'IBM Plex Sans','Segoe UI',system-ui,sans-serif}
.t-title-lg{font-size:20px;font-weight:600;fill:#131925}
.t-head{font-size:17px;font-weight:600;fill:#131925}
.t-sub{font-size:12px;fill:#566173}
.t-title{font-family:'IBM Plex Mono',Consolas,monospace;font-size:12.5px;font-weight:600;fill:#131925}
.t-key{font-family:'IBM Plex Mono',Consolas,monospace;font-size:11px;fill:#131925}
.t-field{font-size:11.5px;fill:#566173}
.lbl{font-size:11px;fill:#566173}
.acc{fill:#3450d6}
.ln{fill:none;stroke:#7d8798;stroke-width:1.4}
.ln.acc{stroke:#3450d6;stroke-width:2;fill:none}
.ln.dash{stroke-dasharray:5 4}
.mk{fill:#7d8798}
.mk.acc{fill:#3450d6}
.hit{fill:none;stroke:none}
</style>"""
standalone = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" aria-label="{escape(ARIA)}">\n'
              f"{STYLE}\n{DEFS}\n<rect width=\"{W}\" height=\"{H}\" class=\"bg\"/>\n{body}\n</svg>\n")
(here.parent / "data-map.svg").write_text(standalone, encoding="utf-8")
print("wrote docs/data-map.svg and docs/data-map/figure.svg")
