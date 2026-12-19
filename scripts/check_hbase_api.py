"""Read-only integration check for a populated CryptoPulse API."""

import argparse
from datetime import date, timedelta
import json
from urllib.parse import urlencode, quote
from urllib.error import URLError
from urllib.request import urlopen


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="http://localhost:8081")
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--run", required=True)
    args = parser.parse_args()

    def get(path, **params):
        url = args.base.rstrip("/") + path
        if params:
            url += "?" + urlencode(params)
        try:
            with urlopen(url, timeout=30) as response:
                return json.load(response)
        except (URLError, TimeoutError) as error:
            raise SystemExit(f"Failed GET {path}: {error}") from error

    def check(name, ok):
        if not ok:
            raise SystemExit(f"Failed: {name}. Check the selected data and Spark jobs.")
        print(f"OK: {name}")

    check("readiness", get("/actuator/health/readiness")["status"] == "UP")
    live = get("/api/live", symbol=args.symbol, limit=1)
    check("live", live and live[0]["mode"] == "live" and live[0]["symbol"] == args.symbol)
    bounds = {"from": live[0]["window_start"], "to": live[0]["window_end"]}
    windows = get("/api/analytics", symbol=args.symbol, **bounds)["indicators"]
    check("analytics", len(windows) == 1 and windows[0]["close_price"] == live[0]["close_price"])
    alerts = get("/api/alerts", limit=10)
    check("alerts", alerts and all(a["run_id"] == "live" and a["reason"] for a in alerts))
    news = get("/api/sentiment", limit=10)
    check("sentiment", news and all(n["source_event_id"] and n["label"] for n in news))
    runs = get("/api/replay/runs", limit=500)
    check("runs", any(r["run_id"] == args.run and r["status"] == "complete" for r in runs))
    replay = get("/api/replay/" + quote(args.run, safe=""), symbol=args.symbol)
    check("replay", replay["indicators"] and all(
        row["run_id"] == args.run and row["mode"] == "replay" and row["symbol"] == args.symbol
        for row in replay["indicators"] + replay["alerts"]))
    day = {"from": f"{args.day}T00:00:00Z", "to": f"{args.day + timedelta(days=1)}T00:00:00Z"}
    candles = get("/api/history/candles", symbol=args.symbol, interval="1h", **day)
    check("candles", candles and candles[0]["symbol"] == args.symbol)
    period = {"from": candles[0]["period_start"], "to": candles[0]["period_end"]}
    trades = get("/api/history/trades", symbol=args.symbol, **period)
    check("trades", trades and all(t["symbol"] == args.symbol and
          not (t["event_id"] or "").startswith("demo-burst:") for t in trades))


if __name__ == "__main__":
    main()
