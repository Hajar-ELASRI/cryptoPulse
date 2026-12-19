"""Download monthly Binance trades and copy them to HDFS.

A download resumes from its `.part` file. A copy (scripts/hdfs.py) is skipped when the file is
already complete in HDFS, so running the loader again only does what is missing. Rows are checked
later, by the Spark job `history_load` that reads the CSV from HDFS.
"""

import logging
import os
import shutil
import time
from pathlib import Path
from datetime import date, datetime
from zipfile import BadZipFile, ZipFile


LOG = logging.getLogger(__name__)
BASE_URL = "https://data.binance.vision/data/spot/monthly/trades"


def previous_months(count: int, today: date | None = None) -> list[str]:
    current = today or date.today()
    year, month = current.year, current.month
    output = []
    for _ in range(count):
        month -= 1
        if month == 0:
            year, month = year - 1, 12
        output.append(f"{year:04d}-{month:02d}")
    return list(reversed(output))


def download_archive(session, symbol: str, month: str, directory: Path) -> Path:
    import requests

    filename = f"{symbol}-trades-{month}.zip"
    target = directory / filename
    if target.exists():
        try:
            with ZipFile(target) as cached:
                if cached.testzip() is None:
                    return target
        except BadZipFile:
            pass
        target.unlink()
    url = f"{BASE_URL}/{symbol}/{filename}"
    pending = directory / f"{filename}.part"
    for attempt in range(1, 9):
        start = pending.stat().st_size if pending.exists() else 0
        LOG.info("Downloading %s, starting at byte %s (attempt %s/8)", url, start, attempt)
        try:
            with session.get(url, stream=True, timeout=(15, 60), headers={"Range": f"bytes={start}-"} if start else {}) as response:
                # A prior transfer may have reached EOF immediately before disconnecting.
                if response.status_code == 416 and response.headers.get("Content-Range") == f"bytes */{start}":
                    pass
                else:
                    response.raise_for_status()
                    if response.status_code == 206:
                        content_range = response.headers.get("Content-Range", "")
                        if not content_range.startswith(f"bytes {start}-"):
                            raise ValueError("Server returned an unexpected byte range")
                        expected = int(content_range.rsplit("/", 1)[1])
                        mode = "ab" if start else "wb"
                    else:
                        expected = int(response.headers.get("Content-Length", "0"))
                        mode = "wb"  # Server ignored Range: replace, never append a full response.
                    last_log = time.monotonic()
                    with pending.open(mode) as temporary:
                        for chunk in response.iter_content(chunk_size=1024 * 1024):
                            if chunk:
                                temporary.write(chunk)
                            if time.monotonic() - last_log >= 15:
                                if shutil.disk_usage(directory).free < float(os.getenv("HISTORY_MIN_FREE_GB", "10")) * 1024**3:
                                    raise RuntimeError("History storage reserve reached; partial download retained")
                                LOG.info("%s: downloaded %s / %s bytes", filename, temporary.tell(), expected or "unknown")
                                last_log = time.monotonic()
                    if expected and pending.stat().st_size != expected:
                        raise requests.exceptions.ChunkedEncodingError("Incomplete archive response")
            with ZipFile(pending) as archive:
                bad_file = archive.testzip()
                if bad_file:
                    raise ValueError(f"Invalid ZIP member: {bad_file}")
            pending.replace(target)
            return target
        except requests.RequestException:
            if attempt == 8:
                raise
            LOG.warning("Transfer interrupted for %s; retaining partial data and retrying", filename)
            time.sleep(min(2**attempt, 30))
    raise RuntimeError("Archive download did not finish")


def configured_months() -> list[str]:
    """Allow a fixed completed month for a reproducible sample import."""
    explicit = os.getenv("HISTORY_PERIODS", "").strip()
    if not explicit:
        count = int(os.getenv("HISTORY_MONTHS", "3"))
        if not 1 <= count <= 120:
            raise ValueError("HISTORY_MONTHS must be between 1 and 120")
        return previous_months(count)
    months = list(dict.fromkeys(part.strip() for part in explicit.split(",")))
    for month in months:
        parsed = datetime.strptime(month, "%Y-%m").date()
        if parsed.strftime("%Y-%m") != month or month >= date.today().strftime("%Y-%m"):
            raise ValueError("HISTORY_PERIODS must contain completed months as YYYY-MM")
    return months


def run() -> None:
    import requests

    from scripts import hdfs

    symbols = [part.strip().upper() for part in os.getenv("HISTORY_SYMBOLS", "BTCUSDT,ETHUSDT").split(",") if part.strip()]
    if not symbols:
        raise ValueError("HISTORY_SYMBOLS cannot be empty")
    months = configured_months()
    directory = Path(os.getenv("HISTORY_DIR", "data/history"))
    directory.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(directory).free < float(os.getenv("HISTORY_MIN_FREE_GB", "10")) * 1024**3:
        raise RuntimeError("Insufficient free space to download the archives")
    session = requests.Session()
    session.headers["User-Agent"] = "CryptoPulse/0.1 educational historical importer"

    client, base = hdfs.from_environment()
    if client.status(f"{base}/history") is None:
        raise RuntimeError(f"HDFS folder {base}/history is missing: run `docker compose up hadoop-init` and let it finish")
    for symbol in symbols:
        for month in months:
            archive = download_archive(session, symbol, month, directory)
            result = hdfs.copy_archive(client, base, archive, symbol, month)
            LOG.info("%s %s: HDFS archive %s, csv %s", symbol, month, result["archive"], result["csv"])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run()
