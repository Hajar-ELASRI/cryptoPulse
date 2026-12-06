"""Copy the Binance archives into HDFS through WebHDFS (docs/hadoop-hbase.md section 4).

WebHDFS is the NameNode's HTTP API (`http://namenode:9870/webhdfs/v1/...`), so the loader needs
only `requests`, not a Hadoop client. With simple authentication the HDFS user is the
`user.name` parameter: `HADOOP_USER_NAME` (default `hadoop`), the owner of `/cryptopulse`.

Each file is written under a hidden temporary name in the same folder and renamed once
complete, so a reader (Spark, MapReduce) never sees half a file, and a file that exists under
its final name is complete. Running the loader again skips what is already there.

    history/archives/SYM-trades-YYYY-MM.zip               the archive, as downloaded
    history/csv/symbol=SYM/SYM-trades-YYYY-MM.csv.gz      its CSV, gzip (Spark and MapReduce input)
"""

import logging
import os
import zlib
from pathlib import Path
from typing import Iterable, Iterator
from urllib.parse import quote, urlsplit
from zipfile import ZipFile


LOG = logging.getLogger(__name__)
CHUNK = 1024 * 1024


class HdfsError(RuntimeError):
    pass


def hdfs_base_path(root: str) -> str:
    """`hdfs://namenode:8020/cryptopulse` -> `/cryptopulse` (the path part of HDFS_ROOT)."""
    path = urlsplit(root).path if "://" in root else root
    path = "/" + path.strip("/")
    if path == "/":
        raise ValueError(f"HDFS_ROOT needs a folder, got {root!r}")
    return path


def archive_path(base: str, symbol: str, month: str) -> str:
    return f"{base}/history/archives/{symbol}-trades-{month}.zip"


def csv_path(base: str, symbol: str, month: str) -> str:
    # Same layout as spark/cryptopulse_spark/history.py csv_path and the MapReduce input glob.
    return f"{base}/history/csv/symbol={symbol}/{symbol}-trades-{month}.csv.gz"


def _temporary(path: str) -> str:
    folder, name = path.rsplit("/", 1)
    # A leading dot hides the file from Spark and MapReduce while it is being written.
    return f"{folder}/.{name}.copying"


class WebHdfs:
    def __init__(self, url: str, user: str, session=None, timeout: float = 60):
        import requests

        self.url = url.rstrip("/")
        self.user = user
        self.session = session or requests.Session()
        self.timeout = timeout

    def _url(self, path: str) -> str:
        if not path.startswith("/"):
            raise ValueError(f"HDFS paths are absolute: {path!r}")
        return f"{self.url}/webhdfs/v1{quote(path)}"

    def _call(self, method: str, path: str, op: str, expect=(200,), **params):
        params = {"op": op, "user.name": self.user, **params}
        response = self.session.request(method, self._url(path), params=params, timeout=self.timeout)
        if response.status_code not in expect:
            raise HdfsError(f"WebHDFS {op} {path}: HTTP {response.status_code} {response.text[:300]}")
        return response

    def status(self, path: str) -> dict | None:
        """FileStatus of `path` (type, length, owner, ...) or None when it does not exist."""
        response = self._call("GET", path, "GETFILESTATUS", expect=(200, 404))
        return None if response.status_code == 404 else response.json()["FileStatus"]

    def mkdirs(self, path: str) -> None:
        if not self._call("PUT", path, "MKDIRS").json().get("boolean"):
            raise HdfsError(f"Could not create {path}")

    def delete(self, path: str) -> None:
        self._call("DELETE", path, "DELETE", recursive="false")

    def rename(self, source: str, target: str) -> None:
        if not self._call("PUT", source, "RENAME", destination=target).json().get("boolean"):
            raise HdfsError(f"Could not rename {source} to {target}")

    def create(self, path: str, chunks: Iterable[bytes]) -> int:
        """Write `chunks` to `path` (replaced if present). Returns the number of bytes sent.

        WebHDFS CREATE is two requests: the NameNode answers with the DataNode that stores the
        data, then the data is streamed there (chunked transfer, nothing held in memory).
        """
        response = self._call("PUT", path, "CREATE", overwrite="true", noredirect="true")
        location = response.json()["Location"]
        sent = 0

        def counted() -> Iterator[bytes]:
            nonlocal sent
            for chunk in chunks:
                if chunk:
                    sent += len(chunk)
                    yield chunk

        upload = self.session.put(location, data=counted(), timeout=self.timeout,
                                  headers={"Content-Type": "application/octet-stream"})
        if upload.status_code != 201:
            raise HdfsError(f"WebHDFS write {path}: HTTP {upload.status_code} {upload.text[:300]}")
        return sent

    def put_atomic(self, path: str, chunks: Iterable[bytes]) -> int:
        """Write to a hidden temporary file, check its length, then rename it to `path`."""
        folder = path.rsplit("/", 1)[0]
        temporary = _temporary(path)
        self.mkdirs(folder)
        sent = self.create(temporary, chunks)
        written = self.status(temporary)
        if written is None or written["length"] != sent:
            raise HdfsError(f"{temporary}: wrote {sent} bytes, HDFS has {written and written['length']}")
        if self.status(path) is not None:
            self.delete(path)
        self.rename(temporary, path)
        return sent


def file_chunks(path: Path) -> Iterator[bytes]:
    with path.open("rb") as source:
        while chunk := source.read(CHUNK):
            yield chunk


def gzip_csv_chunks(archive: Path) -> Iterator[bytes]:
    """The single CSV of a Binance ZIP, gzip-compressed on the fly (never unpacked on disk)."""
    with ZipFile(archive) as bundle:
        names = [name for name in bundle.namelist() if name.lower().endswith(".csv")]
        if len(names) != 1:
            raise ValueError(f"Expected one CSV in {archive.name}")
        compressor = zlib.compressobj(6, zlib.DEFLATED, 31)  # wbits 31: gzip header and trailer
        with bundle.open(names[0]) as source:
            while chunk := source.read(CHUNK):
                yield compressor.compress(chunk)
        yield compressor.flush()


def copy_archive(client: WebHdfs, base: str, archive: Path, symbol: str, month: str) -> dict:
    """Put the ZIP and its gzip CSV in HDFS unless they are already there. Returns what was done."""
    result = {}
    target = archive_path(base, symbol, month)
    present = client.status(target)
    size = archive.stat().st_size
    if present is not None and present["length"] == size:
        result["archive"] = "present"
    else:
        if present is not None:
            LOG.warning("%s: HDFS has %s bytes, local archive %s; replacing", target, present["length"], size)
        LOG.info("Copying %s to HDFS %s", archive.name, target)
        client.put_atomic(target, file_chunks(archive))
        result["archive"] = "copied"

    target = csv_path(base, symbol, month)
    # Written only by rename after a complete, length-checked upload: present means complete.
    if client.status(target) is not None:
        result["csv"] = "present"
    else:
        LOG.info("Writing gzip CSV of %s to HDFS %s", archive.name, target)
        sent = client.put_atomic(target, gzip_csv_chunks(archive))
        LOG.info("%s: %s bytes", target, sent)
        result["csv"] = "copied"
    return result


def from_environment(session=None) -> tuple[WebHdfs, str] | None:
    """Client and base path from HDFS_WEBHDFS_URL and HDFS_ROOT; None when HDFS is not configured."""
    url = os.getenv("HDFS_WEBHDFS_URL", "").strip()
    if not url:
        return None
    base = hdfs_base_path(os.getenv("HDFS_ROOT", "hdfs://namenode:8020/cryptopulse"))
    return WebHdfs(url, os.getenv("HADOOP_USER_NAME", "hadoop"), session=session), base
