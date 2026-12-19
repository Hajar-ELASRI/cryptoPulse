"""HDFS copy of the Binance archives (scripts/hdfs.py), without a cluster."""

import gzip
import io
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from scripts import hdfs


class FakeWebHdfs:
    """Files in a dict; `put_atomic` keeps the real method's contract (all or nothing)."""

    def __init__(self):
        self.files = {}
        self.writes = []

    def status(self, path):
        return {"type": "FILE", "length": len(self.files[path])} if path in self.files else None

    def put_atomic(self, path, chunks):
        data = b"".join(chunks)
        self.files[path] = data
        self.writes.append(path)
        return len(data)


CSV = b"1,67000.10,0.5,33500.05,1782864006739123,true,true\n2,67000.20,0.1,6700.02,1782864006740000,false,true\n"


def make_archive(directory: Path, name="BTCUSDT-trades-2026-07.zip", members=None) -> Path:
    path = directory / name
    with ZipFile(path, "w") as archive:
        for member, data in (members or {"BTCUSDT-trades-2026-07.csv": CSV}).items():
            archive.writestr(member, data)
    return path


class PathTests(unittest.TestCase):
    def test_base_path_from_hdfs_root(self):
        self.assertEqual(hdfs.hdfs_base_path("hdfs://namenode:8020/cryptopulse"), "/cryptopulse")
        self.assertEqual(hdfs.hdfs_base_path("hdfs://namenode:8020/cryptopulse/"), "/cryptopulse")
        self.assertEqual(hdfs.hdfs_base_path("/cryptopulse"), "/cryptopulse")
        with self.assertRaises(ValueError):
            hdfs.hdfs_base_path("hdfs://namenode:8020/")

    def test_layout_of_section_4(self):
        # Same paths as spark/cryptopulse_spark/history.py and batch/run_daily_volume.sh.
        self.assertEqual(hdfs.archive_path("/cryptopulse", "BTCUSDT", "2026-07"),
                         "/cryptopulse/history/archives/BTCUSDT-trades-2026-07.zip")
        self.assertEqual(hdfs.csv_path("/cryptopulse", "BTCUSDT", "2026-07"),
                         "/cryptopulse/history/csv/symbol=BTCUSDT/BTCUSDT-trades-2026-07.csv.gz")

    def test_temporary_name_is_hidden_from_readers(self):
        temporary = hdfs._temporary("/cryptopulse/history/csv/symbol=BTCUSDT/BTCUSDT-trades-2026-07.csv.gz")
        self.assertTrue(temporary.rsplit("/", 1)[1].startswith("."))
        self.assertFalse(temporary.endswith(".csv.gz"))


class CopyTests(unittest.TestCase):
    def test_gzip_is_the_csv_of_the_archive(self):
        with TemporaryDirectory() as temporary:
            archive = make_archive(Path(temporary))
            self.assertEqual(gzip.decompress(b"".join(hdfs.gzip_csv_chunks(archive))), CSV)

    def test_archive_with_several_csv_is_refused(self):
        with TemporaryDirectory() as temporary:
            archive = make_archive(Path(temporary), members={"a.csv": CSV, "b.csv": CSV})
            with self.assertRaises(ValueError):
                b"".join(hdfs.gzip_csv_chunks(archive))

    def test_copy_then_rerun_changes_nothing(self):
        client = FakeWebHdfs()
        with TemporaryDirectory() as temporary:
            archive = make_archive(Path(temporary))
            first = hdfs.copy_archive(client, "/cryptopulse", archive, "BTCUSDT", "2026-07")
            second = hdfs.copy_archive(client, "/cryptopulse", archive, "BTCUSDT", "2026-07")
            self.assertEqual(first, {"archive": "copied", "csv": "copied"})
            self.assertEqual(second, {"archive": "present", "csv": "present"})
            self.assertEqual(len(client.writes), 2)
            self.assertEqual(client.files[hdfs.archive_path("/cryptopulse", "BTCUSDT", "2026-07")], archive.read_bytes())

    def test_archive_of_another_size_is_replaced(self):
        client = FakeWebHdfs()
        client.files[hdfs.archive_path("/cryptopulse", "BTCUSDT", "2026-07")] = b"truncated"
        with TemporaryDirectory() as temporary:
            archive = make_archive(Path(temporary))
            result = hdfs.copy_archive(client, "/cryptopulse", archive, "BTCUSDT", "2026-07")
        self.assertEqual(result["archive"], "copied")


class EnvironmentTests(unittest.TestCase):
    def test_defaults_are_the_compose_services(self):
        # A .env older than the HDFS settings must still reach the cluster.
        with patch.dict("os.environ", {}, clear=True):
            client, base = hdfs.from_environment(session=object())
        self.assertEqual((client.url, client.user, base), ("http://namenode:9870", "hadoop", "/cryptopulse"))


class FakeResponse:
    def __init__(self, status, payload=None):
        self.status_code = status
        self.payload = payload or {}
        self.text = str(payload)

    def json(self):
        return self.payload


class FakeSession:
    """Answers WebHDFS like the NameNode and DataNode do, keeping files in memory."""

    def __init__(self, fail_upload=False):
        self.files = {}
        self.fail_upload = fail_upload
        self.calls = []

    def request(self, method, url, params, timeout):
        path = url.split("/webhdfs/v1", 1)[1].replace("%3D", "=")
        op = params["op"]
        self.calls.append((op, path, params["user.name"]))
        if op == "GETFILESTATUS":
            if path not in self.files:
                return FakeResponse(404)
            return FakeResponse(200, {"FileStatus": {"type": "FILE", "length": len(self.files[path])}})
        if op == "MKDIRS":
            return FakeResponse(200, {"boolean": True})
        if op == "CREATE":
            return FakeResponse(200, {"Location": f"http://datanode:9864/webhdfs/v1{path}?op=CREATE"})
        if op == "DELETE":
            self.files.pop(path, None)
            return FakeResponse(200, {"boolean": True})
        if op == "RENAME":
            self.files[params["destination"]] = self.files.pop(path)
            return FakeResponse(200, {"boolean": True})
        raise AssertionError(op)

    def put(self, url, data, timeout, headers):
        path = url.split("/webhdfs/v1", 1)[1].split("?", 1)[0]
        body = b"".join(data)
        self.files[path] = body[: len(body) // 2] if self.fail_upload else body
        return FakeResponse(201)


class WebHdfsTests(unittest.TestCase):
    def test_put_atomic_writes_then_renames(self):
        session = FakeSession()
        client = hdfs.WebHdfs("http://namenode:9870", "hadoop", session=session)
        sent = client.put_atomic("/cryptopulse/history/archives/x.zip", iter([b"abc", b"", b"def"]))
        self.assertEqual(sent, 6)
        self.assertEqual(session.files, {"/cryptopulse/history/archives/x.zip": b"abcdef"})
        self.assertEqual({user for _op, _path, user in session.calls}, {"hadoop"})

    def test_short_write_never_reaches_the_final_name(self):
        session = FakeSession(fail_upload=True)
        client = hdfs.WebHdfs("http://namenode:9870", "hadoop", session=session)
        with self.assertRaises(hdfs.HdfsError):
            client.put_atomic("/cryptopulse/history/archives/x.zip", iter([b"abcdef"]))
        self.assertNotIn("/cryptopulse/history/archives/x.zip", session.files)


if __name__ == "__main__":
    unittest.main()
