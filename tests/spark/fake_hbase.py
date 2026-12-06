"""In-memory stand-in for a happybase table: enough of `batch`, `put` and `scan` for the jobs.

HBase keeps rows sorted by the bytes of their key; so does `scan` here, which is what the
row-key tests rely on.
"""


class FakeBatch:
    def __init__(self, table):
        self.table = table

    def put(self, key, cells):
        self.table.put(key, cells)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeTable:
    def __init__(self):
        self.rows = {}
        self.batch_sizes = []

    def put(self, key, cells):
        assert isinstance(key, bytes), key
        assert all(isinstance(c, bytes) and isinstance(v, bytes) for c, v in cells.items()), cells
        self.rows.setdefault(key, {}).update(cells)

    def batch(self, batch_size=None):
        self.batch_sizes.append(batch_size)
        return FakeBatch(self)

    def scan(self, row_start=None, row_stop=None, columns=None, batch_size=None):
        for key in sorted(self.rows):
            if row_start is not None and key < row_start:
                continue
            if row_stop is not None and key >= row_stop:
                break
            cells = self.rows[key]
            if columns:
                cells = {c: v for c, v in cells.items()
                         if any(c == col or c.startswith(col + b":") for col in columns)}
            yield key, dict(cells)


class FakeConnection:
    def __init__(self):
        self.tables = {}

    def table(self, name):
        return self.tables.setdefault(name, FakeTable())

    def close(self):
        pass
