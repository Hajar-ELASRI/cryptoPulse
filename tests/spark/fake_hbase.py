"""In-memory stand-in for a happybase table: enough of `batch`, `put`, `delete`, `row(s)` and `scan`.

HBase keeps rows sorted by the bytes of their key; so does `scan` here, which is what the row-key
tests rely on. As in happybase, a reversed scan starts at `row_start` (included) and goes down to
`row_stop` (excluded). Server-side filters are ignored.
"""


class FakeBatch:
    def __init__(self, table):
        self.table = table

    def put(self, key, cells):
        self.table.put(key, cells)

    def delete(self, key, columns=None):
        self.table.delete(key, columns)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _select(cells, columns):
    if not columns:
        return dict(cells)
    return {c: v for c, v in cells.items() if any(c == col or c.startswith(col + b":") for col in columns)}


class FakeTable:
    def __init__(self):
        self.rows = {}
        self.batch_sizes = []

    def put(self, key, cells):
        assert isinstance(key, bytes), key
        assert all(isinstance(c, bytes) and isinstance(v, bytes) for c, v in cells.items()), cells
        self.rows.setdefault(key, {}).update(cells)

    def delete(self, key, columns=None):
        assert columns is None, "only whole-row deletes are used"
        self.rows.pop(key, None)

    def batch(self, batch_size=None):
        self.batch_sizes.append(batch_size)
        return FakeBatch(self)

    def rows_for(self, keys, columns=None):
        return [(k, _select(self.rows[k], columns)) for k in keys if k in self.rows]

    def scan(self, row_start=None, row_stop=None, row_prefix=None, columns=None, filter=None,
             batch_size=None, limit=None, reverse=False):
        keys = sorted(self.rows, reverse=reverse)
        count = 0
        for key in keys:
            if row_prefix is not None and not key.startswith(row_prefix):
                continue
            if reverse:
                if row_start is not None and key > row_start:
                    continue
                if row_stop is not None and key <= row_stop:
                    break
            else:
                if row_start is not None and key < row_start:
                    continue
                if row_stop is not None and key >= row_stop:
                    break
            if limit is not None and count >= limit:
                break
            count += 1
            yield key, _select(self.rows[key], columns)


class TableView:
    """What `connection.table(name)` returns: the shared FakeTable, with happybase's multi-Get
    `rows(keys)`. Read the stored data with `FakeConnection.data(name)`."""

    def __init__(self, table):
        self._table = table

    def __getattr__(self, name):
        return getattr(self._table, name)

    def rows(self, keys, columns=None):
        return self._table.rows_for(keys, columns)


class FakeConnection:
    def __init__(self):
        self.tables = {}
        self.opened = 0

    def table(self, name):
        return TableView(self.tables.setdefault(name, FakeTable()))

    def close(self):
        pass

    def connect(self, _settings=None):
        """Use as `connect_to=fake.connect`: every session gets this same in-memory HBase."""
        self.opened += 1
        return self

    def data(self, name):
        return self.tables.setdefault(name, FakeTable()).rows
