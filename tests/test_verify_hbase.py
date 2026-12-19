"""The 8 HBase tables: one definition in hbase/init, the same one in the verify check."""

from pathlib import Path
import re
import unittest

from scripts.verify_ingestion import HBASE_TABLES, table_errors

INIT = Path(__file__).resolve().parents[1] / "hbase" / "init"


class HbaseTablesTests(unittest.TestCase):
    def test_check_matches_tables_rb(self):
        source = (INIT / "tables.rb").read_text(encoding="utf-8")
        created = {name: set(families.split())
                   for name, families in re.findall(r"^  '(\w+)' => \{ families: %w\[([^]]+)\]", source, re.M)}
        self.assertEqual(created, HBASE_TABLES)
        self.assertEqual(len(created), 8)

    def test_hadoop_init_prints_every_table(self):
        source = (INIT / "hadoop-init.sh").read_text(encoding="utf-8")
        listed = re.search(r"^TABLES='([^']+)'", source, re.M).group(1).split("|")
        self.assertEqual(set(listed), set(HBASE_TABLES))

    def test_missing_table_and_wrong_family_are_reported(self):
        self.assertEqual(table_errors(HBASE_TABLES), [])
        found = {**HBASE_TABLES, "articles": ["c"]}
        del found["runs"]
        self.assertEqual(table_errors(found), ["articles: families ['c']", "runs: missing"])


if __name__ == "__main__":
    unittest.main()
