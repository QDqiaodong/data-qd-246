import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from read_repair import QuorumUnavailable, Reader, Record, Replica, VersionConflict


class ReadRepairTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.a, self.b, self.c = [Replica(name, Path(directory.name) / f"{name}.db") for name in "abc"]
        self.reader = Reader([self.a, self.b, self.c], 2)

    def test_repairs_stale_and_missing_records_on_disk(self):
        self.a.put("manifest", Record(3, b"blue"))
        self.b.put("manifest", Record(1, b"gray"))
        result = self.reader.get("manifest")
        self.assertEqual(result.record, Record(3, b"blue"))
        self.assertEqual(result.repaired, ("b", "c"))
        self.assertEqual(Replica("b", self.b.path).read("manifest"), result.record)
        self.assertEqual(self.c.read("manifest"), result.record)
        self.assertEqual(self.reader.get("manifest").repaired, ())

    def test_unavailable_replica_is_not_mistaken_for_missing(self):
        self.a.put("k", Record(2, b"present"))
        self.c.available = False
        self.assertEqual(self.reader.get("k").unavailable, ("c",))
        self.c.available = True
        self.assertIsNone(self.c.read("k"))

    def test_quorum_failure_has_no_writes(self):
        self.a.put("k", Record(3, b"new"))
        self.b.available = self.c.available = False
        with self.assertRaises(QuorumUnavailable) as error:
            self.reader.get("k")
        self.assertEqual((error.exception.observed, error.exception.required), (1, 2))
        self.b.available = True
        self.assertIsNone(self.b.read("k"))

    def test_conflicting_latest_revision_does_not_repair(self):
        self.a.put("k", Record(3, b"west"))
        self.b.put("k", Record(3, b"east"))
        with self.assertRaises(VersionConflict):
            self.reader.get("k")
        self.assertIsNone(self.c.read("k"))

    def test_missing_record_after_quorum_and_non_downgrade(self):
        self.assertIsNone(self.reader.get("absent").record)
        self.a.put("k", Record(9, b"high"))
        self.assertFalse(self.a.put("k", Record(8, b"low")))
        self.assertEqual(self.a.read("k"), Record(9, b"high"))

    def test_duplicate_storage_cannot_count_twice(self):
        with self.assertRaises(ValueError):
            Reader([self.a, Replica("alias", self.a.path)], 2)

    def test_invalid_key_cannot_create_unreadable_rows(self):
        for key in (None, "", b"manifest"):
            with self.assertRaises(ValueError):
                self.a.put(key, Record(1, b"ignored"))
            with self.assertRaises(ValueError):
                self.reader.get(key)
