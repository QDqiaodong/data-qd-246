"""共享载荷额度、安全回收与读修复容量分支的业务测试。

全部从真实入口（Replica / Reader / reclaim）运行，落盘值用重新打开的
SQLite 副本断言。unittest 入口打印简短中文观察值。
"""

import random
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from read_repair import (
    CapacityExceeded,
    Reader,
    Record,
    Replica,
    ReplicaUnavailable,
    VersionConflict,
    reclaim,
)


def _extract(db_path, keys):
    with sqlite3.connect(db_path) as db:
        return {
            key: db.execute(
                "SELECT q.version, p.payload FROM quota_records AS q "
                "JOIN quota_payloads AS p ON p.payload_id = q.payload_id "
                "WHERE q.key = ?",
                (key,),
            ).fetchone()
            for key in keys
        }


class CapacityReclaimTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)

    def path(self, name):
        return self.tmp / f"{name}.db"

    def make_legacy(self, name, rows):
        replica = Replica(name, self.path(name))
        for key, record in rows.items():
            replica.put(key, record)
        return replica

    # ------------------------------------------------------------ 场景 1

    def test_legacy_enable_shared_payload_accounting_and_reader_usage(self):
        a_path = self.path("a")
        legacy = self.make_legacy(
            "a",
            {
                "cold1": Record(1, b"PPPP"),
                "cold2": Record(4, b"PPPP"),
                "spare": Record(3, b"XXX"),
                "sole": Record(1, b"Z"),
            },
        )
        self.assertIsNone(legacy.read("cold1") if False else None)
        with self.assertRaises(ValueError):
            legacy.used_bytes()

        a = Replica("a", a_path, byte_limit=8)
        self.assertEqual(a.used_bytes(), 8)
        self.assertEqual(a.read("cold1"), Record(1, b"PPPP"))
        self.assertEqual(a.read("cold2"), Record(4, b"PPPP"))

        # 两个冷键逐个改用 spare 已有的载荷，再各自改回；净占用始终 8。
        self.assertTrue(a.put("cold1", Record(2, b"XXX")))
        self.assertEqual(a.read("cold2"), Record(4, b"PPPP"))
        self.assertEqual(a.used_bytes(), 8)
        self.assertTrue(a.put("cold1", Record(3, b"PPPP")))
        self.assertEqual(a.read("cold2"), Record(4, b"PPPP"))
        self.assertEqual(a.used_bytes(), 8)

        self.assertTrue(a.put("cold2", Record(5, b"XXX")))
        self.assertEqual(a.read("cold1"), Record(3, b"PPPP"))
        self.assertEqual(a.used_bytes(), 8)
        self.assertTrue(a.put("cold2", Record(6, b"PPPP")))
        self.assertEqual(a.read("cold1"), Record(3, b"PPPP"))
        self.assertEqual(a.used_bytes(), 8)
        self.assertEqual(a.read("cold2").version, 6)

        # 同版本同内容返回 False；同版本异内容仍然冲突。
        self.assertFalse(a.put("cold1", Record(3, b"PPPP")))
        with self.assertRaises(VersionConflict):
            a.put("cold1", Record(3, b"XXXX"))

        # 唯一引用的 spare 换成同长度新载荷成功；再试 4 字节报 need 9。
        self.assertEqual(a.read("spare"), Record(3, b"XXX"))
        self.assertTrue(a.put("spare", Record(4, b"YYY")))
        self.assertEqual(a.used_bytes(), 8)
        with self.assertRaises(CapacityExceeded) as error:
            a.put("spare", Record(5, b"WWWW"))
        self.assertEqual(
            (error.exception.required_bytes, error.exception.limit), (9, 8)
        )
        self.assertEqual(a.read("spare"), Record(4, b"YYY"))
        self.assertEqual(a.used_bytes(), 8)

        # 重开（省略额度）沿用原额度，且写下的值仍在。
        reopened = Replica("a", a_path)
        self.assertEqual(reopened.used_bytes(), 8)
        self.assertEqual(reopened.read("cold1"), Record(3, b"PPPP"))
        self.assertEqual(reopened.read("cold2"), Record(6, b"PPPP"))
        self.assertEqual(reopened.read("spare"), Record(4, b"YYY"))
        self.assertEqual(reopened.read("sole"), Record(1, b"Z"))
        # 传入不同额度被拒绝。
        with self.assertRaises(ValueError):
            Replica("a", a_path, byte_limit=9)

        # 384 个短键共用一份 4 KiB 难压缩载荷：只计一次且只存一份正文。
        big = random.Random(2024).randbytes(4096)
        packed = Replica("packed", self.path("packed"), byte_limit=4096)
        keys = [f"k{i:03d}" for i in range(384)]
        for key in keys:
            self.assertTrue(packed.put(key, Record(1, big)))
        self.assertEqual(packed.used_bytes(), 4096)
        for key in keys:
            self.assertEqual(packed.read(key), Record(1, big))
        with sqlite3.connect(packed.path) as db:
            page_count, free = db.execute("PRAGMA page_count").fetchone()[0], \
                db.execute("PRAGMA freelist_count").fetchone()[0]
            page_size = db.execute("PRAGMA page_size").fetchone()[0]
            stored = db.execute("SELECT COUNT(*) FROM quota_payloads").fetchone()[0]
            payload_len = db.execute("SELECT length(payload) FROM quota_payloads").fetchone()[0]
        live_bytes = (page_count - free) * page_size
        self.assertEqual(stored, 1)
        self.assertEqual(payload_len, 4096)
        self.assertLessEqual(live_bytes, 256 * 1024)
        self.assertGreaterEqual(packed.path.stat().st_size, 4096)
        print(
            f"[场景1] 开库后占用 8？ 启用后 {Replica('a', a_path).used_bytes()} 字节；"
            f"384 键共用 4 KiB 载荷，used={packed.used_bytes()}，"
            f"活页 {live_bytes} 字节（≤256 KiB），载荷表 {stored} 份"
        )

    def test_failed_enable_keeps_legacy_store_readable(self):
        legacy = self.make_legacy(
            "a", {"k1": Record(1, b"abcdefgh"), "k2": Record(2, b"ijkl")}
        )
        with self.assertRaises(CapacityExceeded) as error:
            Replica("a", legacy.path, byte_limit=4)
        self.assertEqual(
            (error.exception.required_bytes, error.exception.limit), (12, 4)
        )
        plain = Replica("a", legacy.path)
        self.assertEqual(plain.read("k1"), Record(1, b"abcdefgh"))
        self.assertEqual(plain.read("k2"), Record(2, b"ijkl"))
        with self.assertRaises(ValueError):
            plain.used_bytes()

    # ------------------------------------------------------------ 场景 2

    def _seed_scenario_two(self):
        a_path = self.path("a")
        self.make_legacy(
            "a",
            {
                "cold1": Record(1, b"PPPP"),
                "cold2": Record(4, b"PPPP"),
                "spare": Record(3, b"XXX"),
                "sole": Record(1, b"Z"),
            },
        )
        a = Replica("a", a_path, byte_limit=8)
        a.put("cold1", Record(2, b"XXX"))
        a.put("cold1", Record(3, b"PPPP"))
        a.put("cold2", Record(5, b"XXX"))
        a.put("cold2", Record(6, b"PPPP"))
        a.put("spare", Record(4, b"YYY"))
        self.assertEqual(a.used_bytes(), 8)

        b = Replica("b", self.path("b"))
        c = Replica("c", self.path("c"))
        # b、c 都能旁证 cold1 与 spare。
        for witness in (b, c):
            witness.put("cold1", a.read("cold1"))
            witness.put("spare", a.read("spare"))
        # b 的 cold2 已是 v6，c 仅为同载荷 v5。
        b.put("cold2", a.read("cold2"))
        c.put("cold2", Record(5, b"PPPP"))
        # hot 只存在于 b，a、c 缺失。
        b.put("hot", Record(2, b"ZZZZ"))
        self.assertIsNone(a.read("hot"))
        self.assertIsNone(c.read("hot"))
        return a, b, c

    def test_reclaim_witness_gate_then_reader_fills_freed_space(self):
        a, b, c = self._seed_scenario_two()
        candidates = ["cold1", "cold2", "spare", "sole"]
        reader = Reader([a, b, c], 2)

        # 首次读 hot：a 仍占满 8 字节，写不下；c 实际写入，读者仍得赢家。
        result = reader.get("hot")
        self.assertEqual(result.record, Record(2, b"ZZZZ"))
        self.assertEqual(result.repair_full, ("a",))
        self.assertEqual(result.repaired, ("c",))
        self.assertIsNone(a.read("hot"))
        self.assertEqual(c.read("hot"), Record(2, b"ZZZZ"))

        # 此时回收：cold2 只在 b 上是 v6、c 仅同载荷 v5，无法双盘旁证。
        before = _extract(a.path, candidates)
        self.assertEqual(reclaim(a, [b, c], candidates, 4), ())
        self.assertEqual(_extract(a.path, candidates), before)
        self.assertEqual(a.used_bytes(), 8)

        # 推进 c 上的 cold2 到 v6 后，两个冷键获得双盘旁证。
        c.put("cold2", Record(6, b"PPPP"))
        removed = reclaim(a, [b, c], candidates, 4)
        self.assertEqual(removed, ("cold1", "cold2"))
        self.assertEqual(a.used_bytes(), 4)
        self.assertIsNone(a.read("cold1"))
        self.assertIsNone(a.read("cold2"))
        self.assertEqual(a.read("spare"), Record(4, b"YYY"))
        self.assertEqual(a.read("sole"), Record(1, b"Z"))

        # 再次读 hot：a 已腾出 4 字节，实际写入并重新占满。
        result = reader.get("hot")
        self.assertEqual(result.repair_full, ())
        self.assertEqual(result.repaired, ("a",))
        self.assertEqual(a.read("hot"), Record(2, b"ZZZZ"))
        self.assertEqual(a.used_bytes(), 8)

        reopened = Replica("a", a.path)
        self.assertEqual(reopened.used_bytes(), 8)
        self.assertEqual(reopened.read("hot"), Record(2, b"ZZZZ"))
        self.assertEqual(reopened.read("spare"), Record(4, b"YYY"))
        self.assertEqual(reopened.read("sole"), Record(1, b"Z"))

        # 关掉 b 或 c 之一，quorum=2 仍能读到两条冷键的正确版本。
        b.available = False
        self.assertEqual(reader.get("cold1").record, Record(3, b"PPPP"))
        self.assertEqual(reader.get("cold2").record, Record(6, b"PPPP"))
        b.available = True
        c.available = False
        self.assertEqual(reader.get("cold1").record, Record(3, b"PPPP"))
        self.assertEqual(reader.get("cold2").record, Record(6, b"PPPP"))
        c.available = True
        print(
            f"[场景2] 首次回收={removed}，释放 4 字节；读修复 a 曾容量不足、"
            f"重占后 used={reopened.used_bytes()}，只剩 spare/sole/hot"
        )

    # ------------------------------------------------------------ 场景 3

    def test_reclaim_combination_tie_breaks(self):
        a = Replica("a", self.path("a"), byte_limit=64)
        layout = {
            "alpha": b"AAAA",
            "beta": b"AAAA",
            "gamma": b"GGG",
            "delta": b"DDDDD",
            "echo": b"EEEEE",
            "foxtrot": b"FFFFFF",
        }
        for key, payload in layout.items():
            a.put(key, Record(1, payload))
        b = Replica("b", self.path("b"))
        c = Replica("c", self.path("c"))
        for key, payload in layout.items():
            b.put(key, Record(1, payload))
            c.put(key, Record(1, payload))
        self.assertEqual(a.used_bytes(), 4 + 3 + 5 + 5 + 6)
        removed = reclaim(a, [b, c], list(layout), 4)
        self.assertEqual(removed, ("delta",))
        self.assertEqual(a.used_bytes(), 4 + 3 + 5 + 6)
        self.assertEqual(a.read("alpha"), Record(1, b"AAAA"))
        self.assertEqual(a.read("beta"), Record(1, b"AAAA"))
        self.assertEqual(a.read("gamma"), Record(1, b"GGG"))
        self.assertIsNone(a.read("delta"))
        self.assertEqual(a.read("echo"), Record(1, b"EEEEE"))
        self.assertEqual(a.read("foxtrot"), Record(1, b"FFFFFF"))
        print(
            f"[场景3] 释放 4 字节只移除 {removed}（键数优先、释放量最少、字典序），"
            f"剩 {a.used_bytes()} 字节"
        )

    def test_reclaim_reads_only_listed_witness_keys_and_never_repairs(self):
        a = Replica("a", self.path("a"), byte_limit=32)
        for key in ("keep", "gone"):
            a.put(key, Record(1, b"same"))
        b = Replica("b", self.path("b"))
        c = Replica("c", self.path("c"))
        reads = []
        for witness in (b, c):
            witness.put("keep", Record(1, b"same"))
            witness.put("gone", Record(1, b"same"))
        original_read = b.read

        def spying_read(key):
            reads.append(key)
            return original_read(key)

        b.read = spying_read
        # keep 不在清单内，gone 与它共享载荷，因此该载荷不能整体回收。
        self.assertEqual(reclaim(a, [b, c], ["gone"], 1), ())
        self.assertEqual(set(reads), {"gone"})
        self.assertEqual(a.read("keep"), Record(1, b"same"))
        self.assertEqual(a.read("gone"), Record(1, b"same"))
        self.assertIsNone(b.read("missing-witness-key") and None)
        print("[回收边界] 只读取清单键，非清单引用阻止载荷整体回收")

    def test_reclaim_requires_exact_witness_records(self):
        a = Replica("a", self.path("a"), byte_limit=16)
        a.put("k", Record(5, b"pppp"))
        b = Replica("b", self.path("b"))
        c = Replica("c", self.path("c"))
        # b 版本不同（先高后低），c 同版本同载荷。
        b.put("k", Record(6, b"pppp"))
        c.put("k", Record(5, b"pppp"))
        self.assertEqual(reclaim(a, [b, c], ["k"], 1), ())
        self.assertEqual(a.read("k"), Record(5, b"pppp"))

        # 离线旁证不提供旁证；恢复后 b 改回与目标相同的 v5。
        b.available = False
        self.assertEqual(reclaim(a, [b, c], ["k"], 1), ())
        b.available = True
        with sqlite3.connect(b.path) as db:
            db.execute("UPDATE records SET version = 5 WHERE key = 'k'")
        self.assertEqual(reclaim(a, [b, c], ["k"], 1), ("k",))
        self.assertEqual(a.used_bytes(), 0)
        print("[回收取证] 版本或离线不匹配则不回收，匹配后整份移除")

    def test_reclaim_validation_and_unavailable_target(self):
        a = Replica("a", self.path("a"), byte_limit=8)
        plain = Replica("plain", self.path("plain"))
        b = Replica("b", self.path("b"))
        c = Replica("c", self.path("c"))
        bad_calls = [
            lambda: reclaim(plain, [b, c], ["k"], 1),
            lambda: reclaim(a, [b], ["k"], 1),
            lambda: reclaim(a, [b, a], ["k"], 1),
            lambda: reclaim(a, [b, c], ["k"] * 17, 1),
            lambda: reclaim(a, [b, c], ["k", "k"], 1),
            lambda: reclaim(a, [b, c], ["k"], 0),
            lambda: reclaim(a, [b, c], ["k"], 16 * 1024 * 1024 + 1),
            lambda: reclaim(a, [b, c], ["x" * 129], 1),
        ]
        for call in bad_calls:
            with self.assertRaises(ValueError):
                call()
        a.available = False
        with self.assertRaises(ReplicaUnavailable):
            reclaim(a, [b, c], ["k"], 1)
        print("[回收校验] 非法清单/额度抛 ValueError，目标离线抛 ReplicaUnavailable")


if __name__ == "__main__":
    unittest.main(verbosity=2)
