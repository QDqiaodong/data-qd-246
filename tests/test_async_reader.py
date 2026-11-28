"""AsyncReader 的确定性业务测试。

全部时序由 ControlledTransport 的票据驱动，不使用睡眠或偶然线程时序；
落盘值用重新打开的 SQLite 副本断言。unittest 入口打印简短中文观察值。
"""

import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from read_repair import (
    QuorumUnavailable,
    Record,
    Replica,
    VersionConflict,
)
from async_reader import (
    MAX_CAPACITY,
    REPAIR_CONFLICT,
    REPAIR_SKIPPED,
    REPAIR_STORAGE_ERROR,
    REPAIR_UNAVAILABLE,
    REPAIR_WRITTEN,
    STATUS_CANCELLED,
    STATUS_QUORUM_UNAVAILABLE,
    STATUS_STORAGE_ERROR,
    STATUS_SUCCEEDED,
    STATUS_VERSION_CONFLICT,
    AsyncReader,
    ControlledTransport,
    ServiceBusy,
    ThreadedTransport,
)


class FaultReplica(Replica):
    """可对指定键的写入注入存储错误的副本夹具。"""

    def __init__(self, name, path):
        super().__init__(name, path)
        self.fail_put_keys = set()

    def put(self, key, record):
        if key in self.fail_put_keys:
            raise OSError(f"injected storage failure on {self.name}")
        return super().put(key, record)


class AsyncReaderTest(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        tmp = Path(self._tmp.name)
        self.a = FaultReplica("a", tmp / "a.db")
        self.b = FaultReplica("b", tmp / "b.db")
        self.c = FaultReplica("c", tmp / "c.db")
        self.replicas = [self.a, self.b, self.c]

    def reader(self, slots=2, auto_pump=False):
        self.transport = ControlledTransport()
        self.reader = AsyncReader(
            self.replicas, 2, slots, transport=self.transport, auto_pump=auto_pump
        )
        return self.reader

    def reopen(self, replica):
        return Replica(replica.name, replica.path)

    def settle(self, rounds=60):
        """手动模式下反复归还票据并派发，直到没有可发工作。"""

        for _ in range(rounds):
            ran = self.transport.run_all()
            self.reader.pump()
            if ran == 0 and self.transport.in_flight_tickets() == 0:
                return
        raise AssertionError("work did not settle within pump budget")

    def dispatch_kinds(self, round_id=None):
        return [
            evt.kind
            for evt in self.reader.dispatch_log()
            if round_id is None or evt.round_id == round_id
        ]

    # ------------------------------------------------------------ 主业务场景

    def test_full_foreground_cancel_overlap_rounds_and_repair_outcomes(self):
        key = "hot"
        self.a.put(key, Record(1, b"v1"))
        self.b.put(key, Record(2, b"v2"))
        self.c.put(key, Record(3, b"v3"))
        reader = self.reader(slots=2)

        # 两个同键请求先提交，再发出首轮 I/O，必须共用一轮、每盘只读一次。
        h1 = reader.submit(key)
        h2 = reader.submit(key)
        self.assertEqual(h1.round_id, h2.round_id)
        round1 = h1.round_id
        reader.pump()
        first_reads = [
            evt for evt in reader.dispatch_log() if evt.kind == "read"
        ]
        self.assertEqual(len(first_reads), 2)
        self.assertEqual({evt.round_id for evt in first_reads}, {round1})
        self.assertEqual(len({evt.replica for evt in first_reads}), 2)

        # a、b 的读取完成，c 的已派发读取暂停住。
        self.assertTrue(self.transport.run_one("read", "a", round1))
        self.assertTrue(self.transport.run_one("read", "b", round1))
        self.assertEqual(reader.stats()["in_flight"], 0)
        # 取消第一个请求，并提交第三个同键请求：此时首轮已派发，第三请求属新一轮。
        self.assertTrue(h1.cancel())
        h3 = reader.submit(key)
        round2 = h3.round_id
        self.assertNotEqual(round1, round2)

        # 受控夹具把 b 更新到版本 4（在新一轮读取取样之前）。
        self.b.put(key, Record(4, b"v4"))

        # 放行首轮 c 的读取并让首轮裁决（槽已空，需显式 pump 派发 c）。
        reader.pump()
        self.assertTrue(self.transport.run_one("read", "c", round1))
        r2 = h2.result()
        self.assertIsNotNone(r2)
        self.assertEqual(r2.record, Record(3, b"v3"))
        self.assertEqual(set(r2.observed), {"a", "b", "c"})
        self.assertEqual(h1.status(), STATUS_CANCELLED)
        self.assertIsNone(h1.result())

        # 第三请求必须发出自己的读取（不能复用上轮缓存），并收到版本 4。
        round2_reads = [
            evt
            for evt in reader.dispatch_log()
            if evt.kind == "read" and evt.round_id == round2
        ]
        self.assertTrue(round2_reads)
        # 只放行读票据，首轮修复写票据继续暂停（两次写都未完成）。
        guard = 0
        while h3.result() is None:
            if not self.transport.run_one("read", round_id=round2):
                reader.pump()  # 槽被在途读占着，放行后再派下一份
            guard += 1
            self.assertLess(guard, 50)
        r3 = h3.result()
        self.assertEqual(r3.record, Record(4, b"v4"))

        # 首轮成功在两次后台写都未完成时即可取得，修复目标是 a、b（旧盘）。
        self.assertEqual(set(h2.repair_targets()), {"a", "b"})
        self.assertFalse(h2.repairs_done())
        self.assertIsNone(h2.repair_outcome("a"))
        self.assertIsNone(h2.repair_outcome("b"))
        # 至少一份修复写已在途，且没有任何一份已完成。
        self.assertTrue(
            any(
                op.kind == "write" and op.round_id == round1
                for op in self.transport.pending()
            )
        )

        # 控制首轮后台写顺序：a 先报存储错误；b 之后应因版本 4 跳过。
        self.a.fail_put_keys.add(key)
        reader.pump()
        write_tickets = [
            op
            for op in self.transport.pending()
            if op.kind == "write" and op.round_id == round1
        ]
        self.assertEqual({op.replica for op in write_tickets}, {"a", "b"})
        self.assertTrue(self.transport.run_one("write", "a", round1))
        outcome_a = h2.repair_outcome("a")
        self.assertEqual(outcome_a.status, REPAIR_STORAGE_ERROR)
        # a 的失败不能吞掉 b 的工作。
        self.assertTrue(self.transport.run_one("write", "b", round1))
        outcome_b = h2.repair_outcome("b")
        self.assertEqual(outcome_b.status, REPAIR_SKIPPED)
        self.assertTrue(h2.repairs_done())

        # 下一轮修复改变这些盘之前断言实际落盘值。
        self.assertEqual(self.reopen(self.a).read(key), Record(1, b"v1"))
        self.assertEqual(self.reopen(self.b).read(key), Record(4, b"v4"))
        # 已交付的前台成功不被后台失败改写。
        self.assertEqual(h2.result().record, Record(3, b"v3"))

        # 第二轮以版本 4 裁决：a(v1)、c(v3) 为旧盘，b 已是版本 4 不在目标内。
        self.assertEqual(set(h3.repair_targets()), {"a", "c"})
        self.a.fail_put_keys.discard(key)
        self.settle()
        self.assertEqual(h3.repair_outcome("a").status, REPAIR_WRITTEN)
        self.assertEqual(h3.repair_outcome("c").status, REPAIR_WRITTEN)
        self.assertEqual(self.reopen(self.a).read(key), Record(4, b"v4"))
        self.assertEqual(self.reopen(self.c).read(key), Record(4, b"v4"))

        # 每个盘在各自轮次里物理读取恰好一次。
        for rid in (round1, round2):
            reads = [
                evt
                for evt in reader.dispatch_log()
                if evt.kind == "read" and evt.round_id == rid
            ]
            self.assertEqual(
                sorted(evt.replica for evt in reads), ["a", "b", "c"]
            )
        # 取消终态句柄再次取消不改变状态。
        self.assertFalse(h1.cancel())
        self.assertTrue(h1.done() and h1.cancelled())

        peak = reader.stats()["peak_in_flight"]
        self.assertLessEqual(peak, 2)
        print(
            f"[主场景] 取消 h1={h1.status()}；请求2读到版本 {r2.record.version}，"
            f"请求3读到版本 {r3.record.version}；派发 {len(reader.dispatch_log())} 次、"
            f"槽峰值 {peak}；后台 a={outcome_a.status}、b={outcome_b.status}；"
            f"落盘 a=v{self.reopen(self.a).read(key).version}、"
            f"b=v{self.reopen(self.b).read(key).version}"
        )

    # ------------------------------------------------------------ 取消语义

    def test_fully_cancelled_round_dispatches_no_repairs_and_keeps_slots(self):
        key = "cancel-all"
        self.a.put(key, Record(1, b"x"))
        reader = self.reader(slots=2)
        h1 = reader.submit(key)
        h2 = reader.submit(key)
        reader.pump()
        self.assertEqual(reader.stats()["in_flight"], 2)
        # 已派发读取未结束时取消全部：在途 I/O 不能提前释放槽。
        h1.cancel()
        h2.cancel()
        self.assertEqual(reader.stats()["in_flight"], 2)
        self.assertEqual(h1.status(), STATUS_CANCELLED)
        # 不再派发新读取（第三个盘无票据）。
        before = len(self.transport.pending())
        reader.pump()
        self.assertEqual(len(self.transport.pending()), before)
        # 在途读取全部归还后也不派修复。
        self.transport.run_all()
        reader.pump()
        self.transport.run_all()
        self.assertEqual(self.dispatch_kinds("write"), [])
        self.assertEqual(reader.stats()["in_flight"], 0)
        # 轮名额随最后在途 I/O 归还而释放。
        self.assertEqual(reader.stats()["open_rounds"], 0)
        # 没有任何盘被写入。
        for replica in self.replicas:
            if replica is not self.a:
                self.assertIsNone(self.reopen(replica).read(key))
        print("[整轮取消] 在途读占槽至结束，归还后无任何修复派发")

    def test_cancel_does_not_revive_and_callback_fires_once(self):
        key = "cb"
        reader = self.reader(slots=2)
        events = []
        h = reader.submit(key, on_complete=lambda req: events.append(req.status()))
        h.cancel()
        self.transport.run_all()
        reader.pump()
        self.transport.run_all()
        self.assertEqual(h.status(), STATUS_CANCELLED)
        self.assertEqual(events, [STATUS_CANCELLED])
        h.cancel()
        self.assertEqual(events, [STATUS_CANCELLED])
        print("[取消回调] 取消句柄不复活，回调恰好一次")

    # ------------------------------------------------------------ 失败轮不写盘

    def test_quorum_unavailable_round_writes_nothing(self):
        key = "quorum"
        self.a.put(key, Record(2, b"present"))
        self.b.available = False
        self.c.available = False
        reader = self.reader(slots=3)
        h = reader.submit(key)
        reader.pump()
        self.transport.run_all()
        reader.pump()
        self.transport.run_all()
        self.assertEqual(h.status(), STATUS_QUORUM_UNAVAILABLE)
        error = h.result()
        self.assertIsInstance(error, QuorumUnavailable)
        self.assertEqual((error.observed, error.required), (1, 2))
        self.assertEqual(self.dispatch_kinds("write"), [])
        self.assertIsNone(self.reopen(self.b).read(key))
        self.assertIsNone(self.reopen(self.c).read(key))
        print("[裁决失败-失联] quorum 1/2 → 失败轮零写盘")

    def test_version_conflict_round_writes_nothing(self):
        key = "conflict"
        self.a.put(key, Record(3, b"west"))
        self.b.put(key, Record(3, b"east"))
        reader = self.reader(slots=3)
        h = reader.submit(key)
        reader.pump()
        self.transport.run_all()
        reader.pump()
        self.transport.run_all()
        self.assertEqual(h.status(), STATUS_VERSION_CONFLICT)
        self.assertIsInstance(h.result(), VersionConflict)
        self.assertEqual(self.dispatch_kinds("write"), [])
        self.assertIsNone(self.reopen(self.c).read(key))
        print("[裁决失败-冲突] 同最高版本不同载荷 → 失败轮零写盘")

    def test_storage_error_is_not_disguised_as_offline_or_empty(self):
        key = "ioerr"
        self.a.put(key, Record(1, b"a"))
        self.b.put(key, Record(1, b"a"))
        reader = self.reader(slots=3)

        original_read = self.c.read

        def broken_read(k):
            raise OSError("injected read failure")

        self.c.read = broken_read
        h = reader.submit(key)
        reader.pump()
        self.transport.run_all()
        reader.pump()
        self.transport.run_all()
        self.c.read = original_read
        self.assertEqual(h.status(), STATUS_STORAGE_ERROR)
        self.assertEqual(self.dispatch_kinds("write"), [])
        print("[存储错误] 读 I/O 错误以存储失败终结，不冒充离线/空值且不修复")

    # ------------------------------------------------------------ 修复结果分类

    def test_repair_outcomes_are_reported_separately(self):
        key = "repairs"
        self.a.put(key, Record(5, b"v5"))
        # c 为空盘修复目标；b 在读裁决之后、修复写入之前被置为离线。
        reader = self.reader(slots=3)
        h = reader.submit(key)
        reader.pump()
        self.transport.run_all()  # 三份读完成，裁决成功，修复目标 b、c
        self.assertEqual(set(h.repair_targets()), {"b", "c"})
        self.b.available = False
        self.settle()
        self.assertEqual(h.repair_outcome("c").status, REPAIR_WRITTEN)
        self.assertEqual(h.repair_outcome("b").status, REPAIR_UNAVAILABLE)
        self.assertTrue(h.repairs_done())
        self.assertEqual(self.reopen(self.c).read(key), Record(5, b"v5"))
        # 离线恢复后该轮不自动重试。
        self.b.available = True
        self.assertIsNone(self.reopen(self.b).read(key))
        print(
            "[修复分类] c=written、b=unavailable，单个目标失败不影响其他目标且不自动重试"
        )

    def test_repair_conflict_is_reported(self):
        key = "same-version-conflict"
        self.a.put(key, Record(4, b"alpha"))
        # b 为空盘，裁决后用 sqlite 直写同版本不同载荷，模拟外部并发变更。
        reader = self.reader(slots=2)
        h = reader.submit(key)
        reader.pump()
        self.transport.run_all()
        reader.pump()
        self.transport.run_all()
        self.assertIn("b", h.repair_targets())
        with sqlite3.connect(self.b.path) as db:
            db.execute(
                "INSERT INTO records VALUES (?, ?, ?)", (key, 4, b"beta")
            )
        self.settle()
        self.assertEqual(h.repair_outcome("b").status, REPAIR_CONFLICT)
        self.assertEqual(self.reopen(self.b).read(key), Record(4, b"beta"))
        # 前台成功记录不变。
        self.assertEqual(h.result().record, Record(4, b"alpha"))
        print("[修复冲突] 同版本不同载荷报 conflict，不覆盖且不改写前台成功")

    # ------------------------------------------------------------ 公平性与槽位

    def test_fairness_each_class_advances_within_four_dispatches(self):
        # 两类工作持续有待发操作并持续归还槽：任意连续四次派发每类至少一次，
        # 且在途 I/O 不超过槽数、有空槽时不空转。
        reader = self.reader(slots=2)
        # 多个键只有 a 有记录：每个成功轮都产生 b、c 两个修复写，写队列持续有积压；
        # 再追加空键轮保证读队列同样持续有活。
        for i in range(4):
            self.a.put(f"w{i}", Record(3, f"p{i}".encode()))
        handles = [reader.submit(f"w{i}") for i in range(4)]
        handles += [reader.submit(f"r{i}") for i in range(4)]
        steps = 0
        while not all(h.repairs_done() for h in handles) and steps < 300:
            before = len(reader.dispatch_log())
            reader.pump()  # 有可发工作就必须派发，空槽不得浪费
            after = len(reader.dispatch_log())
            stats = reader.stats()
            if after == before:
                self.assertEqual(self.transport.in_flight_tickets(), 0)
                self.assertEqual(stats["in_flight"], 0)
            self.assertLessEqual(stats["in_flight"], stats["slots"])
            self.transport.run_all()  # 全部完成、归还槽后进入下一轮
            steps += 1
        self.assertTrue(all(h.repairs_done() for h in handles))
        kinds = self.dispatch_kinds()
        self.assertIn("read", kinds)
        self.assertIn("write", kinds)
        # 首个写派发起进入两类共存窗口：之后读队列（r 键）与写积压都长期有活，
        # 任意连续四次实际派发中每类至少一次。
        first_write = kinds.index("write")
        mixed = kinds[first_write:]
        self.assertIn("read", mixed)
        for window in range(len(mixed) - 3):
            block = mixed[window:window + 4]
            self.assertIn("read", block)
            self.assertIn("write", block)
        self.assertLessEqual(reader.stats()["peak_in_flight"], 2)
        writes = [
            (evt.round_id, evt.replica)
            for evt in reader.dispatch_log()
            if evt.kind == "write"
        ]
        self.assertEqual(len(writes), len(set(writes)))
        print(
            f"[公平性] 派发序列长度 {len(kinds)}，读 {kinds.count('read')} 次、"
            f"写 {kinds.count('write')} 次，槽峰值 {reader.stats()['peak_in_flight']}"
        )

    def test_single_class_may_use_all_slots(self):
        reader = self.reader(slots=3)
        handles = [reader.submit(f"solo{i}") for i in range(3)]
        reader.pump()
        self.assertEqual(reader.stats()["in_flight"], 3)
        self.assertEqual(set(self.dispatch_kinds()), {"read"})
        self.settle()
        for h in handles:
            self.assertEqual(h.status(), STATUS_SUCCEEDED)
        print("[单类独占] 只有读取时三份读一次性占满 3 个槽")

    # ------------------------------------------------------------ 容量背压

    def test_capacity_limit_rejects_then_accepts_after_release(self):
        reader = self.reader(slots=1)
        # 32 = 句柄 + 轮次合计；每个新键各占 1 轮 + 1 句柄 = 2 名额。
        handles = []
        for i in range(MAX_CAPACITY // 2):
            handles.append(reader.submit(f"key-{i}"))
        with self.assertRaises(ServiceBusy):
            reader.submit("one-too-many")
        # 完成并释放一批后可继续接受。
        self.settle()
        for h in handles:
            self.assertTrue(h.done())
            self.assertTrue(h.release())
        extra = reader.submit("after-release")
        self.assertIsInstance(extra, type(handles[0]))
        print("[容量背压] 32 名额耗尽立即 ServiceBusy，释放后恢复受理")

    def test_released_handles_keep_inflight_round_capacity_until_io_ends(self):
        reader = self.reader(slots=1)
        h = reader.submit("held")
        reader.pump()
        # 读取在途、句柄未终态：release 无效。
        self.assertFalse(h.release())
        self.transport.run_all()
        self.settle()
        self.assertTrue(h.done())
        # 无修复轮：轮随最后在途 I/O 结束释放；句柄仍占名额直到 release。
        self.assertEqual(reader.stats()["open_rounds"], 0)
        before = reader.stats()["capacity_used"]
        self.assertTrue(h.release())
        self.assertEqual(reader.stats()["capacity_used"], before - 1)
        print("[名额释放] 在途轮不因句柄释放绕过容量，终态句柄释放才归还名额")

    def test_committed_repair_survives_handle_release(self):
        key = "detached"
        self.a.put(key, Record(7, b"v7"))
        reader = self.reader(slots=2)
        h = reader.submit(key)
        self.settle()
        targets = h.repair_targets()
        self.assertTrue(targets)
        # 成功已交付后释放全部句柄，已承诺修复仍要推进。
        self.assertTrue(h.release())
        self.settle()
        for replica in self.replicas:
            self.assertEqual(self.reopen(replica).read(key), Record(7, b"v7"))
        print("[句柄释放] 释放句柄不丢弃已承诺修复，后台写仍落盘")

    def test_cancel_after_success_does_not_touch_committed_repair(self):
        key = "committed"
        self.a.put(key, Record(6, b"v6"))
        reader = self.reader(slots=2)
        h = reader.submit(key)
        # 裁决成功、修复写尚未全部完成。
        reader.pump()
        self.transport.run_all()
        reader.pump()
        self.transport.run_all()
        self.assertIsNotNone(h.result())
        self.assertTrue(h.repair_targets())
        # 成功后的取消请求被拒绝，已承诺修复照常完成。
        self.assertFalse(h.cancel())
        self.assertFalse(h.cancelled())
        self.settle()
        self.assertTrue(h.repairs_done())
        for replica in self.replicas:
            self.assertEqual(self.reopen(replica).read(key), Record(6, b"v6"))
        print("[成功后取消] 取消被拒绝，已承诺修复照常落盘")

    # ------------------------------------------------------------  coalescing 边界

    def test_requests_after_first_read_start_new_overlapping_round(self):
        key = "waves"
        self.a.put(key, Record(1, b"v1"))
        reader = self.reader(slots=1)
        h1 = reader.submit(key)
        h2 = reader.submit(key)
        reader.pump()  # 首轮首读已发出
        h3 = reader.submit(key)
        self.assertEqual(h1.round_id, h2.round_id)
        self.assertNotEqual(h2.round_id, h3.round_id)
        # 两轮读取可重叠：首轮 a 在途时，第二轮也能排队并在槽归还后派发。
        self.settle()
        for h in (h1, h2, h3):
            self.assertTrue(h.done())
            self.assertNotEqual(h.status(), STATUS_CANCELLED)
        round_ids = {evt.round_id for evt in reader.dispatch_log() if evt.kind == "read"}
        self.assertEqual(round_ids, {h1.round_id, h3.round_id})
        print("[轮次边界] 首读之后提交的同键请求属新一轮，读取可重叠且不复用缓存")

    def test_double_submit_is_not_retry_and_has_independent_handles(self):
        reader = self.reader(slots=2)
        h1 = reader.submit("twice")
        h2 = reader.submit("twice")
        self.assertNotEqual(h1.request_id, h2.request_id)
        self.assertEqual(h1.round_id, h2.round_id)
        self.settle()
        # 两个独立句柄各自拿到一致结果；成功后取消被拒绝，互不影响。
        self.assertEqual(h1.status(), STATUS_SUCCEEDED)
        self.assertEqual(h2.status(), STATUS_SUCCEEDED)
        self.assertFalse(h1.cancel())
        self.assertEqual(h2.status(), STATUS_SUCCEEDED)
        print("[独立句柄] 同键两次提交是两个句柄而非重试，结果一致")

    def test_key_and_payload_limits(self):
        reader = self.reader()
        with self.assertRaises(ValueError):
            reader.submit("x" * 129)
        big = Record(1, b"z" * (4 * 1024 + 1))
        self.a.put("big", big)
        h = reader.submit("big")
        reader.pump()
        self.transport.run_all()
        reader.pump()
        self.transport.run_all()
        self.assertEqual(h.status(), STATUS_STORAGE_ERROR)
        print("[约定上限] 128 字符键拒绝、超 4 KiB 载荷以存储失败终结")

    # ------------------------------------------------------------ 线程传输冒烟

    def test_threaded_transport_end_to_end(self):
        key = "threaded"
        self.a.put(key, Record(2, b"v2"))
        transport = ThreadedTransport()
        reader = AsyncReader(self.replicas, 2, 2, transport=transport)
        try:
            handles = [reader.submit(key) for _ in range(6)]
            reader.drain(timeout=10)
            for h in handles:
                self.assertTrue(h.done())
                self.assertEqual(h.status(), STATUS_SUCCEEDED)
            self.assertLessEqual(reader.stats()["peak_in_flight"], 2)
            for replica in self.replicas:
                self.assertEqual(
                    self.reopen(replica).read(key), Record(2, b"v2")
                )
        finally:
            reader.close()
        print(
            f"[线程传输] 真实线程端到端完成，槽峰值 {reader.stats()['peak_in_flight']}"
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
