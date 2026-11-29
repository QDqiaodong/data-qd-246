"""整版发布与读修复的业务测试。

全部从公开入口（ReleaseStore.publish / get_many）运行，落盘值用重新打开
的 SQLite 副本断言；提交中断用 fork 子进程在 checkpoint 直接退出复现。
unittest 入口打印简短中文观察值。
"""

import multiprocessing
import os
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from read_repair import (
    CapacityExceeded,
    QuorumUnavailable,
    Record,
    Replica,
    ReplicaUnavailable,
    VersionConflict,
)
from release_store import (
    GenerationMismatch,
    ReleaseInconsistent,
    ReleaseStore,
    StaleReplica,
)

GEN0 = {
    "schema": Record(1, b"PPPP"),
    "rules": Record(1, b"PPPP"),
    "side": Record(1, b"SSS"),
}
CHANGES_V2 = {"schema": Record(2, b"QQQQQ"), "rules": Record(2, b"QQQQQ")}


def _publish_child(state_path, specs, expected, changes, targets, exit_point):
    """子进程：发布到指定 checkpoint 直接退出，模拟发布进程故障。"""

    replicas = [
        Replica(name, path, byte_limit=limit) for name, path, limit in specs
    ]
    store = ReleaseStore(state_path, replicas)

    def checkpoint(point):
        if point == exit_point:
            os._exit(0)

    try:
        store.publish(expected, changes, targets, checkpoint=checkpoint)
    finally:
        os._exit(2)  # 未在指定点退出说明流程偏离预期


class ReleaseStoreTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.state = self.tmp / "release.state"

    def path(self, name):
        return self.tmp / f"{name}.db"

    def seed_replica(self, name, limit, records=GEN0):
        replica = (
            Replica(name, self.path(name), byte_limit=limit)
            if limit is not None
            else Replica(name, self.path(name))
        )
        for key, record in records.items():
            replica.put(key, record)
        return replica

    def open_store(self, limits=(8, 8, 8), available=(True, True, True)):
        replicas = []
        for name, limit, flag in zip("abc", limits, available):
            replica = (
                Replica(name, self.path(name), byte_limit=limit)
                if limit is not None
                else Replica(name, self.path(name))
            )
            replica.available = flag
            replicas.append(replica)
        return ReleaseStore(self.state, replicas)

    def seed_generation_zero(self, limits=(8, 8, 8)):
        for name, limit in zip("abc", limits):
            self.seed_replica(name, limit)
        store = self.open_store(limits)
        self.assertEqual(store.generation, 0)
        return store

    def run_exit_publish(self, expected, changes, targets, exit_point, limits=(8, 8, 8)):
        specs = [(name, str(self.path(name)), limit) for name, limit in zip("abc", limits)]
        ctx = multiprocessing.get_context("fork")
        proc = ctx.Process(
            target=_publish_child,
            args=(str(self.state), specs, expected, changes, targets, exit_point),
        )
        proc.start()
        proc.join(30)
        self.assertEqual(proc.exitcode, 0)

    # ------------------------------------------------------------ 必测场景 1

    def test_scenario_1_two_exits_repair_and_followup_publish(self):
        self.seed_generation_zero()

        # 第一次发布：进程在 between_targets 退出，提交决定未发生。
        self.run_exit_publish(0, CHANGES_V2, ("a", "b"), "between_targets")

        # 重开，b 离线：从 a、c 交付第 0 版的三个旧值。
        store = self.open_store(available=(True, False, True))
        self.assertEqual(store.generation, 0)
        result = store.get_many(["schema", "rules", "side"])
        self.assertEqual(result.generation, 0)
        self.assertEqual(
            result.records,
            (Record(1, b"PPPP"), Record(1, b"PPPP"), Record(1, b"SSS")),
        )
        self.assertEqual(result.observed, ("a", "c"))
        self.assertEqual(result.unavailable, ("b",))
        self.assertEqual(result.repaired, ())
        first_read = result.generation

        # 恢复 b，用同一请求重试：这次进程在 after_commit 退出。
        self.run_exit_publish(0, CHANGES_V2, ("a", "b"), "after_commit")

        # 重开仍让 b 离线：旧整版号的重试须报实际为 1。
        store = self.open_store(available=(True, False, True))
        self.assertEqual(store.generation, 1)
        with self.assertRaises(GenerationMismatch) as error:
            store.publish(0, CHANGES_V2, ("a", "b"))
        self.assertEqual(error.exception.actual, 1)
        self.assertEqual(error.exception.expected, 0)

        # 只读 schema：交付第 1 版 v2，并真正修好 c。
        result = store.get_many(["schema"])
        self.assertEqual(result.generation, 1)
        self.assertEqual(result.records, (Record(2, b"QQQQQ"),))
        self.assertEqual(result.repaired, ("c",))
        self.assertEqual(result.unavailable, ("b",))
        second_read = result.generation

        # 重开 c 核对：rules 也到 v2（整版修复，不止所读键），占用 8。
        reopened_c = Replica("c", self.path("c"), byte_limit=8)
        self.assertEqual(reopened_c.read("schema"), Record(2, b"QQQQQ"))
        self.assertEqual(reopened_c.read("rules"), Record(2, b"QQQQQ"))
        self.assertEqual(reopened_c.read("side"), Record(1, b"SSS"))
        self.assertEqual(reopened_c.used_bytes(), 8)

        # a 离线、b 恢复：只在 b、c 上把 side 推进到 v2，载荷不变。
        store = self.open_store(available=(False, True, True))
        generation = store.publish(1, {"side": Record(2, b"SSS")}, ("b", "c"))
        self.assertEqual(generation, 2)

        # b 离线、a 恢复：c 是唯一持有第 2 版的响应盘，读者拿到三个 v2，
        # 这次实际修复 a。
        store = self.open_store(available=(True, False, True))
        result = store.get_many(["schema", "rules", "side"])
        self.assertEqual(result.generation, 2)
        self.assertEqual(
            result.records,
            (Record(2, b"QQQQQ"), Record(2, b"QQQQQ"), Record(2, b"SSS")),
        )
        self.assertEqual(result.observed, ("a", "c"))
        self.assertEqual(result.unavailable, ("b",))
        self.assertEqual(result.repaired, ("a",))
        reopened_a = Replica("a", self.path("a"), byte_limit=8)
        self.assertEqual(reopened_a.read("side"), Record(2, b"SSS"))
        self.assertEqual(reopened_a.used_bytes(), 8)

        # 只留一份盘可用：响应不足，拒绝读取。
        store = self.open_store(available=(False, False, True))
        with self.assertRaises(QuorumUnavailable) as error:
            store.get_many(["schema"])
        self.assertEqual((error.exception.observed, error.exception.required), (1, 2))

        print(
            f"[整版场景1] between_targets 退出后读到第 {first_read} 版旧值；"
            f"after_commit 退出后旧号重试报实际第 1 版，读 schema 交付第 {second_read} 版"
            f"并修复 c（重开 rules=v2、占用 8）；side v2 在 b、c 发布得第 {generation} 版；"
            f"末次从 a、c 读三个 v2 并修复 a；单盘可用按 1/2 拒绝"
        )

    # ------------------------------------------------------------ 必测场景 2

    def test_scenario_2_capacity_rejection_and_repair_full(self):
        self.seed_generation_zero(limits=(8, 8, 7))

        # 指定 a、c 发版：c 的最终镜像需 8 字节，超限拒绝，两盘仍在第 0 版。
        store = self.open_store(limits=(8, 8, 7))
        with self.assertRaises(CapacityExceeded) as error:
            store.publish(0, CHANGES_V2, ("a", "c"))
        self.assertEqual(
            (error.exception.required_bytes, error.exception.limit), (8, 7)
        )
        self.assertEqual(store.generation, 0)
        for name in ("a", "c"):
            replica = Replica(name, self.path(name))
            self.assertEqual(replica.read("schema"), Record(1, b"PPPP"))
            self.assertEqual(replica.read("rules"), Record(1, b"PPPP"))
            self.assertEqual(replica.read("side"), Record(1, b"SSS"))
        self.assertEqual(Replica("a", self.path("a")).used_bytes(), 7)
        self.assertEqual(Replica("c", self.path("c")).used_bytes(), 7)

        # 改由 a、b 发布成功；b 离线后从 a、c 只查 schema，仍交付第 1 版。
        self.assertEqual(store.publish(0, CHANGES_V2, ("a", "b")), 1)
        store = self.open_store(limits=(8, 8, 7), available=(True, False, True))
        result = store.get_many(["schema"])
        self.assertEqual(result.generation, 1)
        self.assertEqual(result.records, (Record(2, b"QQQQQ"),))
        self.assertEqual(result.repaired, ())
        self.assertEqual(result.repair_full, ("c",))

        # 重开检查 c：旧键与 7 字节占用均保留。
        reopened_c = Replica("c", self.path("c"))
        self.assertEqual(reopened_c.read("schema"), Record(1, b"PPPP"))
        self.assertEqual(reopened_c.read("rules"), Record(1, b"PPPP"))
        self.assertEqual(reopened_c.read("side"), Record(1, b"SSS"))
        self.assertEqual(reopened_c.used_bytes(), 7)

        # c 仍滞后：指定 a、c 发布下一版被拒并列出 c。
        with self.assertRaises(StaleReplica) as stale:
            store.publish(1, {"side": Record(2, b"SSS")}, ("a", "c"))
        self.assertEqual(stale.exception.replicas, ("c",))

        print(
            "[整版场景2] a、c 发版因需 8 字节超限被拒（限额 7），两盘留在第 0 版；"
            "改由 a、b 发布后只读 schema 仍交付第 1 版，c 列入 repair_full；"
            f"重开 c 保留 v1 三键与 {reopened_c.used_bytes()} 字节；"
            f"滞后盘 {stale.exception.replicas} 拒绝下一版"
        )

    # ------------------------------------------------------------ 托管与配置

    def test_first_hosting_requires_identical_available_replicas(self):
        self.seed_replica("a", 8, {"k": Record(1, b"X")})
        self.seed_replica("b", 8, {"k": Record(1, b"Y")})
        self.seed_replica("c", 8, {"k": Record(1, b"X")})
        with self.assertRaises(ValueError):
            self.open_store()
        self.assertFalse(self.state.exists())

        # 初值改一致后（重建 b 的库），有盘离线仍拒绝托管。
        self.path("b").unlink()
        self.seed_replica("b", 8, {"k": Record(1, b"X")})
        with self.assertRaises(ReplicaUnavailable):
            self.open_store(available=(True, False, True))
        self.assertFalse(self.state.exists())

        store = self.open_store()
        self.assertEqual(store.generation, 0)
        result = store.get_many(["k"])
        self.assertEqual(result.records, (Record(1, b"X"),))
        self.assertEqual(result.repaired, ())
        print("[托管] 初值不一致或有盘离线拒绝初始化；一致且可用时托管为第 0 版")

    def test_constructor_and_reopen_validation(self):
        self.seed_generation_zero()
        a = Replica("a", self.path("a"), byte_limit=8)
        b = Replica("b", self.path("b"), byte_limit=8)
        with self.assertRaises(ValueError):
            ReleaseStore(self.state, [a, b])
        with self.assertRaises(ValueError):
            ReleaseStore(self.state, [a, b, Replica("a", self.path("c"), byte_limit=8)])
        with self.assertRaises(ValueError):
            ReleaseStore(self.state, [a, b, Replica("c", self.path("a"), byte_limit=8)])
        with self.assertRaises(ValueError):
            ReleaseStore(self.path("a"), [a, b, Replica("c", self.path("c"), byte_limit=8)])
        # 重开时副本名或路径与托管配置不符。
        with self.assertRaises(ValueError):
            ReleaseStore(
                self.state,
                [Replica(name, self.path(name), byte_limit=8) for name in "abd"],
            )
        # 同一配置可重开。
        self.assertEqual(self.open_store().generation, 0)
        print("[配置] 份数/重名/重路径/协调文件路径及重开配置不符均抛 ValueError")

    # ------------------------------------------------------------ 发布校验

    def test_input_validation(self):
        self.seed_generation_zero()
        store = self.open_store()
        bad_publish = [
            lambda: store.publish(-1, CHANGES_V2, ("a", "b")),
            lambda: store.publish("0", CHANGES_V2, ("a", "b")),
            lambda: store.publish(2**63, CHANGES_V2, ("a", "b")),
            lambda: store.publish(0, {}, ("a", "b")),
            lambda: store.publish(0, {f"k{i}": Record(1, b"x") for i in range(65)}, ("a", "b")),
            lambda: store.publish(0, {"": Record(2, b"Q")}, ("a", "b")),
            lambda: store.publish(0, {"x" * 129: Record(2, b"Q")}, ("a", "b")),
            lambda: store.publish(0, {7: Record(2, b"Q")}, ("a", "b")),
            lambda: store.publish(0, {"schema": b"QQQQQ"}, ("a", "b")),
            lambda: store.publish(0, {"schema": Record(2, b"Q" * 4097)}, ("a", "b")),
            lambda: store.publish(0, CHANGES_V2, ("a",)),
            lambda: store.publish(0, CHANGES_V2, ("a", "b", "c")),
            lambda: store.publish(0, CHANGES_V2, ("a", "a")),
            lambda: store.publish(0, CHANGES_V2, ("a", "z")),
            lambda: store.publish(0, CHANGES_V2, ("a", "b"), checkpoint="x"),
        ]
        for call in bad_publish:
            with self.assertRaises(ValueError):
                call()
        bad_get = [
            lambda: store.get_many([]),
            lambda: store.get_many([f"k{i}" for i in range(65)]),
            lambda: store.get_many(["schema", "schema"]),
            lambda: store.get_many([""]),
            lambda: store.get_many(["x" * 129]),
            lambda: store.get_many("schema"),
        ]
        for call in bad_get:
            with self.assertRaises(ValueError):
                call()
        self.assertEqual(store.generation, 0)
        print("[校验] 非法整版号/变更/指定盘/键清单均抛 ValueError，版号不变")

    def test_version_rules_and_new_keys(self):
        self.seed_generation_zero(limits=(64, 64, 64))
        store = self.open_store(limits=(64, 64, 64))
        # 同版本异内容 → VersionConflict；同版本同内容与倒退 → ValueError。
        with self.assertRaises(VersionConflict):
            store.publish(0, {"schema": Record(1, b"XXXX")}, ("a", "b"))
        with self.assertRaises(ValueError):
            store.publish(0, {"schema": Record(1, b"PPPP")}, ("a", "b"))
        self.assertEqual(store.publish(0, {"schema": Record(5, b"RRRR")}, ("a", "b")), 1)
        with self.assertRaises(ValueError):
            store.publish(1, {"schema": Record(3, b"SS")}, ("a", "b"))
        with self.assertRaises(VersionConflict):
            store.publish(1, {"schema": Record(5, b"QQQQ")}, ("a", "b"))
        # 允许新增键，未列出的键保留。
        self.assertEqual(store.publish(1, {"fresh": Record(1, b"NN")}, ("a", "b")), 2)
        result = store.get_many(["fresh", "schema", "side"])
        self.assertEqual(
            result.records,
            (Record(1, b"NN"), Record(5, b"RRRR"), Record(1, b"SSS")),
        )
        print("[版本] 同版本异内容冲突、未推进拒绝；新增键允许且未列出键保留")

    # ------------------------------------------------------------ 恢复与一致性

    def test_uncommitted_prepare_is_not_mistaken_for_committed(self):
        self.seed_generation_zero()
        # a 留有未提交的待定第 1 版（schema/rules v2），随后 a 离线。
        self.run_exit_publish(0, CHANGES_V2, ("a", "b"), "between_targets")
        # 不经任何读取，直接由 b、c 发布另一个第 1 版（side v2）。
        store = self.open_store(available=(False, True, True))
        self.assertEqual(store.publish(0, {"side": Record(2, b"SSS")}, ("b", "c")), 1)
        # a 恢复：它的旧待定版令牌不符，不能被当成已提交的第 1 版。
        store = self.open_store()
        result = store.get_many(["schema", "rules", "side"])
        self.assertEqual(result.generation, 1)
        self.assertEqual(
            result.records,
            (Record(1, b"PPPP"), Record(1, b"PPPP"), Record(2, b"SSS")),
        )
        self.assertEqual(result.repaired, ("a",))
        self.assertEqual(Replica("a", self.path("a")).read("schema"), Record(1, b"PPPP"))
        print("[恢复] 未提交待定版凭令牌识别并丢弃，不与同号已提交版混淆")

    def test_release_inconsistent_no_holder_and_divergent(self):
        for name in "abc":
            self.seed_replica(name, None, {"k": Record(1, b"PPPP")})
        store = self.open_store(limits=(None, None, None))
        self.assertEqual(store.publish(0, {"k": Record(2, b"QQ")}, ("a", "b")), 1)

        # 篡改：a、b 的版号资格回退到 0 → 响应足够却找不到合格来源。
        for name in ("a", "b"):
            with sqlite3.connect(self.path(name)) as db:
                db.execute(
                    "UPDATE release_meta SET value = 0 "
                    "WHERE name = 'finalized_generation'"
                )
        with self.assertRaises(ReleaseInconsistent):
            store.get_many(["k"])

        # 恢复资格但篡改 a 的内容 → 同一已提交整版内容不一致，均不修复。
        for name in ("a", "b"):
            with sqlite3.connect(self.path(name)) as db:
                db.execute(
                    "UPDATE release_meta SET value = 1 "
                    "WHERE name = 'finalized_generation'"
                )
        with sqlite3.connect(self.path("a")) as db:
            db.execute("UPDATE records SET payload = ? WHERE key = 'k'", (b"ZZ",))
        with self.assertRaises(ReleaseInconsistent):
            store.get_many(["k"])
        self.assertEqual(Replica("c", self.path("c")).read("k"), Record(1, b"PPPP"))
        print("[一致] 无合格来源或同源整版内容不一致均抛 ReleaseInconsistent 且不修复")

    def test_mixed_plain_and_quota_replicas(self):
        self.seed_replica("a", None, {"k": Record(1, b"PPPP")})
        self.seed_replica("b", 16, {"k": Record(1, b"PPPP")})
        self.seed_replica("c", None, {"k": Record(1, b"PPPP")})
        store = self.open_store(limits=(None, 16, None))
        self.assertEqual(store.publish(0, {"k": Record(2, b"QQQQQ")}, ("a", "b")), 1)
        result = store.get_many(["k"])
        self.assertEqual(result.records, (Record(2, b"QQQQQ"),))
        self.assertEqual(result.repaired, ("c",))
        self.assertEqual(Replica("c", self.path("c")).read("k"), Record(2, b"QQQQQ"))
        self.assertEqual(Replica("b", self.path("b")).used_bytes(), 5)
        print("[混合] 不限额盘与限额盘同组发布、修复，各自沿用额度规则")


if __name__ == "__main__":
    unittest.main(verbosity=2)
