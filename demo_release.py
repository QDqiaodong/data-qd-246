"""最小可运行示例：整版发布、中断判定与滞后盘先修复再重试。"""

from pathlib import Path
from tempfile import TemporaryDirectory

from read_repair import Record, Replica
from release_store import GenerationMismatch, ReleaseStore, StaleReplica


def open_set(directory):
    replicas = [
        Replica(name, Path(directory) / f"{name}.db", byte_limit=8) for name in "abc"
    ]
    return ReleaseStore(Path(directory) / "release.state", replicas)


def main():
    with TemporaryDirectory() as tmp:
        # 三盘分别写入相同初值，托管为第 0 版。
        for name in "abc":
            replica = Replica(name, Path(tmp) / f"{name}.db", byte_limit=8)
            replica.put("schema", Record(1, b"PPPP"))
            replica.put("rules", Record(1, b"PPPP"))
            replica.put("side", Record(1, b"SSS"))
        store = open_set(tmp)
        print(f"托管完成：第 {store.generation} 版")

        # 整版发布：schema/rules 一起推进到 v2，由 a、b 负责持久化。
        generation = store.publish(
            0,
            {"schema": Record(2, b"QQQQQ"), "rules": Record(2, b"QQQQQ")},
            ("a", "b"),
        )
        print(f"发布成功：第 {generation} 版")

        # 中断后如何判明结果：用原整版号重试，GenerationMismatch.actual
        # 说明上次发版是否生效（actual 已前进 = 已提交，否则可安全重试）。
        try:
            store.publish(0, {"schema": Record(3, b"RRRR")}, ("a", "b"))
        except GenerationMismatch as error:
            print(f"旧整版号重试被拒：实际已是第 {error.actual} 版 → 上次发布已生效")

        # c 还滞后在第 0 版；选它发版会被拒并按配置顺序列出滞后盘。
        try:
            store.publish(1, {"side": Record(2, b"SSS")}, ("a", "c"))
        except StaleReplica as error:
            print(f"滞后盘 {error.replicas} 需先修复")

        # 任意一次 get_many 都会把已响应的滞后盘读修复到已提交整版。
        result = store.get_many(["schema"])
        print(f"读到第 {result.generation} 版；实际修复 {result.repaired}")

        # 修复后再发版即成功。
        generation = store.publish(1, {"side": Record(2, b"SSS")}, ("a", "c"))
        print(f"修复后发布成功：第 {generation} 版")


if __name__ == "__main__":
    main()
