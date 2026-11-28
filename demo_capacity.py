"""额度、回收与读修复容量分支的最小示例。

仅标准库 + 本地 SQLite，使用临时目录。
"""

from pathlib import Path
from tempfile import TemporaryDirectory

from read_repair import CapacityExceeded, Reader, Record, Replica, reclaim


def main():
    with TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        # 旧库：a 上两个冷键共享 4 字节载荷，另有 3 字节和 1 字节键。
        a = Replica("a", tmp / "a.db")
        a.put("cold1", Record(1, b"PPPP"))
        a.put("cold2", Record(4, b"PPPP"))
        a.put("spare", Record(3, b"XXX"))
        a.put("sole", Record(1, b"Z"))

        # 启用 8 字节额度；重新打开省略额度即沿用 8。
        a = Replica("a", tmp / "a.db", byte_limit=8)
        print(f"启用额度后占用 = {a.used_bytes()} 字节")
        try:
            a.put("spare", Record(5, b"WWWW"))
        except CapacityExceeded as error:
            print(f"超额写入被拒：need {error.required_bytes}, limit {error.limit}")

        # 热键只在 b 上：a 仍占满 8 字节，读者仍返回赢家，
        # a 因额度不足进入 repair_full，c 正常写入。
        b = Replica("b", tmp / "b.db")
        c = Replica("c", tmp / "c.db")
        b.put("hot", Record(2, b"ZZZZ"))
        reader = Reader([a, b, c], 2)
        first = reader.get("hot")
        print(
            f"首次读 hot：record={first.record}，repaired={first.repaired}，"
            f"repair_full={first.repair_full}"
        )

        # 两个旁证副本已与目标持有相同记录才允许回收整份共享载荷。
        for witness in (b, c):
            for key in ("cold1", "cold2", "spare"):
                witness.put(key, a.read(key))
        removed = reclaim(a, [b, c], ["cold1", "cold2", "spare", "sole"], 4)
        print(f"回收移除 {removed}，现占用 = {a.used_bytes()} 字节")

        second = reader.get("hot")
        print(
            f"回收腾出空间后再读：repaired={second.repaired}，"
            f"a.used_bytes={a.used_bytes()}"
        )
        assert first.repair_full == ("a",) and second.repaired == ("a",)


if __name__ == "__main__":
    main()
