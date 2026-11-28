"""AsyncReader 小例子：提交、取消、过载与读取修复结果。

使用 ControlledTransport 做确定性演示（生产环境默认 ThreadedTransport，
接口完全相同）。仅标准库 + 本地 SQLite。
"""

from pathlib import Path
from tempfile import TemporaryDirectory

from read_repair import Record, Replica
from async_reader import (
    MAX_CAPACITY,
    REPAIR_SKIPPED,
    REPAIR_STORAGE_ERROR,
    REPAIR_WRITTEN,
    AsyncReader,
    ControlledTransport,
    ServiceBusy,
)


class FlakyReplica(Replica):
    """对指定键的第一次修复写入注入存储错误，随后恢复。"""

    def __init__(self, name, path):
        super().__init__(name, path)
        self._fail_once = set()

    def fail_next_put(self, key):
        self._fail_once.add(key)

    def put(self, key, record):
        if key in self._fail_once:
            self._fail_once.discard(key)
            raise OSError(f"模拟 {self.name} 盘存储错误")
        return super().put(key, record)


def main():
    with TemporaryDirectory() as tmp:
        a = Replica("a", Path(tmp) / "a.db")
        b = FlakyReplica("b", Path(tmp) / "b.db")
        c = Replica("c", Path(tmp) / "c.db")
        a.put("index", Record(3, b"blue"))
        b.put("index", Record(1, b"gray"))  # 旧盘；c 为空盘
        b.fail_next_put("index")  # 首轮修复 b 时注入一次存储错误，随后恢复

        transport = ControlledTransport()
        reader = AsyncReader(
            [a, b, c], quorum=2, slots=2, transport=transport, auto_pump=False
        )

        # 1) 提交：首读发出前的同键请求共用一轮。
        first = reader.submit("index")
        second = reader.submit("index")
        print(f"两个请求共用轮次：{first.round_id == second.round_id}")
        reader.pump()
        transport.run_all()
        reader.pump()
        transport.run_all()  # 三份读完成，裁决成功并交付
        result = second.result()
        print(f"读取成功：版本 {result.record.version}，响应盘 {result.observed}，"
              f"离线盘 {result.unavailable or '无'}，待修盘 {result.repair_targets}")

        # 2) 取消：新键请求在派发前取消；终态后再次取消不改变状态。
        cancel_me = reader.submit("drop-me")
        print(f"取消生效：{cancel_me.cancel()}，状态={cancel_me.status()}")
        print(f"终态再次取消：{cancel_me.cancel()}（返回 False，状态不变）")

        # 3) 过载：占满 32 个名额（每新键 = 1 轮 + 1 句柄）。
        #    当前已占：index 修复轮 1 + first/second 句柄 2 + drop-me 句柄 1 = 4。
        held = []
        while True:
            try:
                held.append(reader.submit(f"fill-{len(held)}"))
            except ServiceBusy:
                break
        print(f"容量 {MAX_CAPACITY} 耗尽：再提交立即返回 ServiceBusy，不排队")
        transport.run_all()
        reader.pump()
        transport.run_all()
        for handle in held:
            handle.release()
        cancel_me.release()
        print("释放终态句柄后容量恢复，可继续提交：", reader.submit("again") is not None)

        # 4) 修复结果：b 的首次修复写报存储错误，c 空盘正常写入；
        #    单个目标失败不吞掉其他目标，也不改写已交付的前台成功。
        reader.pump()  # 派发后台修复写
        transport.run_all()
        reader.pump()
        transport.run_all()
        for name in second.repair_targets():
            outcome = second.repair_outcome(name)
            print(f"修复目标 {name}：{outcome.status}"
                  + (f"（{outcome.error}）" if outcome.error else ""))
        assert second.repair_outcome("b").status == REPAIR_STORAGE_ERROR
        assert second.repair_outcome("c").status == REPAIR_WRITTEN
        # 下一轮读取：用无积压的新服务，制造“修复写在途时外部抢先升级”，
        # 调度器的 put 应跳过而不是覆盖或报错。
        transport2 = ControlledTransport()
        reader2 = AsyncReader(
            [a, b, c], quorum=2, slots=2,
            transport=transport2, auto_pump=False,
        )
        again = reader2.submit("index")
        while again.result() is None:  # 只放行读，直到本轮裁决完成
            if not transport2.run_one("read"):
                reader2.pump()
        reader2.pump()  # 修复写成为在途票据
        b_ticket = next(
            op for op in transport2.pending()
            if op.kind == "write" and op.replica == "b"
        )
        b.put("index", Record(3, b"blue"))  # 外部升级发生在修复写落盘之前
        transport2.run_one("write", "b", b_ticket.round_id)
        transport2.run_all()
        reader2.pump()
        transport2.run_all()
        skipped = [
            name
            for name in again.repair_targets()
            if again.repair_outcome(name) is not None
            and again.repair_outcome(name).status == REPAIR_SKIPPED
        ]
        print(f"下一轮中被外部抢先升级的 b：{skipped}（不覆盖、不报错）")
        assert "b" in skipped
        print(f"c 盘实际落盘（重开数据库读取）："
              f"{Replica('c', c.path).read('index')}")
        assert Replica("c", c.path).read("index") == Record(3, b"blue")
        print(f"实际读写派发 {len(reader.dispatch_log())} 次，"
              f"槽峰值 {reader.stats()['peak_in_flight']}（上限 {reader.slots}）")
        first.release()
        second.release()


if __name__ == "__main__":
    main()
