# Replica Read Repair

对三份可能滞后的独立 SQLite 副本提供读一致性入口。发布方为指定键（非空字符串）的记录分配全局可比较的版本（正整数），再分别向副本写入。读取方调用 `Reader.get(key)`：只有收到足够副本响应才返回，选择可见最高版本，并按需将该记录回写给本次读到的旧副本或空副本。空键响应计入 quorum；不可用副本不计入。

本次读取观察到的同一最高版本出现不同内容时拒绝读取且不做修复；不足 quorum 也不做修复。副本回写不覆盖已经更高的版本。成功结果分别列出响应、实际修复及不可用副本。全体已观测副本没有此键时，记录为空。

配置应使用真实独立的数据库文件，不能给同一文件配置多个别名。本基线是顺序协调器，不提供写 quorum、线性一致性、删除传播或故障后自动巡检；落盘是每个副本各自的事务，不是跨库事务，过程中发生存储错误或并发冲突时，之前已完成的回写不回滚。SQLite 错误不冒充副本成功，模拟离线则用显式开关，方便重现。

## 本地运行

Python 3.9+，仅标准库。演示是自制输入，使用临时目录，不读取网络或外部数据。

```sh
python3 -m unittest discover -s tests -v
python3 demo.py
```

可核对：版本 4 修复 b、c，重开 b 依然是版本 4；两个副本离线时以 1/2 拒绝读取。

## 共享载荷额度与安全回收（read_repair.py）

`Replica(name, path, *, byte_limit=N)` 可为一块盘启用 0–16 MiB 的载荷额度。额度写进该库：之后省略 `byte_limit` 重新打开会沿用原值，传入不同值则抛 `ValueError`。从旧库首次启用时保留全部键与各自的版本，并将逐字节相同的载荷合并为一份；若启用前的初始占用已超额则抛 `CapacityExceeded`，旧库仍可用旧接口打开。未启用额度的库完全保持原行为。

- **占用口径**：`used_bytes()` 返回按不同载荷 `len(payload)` 求和的活载荷总字节数（不含 SQLite 行、索引和空闲页），仅限额库可用。逐字节相等的载荷只计一次、只存一份活正文；各键仍独立保留版本，不同盘之间不共享。删除最后一个引用后额度立即可复用，不必压缩文件。
- **写入**：`put` 先按旧规则处理不前进的版本与同版本冲突，再按写入完成后的净占用判断是否接纳；给已有载荷增加引用不另占额度，更新唯一引用时旧载荷腾出的空间可用于同一笔写入。超额抛 `CapacityExceeded`（含 `required_bytes` 与 `limit`），失败后旧键、旧载荷与占用均不变。成功写入与空间核算在同一事务中生效。打开限额库与常规 `put` 都不扫描整库载荷。
- **安全回收**：`reclaim(target, witnesses, candidates, minimum_bytes)` 由运维对限额盘调用。`witnesses` 恰好是另外两个名字与文件路径都互异的副本；只有两个旁证盘都能读出与目标盘该键完全相同的 `Record` 时，该键才可移除。缺失、离线、版本或载荷不同的旁证都不作数，旁证盘只读取、绝不回写修复。一份载荷仅当它在目标盘上的所有引用都可移除时才能整体回收。组合选择优先移除键最少，其次实际释放字节最少，再按升序键元组字典序取最小；找不到能释放至少 `minimum_bytes` 的组合时返回空元组并保留全部键。返回实际移除的升序键元组。SQLite I/O 错误向调用方传递，失败不会留下部分移除；目标盘离线抛 `ReplicaUnavailable`。
- **读修复**：`Reader.get` 裁决出赢家后，应修盘若仅因额度不足写不下，读者仍得到赢家，该盘进入 `ReadResult.repair_full`，`repaired` 只列实际写入的盘，`unavailable` 仍列不可用盘。读修复不会自行删键。

适用范围：最多 4,096 个键、每键最长 128 字符、载荷最多 4 KiB、额度为 0–16 MiB 的整数字节；每次回收最多 16 个互异候选键，`minimum_bytes` 为 1 字节–16 MiB。非法输入抛 `ValueError`。

最小可运行示例（`demo_capacity.py`）：

```python
from read_repair import CapacityExceeded, Reader, Record, Replica, reclaim

a = Replica("a", "a.db")                 # 旧库：两个冷键共享 4 字节载荷
a.put("cold1", Record(1, b"PPPP"))
a.put("cold2", Record(4, b"PPPP"))
a.put("spare", Record(3, b"XXX"))

a = Replica("a", "a.db", byte_limit=8)   # 启用 8 字节额度，占用 8
print(a.used_bytes())

b = Replica("b", "b.db")
c = Replica("c", "c.db")
for witness in (b, c):                   # 两个旁证已持有相同记录
    for key in ("cold1", "cold2", "spare"):
        witness.put(key, a.read(key))
print(reclaim(a, [b, c], ["cold1", "cold2", "spare"], 4))  # ('cold1', 'cold2')

b.put("hot", Record(2, b"ZZZZ"))         # 只在 b 上
result = Reader([a, b, c], 2).get("hot")
print(result.record, result.repaired, result.repair_full)
# record=v2 payload；a 腾出空间后实际写入 → repaired=('a',)，repair_full=()
```

若首次读 `hot` 时 a 仍占满，`get` 仍返回赢家记录，`repaired` 只含实际写入的盘，`repair_full` 列出因额度不足未修的 a；回收腾出空间后再次读取，a 会被实际修复。

```sh
python3 demo_capacity.py
python3 -m unittest tests.test_capacity_reclaim -v
```

## 进程内异步读取入口（async_reader.py）

`AsyncReader` 在不改变 `Reader.get` 同步语义的前提下，提供可取消、有背压的异步读取，服务前台请求与后台修复执行方：

- **句柄与轮次**：`submit(key)` 返回独立 `ReadRequest` 句柄，可 `status()`/`result()` 查询、`cancel()` 取消、终态后 `release()` 释放名额。同键在第一轮物理读取发出前提交的未取消请求共用一个读取轮；此后提交的同键请求属于新一轮，新旧轮的实际读取可以重叠，绝不复用上轮缓存。取消是每句柄状态，只终结指定请求；已发出的 I/O 占槽到真正结束，全部请求取消的轮不再发新读取、不创建修复。已成功的请求不能取消其已承诺修复；终态句柄重复取消/释放不改变状态、不重复回调。
- **裁决与交接**：读取仍用构造时设定的副本与 quorum，空值计响应、离线不计；响应不足报 `QuorumUnavailable`、同最高版本不同内容报 `VersionConflict`，二者均不修复；其他存储错误以存储失败终结该轮且不修复。成功时每个活跃句柄立即得到一致的 `AsyncReadResult`（记录、响应/离线名单、应修盘名单），不必等修复写完成。后台只修本轮有响应的空盘/旧盘，写入仍走 `Replica.put` 的非降级与同版本冲突语义；每个目标经 `repair_outcome(name)` 单独报告 `written`/`skipped`/`unavailable`/`conflict`/`storage_error`，一个目标失败不吞掉其他目标，也不改变已交付的前台成功。不自动重试，不跨进程保留队列。
- **共享磁盘预算**：读、写共用 1–8 个 I/O 槽，一份在途 I/O 占一个槽直到完成。两类工作都有可发操作时，任意连续四次实际派发中每类至少得到一次；只有一类有工作时可占满空槽；在途操作不会让能推进的空槽浪费。最多 8 个互异副本；未释放句柄与未完成轮次合计最多 32 个名额（各占一个）；键最长 128 字符、载荷上限 4 KiB；超额提交立即抛 `ServiceBusy`，不排隐形队列。释放所有句柄也不丢弃已承诺修复，只有该轮最后一项在途 I/O 及后台工作结束才释放轮名额。
- **传输与可观察性**：默认 `ThreadedTransport`（守护线程，并发度由槽位限制）；测试注入 `ControlledTransport`，派发变成显式票据，不依赖睡眠或线程时序。`dispatch_log()`/`completion_log()` 记录每次实际读写派发与完成，`stats()` 给出在途数、槽峰值与容量占用。

```sh
python3 demo_async.py
python3 -m unittest tests.test_async_reader -v
```

可核对：同键请求共用轮次与单盘单次读取、取消语义、`ServiceBusy` 背压、修复的 `storage_error`/`written`/`skipped` 分类，以及重开数据库后的真实落盘值。

## 三副本整版发布与读修复（release_store.py）

服务启动时一起加载的多个配置键，若发布方分别写 `Replica.put`、消费方分别调 `Reader.get`，可能把新格式的 `schema` 和旧格式的 `rules` 拼在一起。`ReleaseStore(state_path, replicas)` 把同一组固定的三份副本（名字、盘路径、既有额度在托管期固定）作为一个整体，用同一配置可重开。协调文件与三份互异的 SQLite 文件在同一个本地目录，只持久保存整版号、整版令牌与副本配置；载荷的持久副本只放在对应的副本库及其 SQLite 日志中。每盘只保留当前完整版本和最多一个尚待定案或清理的替代版本。

- **托管**：首次托管时三盘必须可用、键及 `Record` 完全相同，作为第 0 版；初值不一致以 `ValueError` 拒绝初始化。整版号从 0 逐次加一，与单键 `Record.version` 分开。
- **发布**：`publish(expected_generation, changes, targets, *, checkpoint=None)` 接收 1–64 个键到 `Record` 的非空映射和本次负责持久化的两个不同副本名；未列出的键保留，允许新增键。已有键的记录版本必须推进：同版本异内容抛 `VersionConflict`，其他未推进的变更抛 `ValueError`。先核对 `expected_generation`，对不上抛 `GenerationMismatch`（带 `actual`，只查协调文件，指定盘离线也能判明上次发版是否生效）；整版号匹配后指定盘离线抛 `ReplicaUnavailable`；选了尚未接住当前版的盘抛 `StaleReplica`（`replicas` 按配置顺序列出滞后盘）。限额盘按**完整新版**的不同载荷字节预检，整批更新可复用它释放的同一份旧载荷空间；最终镜像超限抛原 `CapacityExceeded`（`required_bytes`/`limit` 按该盘实际最终需要），拒绝后指定盘的 `Replica.read` 与 `used_bytes()` 可核对原内容与占用未变。旧值与待定值可为定案临时共存，但不一起计入可见版本的额度。
- **两阶段提交与故障复现**：先把完整新版作为待定版持久写入第一份指定盘（`checkpoint("between_targets")` 在此触发），再写第二份；随后把提交决定持久写进协调文件（`checkpoint("after_commit")` 在决定成立、清理与返回之前触发）。两个点都能用子进程直接退出并在新进程重开确认留存：未提交的准备工作重开后读者只能取到旧版；已提交的整版即使发布进程没来得及返回，重开仍须交付。恢复后用原整版号重试未提交的发布即可；已提交的发布会收到 `GenerationMismatch`。
- **读取**：`get_many(keys)` 接收 1–64 个互异键，返回 `generation`、按请求顺序的 `records`（缺键为 `None`）及按配置顺序的 `observed`/`repaired`/`unavailable`/`repair_full`。至少两份副本实际响应（离线不算），否则抛 `QuorumUnavailable` 且不修复。只从一份拥有当前已提交整版的响应盘取值，不逐键选择版本；找不到合格来源或同一已提交整版内容不一致时抛 `ReleaseInconsistent` 且不修复。SQLite 存储错误向外传递。
- **读修复**：取得完整来源后，把已响应的滞后盘整体带到同一已提交整版（即使只请求了一个键），版号资格、全部记录与额度状态在同一事务生效。限额盘放不下新版时仍把正确版本交给读者，该盘列入 `repair_full`，原记录、占用与版号资格均保留。修复成功的盘可直接参加下一次发布，重开也有效。

作用域：每盘最多 4,096 键、键最长 128 字符、载荷最多 4 KiB、整版号用 SQLite 非负整数范围；非法输入抛 `ValueError`。不限额盘与限额盘可同组参加，各自沿用额度规则；原 `Replica`、`Reader`、`AsyncReader`、`reclaim` 接口与语义不变。

最小可运行示例（`demo_release.py`）：

```python
from read_repair import Record, Replica
from release_store import GenerationMismatch, ReleaseStore, StaleReplica

# 三盘分别写入相同初值后托管为第 0 版（协调文件在同目录）
store = ReleaseStore("release.state", [Replica(n, f"{n}.db", byte_limit=8) for n in "abc"])

# 整版发布：schema/rules 一起推进到 v2，由 a、b 负责持久化
store.publish(0, {"schema": Record(2, b"QQQQQ"), "rules": Record(2, b"QQQQQ")}, ("a", "b"))

# 中断后判明结果：用原整版号重试，GenerationMismatch.actual 已前进 = 上次已提交，
# 否则发布未生效、可安全重试
try:
    store.publish(0, {"schema": Record(3, b"RRRR")}, ("a", "b"))
except GenerationMismatch as error:
    print(error.actual)          # 1 → 上次发布已生效

# 选了尚未接住当前版的盘会被拒；先任意 get_many 读修复滞后盘，再重试发版
try:
    store.publish(1, {"side": Record(2, b"SSS")}, ("a", "c"))
except StaleReplica as error:
    store.get_many(["schema"])   # 修复 error.replicas 列出的滞后盘
    store.publish(1, {"side": Record(2, b"SSS")}, ("a", "c"))
```

```sh
python3 demo_release.py
python3 -m unittest tests.test_release_store -v
```
