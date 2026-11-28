"""进程内可取消、有背压的异步读修复入口。

在保持 :class:`read_repair.Reader.get` 同步语义不变的前提下，本模块提供
:class:`AsyncReader`：前台请求以独立句柄提交，同键请求在首轮物理读取发出前
共用一个读取轮；读取裁决成功后立即交付，后台修复在共享 I/O 槽预算内推进，
每个修复目标单独报告真实结果。

仅使用标准库；物理 I/O 仍是 :class:`read_repair.Replica` 的 SQLite 读写。
"""

import threading
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple

from read_repair import (
    QuorumUnavailable,
    Record,
    ReplicaUnavailable,
    VersionConflict,
    _validate_key,
)

#: I/O 槽数量允许区间。
MIN_SLOTS = 1
MAX_SLOTS = 8
#: 最多互异副本数。
MAX_REPLICAS = 8
#: 未释放句柄与未完成轮次合计名额上限。
MAX_CAPACITY = 32
#: 键最大长度。
MAX_KEY_CHARS = 128
#: 单条载荷最大字节数（测试与服务约定）。
MAX_PAYLOAD_BYTES = 4 * 1024

#: 修复结果：目标已被写入新版本。
REPAIR_WRITTEN = "written"
#: 修复结果：目标已经是同版本记录，无需写入（put 返回 False）。
REPAIR_SKIPPED = "skipped"
#: 修复结果：目标离线。
REPAIR_UNAVAILABLE = "unavailable"
#: 修复结果：同版本不同载荷，写入冲突。
REPAIR_CONFLICT = "conflict"
#: 修复结果：发生其他存储 I/O 错误。
REPAIR_STORAGE_ERROR = "storage_error"

# 句柄/轮次对外状态。
STATUS_PENDING = "pending"
STATUS_SUCCEEDED = "succeeded"
STATUS_CANCELLED = "cancelled"
STATUS_QUORUM_UNAVAILABLE = "quorum_unavailable"
STATUS_VERSION_CONFLICT = "version_conflict"
STATUS_STORAGE_ERROR = "storage_error"

_TERMINAL_STATUSES = frozenset(
    {
        STATUS_SUCCEEDED,
        STATUS_CANCELLED,
        STATUS_QUORUM_UNAVAILABLE,
        STATUS_VERSION_CONFLICT,
        STATUS_STORAGE_ERROR,
    }
)


class ServiceBusy(Exception):
    """容量已满（未释放句柄与未完成轮次合计超过 32），请求被立即拒绝。"""


class AsyncReaderClosed(Exception):
    """读取服务已关闭，不再接受新请求。"""


@dataclass(frozen=True)
class AsyncReadResult:
    """裁决成功后交付给每个活跃句柄的一致结果。"""

    record: Optional[Record]
    observed: Tuple[str, ...]
    unavailable: Tuple[str, ...]
    repair_targets: Tuple[str, ...]


@dataclass(frozen=True)
class RepairOutcome:
    """单个修复目标的真实写入结果。"""

    replica: str
    status: str
    error: Optional[str]


@dataclass(frozen=True)
class DispatchEvent:
    """一次实际 I/O 派发（读或写共用同一槽预算）。"""

    seq: int
    kind: str  # "read" | "write"
    replica: str
    key: str
    round_id: int


@dataclass(frozen=True)
class CompletionEvent:
    """一次实际 I/O 完成。"""

    seq: int
    kind: str
    replica: str
    key: str
    round_id: int
    error: Optional[str]


class _Op:
    def __init__(self, seq, kind, replica, key, round_id, func, on_done):
        self.seq = seq
        self.kind = kind
        self.replica = replica
        self.key = key
        self.round_id = round_id
        self.func = func
        self.on_done = on_done


class ThreadedTransport:
    """生产用传输：每次派发占用一个守护线程，并发度由调度器槽位限制。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._closed = False

    def submit(self, op):
        with self._lock:
            if self._closed:
                raise AsyncReaderClosed("transport closed")
            thread = threading.Thread(
                target=self._run, name=f"async-io-{op.seq}", args=(op,), daemon=True
            )
            thread.start()

    def _run(self, op):
        error = None
        result = None
        try:
            result = op.func()
        except BaseException as exc:  # 交给回调按异常类型裁决，线程不外泄
            error = exc
        op.on_done(op, error, result)

    def shutdown(self):
        with self._lock:
            self._closed = True


class ControlledTransport:
    """测试用确定性传输：派发的操作变成票据，测试显式放行才完成。

    不依赖睡眠或线程时序：``pump`` 后所有当前可派发的 I/O 都同步派发为票据，
    测试再用 :meth:`run_one` / :meth:`fail_one` 按需要的顺序完成它们。
    """

    def __init__(self):
        self._tickets: List[_Op] = []
        self._lock = threading.Lock()

    def submit(self, op):
        with self._lock:
            self._tickets.append(op)

    def pending(self):
        with self._lock:
            return list(self._tickets)

    def _take(self, predicate):
        with self._lock:
            for index, op in enumerate(self._tickets):
                if predicate(op):
                    return self._tickets.pop(index)
        return None

    def take(self, kind=None, replica=None, round_id=None):
        """取出一张匹配票据（不执行），没有则返回 None。"""

        return self._take(
            lambda op: (kind is None or op.kind == kind)
            and (replica is None or op.replica == replica)
            and (round_id is None or op.round_id == round_id)
        )

    def run_one(self, kind=None, replica=None, round_id=None):
        """取出票据并真实执行其 SQLite I/O，再同步完成回调。"""

        op = self.take(kind, replica, round_id)
        if op is None:
            return False
        error = None
        result = None
        try:
            result = op.func()
        except BaseException as exc:
            error = exc
        op.on_done(op, error, result)
        return True

    def fail_one(self, error, kind=None, replica=None, round_id=None):
        """取出票据并以给定异常完成，不触碰真实 I/O。"""

        op = self.take(kind, replica, round_id)
        if op is None:
            return False
        op.on_done(op, error, None)
        return True

    def run_all(self):
        """按当前票据顺序全部真实执行，返回完成数量。"""

        count = 0
        while True:
            op = self._take(lambda _op: True)
            if op is None:
                return count
            error = None
            result = None
            try:
                result = op.func()
            except BaseException as exc:
                error = exc
            op.on_done(op, error, result)
            count += 1

    def in_flight_tickets(self):
        with self._lock:
            return len(self._tickets)

    def shutdown(self):
        # 受控传输没有后台资源，关闭只需与 ThreadedTransport 接口对齐。
        return None


class ReadRequest:
    """一次前台读取的独立句柄；取消与释放只影响本句柄。"""

    def __init__(self, request_id, key, round_, reader):
        self._request_id = request_id
        self._key = key
        self._round = round_
        self._reader = reader
        self._released = False
        self._callback_called = False
        self._cancelled = False

    @property
    def request_id(self):
        return self._request_id

    @property
    def key(self):
        return self._key

    @property
    def round_id(self):
        return self._round.round_id

    def status(self):
        # 取消是每句柄状态：轮可能因其他请求继续裁决，本句柄仍终结于取消。
        if self._cancelled:
            return STATUS_CANCELLED
        with self._reader._lock:
            status = self._round.status
            return STATUS_PENDING if status == "adjudicating" else status

    def done(self):
        return self._cancelled or self.status() in _TERMINAL_STATUSES

    def cancelled(self):
        return self._cancelled

    def result(self):
        """成功返回 :class:`AsyncReadResult`，失败返回异常实例，未决或被取消返回 None。"""

        if self._cancelled:
            return None
        with self._reader._lock:
            round_ = self._round
            status = round_.status
            if status == STATUS_SUCCEEDED or (
                status == "repairing" and round_.success is not None
            ):
                return round_.success
            if status in _TERMINAL_STATUSES:
                return None if status == STATUS_CANCELLED else round_.failure
            return None

    def repair_targets(self):
        with self._reader._lock:
            if self._round.success is None:
                return ()
            return tuple(self._round.repair_order)

    def repair_outcome(self, replica_name):
        """查询本轮某个修复目标的实际结果；未完成返回 None，非目标抛 KeyError。"""

        with self._reader._lock:
            round_ = self._round
            if round_.success is None or replica_name not in round_.repair_plan:
                raise KeyError(replica_name)
            return round_.repair_outcomes.get(replica_name)

    def repairs_done(self):
        with self._reader._lock:
            round_ = self._round
            if round_.success is None:
                return False
            return not round_.repair_plan or len(round_.repair_outcomes) == len(
                round_.repair_plan
            )

    def cancel(self):
        """取消本句柄。终态句柄调用不改变状态、不重复回调。返回是否生效。"""

        return self._reader._cancel(self)

    def release(self):
        """释放终态句柄占用的容量名额；非终态或已释放返回 False。"""

        return self._reader._release(self)

    def _fire_callback(self):
        if self._callback_called or self._released:
            return
        self._callback_called = True
        callback = self._reader._callbacks.get(self._request_id)
        if callback is not None:
            callback(self)


class _Round:
    def __init__(self, round_id, key):
        self.round_id = round_id
        self.key = key
        # reading | adjudicating | succeeded | repairing | failed | cancelled
        self.status = "reading"
        self.handles: List[ReadRequest] = []
        # name -> Record | None | BaseException
        self.read_outcomes: Dict[str, object] = {}
        self.aborted_reads: set = set()
        self.reads_in_flight: set = set()
        self.in_flight = 0
        self.dispatched = False  # 是否已发出过物理读取
        self.success: Optional[AsyncReadResult] = None
        self.failure: Optional[BaseException] = None
        self.repair_plan: Dict[str, Record] = {}
        self.repair_order: List[str] = []
        self.repair_outcomes: Dict[str, RepairOutcome] = {}
        self.repair_in_flight: set = set()


class AsyncReader:
    """带共享 I/O 槽预算的异步读修复服务。

    :param replicas: 副本集合，读取裁决规则与 :class:`read_repair.Reader` 一致。
    :param quorum: 读 quorum。
    :param slots: 读、写共用的 I/O 槽数（1–8），一份在途 I/O 占一个槽。
    :param transport: I/O 传输；默认 :class:`ThreadedTransport`，测试可注入
        :class:`ControlledTransport` 做确定性调度。
    :param auto_pump: 状态变化后是否自动尝试派发；受控传输下可关闭以手动驱动。
    """

    def __init__(self, replicas, quorum, slots, transport=None, auto_pump=True):
        self.replicas = tuple(replicas)
        if len(self.replicas) > MAX_REPLICAS:
            raise ValueError("at most 8 distinct replicas")
        if len({r.name for r in self.replicas}) != len(self.replicas) or len(
            {r.path for r in self.replicas}
        ) != len(self.replicas):
            raise ValueError("replica names and stores must be distinct")
        if type(quorum) is not int or not 1 <= quorum <= len(self.replicas):
            raise ValueError("invalid read quorum")
        if type(slots) is not int or not MIN_SLOTS <= slots <= MAX_SLOTS:
            raise ValueError("slots must be an integer in 1..8")
        self.quorum = quorum
        self.slots = slots
        self.transport = transport or ThreadedTransport()
        self.auto_pump = auto_pump

        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._rounds: Dict[int, _Round] = {}
        self._open_rounds_by_key: Dict[str, List[_Round]] = {}
        self._active_handles: Dict[int, ReadRequest] = {}
        self._callbacks: Dict[int, Callable[[ReadRequest], None]] = {}
        self._in_flight = 0
        self._peak_in_flight = 0
        self._next_round_id = 1
        self._next_request_id = 1
        self._next_seq = 1
        self._dispatch_log: List[DispatchEvent] = []
        self._completion_log: List[CompletionEvent] = []
        # 公平性：连续派发计数，读为正、写为负；另一类有可发工作时不得连占 4 次。
        self._fairness_streak = 0
        self._closed = False

    # ---------------------------------------------------------------- 提交

    def submit(self, key, on_complete=None):
        """提交单键读取，返回独立 :class:`ReadRequest` 句柄。

        同键在第一轮物理读取发出前提交的未取消请求共用同一轮；此后提交属于
        新一轮，新旧轮的实际读取可以重叠。容量满时抛 :class:`ServiceBusy`，
        不排隐形队列。
        """

        _validate_key(key)
        if len(key) > MAX_KEY_CHARS:
            raise ValueError("key must be at most 128 characters")
        with self._lock:
            if self._closed:
                raise AsyncReaderClosed("reader closed")
            if len(self._rounds) + len(self._active_handles) >= MAX_CAPACITY:
                raise ServiceBusy("capacity exhausted")

            request_id = self._next_request_id
            self._next_request_id += 1
            round_ = None
            for candidate in self._open_rounds_by_key.get(key, ()):
                if not candidate.dispatched and candidate.status == "reading":
                    round_ = candidate
                    break
            if round_ is None:
                round_ = _Round(self._next_round_id, key)
                self._next_round_id += 1
                self._rounds[round_.round_id] = round_
                self._open_rounds_by_key.setdefault(key, []).append(round_)

            handle = ReadRequest(request_id, key, round_, self)
            round_.handles.append(handle)
            self._active_handles[request_id] = handle
            if on_complete is not None:
                self._callbacks[request_id] = on_complete
            callbacks = self._pump() if self.auto_pump else []
        self._fire(callbacks)
        return handle

    # ---------------------------------------------------------------- 调度

    def pump(self):
        """显式驱动一次派发（手动调度模式与测试入口使用）。"""

        with self._lock:
            callbacks = self._pump()
        self._fire(callbacks)

    def _snapshot_ready(self):
        """只统计当前真正可派发（未在途、未完成、未中止）的工作类别。"""

        read_ready = False
        write_ready = False
        names = tuple(r.name for r in self.replicas)
        for round_ in self._rounds.values():
            if round_.status == "reading":
                if any(
                    name not in round_.read_outcomes
                    and name not in round_.aborted_reads
                    and name not in round_.reads_in_flight
                    for name in names
                ):
                    read_ready = True
            elif round_.status == "repairing":
                if any(
                    name not in round_.repair_outcomes
                    and name not in round_.repair_in_flight
                    for name in round_.repair_order
                ):
                    write_ready = True
        return read_ready, write_ready

    def _pump(self):
        callbacks: List[ReadRequest] = []
        names = tuple(r.name for r in self.replicas)
        while self._in_flight < self.slots:
            read_ready, write_ready = self._snapshot_ready()
            if not read_ready and not write_ready:
                break
            choice = self._select(read_ready, write_ready, names)
            if choice is None:
                break
            kind, round_, target_name = choice
            replica = next(r for r in self.replicas if r.name == target_name)
            seq = self._next_seq
            self._next_seq += 1
            if kind == "read":
                func = self._make_read_func(replica, round_.key)
            else:
                record = round_.repair_plan[target_name]
                func = self._make_write_func(replica, round_.key, record)
            op = _Op(seq, kind, target_name, round_.key, round_.round_id, func, self._on_done)
            if kind == "read":
                round_.dispatched = True
                round_.reads_in_flight.add(target_name)
            else:
                round_.repair_in_flight.add(target_name)
            round_.in_flight += 1
            self._in_flight += 1
            self._peak_in_flight = max(self._peak_in_flight, self._in_flight)
            if kind == "read":
                self._fairness_streak = (
                    self._fairness_streak + 1 if self._fairness_streak > 0 else 1
                )
            else:
                self._fairness_streak = (
                    self._fairness_streak - 1 if self._fairness_streak < 0 else -1
                )
            self._dispatch_log.append(
                DispatchEvent(seq, kind, target_name, round_.key, round_.round_id)
            )
            self.transport.submit(op)
        return callbacks

    def _select(self, read_ready, write_ready, names):
        """选下一份 I/O。两类都有可发工作时，任一类不得连占四次派发；
        偏好类在所有轮中都没有可选项时回落到另一类，空槽不得浪费。"""

        if read_ready and write_ready:
            order = ("read", "write") if self._fairness_streak < 3 else ("write", "read")
        elif read_ready:
            order = ("read",)
        else:
            order = ("write",)
        for kind in order:
            choice = self._find_op(kind, names)
            if choice is not None:
                return choice
        return None

    def _find_op(self, kind, names):
        for round_ in self._rounds.values():
            if kind == "read" and round_.status == "reading":
                for name in names:
                    if (
                        name not in round_.read_outcomes
                        and name not in round_.aborted_reads
                        and name not in round_.reads_in_flight
                    ):
                        return "read", round_, name
            if kind == "write" and round_.status == "repairing":
                for name in round_.repair_order:
                    if (
                        name not in round_.repair_outcomes
                        and name not in round_.repair_in_flight
                    ):
                        return "write", round_, name
        return None

    def _make_read_func(self, replica, key):
        def func():
            return replica.read(key)

        return func

    def _make_write_func(self, replica, key, record):
        def func():
            return replica.put(key, record)

        return func

    # ---------------------------------------------------------------- 完成回调

    def _on_done(self, op, error, result):
        """传输层在 I/O 结束后调用（受控模式同线程，线程模式为 I/O 线程）。"""

        callbacks: List[ReadRequest] = []
        with self._lock:
            round_ = self._rounds.get(op.round_id)
            self._in_flight -= 1
            round_.in_flight -= 1
            self._completion_log.append(
                CompletionEvent(
                    op.seq,
                    op.kind,
                    op.replica,
                    op.key,
                    op.round_id,
                    f"{type(error).__name__}: {error}" if error is not None else None,
                )
            )
            if round_ is None:  # 轮已终结清理，理论上不可达
                self._cond.notify_all()
            elif op.kind == "read":
                self._on_read_done(round_, op.replica, error, result, callbacks)
            else:
                self._on_write_done(round_, op, error, result, callbacks)
            if self.auto_pump:
                self._pump()
            self._cond.notify_all()
        self._fire(callbacks)

    def _on_read_done(self, round_, name, error, result, callbacks):
        round_.reads_in_flight.discard(name)
        if round_.status == "cancelled":
            # 全部取消后才归还的在途读取：只记账，不裁决、不修复。
            round_.aborted_reads.add(name)
            self._maybe_finish_round(round_, callbacks)
            return
        # 离线不冒充空值；其他存储错误也不得伪装成离线或空值。
        round_.read_outcomes[name] = error if error is not None else result
        names = tuple(r.name for r in self.replicas)
        if all(
            name in round_.read_outcomes or name in round_.aborted_reads
            for name in names
        ):
            self._adjudicate(round_, callbacks)

    def _on_write_done(self, round_, op, error, result, callbacks):
        round_.repair_in_flight.discard(op.replica)
        if error is None:
            # Replica.put 返回 False 表示目标版本已不落后，无需写入。
            status = REPAIR_WRITTEN if result else REPAIR_SKIPPED
            outcome = RepairOutcome(op.replica, status, None)
        elif isinstance(error, ReplicaUnavailable):
            outcome = RepairOutcome(op.replica, REPAIR_UNAVAILABLE, str(error))
        elif isinstance(error, VersionConflict):
            outcome = RepairOutcome(op.replica, REPAIR_CONFLICT, str(error))
        else:
            outcome = RepairOutcome(op.replica, REPAIR_STORAGE_ERROR, str(error))
        round_.repair_outcomes[op.replica] = outcome
        if (
            not round_.repair_in_flight
            and len(round_.repair_outcomes) == len(round_.repair_plan)
        ):
            # 所有修复目标都有真实结果：轮转入成功终态（前台记录早已交付）。
            round_.status = STATUS_SUCCEEDED
        self._maybe_finish_round(round_, callbacks)

    # ---------------------------------------------------------------- 裁决

    def _adjudicate(self, round_, callbacks):
        round_.status = "adjudicating"
        names = tuple(r.name for r in self.replicas)
        unavailable = tuple(
            name
            for name in names
            if isinstance(round_.read_outcomes.get(name), ReplicaUnavailable)
        )
        storage_errors = [
            (name, exc)
            for name, exc in round_.read_outcomes.items()
            if isinstance(exc, BaseException) and not isinstance(exc, ReplicaUnavailable)
        ]
        if storage_errors:
            name, exc = storage_errors[0]
            self._fail_round(
                round_,
                RuntimeError(f"storage error on {name}: {exc}"),
                STATUS_STORAGE_ERROR,
                callbacks,
            )
            return

        observed = tuple(
            name
            for name in names
            if name in round_.read_outcomes and name not in unavailable
        )
        if len(observed) < self.quorum:
            self._fail_round(
                round_,
                QuorumUnavailable(len(observed), self.quorum),
                STATUS_QUORUM_UNAVAILABLE,
                callbacks,
            )
            return

        records = [
            round_.read_outcomes[name]
            for name in observed
            if isinstance(round_.read_outcomes[name], Record)
        ]
        winner = max(records, key=lambda row: row.version, default=None)
        if winner is not None and any(
            row.version == winner.version and row != winner for row in records
        ):
            self._fail_round(
                round_,
                VersionConflict(
                    f"{round_.key!r} has divergent payloads at version {winner.version}"
                ),
                STATUS_VERSION_CONFLICT,
                callbacks,
            )
            return

        if winner is not None and len(winner.payload) > MAX_PAYLOAD_BYTES:
            self._fail_round(
                round_,
                RuntimeError("payload exceeds 4 KiB service limit"),
                STATUS_STORAGE_ERROR,
                callbacks,
            )
            return

        repair_plan = {}
        if winner is not None:
            for name in observed:
                row = round_.read_outcomes[name]
                if row is None or (isinstance(row, Record) and row.version < winner.version):
                    repair_plan[name] = winner
        result = AsyncReadResult(
            winner,
            observed,
            unavailable,
            tuple(repair_plan.keys()),
        )
        round_.success = result
        round_.repair_plan = repair_plan
        round_.repair_order = [name for name in names if name in repair_plan]
        if repair_plan:
            round_.status = "repairing"
        else:
            round_.status = STATUS_SUCCEEDED
        for handle in round_.handles:
            callbacks.append(handle)
        if not repair_plan:
            self._maybe_finish_round(round_, callbacks)

    def _fail_round(self, round_, error, status, callbacks):
        round_.status = status
        round_.failure = error
        for handle in round_.handles:
            callbacks.append(handle)
        self._maybe_finish_round(round_, callbacks)

    def _maybe_finish_round(self, round_, callbacks):
        """轮的最后一项在途 I/O 及后台工作结束时释放轮名额。"""

        if round_.in_flight != 0:
            return
        if round_.status == "repairing" and (
            round_.repair_in_flight
            or len(round_.repair_outcomes) != len(round_.repair_plan)
        ):
            return
        if round_.status == "reading":
            return
        if round_.status == "adjudicating":
            return
        self._rounds.pop(round_.round_id, None)
        bucket = self._open_rounds_by_key.get(round_.key)
        if bucket is not None:
            try:
                bucket.remove(round_)
            except ValueError:
                pass
            if not bucket:
                del self._open_rounds_by_key[round_.key]
        # 句柄仍由调用方持有；轮名额已归还，句柄名额待 release。
        for handle in list(round_.handles):
            handle._round = _RetainedRound(round_)

    # ---------------------------------------------------------------- 取消/释放

    def _cancel(self, handle):
        with self._lock:
            if handle._released:
                return False
            round_ = handle._round
            if isinstance(round_, _RetainedRound) or round_.status in _TERMINAL_STATUSES:
                return False
            if handle not in round_.handles:
                return False
            # 成功已交付（含修复进行中）的请求不能取消其已承诺修复：
            # 仅允许裁决完成前的读取阶段取消。
            if round_.success is not None or round_.status not in ("reading",):
                return False
            round_.handles.remove(handle)
            handle._cancelled = True
            callbacks = [handle]
            if not round_.handles and round_.status == "reading":
                round_.status = "cancelled"
                # 全部请求取消：未派发的读取不再发出，已发出 I/O 占槽到真正结束。
                for name in tuple(r.name for r in self.replicas):
                    if (
                        name not in round_.read_outcomes
                        and name not in round_.aborted_reads
                        and name not in round_.reads_in_flight
                    ):
                        round_.aborted_reads.add(name)
                self._maybe_finish_round(round_, callbacks)
            if self.auto_pump:
                self._pump()
        self._fire(callbacks)
        return True

    def _release(self, handle):
        with self._lock:
            if handle._released or not handle.done():
                return False
            handle._released = True
            self._active_handles.pop(handle._request_id, None)
            self._callbacks.pop(handle._request_id, None)
            self._cond.notify_all()
            return True

    # ---------------------------------------------------------------- 观察

    def stats(self):
        """返回槽位与容量观察值（测试入口）。"""

        with self._lock:
            return {
                "slots": self.slots,
                "in_flight": self._in_flight,
                "peak_in_flight": self._peak_in_flight,
                "capacity_used": len(self._rounds) + len(self._active_handles),
                "capacity_limit": MAX_CAPACITY,
                "open_rounds": len(self._rounds),
                "live_handles": len(self._active_handles),
            }

    def dispatch_log(self):
        with self._lock:
            return list(self._dispatch_log)

    def completion_log(self):
        with self._lock:
            return list(self._completion_log)

    def drain(self, timeout=None):
        """等待所有轮次（含后台修复）结束且无在途 I/O。"""

        with self._cond:
            if not self._cond.wait_for(
                lambda: not self._rounds and self._in_flight == 0, timeout
            ):
                raise TimeoutError("drain timed out")

    def close(self):
        with self._lock:
            self._closed = True
        self.transport.shutdown()

    def _fire(self, callbacks):
        for handle in callbacks:
            handle._fire_callback()


class _RetainedRound:
    """轮名额释放后，供仍被持有的终态句柄查询结果的只读快照。"""

    def __init__(self, round_: _Round):
        self.round_id = round_.round_id
        self.key = round_.key
        self.status = round_.status
        self.success = round_.success
        self.failure = round_.failure
        self.repair_plan = dict(round_.repair_plan)
        self.repair_order = list(round_.repair_order)
        self.repair_outcomes = dict(round_.repair_outcomes)
        self.live = None
