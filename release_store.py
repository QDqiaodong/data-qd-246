"""三份 SQLite 副本上的整版发布与读修复入口。

服务启动时一起加载的多个配置键，若发布方分别写单键 ``Replica.put``、
消费方分别调 ``Reader.get``，可能把新格式的 ``schema`` 和旧格式的
``rules`` 拼在一起对外可见。本模块把同一组固定的三份副本（名字、盘
路径、既有额度在托管期固定）作为一个整体：发布方用
:meth:`ReleaseStore.publish` 让两份指定盘原子地接住完整新版，消费方用
:meth:`ReleaseStore.get_many` 从读取 quorum 取得一个完整已提交整版，
并把已响应的滞后盘读修复到同一整版。

发布是两阶段提交：先把完整新版作为待定版持久写入第一份指定盘
（``checkpoint("between_targets")`` 在第一份准备好、第二份尚未写入时
触发），再写入第二份；随后把提交决定（新整版号与整版令牌）持久写进
协调文件（``checkpoint("after_commit")`` 在决定成立、清理与返回之前
触发）。协调文件只保存整版号、整版令牌与副本配置，载荷的持久副本只
留在副本库及其 SQLite 日志中。每盘只保留当前完整版本和最多一个尚待
定案或清理的替代版本：未提交的准备工作重开后不可见，已提交的整版
即使发布进程没来得及返回，重开也须交付。

仅使用 Python 标准库和本地 SQLite。
"""

import json
import sqlite3
import uuid
from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Tuple

from read_repair import (
    MAX_KEY_CHARS,
    MAX_PAYLOAD_BYTES,
    MAX_QUOTA_KEYS,
    CapacityExceeded,
    QuorumUnavailable,
    Record,
    Replica,
    ReplicaUnavailable,
    VersionConflict,
)


class GenerationMismatch(Exception):
    """``expected_generation`` 与协调文件里的已提交整版号不一致。

    ``actual`` 是重开也能读到的真实已提交整版号：即使指定盘已离线，
    发布方也能凭它判明上次发版是否生效。
    """

    def __init__(self, expected, actual):
        self.expected = expected
        self.actual = actual
        super().__init__(f"committed generation is {actual}, not {expected}")


class StaleReplica(Exception):
    """指定盘尚未接住当前已提交整版；``replicas`` 按配置顺序列出滞后盘。"""

    def __init__(self, replicas):
        self.replicas = tuple(replicas)
        super().__init__(f"stale replicas: {', '.join(self.replicas)}")


class ReleaseInconsistent(Exception):
    """响应足够，但找不到合格的整版来源，或同一已提交整版内容不一致。"""


#: 托管组固定三份副本。
REPLICA_COUNT = 3
#: 读取 quorum 固定为两份实际响应。
READ_QUORUM = 2
#: 每次发布/获取的键数范围。
MIN_BATCH_KEYS = 1
MAX_BATCH_KEYS = 64
#: 整版号使用 SQLite 非负整数范围。
MAX_SQLITE_INTEGER = 2**63 - 1

#: ``checkpoint`` 回调的两个故障复现点。
CHECKPOINT_BETWEEN_TARGETS = "between_targets"
CHECKPOINT_AFTER_COMMIT = "after_commit"

_COORDINATOR_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS coordinator_state (name TEXT PRIMARY KEY, value)"
)
_RELEASE_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS release_meta (name TEXT PRIMARY KEY, value)",
    "CREATE TABLE IF NOT EXISTS release_pending "
    "(key TEXT PRIMARY KEY, version INTEGER NOT NULL, payload BLOB NOT NULL)",
)
#: 与 read_repair 事务维护的活载荷计数器同名。
_USED_BYTES = "used_bytes"


# ------------------------------------------------------------------ 小工具


def _has_table(db, table):
    return (
        db.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (table,),
        ).fetchone()
        is not None
    )


def _meta_get(db, table, name):
    row = db.execute(f"SELECT value FROM {table} WHERE name = ?", (name,)).fetchone()
    return row[0] if row is not None else None


def _meta_set(db, table, name, value):
    db.execute(
        f"INSERT OR REPLACE INTO {table} (name, value) VALUES (?, ?)",
        (name, value),
    )


def _validate_key(key):
    if not isinstance(key, str) or not key:
        raise ValueError("key must be a nonempty string")
    if len(key) > MAX_KEY_CHARS:
        raise ValueError("key must be at most 128 characters")


def _validate_record_value(record):
    if not isinstance(record, Record):
        raise ValueError("values must be Record instances")
    if len(record.payload) > MAX_PAYLOAD_BYTES:
        raise ValueError("payload must be at most 4096 bytes")


def _validate_image(image):
    """整版镜像（键 → Record）必须落在每盘作用域限额内。"""

    if len(image) > MAX_QUOTA_KEYS:
        raise ValueError("a release holds at most 4096 keys")
    for key, record in image.items():
        _validate_key(key)
        _validate_record_value(record)


def _image_bytes(image):
    """完整整版镜像按不同载荷计费的字节数。"""

    return sum(len(payload) for payload in {r.payload for r in image.values()})


def _read_image(replica):
    """从副本主表读出当前完整可见镜像；离线抛 ReplicaUnavailable。"""

    with closing(replica._connect()) as db:
        if replica._quota:
            rows = db.execute(
                "SELECT q.key, q.version, p.payload FROM quota_records AS q "
                "JOIN quota_payloads AS p ON p.payload_id = q.payload_id"
            ).fetchall()
        else:
            rows = db.execute("SELECT key, version, payload FROM records").fetchall()
    return {key: Record(version, payload) for key, version, payload in rows}


def _ensure_release_schema(db):
    for statement in _RELEASE_SCHEMA:
        db.execute(statement)


def _release_state(db):
    return (
        _meta_get(db, "release_meta", "finalized_generation"),
        _meta_get(db, "release_meta", "pending_generation"),
        _meta_get(db, "release_meta", "pending_token"),
    )


def _install_image(db, replica, image, generation):
    """在当前事务里把整版镜像落成可见内容并赋予版号资格。

    限额盘按完整新版的不同载荷重算占用：旧值与待定值都不计入可见版本
    的额度。版号资格、全部记录和额度状态在同一事务里一起生效。
    """

    if replica._quota:
        db.execute("DELETE FROM quota_records")
        db.execute("DELETE FROM quota_payloads")
        payload_ids = {}
        used = 0
        for key, record in image.items():
            if record.payload not in payload_ids:
                cursor = db.execute(
                    "INSERT INTO quota_payloads (payload, size) VALUES (?, ?)",
                    (record.payload, len(record.payload)),
                )
                payload_ids[record.payload] = cursor.lastrowid
                used += len(record.payload)
            db.execute(
                "INSERT INTO quota_records (key, version, payload_id) VALUES (?, ?, ?)",
                (key, record.version, payload_ids[record.payload]),
            )
        _meta_set(db, "quota_meta", _USED_BYTES, used)
    else:
        db.execute("DELETE FROM records")
        for key, record in image.items():
            db.execute(
                "INSERT INTO records (key, version, payload) VALUES (?, ?, ?)",
                (key, record.version, record.payload),
            )
    _meta_set(db, "release_meta", "finalized_generation", generation)
    _meta_set(db, "release_meta", "pending_generation", None)
    _meta_set(db, "release_meta", "pending_token", None)
    db.execute("DELETE FROM release_pending")


def _read_release_state(replica):
    """读出副本的发布簿记；离线抛 ReplicaUnavailable。"""

    with closing(replica._connect()) as db:
        if not _has_table(db, "release_meta"):
            return None, None, None
        return _release_state(db)


def _reconcile(replica, committed, token):
    """让副本的发布簿记与协调文件对齐，返回定案整版号。

    待定版若就是已持久提交的那版（整版号与令牌都相符）则定案为可见
    内容；否则是未提交或已过时的准备工作，丢弃。离线抛
    ReplicaUnavailable。令牌避免离线期间遗留的未提交待定版被后来的
    同号整版误认。
    """

    _, pending, _ = _read_release_state(replica)
    if pending is None:
        return _read_release_state(replica)[0]
    with closing(replica._connect()) as db:
        try:
            db.execute("BEGIN IMMEDIATE")
            _ensure_release_schema(db)
            finalized, pending, pending_token = _release_state(db)
            if pending is None:
                db.commit()
                return finalized
            if pending == committed and pending_token == token:
                image = {
                    key: Record(version, payload)
                    for key, version, payload in db.execute(
                        "SELECT key, version, payload FROM release_pending"
                    )
                }
                _install_image(db, replica, image, pending)
                finalized = pending
            else:
                _meta_set(db, "release_meta", "pending_generation", None)
                _meta_set(db, "release_meta", "pending_token", None)
                db.execute("DELETE FROM release_pending")
            db.commit()
        except BaseException:
            db.rollback()
            raise
    return finalized


# ------------------------------------------------------------------ 结果


@dataclass(frozen=True)
class GetManyResult:
    """一次 ``get_many`` 的交付：整版号、按请求顺序的记录与各类名单。"""

    generation: int
    records: Tuple[Optional[Record], ...]
    observed: Tuple[str, ...]
    repaired: Tuple[str, ...]
    unavailable: Tuple[str, ...]
    repair_full: Tuple[str, ...] = ()


# ------------------------------------------------------------------ 托管组


class ReleaseStore:
    """同一组固定三份副本的整版发布与读取入口；用同一配置可重开。"""

    def __init__(self, state_path, replicas):
        replicas = tuple(replicas)
        if len(replicas) != REPLICA_COUNT:
            raise ValueError("exactly three replicas are required")
        if any(not isinstance(replica, Replica) for replica in replicas):
            raise ValueError("replicas must be Replica instances")
        if len({r.name for r in replicas}) != REPLICA_COUNT:
            raise ValueError("replica names must be distinct")
        if len({r.path for r in replicas}) != REPLICA_COUNT:
            raise ValueError("replica stores must be distinct")
        self.state_path = Path(state_path).resolve()
        if self.state_path in {r.path for r in replicas}:
            raise ValueError("state path must differ from replica stores")
        self.replicas = replicas
        if not self.state_path.exists():
            self._host()
            return
        with closing(sqlite3.connect(self.state_path)) as db:
            if not _has_table(db, "coordinator_state"):
                # 首次托管在写协调文件前中断：状态为空，重新托管。
                self._host()
                return
            committed = _meta_get(db, "coordinator_state", "committed_generation")
            token = _meta_get(db, "coordinator_state", "committed_token")
            names = _meta_get(db, "coordinator_state", "replica_names")
            paths = _meta_get(db, "coordinator_state", "replica_paths")
        if (
            type(committed) is not int
            or not 0 <= committed <= MAX_SQLITE_INTEGER
            or not isinstance(token, str)
            or names is None
            or paths is None
        ):
            raise ValueError("state file is not a release coordinator")
        if json.loads(names) != [r.name for r in self.replicas] or json.loads(
            paths
        ) != [str(r.path) for r in self.replicas]:
            raise ValueError("replica configuration does not match the hosted set")
        self._committed = committed
        self._token = token

    @property
    def generation(self):
        """当前已提交整版号（协调文件为准，重开不变）。"""

        return self._committed

    # ------------------------------------------------------------ 托管

    def _host(self):
        """首次托管：三盘必须可用且键及 Record 完全相同，作为第 0 版。"""

        images = [_read_image(replica) for replica in self.replicas]
        first = images[0]
        if any(image != first for image in images[1:]):
            raise ValueError("initial replicas hold different records")
        _validate_image(first)
        self._committed = 0
        self._token = uuid.uuid4().hex
        for replica in self.replicas:
            with closing(replica._connect()) as db:
                try:
                    db.execute("BEGIN IMMEDIATE")
                    _ensure_release_schema(db)
                    _meta_set(db, "release_meta", "finalized_generation", 0)
                    _meta_set(db, "release_meta", "pending_generation", None)
                    _meta_set(db, "release_meta", "pending_token", None)
                    db.execute("DELETE FROM release_pending")
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
        # 协调文件最后落盘：它存在即代表托管完整成立。
        self._write_coordinator()

    def _write_coordinator(self):
        with closing(sqlite3.connect(self.state_path)) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                db.execute(_COORDINATOR_SCHEMA)
                _meta_set(db, "coordinator_state", "committed_generation", self._committed)
                _meta_set(db, "coordinator_state", "committed_token", self._token)
                _meta_set(
                    db,
                    "coordinator_state",
                    "replica_names",
                    json.dumps([r.name for r in self.replicas]),
                )
                _meta_set(
                    db,
                    "coordinator_state",
                    "replica_paths",
                    json.dumps([str(r.path) for r in self.replicas]),
                )
                db.commit()
            except BaseException:
                db.rollback()
                raise

    # ------------------------------------------------------------ 发布

    def publish(self, expected_generation, changes, targets, *, checkpoint=None):
        """把 ``changes`` 整版提交到两个指定副本，成功返回新整版号。

        先核对 ``expected_generation``（只查协调文件，指定盘离线也能
        判明），再要求指定盘在线且已接住当前版。已有键的版本必须推进；
        限额盘按完整新版的不同载荷字节预检，整批更新可复用它释放的同
        一份旧载荷空间。提交一旦生效，两份指定盘都持久拥有完整新版。
        """

        if (
            type(expected_generation) is not int
            or not 0 <= expected_generation <= MAX_SQLITE_INTEGER
        ):
            raise ValueError("expected_generation must be a nonnegative SQLite integer")
        if not isinstance(changes, Mapping) or not MIN_BATCH_KEYS <= len(changes) <= MAX_BATCH_KEYS:
            raise ValueError("changes must be a mapping of 1..64 keys")
        for key, record in changes.items():
            _validate_key(key)
            _validate_record_value(record)
        if (
            not isinstance(targets, (list, tuple))
            or len(targets) != 2
            or len(set(targets)) != 2
        ):
            raise ValueError("targets must be two distinct replica names")
        by_name = {r.name: r for r in self.replicas}
        if any(target not in by_name for target in targets):
            raise ValueError("unknown target replica")
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError("checkpoint must be callable")

        # 整版号核对只依赖协调文件，指定盘离线也能判明上次发版结果。
        committed = self._committed
        if expected_generation != committed:
            raise GenerationMismatch(expected_generation, committed)
        if committed >= MAX_SQLITE_INTEGER:
            raise ValueError("generation overflow")

        # 指定盘必须在线（ReplicaUnavailable）且已接住当前版（StaleReplica）。
        target_replicas = [by_name[target] for target in targets]
        finalized = {}
        for replica in target_replicas:
            finalized[replica.name] = _reconcile(replica, committed, self._token)
        target_set = set(targets)
        stale = [
            r.name
            for r in self.replicas
            if r.name in target_set and finalized[r.name] != committed
        ]
        if stale:
            raise StaleReplica(stale)

        # 版本规则：已有键必须推进；同版本异内容冲突，其余未推进拒绝。
        base = _read_image(target_replicas[0])
        for key, record in changes.items():
            old = base.get(key)
            if old is None or record.version > old.version:
                continue
            if record.version == old.version and record.payload != old.payload:
                raise VersionConflict(f"{key!r} at version {old.version}")
            raise ValueError(f"{key!r} does not advance version {old.version}")
        image = dict(base)
        image.update(changes)
        _validate_image(image)

        # 限额预检在一切写入之前：按完整新版的不同载荷字节计费。
        required = _image_bytes(image)
        for replica in self.replicas:
            if (
                replica.name in target_set
                and replica._quota
                and required > replica._byte_limit
            ):
                raise CapacityExceeded(required, replica._byte_limit)

        # 两阶段提交：准备两份指定盘 → 协调文件持久提交决定 → 定案清理。
        new_generation = committed + 1
        new_token = uuid.uuid4().hex
        self._prepare(target_replicas[0], image, new_generation, new_token)
        if checkpoint is not None:
            checkpoint(CHECKPOINT_BETWEEN_TARGETS)
        self._prepare(target_replicas[1], image, new_generation, new_token)
        self._commit(new_generation, new_token)
        if checkpoint is not None:
            checkpoint(CHECKPOINT_AFTER_COMMIT)
        for replica in target_replicas:
            _reconcile(replica, new_generation, new_token)
        return new_generation

    def _prepare(self, replica, image, generation, token):
        """把完整新版作为待定版持久写入一份指定盘（可见内容不变）。"""

        with closing(replica._connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                _ensure_release_schema(db)
                db.execute("DELETE FROM release_pending")
                for key, record in image.items():
                    db.execute(
                        "INSERT INTO release_pending (key, version, payload) "
                        "VALUES (?, ?, ?)",
                        (key, record.version, record.payload),
                    )
                _meta_set(db, "release_meta", "pending_generation", generation)
                _meta_set(db, "release_meta", "pending_token", token)
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def _commit(self, generation, token):
        """持久提交决定：这是整版生效的唯一原子点。"""

        with closing(sqlite3.connect(self.state_path)) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                _meta_set(db, "coordinator_state", "committed_generation", generation)
                _meta_set(db, "coordinator_state", "committed_token", token)
                db.commit()
            except BaseException:
                db.rollback()
                raise
        self._committed = generation
        self._token = token

    # ------------------------------------------------------------ 读取

    def get_many(self, keys):
        """从读取 quorum 取得一个完整已提交整版，并读修复已响应的滞后盘。

        只从一份拥有当前已提交整版的响应盘取值，不逐键选择版本；响应
        不足抛 QuorumUnavailable，找不到合格来源或同源整版内容不一致
        抛 ReleaseInconsistent，二者都不修复。修复把滞后盘的整体内容、
        版号资格与额度状态一起带到已提交整版；限额盘放不下时列入
        repair_full 并保留原状。
        """

        if (
            not isinstance(keys, (list, tuple))
            or not MIN_BATCH_KEYS <= len(keys) <= MAX_BATCH_KEYS
        ):
            raise ValueError("keys must be a sequence of 1..64 keys")
        if len(set(keys)) != len(keys):
            raise ValueError("keys must be distinct")
        for key in keys:
            _validate_key(key)

        committed = self._committed
        observed = []
        unavailable = []
        images = {}
        for replica in self.replicas:
            try:
                finalized = _reconcile(replica, committed, self._token)
                images[replica.name] = (finalized, _read_image(replica))
            except ReplicaUnavailable:
                unavailable.append(replica.name)
                continue
            observed.append(replica.name)
        if len(observed) < READ_QUORUM:
            raise QuorumUnavailable(len(observed), READ_QUORUM)

        holders = [name for name in observed if images[name][0] == committed]
        if not holders:
            raise ReleaseInconsistent(
                f"no responding replica holds committed generation {committed}"
            )
        source = images[holders[0]][1]
        for name in holders[1:]:
            if images[name][1] != source:
                raise ReleaseInconsistent(
                    f"committed generation {committed} differs on {name!r}"
                )

        records = tuple(source.get(key) for key in keys)
        by_name = {r.name: r for r in self.replicas}
        repaired = []
        repair_full = []
        for name in observed:
            if images[name][0] == committed:
                continue
            replica = by_name[name]
            if replica._quota and _image_bytes(source) > replica._byte_limit:
                # 额度放不下新版：原记录、占用与版号资格均保留。
                repair_full.append(name)
                continue
            try:
                self._repair(replica, source, committed)
            except ReplicaUnavailable:
                unavailable.append(name)
            else:
                repaired.append(name)
        return GetManyResult(
            committed,
            records,
            tuple(observed),
            tuple(repaired),
            tuple(unavailable),
            tuple(repair_full),
        )

    def _repair(self, replica, image, generation):
        """把滞后盘整体带到已提交整版：版号资格、全部记录与额度一起生效。"""

        with closing(replica._connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                _ensure_release_schema(db)
                _install_image(db, replica, image, generation)
                db.commit()
            except BaseException:
                db.rollback()
                raise
