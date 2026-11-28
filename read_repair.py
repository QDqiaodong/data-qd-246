"""Read quorum over independently persisted replicas; replication writes are external.

A replica may optionally be opened with a byte quota (``byte_limit``). In a
quota replica byte-identical payloads are stored once and charged once, while
every key still keeps its own version and content independently. ``reclaim``
removes a whole payload's references from a quota replica only when two
independent witnesses prove they already hold exactly the same records.

Only the Python standard library and a local SQLite database are used.
"""

import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Tuple


class ReplicaUnavailable(Exception):
    pass


class QuorumUnavailable(Exception):
    def __init__(self, observed, required):
        self.observed = observed
        self.required = required
        super().__init__(f"read quorum {observed}/{required}")


class VersionConflict(Exception):
    pass


class CapacityExceeded(Exception):
    """A quota replica cannot accept a write because it would exceed its limit.

    ``required_bytes`` is the post-write live payload total and ``limit`` is
    the replica's configured quota. The failed write leaves the database
    untouched.
    """

    def __init__(self, required_bytes, limit):
        self.required_bytes = required_bytes
        self.limit = limit
        super().__init__(
            f"capacity exceeded: need {required_bytes} bytes, limit {limit} bytes"
        )


#: Scope limits for a quota replica.
MAX_QUOTA_BYTES = 16 * 1024 * 1024
MAX_QUOTA_KEYS = 4096
MAX_KEY_CHARS = 128
MAX_PAYLOAD_BYTES = 4 * 1024
MAX_RECLAIM_CANDIDATES = 16


@dataclass(frozen=True)
class Record:
    version: int
    payload: bytes

    def __post_init__(self):
        if type(self.version) is not int or not 0 < self.version < 2**63:
            raise ValueError("version must be a positive SQLite integer")
        if not isinstance(self.payload, bytes):
            raise ValueError("payload must be bytes")


def _validate_key(key):
    if not isinstance(key, str) or not key:
        raise ValueError("key must be a nonempty string")


def _validate_quota_key(key):
    _validate_key(key)
    if len(key) > MAX_KEY_CHARS:
        raise ValueError("key must be at most 128 characters")


def _validate_quota(byte_limit):
    if type(byte_limit) is not int or not 0 <= byte_limit <= MAX_QUOTA_BYTES:
        raise ValueError("byte_limit must be an integer in 0..16777216")
    return byte_limit


# ------------------------------------------------------------------ schema


_RECORDS_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS records "
    "(key TEXT PRIMARY KEY, version INTEGER NOT NULL, payload BLOB NOT NULL)"
)
_QUOTA_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS quota_payloads "
    "(payload_id INTEGER PRIMARY KEY, payload BLOB NOT NULL UNIQUE, size INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS quota_records "
    "(key TEXT PRIMARY KEY, version INTEGER NOT NULL, "
    "payload_id INTEGER NOT NULL REFERENCES quota_payloads(payload_id))",
    "CREATE TABLE IF NOT EXISTS quota_meta (name TEXT PRIMARY KEY, value INTEGER NOT NULL)",
)
_BYTE_LIMIT = "byte_limit"
_USED_BYTES = "used_bytes"
_ORPHAN_PAYLOADS = (
    "DELETE FROM quota_payloads WHERE NOT EXISTS "
    "(SELECT 1 FROM quota_records AS q WHERE q.payload_id = quota_payloads.payload_id)"
)


def _has_table(db, table):
    return (
        db.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (table,),
        ).fetchone()
        is not None
    )


def _meta(db, name):
    row = db.execute(
        "SELECT value FROM quota_meta WHERE name = ?", (name,)
    ).fetchone()
    return row[0] if row is not None else None


def _set_meta(db, name, value):
    db.execute(
        "INSERT OR REPLACE INTO quota_meta (name, value) VALUES (?, ?)",
        (name, value),
    )


def _used_bytes(db):
    """Read the transactionally maintained live-payload counter."""

    value = _meta(db, _USED_BYTES)
    if value is None:
        # Only a store written by an older implementation lacks the counter.
        value = db.execute(
            "SELECT COALESCE(SUM(p.size), 0) FROM quota_payloads AS p "
            "WHERE EXISTS (SELECT 1 FROM quota_records AS q "
            "WHERE q.payload_id = p.payload_id)"
        ).fetchone()[0]
        _set_meta(db, _USED_BYTES, value)
    return value


def _payload_id_for(db, payload):
    row = db.execute(
        "SELECT payload_id FROM quota_payloads WHERE payload = ?", (payload,)
    ).fetchone()
    if row is not None:
        return row[0]
    cursor = db.execute(
        "INSERT INTO quota_payloads (payload, size) VALUES (?, ?)",
        (payload, len(payload)),
    )
    return cursor.lastrowid


def _payload_exists(db, payload):
    return (
        db.execute(
            "SELECT 1 FROM quota_payloads WHERE payload = ? LIMIT 1", (payload,)
        ).fetchone()
        is not None
    )


def _validate_legacy_rows(rows, byte_limit):
    """Validate an old-format store and return its initial distinct-payload total."""

    if len(rows) > MAX_QUOTA_KEYS:
        raise ValueError("legacy store has more than 4096 keys")
    sizes = {}
    for key, version, payload in rows:
        _validate_quota_key(key)
        if type(version) is not int or not 0 < version < 2**63:
            raise ValueError("legacy version must be a positive SQLite integer")
        if not isinstance(payload, bytes):
            raise ValueError("legacy payload must be bytes")
        if len(payload) > MAX_PAYLOAD_BYTES:
            raise ValueError("legacy payload exceeds 4096 bytes")
        sizes.setdefault(payload, len(payload))
    initial = sum(sizes.values())
    if initial > byte_limit:
        raise CapacityExceeded(initial, byte_limit)
    return initial


def _migrate_records(db, byte_limit):
    """Move a legacy ``records`` table into the quota schema inside the current
    transaction, preserving every key, version and payload."""

    rows = db.execute("SELECT key, version, payload FROM records").fetchall()
    initial = _validate_legacy_rows(rows, byte_limit)
    for statement in _QUOTA_SCHEMA:
        db.execute(statement)
    for key, version, payload in rows:
        payload_id = _payload_id_for(db, payload)
        db.execute(
            "INSERT INTO quota_records (key, version, payload_id) VALUES (?, ?, ?)",
            (key, version, payload_id),
        )
    db.execute("DROP TABLE records")
    _set_meta(db, _USED_BYTES, initial)


class Replica:
    def __init__(self, name, path, *, byte_limit=None):
        if not isinstance(name, str) or not name:
            raise ValueError("replica name must be nonempty")
        self.name = name
        self.path = Path(path).resolve()
        self.available = True
        self._quota = False
        self._byte_limit = None
        if byte_limit is not None:
            _validate_quota(byte_limit)
        self._open(byte_limit)

    # ---------------------------------------------------------------- open

    def _open(self, byte_limit):
        with closing(sqlite3.connect(self.path)) as db:
            has_quota = _has_table(db, "quota_meta")
            has_records = _has_table(db, "records")
            if not has_quota and byte_limit is None:
                # A plain legacy or brand-new store keeps the original layout.
                if not has_records:
                    with db:
                        db.execute(_RECORDS_SCHEMA)
                return
            if has_quota:
                self._attach_quota(db, byte_limit)
            else:
                self._enable_quota(db, byte_limit, has_records)

    def _attach_quota(self, db, byte_limit):
        """Open an already enabled store, inheriting the stored quota."""

        try:
            db.execute("BEGIN EXCLUSIVE")
            row = db.execute(
                "SELECT value FROM quota_meta WHERE name = ?", (_BYTE_LIMIT,)
            ).fetchone()
            stored = row[0] if row is not None else None
            if byte_limit is not None and byte_limit != stored:
                raise ValueError(
                    f"database quota is {stored} bytes, not {byte_limit}"
                )
            limit = stored if stored is not None else byte_limit
            if limit is None:
                raise ValueError("quota store has no recorded byte limit")
            _validate_quota(limit)
            if _has_table(db, "records"):
                # A previous enable was interrupted before dropping the old table.
                _migrate_records(db, limit)
            db.commit()
        except BaseException:
            db.rollback()
            raise
        self._quota = True
        self._byte_limit = limit

    def _enable_quota(self, db, byte_limit, has_records):
        """First-time enablement: migrate atomically and take the store over.

        The exclusive transaction stops other callers from reading or writing
        the old layout while the migration runs; afterwards the legacy table is
        gone, so this database is only usable through the quota schema.
        """

        try:
            db.execute("BEGIN EXCLUSIVE")
            if has_records:
                _migrate_records(db, byte_limit)
            else:
                for statement in _QUOTA_SCHEMA:
                    db.execute(statement)
            db.execute(
                "INSERT OR REPLACE INTO quota_meta (name, value) VALUES (?, ?)",
                (_BYTE_LIMIT, byte_limit),
            )
            if _meta(db, _USED_BYTES) is None:
                _set_meta(
                    db,
                    _USED_BYTES,
                    db.execute(
                        "SELECT COALESCE(SUM(size), 0) FROM quota_payloads"
                    ).fetchone()[0],
                )
            db.commit()
        except BaseException:
            db.rollback()
            raise
        self._quota = True
        self._byte_limit = byte_limit

    def _connect(self):
        if not self.available:
            raise ReplicaUnavailable(self.name)
        return sqlite3.connect(self.path)

    # ---------------------------------------------------------------- public

    def read(self, key):
        _validate_key(key)
        if self._quota:
            return self._quota_read(key)
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT version, payload FROM records WHERE key = ?", (key,)
            ).fetchone()
        return Record(*row) if row is not None else None

    def put(self, key, record: Record):
        """Install a revision only if it advances the replica; return whether it changed."""
        if self._quota:
            return self._quota_put(key, record)
        _validate_key(key)
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT version, payload FROM records WHERE key = ?", (key,)
            ).fetchone()
            if row is not None and row[0] >= record.version:
                if row[0] == record.version and row[1] != record.payload:
                    raise VersionConflict(
                        f"{key!r} at version {record.version} on {self.name}"
                    )
                return False
            db.execute(
                "INSERT INTO records VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET "
                "version = excluded.version, payload = excluded.payload",
                (key, record.version, record.payload),
            )
            return True

    def used_bytes(self):
        """Return the live payload total; only defined for a quota replica."""

        if not self._quota:
            raise ValueError("used_bytes is only defined for a quota replica")
        with closing(self._connect()) as db:
            return _used_bytes(db)

    # ---------------------------------------------------------------- quota I/O

    def _quota_read(self, key):
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT q.version, p.payload FROM quota_records AS q "
                "JOIN quota_payloads AS p ON p.payload_id = q.payload_id "
                "WHERE q.key = ?",
                (key,),
            ).fetchone()
        return Record(*row) if row is not None else None

    def _quota_put(self, key, record: Record):
        _validate_quota_key(key)
        if not isinstance(record, Record):
            raise ValueError("record must be a Record")
        if len(record.payload) > MAX_PAYLOAD_BYTES:
            raise ValueError("payload must be at most 4096 bytes")
        with closing(self._connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute(
                    "SELECT q.version, q.payload_id, p.payload "
                    "FROM quota_records AS q "
                    "JOIN quota_payloads AS p ON p.payload_id = q.payload_id "
                    "WHERE q.key = ?",
                    (key,),
                ).fetchone()
                if row is not None and row[0] >= record.version:
                    if row[0] == record.version and row[2] != record.payload:
                        raise VersionConflict(
                            f"{key!r} at version {record.version} on {self.name}"
                        )
                    db.rollback()
                    return False
                if row is None and (
                    db.execute("SELECT COUNT(*) FROM quota_records").fetchone()[0]
                    >= MAX_QUOTA_KEYS
                ):
                    raise ValueError("quota replica already holds 4096 keys")

                used = _used_bytes(db)
                old_pid = None
                gain = 0
                if row is None:
                    if not _payload_exists(db, record.payload):
                        gain = len(record.payload)
                else:
                    old_pid = row[1]
                    old_payload = row[2]
                    if record.payload != old_payload:
                        last_ref = db.execute(
                            "SELECT 1 FROM quota_records "
                            "WHERE payload_id = ? AND key <> ? LIMIT 1",
                            (old_pid, key),
                        ).fetchone() is None
                        if last_ref:
                            used -= len(old_payload)
                        if not _payload_exists(db, record.payload):
                            gain = len(record.payload)
                required = used + gain
                if required > self._byte_limit:
                    raise CapacityExceeded(required, self._byte_limit)

                payload_id = _payload_id_for(db, record.payload)
                db.execute(
                    "INSERT INTO quota_records (key, version, payload_id) "
                    "VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET "
                    "version = excluded.version, payload_id = excluded.payload_id",
                    (key, record.version, payload_id),
                )
                if old_pid is not None:
                    db.execute(
                        "DELETE FROM quota_payloads WHERE payload_id = ? AND "
                        "NOT EXISTS (SELECT 1 FROM quota_records AS q "
                        "WHERE q.payload_id = quota_payloads.payload_id)",
                        (old_pid,),
                    )
                _set_meta(db, _USED_BYTES, required)
                # Space accounting and the write commit together.
                db.commit()
                return True
            except BaseException:
                db.rollback()
                raise


# -------------------------------------------------------------------- reclaim


def _check_reclaim_args(target, witnesses, candidates, minimum_bytes):
    if not isinstance(target, Replica) or not target._quota:
        raise ValueError("target must be a quota replica")
    if not isinstance(witnesses, (list, tuple)) or len(witnesses) != 2:
        raise ValueError("witnesses must be exactly two replicas")
    for witness in witnesses:
        if not isinstance(witness, Replica):
            raise ValueError("witnesses must be replicas")
    trio = [target, witnesses[0], witnesses[1]]
    if len({r.name for r in trio}) != 3:
        raise ValueError("the three replicas must have distinct names")
    if len({r.path for r in trio}) != 3:
        raise ValueError("the three replicas must have distinct stores")
    if not isinstance(candidates, (list, tuple)):
        raise ValueError("candidates must be a sequence of keys")
    if len(candidates) > MAX_RECLAIM_CANDIDATES:
        raise ValueError("at most 16 candidate keys")
    for key in candidates:
        _validate_quota_key(key)
    if len(set(candidates)) != len(candidates):
        raise ValueError("candidate keys must be distinct")
    if type(minimum_bytes) is not int or not 1 <= minimum_bytes <= MAX_QUOTA_BYTES:
        raise ValueError("minimum_bytes must be an integer in 1..16777216")


def _witness_record(witness, key):
    """Return a witness Record, or None when it cannot vouch for ``key``.

    Offline witnesses and absent keys cannot vouch. Other SQLite storage errors
    are propagated: they must not silently turn into a removal decision.
    """

    try:
        return witness.read(key)
    except ReplicaUnavailable:
        return None


def reclaim(target, witnesses, candidates, minimum_bytes):
    """Remove whole payloads from ``target`` when two witnesses already copy them.

    Returns the ascending tuple of actually removed keys, or ``()`` when no
    qualifying combination can free at least ``minimum_bytes``. Candidate keys
    outside the list are never read for payloads nor removed.
    """

    _check_reclaim_args(target, witnesses, candidates, minimum_bytes)

    # Read the target's listed candidates only (metadata plus payload).
    with closing(target._connect()) as db:
        target_rows = {}
        for key in candidates:
            row = db.execute(
                "SELECT q.version, p.payload FROM quota_records AS q "
                "JOIN quota_payloads AS p ON p.payload_id = q.payload_id "
                "WHERE q.key = ?",
                (key,),
            ).fetchone()
            target_rows[key] = (row[0], row[1]) if row is not None else None

    # A key is removable only when both witnesses hold the exact same Record.
    removable = set()
    for key in candidates:
        row = target_rows[key]
        if row is None:
            continue
        record = Record(*row)
        if all(_witness_record(witness, key) == record for witness in witnesses):
            removable.add(key)

    # Group all target references by payload; a payload qualifies as a source
    # only when every reference to it on the target is removable.
    with closing(target._connect()) as db:
        refs_by_payload = {}
        for key, payload_id in db.execute(
            "SELECT key, payload_id FROM quota_records"
        ).fetchall():
            refs_by_payload.setdefault(payload_id, set()).add(key)
        sizes = dict(
            db.execute("SELECT payload_id, size FROM quota_payloads").fetchall()
        )

    groups = []
    for payload_id, refs in refs_by_payload.items():
        if refs and refs <= removable:
            groups.append((frozenset(refs), sizes[payload_id]))

    best = None
    for mask in range(1, 1 << len(groups)):
        keys = set()
        freed = 0
        for index, (refs, size) in enumerate(groups):
            if mask & (1 << index):
                keys |= refs
                freed += size
        if freed < minimum_bytes:
            continue
        candidate = (len(keys), freed, tuple(sorted(keys)))
        if best is None or candidate < best:
            best = candidate
    if best is None:
        return ()

    remove = best[2]
    with closing(target._connect()) as db:
        try:
            db.execute("BEGIN IMMEDIATE")
            remaining = _used_bytes(db) - best[1]
            for key in remove:
                db.execute("DELETE FROM quota_records WHERE key = ?", (key,))
            db.execute(_ORPHAN_PAYLOADS)
            _set_meta(db, _USED_BYTES, remaining)
            db.commit()
        except BaseException:
            db.rollback()
            raise
    return remove


@dataclass(frozen=True)
class ReadResult:
    record: Optional[Record]
    observed: Tuple[str, ...]
    repaired: Tuple[str, ...]
    unavailable: Tuple[str, ...]
    repair_full: Tuple[str, ...] = ()


class Reader:
    def __init__(self, replicas, quorum):
        self.replicas = tuple(replicas)
        if (len({r.name for r in self.replicas}) != len(self.replicas)
                or len({r.path for r in self.replicas}) != len(self.replicas)):
            raise ValueError("replica names and stores must be distinct")
        if type(quorum) is not int or not 1 <= quorum <= len(self.replicas):
            raise ValueError("invalid read quorum")
        self.quorum = quorum

    def get(self, key):
        _validate_key(key)
        observed = []
        unavailable = []
        for replica in self.replicas:
            try:
                observed.append((replica, replica.read(key)))
            except ReplicaUnavailable:
                unavailable.append(replica.name)
        if len(observed) < self.quorum:
            raise QuorumUnavailable(len(observed), self.quorum)

        records = [row for _, row in observed if row is not None]
        winner = max(records, key=lambda row: row.version, default=None)
        repaired = []
        repair_full = []
        if winner is not None:
            if any(row.version == winner.version and row != winner for row in records):
                raise VersionConflict(f"{key!r} has divergent payloads at version {winner.version}")
            for replica, row in observed:
                if row is None or row.version < winner.version:
                    try:
                        if replica.put(key, winner):
                            repaired.append(replica.name)
                    except ReplicaUnavailable:
                        unavailable.append(replica.name)
                    except CapacityExceeded:
                        repair_full.append(replica.name)
        return ReadResult(
            winner,
            tuple(r.name for r, _ in observed),
            tuple(repaired),
            tuple(unavailable),
            tuple(repair_full),
        )
