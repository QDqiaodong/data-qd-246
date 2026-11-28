"""Read quorum over independently persisted replicas; replication writes are external."""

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


class Replica:
    def __init__(self, name, path):
        if not isinstance(name, str) or not name:
            raise ValueError("replica name must be nonempty")
        self.name = name
        self.path = Path(path).resolve()
        self.available = True
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS records "
                       "(key TEXT PRIMARY KEY, version INTEGER NOT NULL, payload BLOB NOT NULL)")

    def _connect(self):
        if not self.available:
            raise ReplicaUnavailable(self.name)
        return sqlite3.connect(self.path)

    def read(self, key):
        _validate_key(key)
        with closing(self._connect()) as db:
            row = db.execute("SELECT version, payload FROM records WHERE key = ?", (key,)).fetchone()
        return Record(*row) if row is not None else None

    def put(self, key, record: Record):
        """Install a revision only if it advances the replica; return whether it changed."""
        _validate_key(key)
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT version, payload FROM records WHERE key = ?", (key,)).fetchone()
            if row is not None and row[0] >= record.version:
                if row[0] == record.version and row[1] != record.payload:
                    raise VersionConflict(f"{key!r} at version {record.version} on {self.name}")
                return False
            db.execute("INSERT INTO records VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET "
                       "version = excluded.version, payload = excluded.payload",
                       (key, record.version, record.payload))
            return True


@dataclass(frozen=True)
class ReadResult:
    record: Optional[Record]
    observed: Tuple[str, ...]
    repaired: Tuple[str, ...]
    unavailable: Tuple[str, ...]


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
        return ReadResult(winner, tuple(r.name for r, _ in observed), tuple(repaired), tuple(unavailable))
