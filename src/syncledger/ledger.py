"""The ledger: the thing that stops a bidirectional sync eating itself.

Two systems both allowed to write the same record is an echo chamber. A writes,
B's webhook fires, the engine copies it back to A, A's webhook fires, forever.
Rate limits are what usually surface it, which means it is discovered in
production at 3am rather than in review.

Nothing here is clever. It is a durable record of "what did I last write, and
what did it contain", consulted before every write. The correctness comes from
content hashing, not from timestamps: clock skew between two SaaS platforms is
real, and last-write-wins on drifting clocks silently loses data.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from typing import Any, Iterable

SCHEMA = """
CREATE TABLE IF NOT EXISTS ledger (
    identity_key  TEXT NOT NULL,
    system        TEXT NOT NULL,
    remote_id     TEXT,
    content_hash  TEXT NOT NULL,
    revision      INTEGER NOT NULL DEFAULT 0,
    updated_at    INTEGER NOT NULL,
    PRIMARY KEY (identity_key, system)
);

-- Idempotency for at-least-once webhook delivery. Every real webhook provider
-- retries, so an event id seen twice must be a no-op rather than a second write.
CREATE TABLE IF NOT EXISTS seen_events (
    event_id   TEXT PRIMARY KEY,
    seen_at    INTEGER NOT NULL
);

-- Writes that exhausted their retries. A sync with no dead letter table drops
-- records on the floor and reports success, which is the failure mode that
-- costs the most to discover later.
CREATE TABLE IF NOT EXISTS dead_letters (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    identity_key  TEXT NOT NULL,
    system        TEXT NOT NULL,
    payload       TEXT NOT NULL,
    error         TEXT NOT NULL,
    failed_at     INTEGER NOT NULL,
    resolved_at   INTEGER
);
"""

# Fields that must never contribute to the content hash. A remote id or an
# updated_at stamp differs between systems by definition; including them would
# make every record look permanently dirty and the echo suppression useless.
VOLATILE_FIELDS = frozenset({"id", "remote_id", "updated_at", "created_at", "_meta"})


def content_hash(record: dict[str, Any]) -> str:
    """Hash of the meaningful content of a record, stable across systems."""
    meaningful = {
        k: v
        for k, v in record.items()
        if k not in VOLATILE_FIELDS and v not in (None, "")
    }
    canonical = json.dumps(meaningful, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


@dataclass(frozen=True)
class Entry:
    identity_key: str
    system: str
    remote_id: str | None
    content_hash: str
    revision: int
    updated_at: int


class Ledger:
    def __init__(self, path: str = ":memory:") -> None:
        self._db = sqlite3.connect(path)
        self._db.row_factory = sqlite3.Row
        self._db.executescript(SCHEMA)

    def close(self) -> None:
        self._db.close()

    # -- echo suppression ---------------------------------------------------

    def get(self, identity_key: str, system: str) -> Entry | None:
        row = self._db.execute(
            "SELECT * FROM ledger WHERE identity_key = ? AND system = ?",
            (identity_key, system),
        ).fetchone()
        return None if row is None else Entry(**dict(row))

    def is_echo(self, identity_key: str, system: str, record: dict[str, Any]) -> bool:
        """True when this inbound change is our own last write coming back.

        The whole loop-breaker in one method. If the content we are being told
        about is byte-identical to the content we last wrote to that system,
        this event originated with us and propagating it would start the cycle.
        """
        entry = self.get(identity_key, system)
        return entry is not None and entry.content_hash == content_hash(record)

    def record_write(
        self,
        identity_key: str,
        system: str,
        record: dict[str, Any],
        remote_id: str | None,
        now: int,
    ) -> None:
        """Note what we just wrote, so we recognise it when it echoes back."""
        self._db.execute(
            """
            INSERT INTO ledger (identity_key, system, remote_id, content_hash, revision, updated_at)
            VALUES (?, ?, ?, ?, 1, ?)
            ON CONFLICT (identity_key, system) DO UPDATE SET
                remote_id    = excluded.remote_id,
                content_hash = excluded.content_hash,
                revision     = ledger.revision + 1,
                updated_at   = excluded.updated_at
            """,
            (identity_key, system, remote_id, content_hash(record), now),
        )
        self._db.commit()

    # -- delivery idempotency ----------------------------------------------

    def claim_event(self, event_id: str, now: int) -> bool:
        """Claim a webhook delivery. False means it was already processed.

        The INSERT is the lock. Checking then inserting would leave a window
        where two concurrent deliveries of the same retry both pass the check.
        """
        try:
            self._db.execute(
                "INSERT INTO seen_events (event_id, seen_at) VALUES (?, ?)",
                (event_id, now),
            )
        except sqlite3.IntegrityError:
            return False
        self._db.commit()
        return True

    # -- failures -----------------------------------------------------------

    def dead_letter(
        self, identity_key: str, system: str, payload: dict[str, Any], error: str, now: int
    ) -> None:
        self._db.execute(
            "INSERT INTO dead_letters (identity_key, system, payload, error, failed_at)"
            " VALUES (?, ?, ?, ?, ?)",
            (identity_key, system, json.dumps(payload, sort_keys=True), error, now),
        )
        self._db.commit()

    def unresolved_dead_letters(self) -> Iterable[sqlite3.Row]:
        return self._db.execute(
            "SELECT * FROM dead_letters WHERE resolved_at IS NULL ORDER BY id"
        ).fetchall()
