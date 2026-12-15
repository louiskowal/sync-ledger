"""A CRM that behaves like the real ones: it echoes.

Every SaaS CRM worth syncing emits a change webhook when you write to it,
including when the writer was you. That single behaviour is what turns a naive
bidirectional sync into an infinite loop, so the fake has to do it too or the
tests prove nothing.
"""

from __future__ import annotations

import itertools
from typing import Any

from syncledger.engine import Change
from syncledger.transport import Permanent, RateLimited, Transient


class FakeCRM:
    def __init__(self, name: str, failures: list[Exception] | None = None) -> None:
        self.name = name
        self.rows: dict[str, dict[str, Any]] = {}
        self.write_log: list[dict[str, Any]] = []
        self._ids = itertools.count(1)
        # Exceptions raised in order, one per upsert attempt, then success.
        self._failures = list(failures or [])

    def upsert(self, identity_key: str, record: dict[str, Any]) -> str:
        if self._failures:
            raise self._failures.pop(0)
        self.write_log.append(dict(record))
        existing = self.rows.get(identity_key)
        remote_id = existing["id"] if existing else f"{self.name}-{next(self._ids)}"
        self.rows[identity_key] = {**record, "id": remote_id}
        return remote_id

    def get(self, identity_key: str) -> dict[str, Any] | None:
        """What this system holds now. Ground truth, independent of the ledger."""
        row = self.rows.get(identity_key)
        return None if row is None else dict(row)

    def echo(self, identity_key: str, event_id: str) -> Change:
        """The webhook this system fires after we wrote to it."""
        row = self.rows[identity_key]
        return Change(event_id=event_id, system=self.name, record=dict(row))

    @property
    def write_count(self) -> int:
        return len(self.write_log)


__all__ = ["FakeCRM", "Permanent", "RateLimited", "Transient"]
