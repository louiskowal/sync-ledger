"""The sync engine.

One inbound change, one decision. The ordering of the guards is the design:

    1. Has this delivery been seen before?      -> at-least-once webhooks
    2. Can this record be identified at all?    -> refuse to guess
    3. Is this our own write coming back?       -> break the echo loop
    4. Does the target already hold this content? -> avoid a pointless write

Only a change that survives all four reaches the network.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .identity import identity_key as derive_key
from .ledger import Ledger, content_hash
from .transport import Permanent, RetryPolicy, System


@dataclass(frozen=True)
class Change:
    """An inbound webhook delivery."""

    event_id: str
    system: str
    record: dict[str, Any]


@dataclass(frozen=True)
class Result:
    action: str  # propagated | duplicate_delivery | unidentifiable | echo | already_current | failed
    identity_key: str | None = None
    detail: str = ""

    @property
    def wrote(self) -> bool:
        return self.action == "propagated"


class SyncEngine:
    def __init__(
        self,
        ledger: Ledger,
        systems: dict[str, System],
        retry: RetryPolicy | None = None,
        clock: Any = None,
    ) -> None:
        self.ledger = ledger
        self.systems = systems
        self.retry = retry or RetryPolicy()
        # Injected clock keeps tests deterministic and the ledger honest about
        # ordering without depending on wall time.
        self._tick = 0
        self._clock = clock or self._monotonic

    def _monotonic(self) -> int:
        self._tick += 1
        return self._tick

    def handle(self, change: Change) -> Result:
        now = self._clock()

        # 1. At-least-once delivery. Every webhook provider retries; a retry
        #    that writes a second time is a duplicate with a plausible story.
        if not self.ledger.claim_event(change.event_id, now):
            return Result("duplicate_delivery", detail=change.event_id)

        # 2. No key, no sync. A record we cannot identify would either create a
        #    duplicate or attach to the wrong person, and both are worse than
        #    leaving it alone and reporting it.
        key = derive_key(
            email=change.record.get("email"), phone=change.record.get("phone")
        )
        if key is None:
            return Result("unidentifiable", detail="no email or phone")

        # 3. The loop breaker. If what we are being told matches what we last
        #    wrote to this system, this event is our own echo.
        if self.ledger.is_echo(key, change.system, change.record):
            return Result("echo", key)

        # The source of truth for this change is now recorded, so that when the
        # source system echoes our own confirmation back we recognise it too.
        self.ledger.record_write(key, change.system, change.record, change.record.get("id"), now)

        targets = [n for n in self.systems if n != change.system]
        for name in targets:
            # 4. Convergence check. The target may already hold this content
            #    because a previous run wrote it, or because the user made the
            #    same edit in both places.
            entry = self.ledger.get(key, name)
            if entry is not None and entry.content_hash == content_hash(change.record):
                return Result("already_current", key, detail=name)

            try:
                remote_id = self.retry.run(
                    lambda n=name: self.systems[n].upsert(key, change.record)
                )
            except Permanent as exc:
                self.ledger.dead_letter(key, name, change.record, str(exc), now)
                return Result("failed", key, detail=f"{name}: {exc}")
            except Exception as exc:  # retries exhausted
                self.ledger.dead_letter(key, name, change.record, str(exc), now)
                return Result("failed", key, detail=f"{name}: {exc}")

            self.ledger.record_write(key, name, change.record, remote_id, now)

        return Result("propagated", key)
