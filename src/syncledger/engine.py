"""The sync engine.

One inbound change, one decision. The ordering of the guards is the design:

    1. Has this delivery been FINISHED before?  -> at-least-once webhooks
    2. Can this record be identified at all?    -> refuse to guess
    3. Is this our own write coming back?       -> break the echo loop
    4. Does the target already hold this content? -> avoid a pointless write

Only a change that survives all four reaches the network.

Guard 1 asks "finished", not "seen". An event id is marked done only after
every target write has landed and been recorded. A worker that dies halfway
leaves the event unfinished, and the provider's redelivery resumes it instead
of being thrown away as a duplicate. On a resumed run the engine does not trust
its own ledger about the targets: it reads the target first, because the write
may have landed in the moment before the crash.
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
    action: str  # propagated | duplicate_delivery | unidentifiable | echo | already_current | superseded | failed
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
        #    A retry of an event that never finished is the opposite case: it
        #    is the only surviving copy of the change, so it is resumed.
        stage = self.ledger.claim_event(change.event_id, now)
        if stage == "done":
            return Result("duplicate_delivery", detail=change.event_id)
        resumed = stage != "new"

        # 2. No key, no sync. A record we cannot identify would either create a
        #    duplicate or attach to the wrong person, and both are worse than
        #    leaving it alone and reporting it.
        key = derive_key(
            email=change.record.get("email"), phone=change.record.get("phone")
        )
        if key is None:
            return self._finish(change, Result("unidentifiable", detail="no email or phone"))

        if resumed:
            # An unfinished event is redelivered whenever the provider gets to
            # it, which can be after a later change to the same record has been
            # taken in. The ledger knows: a row for this record was last changed
            # by an event that ARRIVED after this one. Finishing this event now
            # would push old content over new, so it is closed instead.
            #
            # Every system's row is checked, not only the source's. A later edit
            # made in the other system changes that system's row first, and for
            # a while that is the only trace of it. An event killed before
            # acceptance left no content behind to compare either, which is why
            # the order of arrival is recorded and not inferred from content.
            arrived = self.ledger.arrival_of(change.event_id)
            for name in self.systems:
                row = self.ledger.get(key, name)
                if (
                    row is not None
                    and row.changed_by > arrived
                    and row.content_hash != content_hash(change.record)
                ):
                    return self._finish(change, Result("superseded", key, detail=name))

        if stage != "accepted":
            # 3. The loop breaker. If what we are being told matches what we
            #    last wrote to this system, this event is our own echo.
            if self.ledger.is_echo(key, change.system, change.record):
                return self._finish(change, Result("echo", key))

            # The source of truth for this change is now recorded, so that when
            # the source system echoes our own confirmation back we recognise
            # it too. Recorded together with the fact that the guards passed:
            # a resumed run must not mistake this record for an echo.
            self.ledger.accept_event(
                change.event_id, key, change.system, change.record, change.record.get("id"), now
            )

        targets = [n for n in self.systems if n != change.system]
        for name in targets:
            # 4. Convergence check. The target may already hold this content
            #    because a previous run wrote it, or because the user made the
            #    same edit in both places.
            entry = self.ledger.get(key, name)
            if entry is not None and entry.content_hash == content_hash(change.record):
                return self._finish(change, Result("already_current", key, detail=name))

            if resumed:
                # The last run may have died after the write landed and before
                # it was recorded. The ledger cannot know, so ask the target.
                landed = self._read(name, key)
                if landed is not None and content_hash(landed) == content_hash(change.record):
                    self.ledger.record_write(
                        key, name, change.record, landed.get("id"), now, change.event_id
                    )
                    continue

            try:
                remote_id = self.retry.run(
                    lambda n=name: self.systems[n].upsert(key, change.record)
                )
            except Permanent as exc:
                self.ledger.dead_letter(key, name, change.record, str(exc), now)
                return self._finish(change, Result("failed", key, detail=f"{name}: {exc}"))
            except Exception as exc:  # retries exhausted
                self.ledger.dead_letter(key, name, change.record, str(exc), now)
                return self._finish(change, Result("failed", key, detail=f"{name}: {exc}"))

            self.ledger.record_write(key, name, change.record, remote_id, now, change.event_id)

        return self._finish(change, Result("propagated", key))

    def _finish(self, change: Change, result: Result) -> Result:
        """Every decision path ends here. A failed write counts as finished
        because the dead letter table now holds it; an interrupted run never
        reaches this line, which is exactly what lets the redelivery resume."""
        self.ledger.complete_event(change.event_id)
        return result

    def _read(self, name: str, key: str) -> dict[str, Any] | None:
        """What the target holds right now, if it can tell us. A system with no
        read is written again; `upsert` is keyed, so that is safe, only wasteful."""
        reader = getattr(self.systems[name], "get", None)
        return None if reader is None else reader(key)
