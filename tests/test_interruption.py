"""The process dies halfway through. The webhook provider redelivers.

Every other test in this repository lets `handle` run to the end. Real workers
are killed mid-run by deploys, out-of-memory and timeouts, and the provider then
sends the same event id again. These tests kill the run at each point where a
durable step and a network step sit next to each other, redeliver, and compare
the outcome with the destination itself, never with what the engine reports.

The first two tests failed against the original engine. It claimed the event id
before doing the work, so a redelivery after a crash was classified as a
duplicate and the change was lost. Reported by a reader on 2026-12-15.
"""

from __future__ import annotations

import pytest
from fakes import FakeCRM
from syncledger.engine import Change, SyncEngine
from syncledger.ledger import Ledger, content_hash

RECORD = {"id": "a-1", "email": "sam@example.com", "name": "Sam"}


class ProcessKilled(BaseException):
    """Stands in for SIGKILL. Not an Exception, so no handler can tidy up."""


class CrashingCRM(FakeCRM):
    """A destination where the worker dies once, before or after the write lands."""

    def __init__(self, name: str, crash: str) -> None:
        super().__init__(name)
        self._crash = crash

    def upsert(self, identity_key, record):
        crash, self._crash = self._crash, ""
        if crash == "before_write":
            raise ProcessKilled()
        remote_id = super().upsert(identity_key, record)
        if crash == "after_write":
            raise ProcessKilled()
        return remote_id


def build(crash: str):
    ledger = Ledger()
    a, b = FakeCRM("crm_a"), CrashingCRM("crm_b", crash)
    return ledger, a, b, SyncEngine(ledger, {"crm_a": a, "crm_b": b})


def test_killed_before_the_destination_write_then_redelivered():
    """Zero writes landed, so the redelivery must do the work, not skip it."""
    ledger, a, b, engine = build("before_write")

    with pytest.raises(ProcessKilled):
        engine.handle(Change("evt-1", "crm_a", RECORD))
    assert b.write_count == 0

    again = engine.handle(Change("evt-1", "crm_a", RECORD))

    assert again.action == "propagated"
    assert b.write_count == 1
    assert content_hash(b.rows[again.identity_key]) == content_hash(RECORD)


def test_killed_after_the_destination_write_then_redelivered():
    """The write landed but was never recorded. The redelivery must find that
    out from the destination, record it, and not write a second time."""
    ledger, a, b, engine = build("after_write")

    with pytest.raises(ProcessKilled):
        engine.handle(Change("evt-1", "crm_a", RECORD))
    assert b.write_count == 1

    again = engine.handle(Change("evt-1", "crm_a", RECORD))

    assert again.action == "propagated"
    assert b.write_count == 1, "the redelivery wrote a second time"
    entry = ledger.get(again.identity_key, "crm_b")
    assert entry is not None and entry.content_hash == content_hash(RECORD)


def test_echo_is_still_recognised_after_a_resumed_run():
    """The reason the unrecorded write matters: without the ledger entry, the
    destination's own echo looks like a new change and can restart the loop."""
    ledger, a, b, engine = build("after_write")
    with pytest.raises(ProcessKilled):
        engine.handle(Change("evt-1", "crm_a", RECORD))
    again = engine.handle(Change("evt-1", "crm_a", RECORD))

    echoed = engine.handle(b.echo(again.identity_key, "evt-2"))

    assert echoed.action == "echo"
    assert a.write_count == 0


def test_echo_that_arrives_before_the_redelivery_writes_nothing():
    """Worst ordering: the write lands, the worker dies, and the destination's
    echo webhook arrives before the provider redelivers the original event."""
    ledger, a, b, engine = build("after_write")
    with pytest.raises(ProcessKilled):
        engine.handle(Change("evt-1", "crm_a", RECORD))
    key = next(iter(b.rows))

    early_echo = engine.handle(b.echo(key, "evt-2"))
    again = engine.handle(Change("evt-1", "crm_a", RECORD))

    assert not early_echo.wrote
    assert a.write_count == 0
    assert b.write_count == 1
    assert again.action in {"propagated", "already_current"}


def test_completed_event_redelivered_is_still_a_duplicate():
    """The fix must not weaken the original guarantee."""
    ledger, a, b, engine = build("")

    first = engine.handle(Change("evt-1", "crm_a", RECORD))
    second = engine.handle(Change("evt-1", "crm_a", RECORD))

    assert first.action == "propagated"
    assert second.action == "duplicate_delivery"
    assert b.write_count == 1


def test_resumed_event_that_was_a_genuine_echo_is_not_propagated():
    """A crash before any guard ran must not turn an echo into a write."""
    ledger, a, b, engine = build("")
    first = engine.handle(Change("evt-1", "crm_a", RECORD))
    echo = b.echo(first.identity_key, "evt-2")

    # The echo's event id was claimed, then the worker died before the guards.
    assert ledger.claim_event(echo.event_id, 99) == "new"

    resumed = engine.handle(echo)

    assert resumed.action == "echo"
    assert a.write_count == 0


def test_resumed_event_does_not_overwrite_a_newer_change():
    """evt-1 dies halfway. A newer edit, evt-2, goes through cleanly. When the
    provider finally redelivers evt-1 it must not push the old content back."""
    ledger, a, b, engine = build("before_write")
    with pytest.raises(ProcessKilled):
        engine.handle(Change("evt-1", "crm_a", RECORD))

    newer = {**RECORD, "name": "Samuel"}
    assert engine.handle(Change("evt-2", "crm_a", newer)).action == "propagated"

    late = engine.handle(Change("evt-1", "crm_a", RECORD))

    assert late.action == "superseded"
    assert b.rows[late.identity_key]["name"] == "Samuel"
    assert b.write_count == 1


# -- the sweep ---------------------------------------------------------------
#
# The tests above each encode one failure somebody thought of. The original bug
# was a failure nobody had thought of, so the sweep below does not rely on
# thinking of them. It kills the worker before and after EVERY durable or
# network step of a run, then again at every step of the resumed run, and
# checks the same invariants against the destination each time.

STEPS = ("claim_event", "accept_event", "record_write", "complete_event", "dead_letter")


class Killer:
    """Counts durable and network steps and kills the worker at a chosen one."""

    def __init__(self) -> None:
        self.count = 0
        self.kill_at: tuple[int, str] | None = None

    def wrap(self, fn):
        def wrapped(*args, **kwargs):
            self.count += 1
            if self.kill_at == (self.count, "before"):
                raise ProcessKilled()
            out = fn(*args, **kwargs)
            if self.kill_at == (self.count, "after"):
                raise ProcessKilled()
            return out

        return wrapped

    def arm(self, step: int | None, when: str = "before") -> None:
        self.count = 0
        self.kill_at = None if step is None else (step, when)


def build_swept():
    killer = Killer()
    ledger = Ledger()
    a, b = FakeCRM("crm_a"), FakeCRM("crm_b")
    for name in STEPS:
        setattr(ledger, name, killer.wrap(getattr(ledger, name)))
    b.upsert = killer.wrap(b.upsert)
    return killer, ledger, a, b, SyncEngine(ledger, {"crm_a": a, "crm_b": b})


def run_until_it_returns(engine, killer, change):
    """The provider keeps redelivering until the worker answers."""
    killer.arm(None)
    return engine.handle(change)


def assert_converged(ledger, a, b, engine, killer, key):
    assert content_hash(b.rows[key]) == content_hash(RECORD), "the change was lost"
    assert b.write_count == 1, f"destination written {b.write_count} times"
    assert a.write_count == 0, "the source was written to"
    for system in ("crm_a", "crm_b"):
        entry = ledger.get(key, system)
        assert entry is not None and entry.content_hash == content_hash(RECORD)
    assert ledger.unresolved_dead_letters() == []
    # Finished means finished, and the echo is still recognised.
    assert run_until_it_returns(engine, killer, Change("evt-1", "crm_a", RECORD)).action == "duplicate_delivery"
    assert run_until_it_returns(engine, killer, b.echo(key, "evt-echo")).action == "echo"
    assert a.write_count == 0 and b.write_count == 1


def clean_run_steps() -> int:
    killer, ledger, a, b, engine = build_swept()
    killer.arm(None)
    engine.handle(Change("evt-1", "crm_a", RECORD))
    return killer.count


SINGLE = [(step, when) for step in range(1, clean_run_steps() + 1) for when in ("before", "after")]


@pytest.mark.parametrize("step,when", SINGLE)
def test_sweep_one_kill_at_every_step(step, when):
    killer, ledger, a, b, engine = build_swept()
    killer.arm(step, when)
    with pytest.raises(ProcessKilled):
        engine.handle(Change("evt-1", "crm_a", RECORD))

    run_until_it_returns(engine, killer, Change("evt-1", "crm_a", RECORD))

    key = next(iter(b.rows))
    assert_converged(ledger, a, b, engine, killer, key)


@pytest.mark.parametrize("first", SINGLE)
@pytest.mark.parametrize("second", SINGLE)
def test_sweep_two_kills_in_a_row(first, second):
    """Killed, redelivered, killed again somewhere in the resumed run."""
    killer, ledger, a, b, engine = build_swept()
    killer.arm(*first)
    with pytest.raises(ProcessKilled):
        engine.handle(Change("evt-1", "crm_a", RECORD))
    killer.arm(*second)
    try:
        engine.handle(Change("evt-1", "crm_a", RECORD))
    except ProcessKilled:
        pass  # the resumed run was shorter than the kill point when this is skipped

    run_until_it_returns(engine, killer, Change("evt-1", "crm_a", RECORD))

    key = next(iter(b.rows))
    assert_converged(ledger, a, b, engine, killer, key)
