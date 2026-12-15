"""Interruptions crossed with later events.

The sweep in test_interruption.py varies one thing, where the worker dies. It
replays ONE event with ONE content, so it can only see faults that a single
event can cause. A reader showed on 2026-12-15 what that leaves out: an event
killed before acceptance, a newer edit that completes, then the first event
redelivered. The old value overwrote the new one and all 110 generated cases
stayed green.

This file varies four things together.

    where the first event is killed        every step, before and after
    what happens before it is redelivered  a newer edit in the same system,
                                           an edit in the other system,
                                           or a second webhook for the same edit
    where that later event is killed       nowhere, or every step
    which redelivery comes back last       the old event, or the later one

Nothing here says what the engine should do step by step. The expected result
comes from a model one sentence long: the last edit a person made wins, and both
systems end up holding it. The check reads the two systems, never the engine's
own report. Each system holds its user's edit before any webhook exists, and
each write the engine makes fires that system's echo at once, as real ones do.

NOT EVERY CASE PASSES, AND THAT IS DELIBERATE. The first sweep was all green
because it was too narrow to be anything else. This generator is not narrowed
until it is green. A failing case is reported as an expected failure only when
the test itself observed one of two named preconditions, each a limit the engine
cannot get past with the information it has today.

    UNRECORDED   An event was killed before its claim was written. The ledger
                 has no trace that it ever arrived, so its redelivery looks
                 like a brand new change. Needs a version from the source.
    CONCURRENT   People edited the same record in both systems before either
                 edit was synced, and the engine wrote over one it had not seen.
                 Needs a read of the target before the write, or versions.

A failure with neither precondition is a real failure and stays red.
"""

from __future__ import annotations

import pytest
from fakes import FakeCRM
from syncledger.engine import Change, SyncEngine
from syncledger.identity import identity_key
from syncledger.ledger import Ledger, content_hash

from test_interruption import STEPS, Killer, ProcessKilled

OLD = {"email": "sam@example.com", "name": "Sam"}
NEWER = {"email": "sam@example.com", "name": "Samuel"}
OTHER_SIDE = {"email": "sam@example.com", "name": "Sam K"}
KEY = identity_key(email=OLD["email"], phone=None)


class World:
    """Two systems, one ledger, one engine, and a worker that can be killed."""

    def __init__(self, echoes: str = "prompt") -> None:
        self.killer = Killer()
        self.ledger = Ledger()
        self.a, self.b = FakeCRM("crm_a"), FakeCRM("crm_b")
        self.systems = {"crm_a": self.a, "crm_b": self.b}
        self.pending_echoes: list[Change] = []
        self.echo_mode = echoes
        self._events = 0
        # What the test observed, for the two named limits.
        self.unseen_edit = {"crm_a": False, "crm_b": False}
        self.wrote_over_unseen_edit = False
        self.killed_before_claim = False
        self.ledger.accept_event = self._noting_acceptance(self.ledger.accept_event)
        for name in STEPS:
            setattr(self.ledger, name, self.killer.wrap(getattr(self.ledger, name)))
        for system in self.systems.values():
            # The echo is fired by the remote system, so it fires even when our
            # worker dies the instant after the write. Echo inside, killer outside.
            system.upsert = self.killer.wrap(self._echoing(system))
        self.engine = SyncEngine(self.ledger, self.systems)

    def _noting_acceptance(self, accept):
        def accept_event(event_id, identity, system_name, record, *rest):
            out = accept(event_id, identity, system_name, record, *rest)
            held = self.systems[system_name].rows.get(identity)
            if held is not None and content_hash(held) == content_hash(record):
                self.unseen_edit[system_name] = False  # the engine has now seen this edit
            return out

        return accept_event

    def _echoing(self, system):
        write = system.upsert

        def upsert(identity, record):
            if self.unseen_edit[system.name]:
                self.wrote_over_unseen_edit = True
                self.unseen_edit[system.name] = False
            remote_id = write(identity, record)
            self._events += 1
            self.pending_echoes.append(
                Change(f"echo-{self._events}", system.name, dict(system.rows[identity]))
            )
            return remote_id

        return upsert

    def user_edits(self, system_name: str, record: dict) -> Change:
        """A person saves the record inside one system. That system holds the
        edit from this moment, and its webhook is what the engine receives."""
        system = self.systems[system_name]
        existing = system.rows.get(KEY)
        remote_id = existing["id"] if existing else f"{system_name}-user"
        system.rows[KEY] = {**record, "id": remote_id}
        self.unseen_edit[system_name] = True
        self._events += 1
        return Change(f"evt-{self._events}", system_name, dict(system.rows[KEY]))

    def second_webhook(self, system_name: str) -> Change:
        """The provider fires twice for one save, with two different event ids."""
        self._events += 1
        return Change(f"evt-{self._events}", system_name, dict(self.systems[system_name].rows[KEY]))

    def deliver(self, change: Change, kill=None) -> bool:
        """One delivery attempt. False means the worker was killed."""
        self.killer.arm(*kill) if kill else self.killer.arm(None)
        if kill == (1, "before"):
            self.killed_before_claim = True
        try:
            self.engine.handle(change)
            alive = True
        except ProcessKilled:
            alive = False
        self.steps_taken = self.killer.count
        if self.echo_mode == "prompt":
            self.drain_echoes()
        return alive

    def drain_echoes(self, order=None) -> None:
        """Deliver the echo of every write. A sync that is working goes quiet."""
        for _ in range(25):
            if not self.pending_echoes:
                return
            batch, self.pending_echoes = self.pending_echoes, []
            for echo in (order(batch) if order else batch):
                self.killer.arm(None)
                self.engine.handle(echo)
        raise AssertionError("the echoes never went quiet, the loop is back")

    def assert_both_hold(self, expected: dict) -> None:
        try:
            for system in (self.a, self.b):
                held = system.rows.get(KEY)
                assert held is not None, f"{system.name} never received the record"
                assert content_hash(held) == content_hash(expected), (
                    f"{system.name} holds {held['name']!r}, the last edit made was {expected['name']!r}"
                )
            assert self.ledger.unresolved_dead_letters() == []
        except AssertionError:
            # Only a precondition the test observed can excuse a failure.
            if self.killed_before_claim:
                pytest.xfail("UNRECORDED: killed before the claim, the ledger never saw it arrive")
            if self.wrote_over_unseen_edit:
                pytest.xfail("CONCURRENT: edits in both systems, the engine wrote over one it had not seen")
            raise


def clean_run_steps() -> int:
    world = World()
    world.deliver(world.user_edits("crm_a", OLD))
    return world.steps_taken


KILLS = [(step, when) for step in range(1, clean_run_steps() + 1) for when in ("before", "after")]
LATER = ("newer_edit_same_system", "edit_in_other_system", "second_webhook_same_edit")


def later_event(world: World, kind: str):
    """Returns the later event and what both systems must hold in the end."""
    if kind == "newer_edit_same_system":
        return world.user_edits("crm_a", NEWER), NEWER
    if kind == "edit_in_other_system":
        return world.user_edits("crm_b", OTHER_SIDE), OTHER_SIDE
    return world.second_webhook("crm_a"), OLD


@pytest.mark.parametrize("kind", LATER)
@pytest.mark.parametrize("kill", KILLS)
def test_killed_event_then_a_later_event_then_the_redelivery(kill, kind):
    world = World()
    first = world.user_edits("crm_a", OLD)
    assert not world.deliver(first, kill)

    later, expected = later_event(world, kind)
    assert world.deliver(later)
    assert world.deliver(first)  # the provider redelivers the old event last

    world.assert_both_hold(expected)


@pytest.mark.parametrize("old_event_last", (True, False))
@pytest.mark.parametrize("kind", LATER)
@pytest.mark.parametrize("later_kill", KILLS)
@pytest.mark.parametrize("kill", KILLS)
def test_both_events_killed_then_both_redelivered(kill, later_kill, kind, old_event_last):
    world = World()
    first = world.user_edits("crm_a", OLD)
    assert not world.deliver(first, kill)

    later, expected = later_event(world, kind)
    world.deliver(later, later_kill)  # finishes when its run is shorter than the kill point

    for change in ((later, first) if old_event_last else (first, later)):
        assert world.deliver(change)

    world.assert_both_hold(expected)


# -- the two limits, with no crash at all ------------------------------------
#
# Each is one short scenario that fails today. They are marked strict, so the
# day the engine gets past one of them the suite goes red until this file and
# the README are corrected.


@pytest.mark.xfail(strict=True, reason="UNRECORDED: needs a version from the source system")
def test_limit_an_older_edit_delivered_late_for_the_first_time():
    world = World()
    older = world.user_edits("crm_a", OLD)
    newer = world.user_edits("crm_a", NEWER)

    assert world.deliver(newer)  # the provider delivers the two webhooks out of order
    assert world.deliver(older)

    assert world.b.rows[KEY]["name"] == "Samuel", "the older edit overwrote the newer one"


@pytest.mark.xfail(strict=True, reason="CONCURRENT: needs a read of the target before the write")
def test_limit_the_same_record_edited_in_both_systems_before_either_is_synced():
    world = World()
    in_a = world.user_edits("crm_a", OLD)
    in_b = world.user_edits("crm_b", OTHER_SIDE)

    assert world.deliver(in_a)
    assert world.deliver(in_b)

    # Today the two systems end up holding each other's value, and nothing is reported.
    assert world.a.rows[KEY]["name"] == world.b.rows[KEY]["name"], "the two systems disagree"
