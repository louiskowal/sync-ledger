"""The test the whole repository exists for.

A bidirectional sync that cannot prove this property will duplicate records in
production, and it will do it at a rate limited only by how fast the two APIs
can talk to each other.
"""

from fakes import FakeCRM
from syncledger.engine import Change, SyncEngine
from syncledger.ledger import Ledger


def build():
    ledger = Ledger()
    a, b = FakeCRM("crm_a"), FakeCRM("crm_b")
    return ledger, a, b, SyncEngine(ledger, {"crm_a": a, "crm_b": b})


def test_echo_loop_terminates_after_one_write():
    """A writes, we copy to B, B echoes, and the cascade stops there."""
    ledger, a, b, engine = build()

    first = engine.handle(
        Change("evt-1", "crm_a", {"id": "a-1", "email": "sam@example.com", "name": "Sam"})
    )
    assert first.action == "propagated"
    assert b.write_count == 1

    # B now fires its own change webhook for the row we just created.
    echoed = engine.handle(b.echo(first.identity_key, "evt-2"))

    assert echoed.action == "echo"
    assert a.write_count == 0, "the echo was copied back and the loop started"
    assert b.write_count == 1


def test_loop_does_not_restart_on_repeated_echoes():
    """Ten echoes in a row still produce exactly one write."""
    ledger, a, b, engine = build()
    first = engine.handle(
        Change("evt-1", "crm_a", {"id": "a-1", "email": "sam@example.com", "name": "Sam"})
    )

    for i in range(10):
        result = engine.handle(b.echo(first.identity_key, f"echo-{i}"))
        assert result.action == "echo"

    assert a.write_count == 0
    assert b.write_count == 1


def test_a_genuine_later_edit_still_propagates():
    """Echo suppression must not become change suppression.

    The failure mode of a too-aggressive loop breaker is a sync that goes quiet
    and looks healthy. A real edit after an echo has to get through.
    """
    ledger, a, b, engine = build()
    first = engine.handle(
        Change("evt-1", "crm_a", {"id": "a-1", "email": "sam@example.com", "name": "Sam"})
    )
    engine.handle(b.echo(first.identity_key, "evt-2"))

    real_edit = engine.handle(
        Change("evt-3", "crm_b", {"id": "b-1", "email": "sam@example.com", "name": "Samantha"})
    )

    assert real_edit.action == "propagated"
    assert a.write_count == 1
    assert a.rows[first.identity_key]["name"] == "Samantha"


def test_same_edit_made_in_both_systems_converges():
    """Two humans making the identical edit must not ping-pong forever."""
    ledger, a, b, engine = build()
    record = {"email": "sam@example.com", "name": "Sam"}

    engine.handle(Change("evt-1", "crm_a", {**record, "id": "a-1"}))
    before = a.write_count + b.write_count

    engine.handle(Change("evt-2", "crm_b", {**record, "id": "b-1"}))

    assert a.write_count + b.write_count == before
