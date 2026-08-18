"""At-least-once delivery, retries, and what happens when a write will not land."""

import pytest
from fakes import FakeCRM, Permanent, RateLimited, Transient
from syncledger.engine import Change, SyncEngine
from syncledger.ledger import Ledger
from syncledger.transport import RetryPolicy

RECORD = {"id": "a-1", "email": "sam@example.com", "name": "Sam"}


def build(failures=None, attempts=4):
    ledger = Ledger()
    slept: list[float] = []
    a = FakeCRM("crm_a")
    b = FakeCRM("crm_b", failures=failures)
    policy = RetryPolicy(attempts=attempts, sleep=slept.append)
    return ledger, a, b, SyncEngine(ledger, {"crm_a": a, "crm_b": b}, retry=policy), slept


def test_retried_webhook_delivery_writes_once():
    """The same event id delivered twice must not produce two writes."""
    _, a, b, engine, _ = build()

    first = engine.handle(Change("evt-1", "crm_a", RECORD))
    second = engine.handle(Change("evt-1", "crm_a", RECORD))

    assert first.action == "propagated"
    assert second.action == "duplicate_delivery"
    assert b.write_count == 1


def test_transient_failure_is_retried_then_succeeds():
    _, a, b, engine, slept = build(failures=[Transient("502"), Transient("timeout")])

    result = engine.handle(Change("evt-1", "crm_a", RECORD))

    assert result.action == "propagated"
    assert b.write_count == 1
    assert slept == [0.5, 1.0], "backoff should grow exponentially"


def test_rate_limit_honours_the_remotes_own_retry_after():
    """When the remote says 30s and our backoff says 0.5s, the remote wins."""
    _, a, b, engine, slept = build(failures=[RateLimited(retry_after=30.0)])

    result = engine.handle(Change("evt-1", "crm_a", RECORD))

    assert result.action == "propagated"
    assert slept == [30.0]


def test_permanent_failure_is_not_retried():
    """Retrying a 4xx burns the rate limit for every record queued behind it."""
    ledger, a, b, engine, slept = build(failures=[Permanent("422 invalid email")])

    result = engine.handle(Change("evt-1", "crm_a", RECORD))

    assert result.action == "failed"
    assert slept == [], "a permanent error must not sleep or retry"
    assert b.write_count == 0


def test_exhausted_retries_land_in_the_dead_letter_table():
    """A dropped record must be findable. Silent loss is the expensive failure."""
    ledger, a, b, engine, _ = build(failures=[Transient("502")] * 4, attempts=4)

    result = engine.handle(Change("evt-1", "crm_a", RECORD))

    assert result.action == "failed"
    dead = ledger.unresolved_dead_letters()
    assert len(dead) == 1
    assert dead[0]["system"] == "crm_b"
    assert "502" in dead[0]["error"]


def test_unidentifiable_record_is_never_written():
    _, a, b, engine, _ = build()

    result = engine.handle(Change("evt-1", "crm_a", {"id": "a-1", "name": "No Contact Info"}))

    assert result.action == "unidentifiable"
    assert b.write_count == 0


def test_backoff_is_capped():
    policy = RetryPolicy(base_delay=1.0, factor=10.0, max_delay=30.0)
    assert policy.delay_for(1) == 1.0
    assert policy.delay_for(2) == 10.0
    assert policy.delay_for(3) == 30.0
    assert policy.delay_for(9) == 30.0
