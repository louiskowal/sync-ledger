# sync-ledger

**Bidirectional sync between two systems, without the duplicate loop.**

Two systems both allowed to write the same record is an echo chamber. A writes,
B's webhook fires, the engine copies it back to A, A's webhook fires, forever.
It usually surfaces as a rate limit at 3am rather than as a failing test, and by
then the duplicates are already in both systems.

This is a small, dependency-free reference implementation of the pattern I ran
in production on a bidirectional CRM sync running 24/7 across thousands of
contacts. It is not that client's code. It is the design, rebuilt in public,
with the tests that prove the property holds.

```bash
python3 -m pytest tests/ -q     # 29 tests, no dependencies beyond pytest
```

## The four guards

One inbound change, one decision. The ordering is the design:

| # | Guard | Prevents |
|---|-------|----------|
| 1 | Has this delivery been seen before? | At-least-once webhook retries writing twice |
| 2 | Can this record be identified at all? | Guessing, and attaching data to the wrong person |
| 3 | Is this our own write coming back? | The echo loop |
| 4 | Does the target already hold this content? | A pointless write that restarts the cycle |

Only a change that survives all four reaches the network.

## Why content hashing and not timestamps

Last-write-wins on `updated_at` is the obvious design and it loses data. Clock
skew between two SaaS platforms is real and neither one is your clock. Worse, an
echo arrives *later* than the write that caused it, so a timestamp comparison
concludes the echo is the newer truth and propagates it.

The ledger instead stores a hash of the meaningful content of the last thing we
wrote to each system. An inbound change whose content hashes to the same value
is, definitionally, our own write coming back. Volatile fields (`id`,
`updated_at`, `created_at`) are excluded from the hash, because they differ
between systems by definition and would make every record look permanently
dirty.

## Identity is the other half

A sync engine is only as good as its answer to "is this the same person?".

The key is derived purely from record content, never from a remote id, because
two systems that have never spoken must independently arrive at the same key for
the same human. Two details that came from real data rather than from theory:

- **Extensions are stripped before digits are extracted.** A CRM storing
  `(679) 793-5298 x523` will otherwise contribute the extension's digits to a
  naive last-10 slice, and the contact matches nobody, so the sync creates a
  duplicate on *every run*. There is a test named after this bug.
- **Plus-addressing is collapsed.** `sam+news@example.com` and `sam@example.com`
  are one mailbox, and treating them as two is the most common source of "why is
  this person in here twice".

A record that yields no key is never synced. Refusing to guess is cheaper than
merging two strangers.

## Failure handling

- **Permanent errors are never retried.** Retrying a 422 burns the rate limit for
  every record queued behind it.
- **The remote's own `Retry-After` wins** when it exceeds our backoff.
- **Exhausted retries land in a dead letter table.** A sync with nowhere to put
  failures drops records on the floor and reports success, which is the failure
  mode that costs the most to find later. Silent failure is worse than downtime:
  a clean stop on day one is cheaper than a wrong answer running for three weeks.

## What this is not

Not a library to install. It is deliberately small enough to read in one sitting,
which is the point: the value is in the four guards and the tests, not in the
transport layer. Swap `FakeCRM` for the two APIs you actually have.

## Layout

```
src/syncledger/
  identity.py    deterministic keys from record content
  ledger.py      echo suppression, delivery idempotency, dead letters
  transport.py   retry policy, and the error taxonomy that makes it correct
  engine.py      the four guards, in order
tests/
  test_echo_loop.py   the property this repo exists to prove
  test_identity.py    normalisation, including the extension bug
  test_delivery.py    retries, rate limits, dead letters
```

Built by [Louis Kowal](https://lkautomate.com).
