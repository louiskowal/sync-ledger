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
python3 -m pytest tests/ -q     # 146 tests, no dependencies beyond pytest
```

## The four guards

One inbound change, one decision. The ordering is the design:

| # | Guard | Prevents |
|---|-------|----------|
| 1 | Has this delivery been finished before? | At-least-once webhook retries writing twice |
| 2 | Can this record be identified at all? | Guessing, and attaching data to the wrong person |
| 3 | Is this our own write coming back? | The echo loop |
| 4 | Does the target already hold this content? | A pointless write that restarts the cycle |

Only a change that survives all four reaches the network.

## The bug the first 29 tests missed

On 2026-12-15 a reader ran an experiment the test suite did not contain. He
killed the worker halfway through an event and let the provider redeliver it.
All 29 tests passed, and the engine lost the change.

The cause was guard 1. The engine marked an event id as seen at the start of the
run, before any work was done. A worker killed before the destination write left
the event marked seen with zero writes, so the redelivery was thrown away as a
duplicate. A worker killed just after the write left the destination updated and
the ledger unaware of it, so the destination's own echo could no longer be
recognised.

"Seen" and "finished" are different facts, and the engine had stored only the
first. The repair, in the order it was made.

1. **Reproduce first.** `tests/test_interruption.py` kills the run before and
   after the destination write and redelivers. Five of its tests failed against
   the old engine.
2. **Fix the cause, not the symptom.** An event now moves through three stages,
   claimed, accepted and done. Only "done" makes a redelivery a duplicate. An
   unfinished event is resumed.
3. **Do not trust the ledger about a run that died.** On a resumed event the
   engine reads the destination before it writes, because the write may have
   landed in the moment before the crash.
4. **Stop relying on imagination.** The original tests each encoded a failure
   somebody had thought of. The sweep kills the worker before and after every
   durable or network step, then again at every step of the resumed run, and
   checks the same invariants against the destination each time. That is 110 of
   the 146 tests, generated, not hand-written.
5. **Test the tests.** Four deliberately broken engines were run against the
   suite, each with one line of the fix removed. The suite failed all four
   (78, 33, 1 and 61 failing tests).

The sweep found a second defect that nobody had reported. An interrupted event
that is redelivered late, after a newer edit to the same record has already gone
through, would have pushed the old content back over the new. A resumed event
whose source content has moved on is now closed as `superseded`.

The lesson that carries to other systems is short. A suite that only runs every
operation to the end says nothing about the states in between, and a passing
check is evidence only about the scenarios it contains.

### What this still does not solve

- **Two workers resuming the same unfinished event at once.** Both would write
  the same content, which is safe because `upsert` is keyed, but wasteful. A
  lease on the event row is the production answer.
- **A first delivery that arrives out of order.** With no version number from
  the source, an older edit delivered late for the first time is
  indistinguishable from a new one. The supersede check covers resumed events
  only.
- **Real process death.** The tests model a kill as an exception no handler can
  catch, at the boundary of each step. Atomicity inside a step rests on a single
  SQLite transaction, which the tests assume and do not prove.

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
  ledger.py      echo suppression, delivery stages, dead letters
  transport.py   retry policy, and the error taxonomy that makes it correct
  engine.py      the four guards, in order
tests/
  test_echo_loop.py   the property this repo exists to prove
  test_identity.py    normalisation, including the extension bug
  test_delivery.py    retries, rate limits, dead letters
  test_interruption.py  the worker dies halfway, at every step
```

Built by [Louis Kowal](https://lkautomate.com).
