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
python3 -m pytest tests/ -q     # 723 pass, 55 expected failures that mark two known limits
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
   (78, 33, 1 and 61 failing tests). The "1" is the subject of the correction
   below.

While the fix was being written, reading the resumed path showed a second
defect. An interrupted event that is redelivered late, after a newer edit to the
same record has already gone through, would have pushed the old content back
over the new. A hand-written test was added to pin it.

The lesson that carries to other systems is short. A suite that only runs every
operation to the end says nothing about the states in between, and a passing
check is evidence only about the scenarios it contains.

## The second report, and a correction

The same reader came back later on 2026-12-15 with two findings. Both were right.

**A new fault.** An event is claimed, the worker dies before the event is
accepted, a newer edit to the same record goes through, and then the provider
redelivers the first event. The old value was written over the new one. The
check added that morning compared content, and an event killed before acceptance
had left no content behind to compare.

**A gap in the tests.** With that check removed, all 110 generated cases still
passed. Only the one hand-written test noticed.

The second finding exposed a false statement in this README. Until this commit
the section above said that the sweep had found the newer-edit defect. It had
not. The defect was found by reading the code, and the check, its hand-written
test and the sweep were all added in the same step. The sweep replays one event
with one content, so no run of it could reach a fault that needs two events. The
mutation run of that morning showed it plainly. Removing the check failed
exactly one test, the hand-written one, and that was recorded as "caught" when
it should have been read as "no generated case can see this". The message of
commit c70c346 carries the same wrong claim. It is left as it is and corrected
here.

What changed, in the order it was done.

1. **Reproduce.** His scenario, run as he described it. The old value overwrote
   the new one.
2. **Widen the generator before fixing anything.** `tests/test_interleavings.py`
   varies four things together. Where the first event is killed. What happens
   before it is redelivered, which is a newer edit in the same system, an edit
   in the other system, or a second webhook for the same edit. Where that later
   event is killed. And which redelivery comes back last. That is 630 cases. No
   expected result is written per case. One rule supplies it, the last edit a
   person made wins and both systems hold it, and the check reads the two
   systems, never the engine's own report. 135 of the 630 failed against the
   engine as it was published.
3. **Fix the reported fault.** The ledger now numbers events in the order they
   are first claimed, and every ledger row records the number of the event that
   last changed it. A resumed event is closed as `superseded` when a later
   arrival has changed the record. The number is a counter the ledger owns. It
   survives a restart and does not depend on a clock.
4. **Let the generator disagree.** After that fix 69 cases still failed. 53 of
   them carried one of the two limits listed below. 16 carried neither, and
   those were a third fault that nobody had reported. A resumed event checked
   only its own system's row, so an edit made in the other system and already
   accepted was written over. The check now reads every system's row. This time
   the claim is literal. The run that showed those 16 is what found the fault.
5. **Test the tests again, group by group.** Seven broken engines, each run
   against the hand-written tests, the first sweep and the wider generator
   separately. The figure is the number of failing tests.

| Broken engine | Hand-written | First sweep, 110 | Wider generator, 630 |
|---|---|---|---|
| M1 An unfinished event is treated as a duplicate | 6 | 72 | 198 |
| M2 No read of the target on a resumed run | 1 | 32 | 0 |
| M3 The superseded check is removed | 1 | 0 | 194 |
| M4 The echo guard runs again on an accepted event | 4 | 56 | 118 |
| M5 The superseded check reads the source row only | 0 | 0 | 16 |
| M6 The superseded check ignores content | 1 | 0 | 0 |
| M7 Arrival compared with `>=` in place of `>` | 0 | 0 | 0 |

Read the zeros, not the totals. The wider generator checks what the two systems
hold and not how many writes it took, so it cannot see M2. The first sweep
counts writes and can. M5 is caught by generated cases only. M6 changes what the
engine reports, and I have not found a sequence where it changes what the
systems hold. One hand-written test checks the report. M7 survives everything. I
believe it changes nothing that can be observed, because a row carries an
event's own number only when that event wrote it, with that event's content.
That is an argument and not a test.

The generator is not narrowed until it is green. A failing case is reported as
an expected failure only when the test itself observed one of two named
preconditions. A failure with neither stays red, which is how step 4 happened.

### What this still does not solve

- **Two workers resuming the same unfinished event at once.** Both would write
  the same content, which is safe because `upsert` is keyed, but wasteful. A
  lease on the event row is the production answer.
- **An event the ledger never saw arrive.** A worker killed before the claim is
  written leaves no trace, and an older edit delivered late for the first time
  looks the same. Either way an old edit can arrive after a newer one and win.
  The cure is a version number from the source system. 45 generated cases and
  one two-line scenario fail for this reason and are reported as expected
  failures.
- **The same record edited in both systems before either edit is synced.** The
  engine writes each edit over the other. The two systems end up holding each
  other's value and nothing is reported. No crash is needed. The cure is a read
  of the target before the write, compared with the ledger, at the cost of one
  more call per write, or versions from both systems. 8 generated cases and one
  scenario.
- **Unfinished events across an upgrade or a rollback.** Reported by the same
  reader on 2026-12-15 and reproduced. Nothing here is fixed. The upgrade to
  arrival numbers adds a column that says which event last changed each ledger
  row. Rows written before the upgrade get zero, which means no event, so an
  event left unfinished by the older version finds nothing newer than itself and
  can write an old value over a new one. An event left unfinished under the
  first published version is still treated as finished after an upgrade, so it
  stays lost. A rollback fails loudly. The previous version cannot read a ledger
  that the new version has migrated, and it stops at the first read. No test
  crosses a version. Until one does, let every unfinished event finish before an
  upgrade.
- **Anything the generator does not vary.** Three or more events, a third
  system, echoes that arrive late or out of order, and two workers at once are
  not generated. A green case says nothing about them.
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
  test_interleavings.py the worker dies halfway AND something else happens first
```

Built by [Louis Kowal](https://lkautomate.com).
