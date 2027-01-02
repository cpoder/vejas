# 0062 — A service that only reads keeps its answers for a while

- Status: Accepted
- Date: 2027-01-02

## Context

A flow often asks a system the same question for each line of each order: the
rate of a currency, the label of a product. The answer is the same for minutes,
and each call takes time and a share of what the system allows.

## Decision

A service that holds `READS = true` can say `CACHE_SECS`. Its good answers are
kept that long and given to every flow that asks the same, without a call.

**Only a service that only reads.** An answer that is kept is a call that is not
made. On a service that writes, that would be a write that did not happen.

**The same question is the same request**: the service, its driver, every
setting once resolved and every argument, kept as a SHA-256 digest. An edit or
a renewed secret asks another question by itself, and neither a value nor a
secret is held to find an answer.

**A failure is not kept.** Those who wait for a call in hand share its outcome,
so that a system that is down is not asked once by each of them.

**In the memory of each instance**, not on the bus and not over a restart, with
one bound for the process in answers and in bytes.

**What a person approves is asked anew.** A preview and an approved action
neither read nor keep.

**It is seen**: in the trace of a run, in `/metrics` and in the panel.

## Consequences

- A flow may read an answer as old as `CACHE_SECS` after its system changed.
  `POST /reload` empties what is kept.
- Each instance makes its own calls, and two instances may hold two answers to
  one question.
- A service without `CACHE_SECS` is called as before.

## Alternatives considered

Giving an old answer while the system is down was left out: a flow would go on
with data of unknown age, where today it holds its message. A cache that flows
write themselves (`put` and `get`) was left out too: a table in a database holds
what a flow has to keep, and `remember` what it has already seen. A cache shared
between instances on the bus would keep the answers of a system, which may be
private, in one more place.
