# 0061 — A flow says the shape of what it takes

- Status: Accepted
- Date: 2027-01-02

## Context

A message with a missing amount, or a text in place of a number, fails half way
through a run, or is written further on as it is. An agent that calls a flow as
a tool is not told what to send.

## Decision

A flow writes `EVENT`, a model as in ADR-0054 with `name?:` and the kinds
`instant`, `day` and `any`. The run checks it before its first statement, so
that a delivery, a request, a tool's call, a replay and every shown run see the
same. `check(value, MODEL)` does it inside a flow, and a service checks its
arguments by its own `EVENT`.

**The check is the flow's, not the subject's.** The flow knows what it reads,
and its model changes with its code, in one file, one version and one canary.
Two readers of a subject may need different parts of the same message. A shape
held by the subject would be a second place to change, and would refuse for all
readers what one of them cannot read.

**A name that the model lacks passes**, so that a sender can add a field
without breaking who reads it.

**All the reasons at once, and never a value.** A sender corrects its message
in one round. A reason goes to a dead letter, to the log and to a caller, so it
says where, what kind of value is there and what is expected.

## Consequences

- A message of another shape is a dead letter at its first delivery: no later
  delivery changes it. The failure of a service's arguments is delivered again,
  since what the flow passed may come from a system that answers otherwise.
- A flow in which `EVENT` is a constant of another use does not load.
- A flow without `EVENT` runs as before.

## Alternatives considered

Bounds, lengths and lists of allowed values were left out: an `if` and a table
of the business surface say them where a person can change them. So were a
strict mode that refuses unknown names, a registry of shapes shared between
projects, a shape given by a subject, and a comparison of what one flow emits
with what the next one takes.
