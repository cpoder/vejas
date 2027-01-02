# 0060 — Turns at the times of a calendar

- Status: Proposed
- Date: 2027-01-02

## Context

A unit that takes turns has a beat counted from its first start. "Each working
day at 06:00, Paris time" has no form, on a day that the clocks change, or on a
day that the machine was off at that hour.

## Decision

**A unit that takes turns has an interval or a calendar: `CRON`, the five fields
of cron, with `TIMEZONE`, which has no default (ADR-0053).**

1. **Five fields, not a language of our own.** People who run such jobs read and
   write them already. `L` and `MON#1` to `MON#5` are added for the last day and
   the n-th weekday of a month. There are no seconds.

2. **Nothing is guessed.** What cron would read in a way that surprises is
   refused, with what to write instead. The day of the month and the day of the
   week, both other than `*`, are refused: cron takes the days of either, and
   people often mean both.

3. **The clocks of the zone decide.** A time that they skip is read as if they
   had not moved yet; one that they show twice is the first, and both when the
   hour field begins by `*`.

4. **A missed turn is a time of the calendar that is after the last turn and
   past.** The record keeps the last turn and the calendar's text, so that only
   a change of `CRON` or `TIMEZONE` starts the schedule again. A poll takes one
   turn for all that it missed. A timer says `MISSED`: `last`, `all` (1,000 at
   most) or `none`.

5. **A poll's turn that is not over is taken again**, after one minute, then
   twice as long each time, 30 minutes at most, until the calendar's next time:
   with a daily calendar, the next beat is a day away. The record does not move
   meanwhile. `exec-source` is not run again, as its command may have done a part
   of its work.

## Consequences

- A tick says the day of its turn (`date`), so that a flow does not ask a clock.
- A calendar that knows working days or bank holidays is left to the flow.
- A run that fails after its turn is not a missed turn: the message is on the
  bus, and is retried as any message is.

## Alternatives considered

- A syntax of our own (`EVERY = "weekday at 06:00"`): nobody knows it.
- Both day fields as "either", as cron does: a wrong schedule looks right.
- A default zone, that of the machine or UTC: the same file would run at other
  hours on another machine.
