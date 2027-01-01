# 0053 — A flow computes on dates, and has no clock

- Status: Accepted
- Date: 2027-01-01
- Amends: ADR-0001 (why the language has no clock, and the functions it gains)

## Context

Systems write dates each in its own way, often in local time. A flow that moves
an order from one to another has to read one, compare it, move it by some days,
and write it again. VejasScript had no function for it, and no clock
(ADR-0001). The clock is left out for a reason that ADR-0001 does not give: a
message runs more than once (a redelivery, the replay of a dead letter, a
preview, a canary, a golden test), and each run has to give the same. An emit's
id is a hash of what it sends (ADR-0043): with a clock in it, a message that
comes back would be sent downstream a second time as another one.

## Decision

1. **A time is a text that compares as time does.** An instant is
   `2026-11-27T10:15:00.123Z`, a day is `2026-11-27`. There is no new kind of
   value.

2. **The functions.**

   | | |
   |---|---|
   | `time(text)` | an RFC 3339 text with its offset, as an instant |
   | `time(text, pattern, zone)`, `time(text, pattern)` | a text read by a pattern, on the clocks of a zone, or with the offset that the pattern holds |
   | `time(number, "seconds")`, `time(number, "milliseconds")` | since 1970-01-01 UTC |
   | `day(text)`, `day(text, pattern)` | a day |
   | `format(instant, pattern, zone)`, `format(day, pattern)` | a time written by a pattern |
   | `format(number, pattern)` | a number written by a pattern, as `#,##0.00` |
   | `later(t, "3 days")`, `earlier(t, "12h")` | an instant moved by seconds up to weeks, a day by days, weeks, months or years |
   | `between(a, b, "hours")` | from one instant, or day, to another |
   | `slice(text, from, to)` | the characters from `from`, the first being 0, up to `to` |

3. **Nothing is guessed.** There is no default zone, unit or format. A pattern,
   zone, duration or unit that the source writes is looked at when the file
   loads, a computed one in the run. The zone database is the program's, never
   the machine's. Patterns that are wrong in silence elsewhere are refused:
   - `mm` away from its hour (`dd/mm/yyyy`), where the month is meant;
   - `MM` right after an hour (`HH:MM`), where the minutes are meant;
   - seconds with no minutes (`HH:ss`);
   - a part of a second away from the seconds (`HH:mm:SS`);
   - `hh` or `h` without `a`;
   - `YYYY`, the year of a week, and `D` or `DD`, the day of the year;
   - a letter with no meaning, a quote left open, a part written twice;
   - a pattern to read with no year, month or day, or with an offset and a zone
     beside it, or with neither.

   A local time that the clocks of a zone skip is read as if they had not moved
   yet, and one that they show twice is the first of the two.

4. **A flow has no clock.** What it can read is when its message, its request
   or its call reached the runtime, `received()`: noted once, the same at each
   run. It is an instant to the millisecond, and a step of the run's budget as
   any call.

   | What runs | Where the instant comes from |
   |---|---|
   | a flow on the bus | the time the stream stored the message |
   | the replay of a dead letter | the header `Vejas-Replay-Stored`, from the letter's `received`, or the second of its `first_seen` when it has none |
   | an `api` flow | the request, before its body is read |
   | a tool that reads | the call |
   | a tool that acts | `envelope.time`: the record of the action keeps it, and the approved run reads it there |
   | a service | its caller |
   | a canary | the message's, the same for both versions |
   | a replayed literal, a time travel | the recorded message's stored time |
   | the preview of a fixture | the moment, which the answer says |
   | `vejas_run_flow`, `vjs-run` | what is given, else the moment, which is said |
   | a golden case | its `"received"`; one whose flow reads it and does not say it fails |

   A connector's or a service's settings and an UPPERCASE constant are read
   before there is a message: a file that calls `received()` there does not
   load. A run that has no such instant fails at the call rather than take the
   moment.

## Consequences

Flows that read dates are checked before they run. The program carries the time
zone database, and a new release brings its changes. A flow that wants "now"
gets the arrival: for a message that waited while a system was down, that is
before the moment it runs.

## Alternatives considered

- **A date type.** Every event, trace, test and system around a flow would need
  a way to write it.
- **Milliseconds since 1970.** They compare well, and nobody can read them in a
  trace.
- **A default zone**, UTC or the machine's. Right on the author's machine,
  wrong by a day near midnight elsewhere.
- **`now()`.** See the context.
- **Python's or Java's libraries whole.** Formats that depend on the machine's
  language, and lenient reading.

## Left out

ISO weeks; names of months and days in another language than English; optional
parts of a pattern; a pattern that tries several formats (two `try` do it);
working days, which ask a service that has the calendar; leap seconds (`:60` is
refused by a pattern); `24:00`; a zone found from an address.
