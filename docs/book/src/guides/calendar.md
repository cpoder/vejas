# Work at given times

The need: each working day at 06:00, Paris time, take the orders of the day
before. The work is done once a day, also on the day that the clocks change and
on the day that the machine was off at 06:00, and the message says which day it
is for.

## The timer

```vjs
# connector: orders_timer
driver "timer"
CRON = "0 6 * * MON-FRI"
TIMEZONE = "Europe/Paris"
MISSED = "all"
SUBJECT = "vx.orders.daily"
PAYLOAD = {"job": "orders"}
```

`CRON` has five fields, the minute first: minute, hour, day of the month, month,
day of the week. [The schedule](../concepts/connectors.md#the-schedule-of-a-poll-and-of-a-timer)
says what each takes. `TIMEZONE` is needed: there is no default zone.
`MISSED = "all"` is there for the days when nothing ran at 06:00: each of them
gets its tick, [after the stop](#after-a-stop).

The line of the start says the calendar and the next turn, as the clocks of the
zone show it:

```text
[connector:orders_timer] timer "0 6 * * MON-FRI" (Europe/Paris) -> vx.orders.daily, next 2027-01-04 06:00 +01:00
```

At that time the timer sends a tick. `ts` is the instant when it was due, and
`date` the day of it in `TIMEZONE`:

```json
{"job": "orders", "ts": "2027-01-04T05:00:00Z", "date": "2027-01-04"}
```

## The flow

The flow reads `date` and asks for the orders of the day before:

```vjs
# flow: yesterdays_orders
source "vx.orders.daily"

emit "vx.orders.wanted", {day: earlier(date, "1 day")}
```

```text
emit vx.orders.wanted {"day":"2027-01-03"}
```

The flow takes its day from the message and not from a clock, so a run that
comes late, or twice, gives the same answer.

On a Monday, the day before is a Sunday. Working days and bank holidays are not
known to the calendar of a timer: a flow that needs them asks a table of days,
or a service that knows them.

## The days that the clocks change

The calendar is read on the clocks of `TIMEZONE`.

- A time that the clocks skip is read as if they had not moved yet: in Paris,
  02:30 on the 28th of March 2027 is the turn of 03:30.
- A time that they show twice is the first of the two, and both when the hour
  field begins by `*`, so that `*/5 * * * *` does not stop for an hour.

`0 6 * * *` is one turn a day, at 06:00, all year.

## After a stop

The runtime keeps the time of the last turn on the bus. When it starts again
after one or more turns were due, `MISSED` says what the timer does:

| `MISSED` | What is sent |
|---|---|
| `"last"` (when unset) | one tick, that of the latest turn that is past |
| `"all"` | one tick for each, the oldest first, each with its own `ts` and `date`; 1,000 at most, the latest ones |
| `"none"` | none of those that are more than a minute past |

The log says what was left out. The work of each day matters here, so this
timer says `MISSED = "all"`. A poll and an `exec-source` take one turn, however
many were missed.

## A turn that fails

A poll has a turn that is not over when something in it failed, a system that
does not answer for one, or when `file-poll` leaves a file that is not whole. It
is taken again after one minute, then after twice as long each time, 30 minutes
at most, until one goes through or the next time of `CRON` comes, which takes its
place. The log says when, and a restart meanwhile takes it at once:

```text
[connector:orders] the turn of 2027-01-04 06:00 +01:00 is not over: it is taken again at 06:01
```

A turn of `oauth-poll` that is taken again reads only the pages that could not be
read: what was published is not asked for again, and a token that does not come
meanwhile is a failure of that try. After a restart, or when another instance
takes the unit, the turn begins again with all of them.

An `exec-source` is not run again, as its command may have done a part of its
work. A timer has nothing to take again.

## A day again, by hand

`vejas_run_flow`, or [`vjs-run`](../reference/command-line.md), runs the flow on
a message that you write, and shows what it would send, without sending it:

```json
{"date": "2027-01-04"}
```

To do the day again for real, publish that message on the subject of the timer,
with the [nats CLI](https://github.com/nats-io/natscli):

```
nats pub vx.orders.daily '{"date": "2027-01-04"}'
```

## A file that comes late

`file-poll` takes a `CRON` too. A file that is still being written at a turn is
taken some minutes later, as [a turn that fails](#a-turn-that-fails) is. One that
is not there yet is not waited for: look more often for as long as a late file
may come, every five minutes from 06:00 to 08:55:

```vjs
# connector: partner_files
driver "file-poll"
CRON = "*/5 6-8 * * MON-FRI"
TIMEZONE = "Europe/Paris"
URL = "file:///data/in"
SUBJECT = "vx.orders.file"
BODY = "text"
AFTER = "done"
```
