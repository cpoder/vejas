# Detect units

A detect unit is one file under `detects/`, with a `.vpl` extension: a
program in **VPL**, the pattern language of the Varpulis engine, which Vejas
embeds as a library ([ADR-0031](../../../adr/0031-pattern-detection-unit-varpulis-engine.md)).
Where a flow is a pure, per-event transformation, a detect unit is the one
kind of unit that **remembers**: a sequence of events, a window, a count over
time, an absence.

```vpl
connector Bus = nats (
    url: "ignored: the bus is NATS_URL"
)

event SmbConnect:
    host: str
    target: str

event ServiceStart:
    host: str
    image: str

stream Net = SmbConnect
    .from(Bus, topic: "vx.sysmon.net")

stream Proc = ServiceStart
    .from(Bus, topic: "vx.sysmon.proc")

stream LateralMovement = SmbConnect as smb
    -> ServiceStart where host == smb.target as svc
    .within(2m)
    .emit(rule: "lateral_movement", from: smb.host, to: svc.host, image: svc.image)
    .to(Bus, topic: "vx.alerts.lateral")
```

An SMB connection followed, within two minutes, by a service starting on the
machine it connected to: one alert, on `vx.alerts.lateral`.

## The contract

- **Source.** Every `.from(<connector>, topic: "...")` names a bus subject
  under the subject root. So does a `.to()` that writes its topic, without
  `*` or `>`: a program that names a topic elsewhere is refused at load, and
  by `vpl-check`. A unit with state gets one durable consumer over all of
  them, like a flow gets one for its `source`: *stopped is not losing*, as long
  as the stream keeps what waits ([its limits](../guides/observability.md#what-waits-near-the-streams-limits)). One
  consumer, not one per subject, so the engine sees the bus in stream
  order: a sequence across two subjects is judged in the order the events
  were published, also when a backlog is replayed after a restart. Several
  subjects need nats-server 2.10.25 or newer. A unit without state starts the same
  way, and a subject that it reads later gets [a durable of its
  own](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers):
  each event is judged alone, so their order says nothing to it. A unit that
  is new on the bus, with no consumer and, for one with state, no snapshot,
  starts with the events published from the load of its file on (ADR-0047).
- **Time is event time.** An event's time is taken in this order
  ([ADR-0044](../../../adr/0044-the-runtime-speaks-kafka-itself.md), point 4):

  1. the message's `Vejas-Time` when its `Vejas-Time-Source` is `field`:
     a time kafka-in read from the field its `TIME_FIELD` names. The
     operator chose that field, and the choice wins over the names a
     payload happens to use;
  2. the first of these payload fields that holds a time in its form, and
     within the years 1677 to 2262: `@timestamp` (RFC 3339), `ts` (epoch
     milliseconds), `timestamp` (epoch milliseconds or RFC 3339), `UtcTime`
     (RFC 3339, or a date and time without an offset, read as UTC) and
     `TimeCreated` (RFC 3339). A time outside those years is no time, as a
     field in no accepted form is (engine c7d2344);
  3. the message's `Vejas-Time`, its record's time: kafka-in sets it from a
     Kafka record's timestamp, the AMQP bridge from a message's
     `timestamp`, and a flow from an emit's `time`;
  4. the time the bus stored the message.

  Every `.within()` and window is judged against it, never against the
  clock. The stream keeps the headers with the message, and when it stored
  it, so a replay of the same events gives the same alerts. A source that
  reads a backlog after an outage, or from `earliest`, brings a day of events
  within a few seconds: with (3) they keep their order and spacing. A payload
  whose time fields hold no time in these forms takes its record's time when
  the message has one, counted in `times_unreadable_replaced`. Without one it
  goes at the latest time the unit has read, moves no clock, and the alert it
  raises carries `@time_unreadable: true`; an event that comes in so marked,
  another detect's alert, stays marked unless a time read from a field (1)
  gives it one. A `Vejas-Time` that is not an integer, a record's time below 0
  (Kafka writes -1 for none) and a time outside the years 1677 to 2262 count
  as no time, and a message is never refused for its headers. A `timer()` is
  the one thing that runs on the wall clock (see [Timers](#timers)).
- **No event is read later than the bus stored it.** One stamped after that,
  by a clock that is ahead or in a field that is not when it happened, is
  read at the time the bus stored it, and takes no window and no deadline
  further than that. More than a minute ahead, it counts in `times_ahead`
  ([below](#what-the-engine-loses-counted)).
- **Who sets the time.** A flow cannot set `Vejas-Time-Source`, a name of
  the runtime's that an emit's options refuse at load. It can set
  `Vejas-Time` with an emit's `time`, which comes after the payload's
  fields. Anything that publishes on the bus directly can set both, as it
  can publish any event a detect reads: who may publish under the subject
  root is the bus's trust boundary. A detect's own alerts carry no
  `Vejas-Time`, so a detect that reads them takes each alert's time from
  its `timestamp`.
- **Stamp every source a sequence reads.** A sequence takes a step only
  from an event stamped at or after its run's latest event (engine
  c7d2344): a `B` stamped before its run's `A` does not follow it, whatever
  the order they arrive in. An event with no time field and no record time
  takes the time the bus stored it, which is later than when it happened by
  as much as its source lags. Beside a stamped source, a sequence can then
  see two events in the wrong order and not take the second;
  `sequence_steps_out_of_order` counts one that is read once the sequence is
  open. Stamp every source, or give its records a time with `Vejas-Time`
  (3 above). For stamped events that come late, see
  [Sources that lag](#sources-that-lag-sources-that-catch-up).
- **An alert's `timestamp`** is the later of the time its pattern
  completed and the latest event it holds.
- **A window closes when the event time of the types feeding it passes its
  end**: on any event of those types, not only one of the window's own. A
  brute force counted per address on Security events is raised by the next
  Security event of any kind, even when the attacker got in and stopped. A
  window fed by several types waits for the slowest. A type that sends
  nothing for `VEJAS_IDLE_CLOSE_SECS` (60 by default; 0 turns it off) has
  its event time move on with the bus's clock, less that grace, so a brute
  force on a sparse source (VPN logons) is raised about a minute after its
  window ends even if the source never speaks again. A stream whose events
  arrive late declares `.watermark(out_of_order: 30s)` to hold its windows
  that much longer. The grace also bounds what a sequence
  keeps for a later step or an absence while the source of an earlier one says
  nothing (`late_runs_cut`, below): it lets go of it at the next event once that
  source is past the grace, and with 0 keeps it until the source speaks.
  With ten sequences waiting on one silent source, 100,000 small events of
  the other took about 25 MB of memory and a snapshot of 2.4 MB.
- **An absence is raised when its deadline passes**, on the same clocks:
  "an order not acknowledged within 4h" (`-> NOT Ack ... within 4h`) is
  raised by the first event that takes the time of the pattern's types past
  the four hours or, when nothing more comes at all, about a grace after
  them. An absence the unit was waiting out when it stopped is in its
  snapshot, with how long each type has been silent: the time the unit was
  down counts too.
- **Silence is counted by the bus's clock**: from when the bus stored a
  type's last message to when it stored the next one of any type and, once
  the unit has read all that the bus stored for it, up to the bus's time now.
  While it has nothing to read, the unit asks the bus for both, every quarter
  of the grace, between half a second and 5 s. While messages wait to be
  read, while the bus is out of reach, and once it is back until it says that
  it still holds what the unit read last, no one knows whether a type is
  silent, and the unit closes nothing. What it reads then closes each absence
  and each window in its turn: the alerts are the same for a unit that read
  each message as it came and for one that was an hour behind. An answer that
  the bus stores more than a grace after its deadline comes too late: set a
  grace longer than your sources take to reach the bus. On a bus of several
  servers, one that stood still can say that all is read before it has caught
  up with the others. There, the unit goes by the latest answer that is at
  least 5 s old, and what silence closes comes 5 to 10 s later than on a
  server alone. In a cluster, give a grace of at least ten seconds: replacing
  a server that stopped answering takes about that long, and what is
  published meanwhile is stored after it. A unit made of timers alone goes by
  the machine's clock, as its timers do; so does a unit whose NATS server is
  older than 2.10 and does not say its time, which its log says once. When the
  bus's clock is set back while the runtime runs, an absence is raised late by
  what is left of the step, a window closes once the clock is past its end
  again, and what comes in between counts as late.
  `e2e/detect-silence.sh` takes a unit through a bus out of reach, a stop, a
  `kill -9` and a clock a day ahead.
- **A `NOT` can sit between two steps** (engine edee746). In
  `Order as o -> NOT Shipment where id == o.id -> Beat as b within 1m`, the
  next `Beat` closes the absence: it raises the orders no matching
  `Shipment` followed, and a shipment that comes first ends that order's
  sequence without a match. A pattern cannot start with `NOT` (E038).
  `e2e/detect/run.sh` (D13) runs it on the bus.
- **Types.** A string `event_type` in the payload names the event type;
  without it, the type is the one the `.from()` binding declares for that
  subject. The engine's own decoder does this, the same one every Varpulis
  connector uses. So a subject has one type: two types whose subjects
  overlap are refused at load and by `vpl-check`; read them as one type, and
  tell them apart with `.where()`. Of two `.from()`s of one type, one whose
  subject covers the other's is read alone; two that overlap with neither
  covering the other are refused too.
- **What an alert holds.** An alert is one JSON object: `event_type`, the
  name of the stream that raised it, `timestamp`, and the fields of its
  `.emit()`. Since the payload's `event_type` wins over the type a `.from()`
  declares, a rule on another rule's alerts declares `event <that stream's
  name>`:

  ```vpl
  # detects/failures.vpl
  connector Bus = nats (
      url: "ignored: the bus is NATS_URL"
  )

  event Auth:
      host: str
      status: str

  stream Logons = Auth
      .from(Bus, topic: "vx.auth")

  stream Failed = Auth
      .where(status == "failure")
      .emit(rule: "failed", host: host)
      .to(Bus, topic: "vx.alerts.failed")
  ```

  ```vpl
  # detects/pages.vpl
  connector Bus = nats (
      url: "ignored: the bus is NATS_URL"
  )

  event Failed:
      host: str

  stream Alerts = Failed
      .from(Bus, topic: "vx.alerts.failed")

  stream Page = Failed as a
      -> Failed where host == a.host as b
      .within(10m)
      .emit(rule: "page", host: a.host)
      .to(Bus, topic: "vx.pages")
  ```

  The same holds for a source whose events carry an `event_type` of their
  own, as Suricata's do (`"alert"`, `"dns"`): the rule declares each by that
  name.

  ```vpl
  # detects/ids.vpl
  connector Bus = nats (
      url: "ignored: the bus is NATS_URL"
  )

  event alert:
      src_ip: str

  stream Eves = alert
      .from(Bus, topic: "vx.suricata")

  stream Ids = alert
      .where(src_ip == "10.0.0.9")
      .emit(rule: "ids", src: src_ip)
      .to(Bus, topic: "vx.ids")
  ```
- **A `.to()` without an `.emit()`** sends to its subject, once, what its
  stream passes on.
- **Emission before acknowledgement.** An `.emit()` goes to the subject its
  stream's `.to(...)` names, or to `<root>.detect.<unit>.<stream>` without
  one (`<root>.detect.<package>.<unit>.<stream>` for a rule of a package),
  and it is published before the source messages are acked
  ([ADR-0002](../../../adr/0002-nats-only-infrastructure.md)): a crash
  re-delivers, it never loses an alert. The emits of one event leave together
  or not at all: one the server refuses, over its limit, fails the event, and
  the others go back out with it.
- **One message is one event**, a JSON object. An array, a text, a number,
  a boolean or `null` is a dead letter at once, which says for instance
  `an array of 3: one message is one event`. For a source that sends its
  events in batches, a flow takes each batch apart, one `emit` an event, and
  each emit has an id of its own, so a batch that comes again is stored once:

  ```vjs
  # flow: one_event_each
  source "vx.forwarder"
  for item in event:
      emit "vx.sysmon.proc", item
  end
  ```
- **Poison.** A payload that is not one event, or an event the engine refuses
  with an error, is parked in the DLQ at once
  ([ADR-0015](../../../adr/0015-dead-letter-queue.md)). So is an event whose
  emit the server refuses for what it is; an alert the bus only has no room
  for now is [waited for](composition.md#an-emit-the-bus-has-no-room-for). A message the engine fails on without an error
  gets one more try, and is parked after a second failure: see
  [A message the engine fails on](#a-message-the-engine-fails-on).
- **What the engine keeps of an event.** Its decoder keeps the first 256 KiB
  of a string, the first 10 000 elements of an array and the first 1 024
  fields. It cuts the rest, and counts the event in `inputs_cut`: the trace
  shows the event as it came, and an emit that copies a cut field carries the
  cut value.
- **A bus that refuses the requests.** A NATS user that may not publish
  `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>` gets no message. The unit
  stays `running`, and its `last_error` gives the server's words until a
  message comes. The same is said of a flow and of a sink.
- **The connector declaration.** VPL binds sources and sinks to a named
  connector; Vejas ignores its `url` — the bus is `NATS_URL`, there is one.

## Sources that lag, sources that catch up

An event can reach a unit long after it happened: a site sends every quarter
of an hour, a forwarder was cut off, a topic is read from its history. The
event has its own time, and what becomes of it depends on the rule.

| The rule | An event that comes behind the others |
|---|---|
| A sequence whose steps each take one event, `A -> B`, or are an `and` of such steps, and absences at its end, `A -> NOT B` | counts as if it had come on time, whichever source lags |
| A sequence with a `NOT` between two steps, `all` or `or` | what was read before the event that opens it does not count for it, and no counter says so |
| A window with an `.aggregate()` | counts while its window is open; after that it is dropped, and counted in `late_events` |
| A `join()` | finds the other side while the window and its `lag:` hold it ([Joins](#joins)) |

The engine lists the forms for which this holds, and those for which an `and`
keeps nothing
([Timeout Handling](https://github.com/varpulis/varpulis/blob/98c7784fe389d35df7e0d864f0afdcaf0d59a40d/docs/guides/sase-patterns.md#timeout-handling)).

Where one event completes many matches,
[`.latest()`](https://github.com/varpulis/varpulis/blob/98c7784fe389d35df7e0d864f0afdcaf0d59a40d/docs/guides/sase-patterns.md#latest-one-match-per-event) gives one: the match that began
last. This rule reads two logs. It gives one alert for a remote logon, then an
archive made with a password and a file wiped on the same host, however many
logons came before:

```vpl
stream RemoteLogon = Security
    .where(EventID == 4624 and LogonType == 3)

stream ArchiveWithPassword = Process
    .where(contains(lower(CommandLine), ' -hp'))

stream FileWiped = Process
    .where(lower(OriginalFileName) == 'sdelete.exe')

stream Chain = RemoteLogon as a
    -> ArchiveWithPassword where Host == a.Host as b
    -> FileWiped where Host == a.Host as c
    .within(10m)
    .partition_by(Host)
    .latest()
    .watermark(out_of_order: 1h)
    .emit(rule: "remote_logon_archive_wipe", host: a.Host)
    .to(Bus, topic: "vx.alerts.chain")
```

The `.watermark()` is for a log that says nothing for longer than
`VEJAS_IDLE_CLOSE_SECS`. The rule then stops waiting for it, and lets go of what
the other log had given. With `out_of_order: 1h` it keeps an hour of it, so a
logon that comes after the silence still finds the archive and the file wiped.
`e2e/detect/late-log.sh` plays this rule with the line and without.

Three more words say which events a step takes:
[`each`](https://github.com/varpulis/varpulis/blob/98c7784fe389d35df7e0d864f0afdcaf0d59a40d/docs/guides/sase-patterns.md#every-event-that-follows-each), as in `A -> each B`, goes on with
every B that follows; [`strict`](https://github.com/varpulis/varpulis/blob/98c7784fe389d35df7e0d864f0afdcaf0d59a40d/docs/guides/sase-patterns.md#the-very-next-event-strict), as in
`A -> strict B`, with the event that comes right after, or not at all; and
[`until`](https://github.com/varpulis/varpulis/blob/98c7784fe389d35df7e0d864f0afdcaf0d59a40d/docs/guides/sase-patterns.md#until-an-event-until), as in `A -> all B until C -> D`, takes no B
once a C has come.

A rule that can be written as a sequence of plain steps needs nothing more. A
rule that counts says how far behind its events may come:

```vpl
stream Brute = Failed
    .partition_by(ip)
    .watermark(out_of_order: 15m)
    .window(5m)
    .aggregate(ip: last(ip), n: count())
    .where(n >= 3)
    .emit(rule: "brute_force", who: ip, n: n)
    .to(Bus, topic: "vx.alerts.brute")
```

Every window then waits fifteen minutes more, for the sources that are on time
too: its alert comes that much later.

- **An absence.** `Order -> NOT Ack` is raised for the orders that no ack
  answers, and for no other, whichever of the two lags. An ack that is read
  first waits for its order as long as the orders' source has not passed it:
  10,000 acks at most (past that, `late_runs_cut`), and as long as that source
  is not silent for more than the grace. Where the orders can be cut off for
  longer, or one subject carries several sites of which one lags, give the
  stream of the orders a `.watermark()` as long: it keeps the acks for them and
  delays no alert.

  ```vpl
  stream Orders = Order
      .watermark(out_of_order: 15m)

  pattern Unanswered = Orders as o -> NOT Ack where id == o.id within 10m

  stream Alerts = Unanswered
      .emit(rule: "order_unanswered", id: o.id)
      .to(Bus, topic: "vx.alerts.unanswered")
  ```

- **A source that is cut off.** After `VEJAS_IDLE_CLOSE_SECS` (60) of silence,
  the time of its type moves on with the bus's clock, so the windows of the
  cut close, and what the source sends once it is back is late for them. Set
  a grace longer than the cuts you expect: it holds for every unit of the
  runtime, and delays by as much what waits for a silent source. Or give a
  rule with a window a `.watermark()` as long; for a sequence or an absence,
  see above.
- **A Kafka topic of several partitions.** `kafka-in` reads them side by side
  onto one subject. In a backlog, one can be ahead of another by as much time
  as the backlog holds. `START = "latest"` leaves the history out at the first
  start ([brokers](../connectors/brokers.md)); for the rest, a
  `.watermark()` as long as the stops you expect.

A `late_events` that grows says that a margin is too short.

## Both, either: `and` and `or`

Since engine 0d1c7b0, the steps of a `pattern` declaration can be joined by
`and` (both events, in either order, within the pattern's `within`) and `or`
(either one). Between steps `and` binds tightest, then `or`, then `->`;
parentheses group.

```vpl
pattern ReadyToClose =
    Order as o
    -> (Shipment where id == o.id as s
        and Invoice where id == o.id as i)
    within 1h
    partition by id

pattern Paid =
    Order as o
    -> (CardPayment where id == o.id as p
        or Transfer where id == o.id as p)
    within 1h
    partition by id
```

An order shipped then invoiced, or invoiced then shipped, closes; one paid by
card or by transfer is paid, and `p` names whichever came. A run gives at
most one match through an `or`; when one event completes several
alternatives, the leftmost wins. Two traps:

- **`->` is looser than `or`.** `A -> B or C` is `A -> (B or C)`, not
  `(A -> B) or C`. Write the parentheses you mean.
- **A `where` takes a following `and`.** In `A where x > 1 and B`, the
  filter is `x > 1 and B` and there is no B step. End the step with its
  alias, `A where x > 1 as a and B`, or put it in parentheses. The engine
  warns when `B` is a declared event type (W038).

A pattern that one event completes (`pattern Failed = CardDeclined as f or
TransferBounced as f`) emits at once. Before 0d1c7b0 it emitted when the
unit's next event arrived. A named pattern the engine cannot compile is now
refused at load; it used to be dropped with a log line.
`e2e/detect/run.sh` (D10) runs these patterns on the bus.

The guide [Wait for several messages](../guides/wait-for-several.md) has a flow
that runs once all the messages of an order are there.

## Timers

A `timer(period)` source fires on the runtime's wall clock: Vejas owns the
time and asks the engine for its next deadline. The unit waits for its next
message or that deadline, whichever comes first, and a unit without a timer
waits as it always did. What a timer emits goes out like any other emit: to
its stream's `.to()` subject or its default subject, with a
trace of its own, since no message stands behind it. A unit made of timers
alone has no `.from()` and no consumer; a unit that drops its last
`.from()` deletes no durable, which another instance may read.

**Beats follow the wall clock, not the data.** The unit fires a timer
after the batch it has read, but when its consumer lags, the beats are
still ahead of the events it has yet to process: an event published before
a beat can reach the engine after it. The exception is the backlog the
consumer holds when the unit starts: the timers wait until it is replayed,
so an event acked after the last snapshot comes back before the beats that
came due while the unit was down. The consumer says when the backlog is
read, and not a pause in what it delivers: a slow bus pauses too. A window
that silence closes waits the same way.

```vpl
stream Beat = timer(1s)
    .emit(kind: "beat", at: timestamp)
    .to(Bus, topic: "vx.ops.beat")

pattern Waited =
    Order as o
    -> Beat
    -> Beat
    within 1m

stream Stale = Waited
    .emit(rule: "two_beats", order: o.id)
    .to(Bus, topic: "vx.alerts.stale")
```

The fired event carries its deadline as `timestamp` (epoch milliseconds),
and a pattern takes the timer's stream as a step. The first deadline is one
period after the unit starts, plus `initial_delay` when the timer has one
(`timer(1m, initial_delay: 10s)`).

**Late.** When the unit reaches a deadline late by more than a period (a
pause, a stopped runtime), the timer fires once, at the latest deadline
passed, and the periods in between are counted as `timer_periods_skipped`
(see below). A unit back from an hour away emits one beat, not 3 600. The
schedule does not drift: the next deadline stays on the grid of the first.

**Restart.** A unit with a timer keeps a snapshot, and the timers' schedule
is in it. After a restart the schedule goes on where it was, not from the
restart: what came due while the unit was down fires once, and the periods
missed are counted, those since the last snapshot included. A new version
of the program starts a new schedule.

**Clock stepped back.** A timer never fires before its deadline on the
timers' own clock, which only moves forward. When the wall clock steps
back (a manual set, a VM restored), no timer fires until the wall clock
has caught up again, by the size of the step. The unit says it once per
start, on the log with the step in milliseconds and as a `clock_back`
event on `<root>.flow.events` (at most one a minute).

`vpl-check` and `vejas_vpl_check` accept a `timer()` as the unit runs it;
the engine alone, with no clock to drive it, refuses it (E102).
`e2e/detect/run.sh` runs the example above and the restart (D11), and the
replay of an event ahead of the catch-up beat (D12).

## Snapshot and resume

The engine's state — open sequences, window contents, join buffers — lives
in memory, and a unit that has any (a `->`, a window, a join) keeps a
snapshot of it in the JetStream object store `<stream>_DETECT_STATE`, the
latest of each holding of its lease, under the unit's name and that
holding (`detect:seq/41-9f3a2c1b0e7d6a54`, see
[Several runtimes](#several-runtimes)): the state as the engine serialises
it, under a header naming the program it belongs to and where it stands:
the **stream sequence** of the last message the engine took in, when the
stream stored that message, and the bus stream it is of. A unit whose state
moved takes one every `VEJAS_SNAPSHOT_SECS` (5) or `VEJAS_SNAPSHOT_ACKS`
(10 000 messages), whichever comes first, whatever moved it: a message, a
timer that fired, or a window that silence closed. A unit that goes quiet
after a burst takes its snapshot too, and a restart then raises none of it
again. It takes one more as it stops, and one as it starts where none
stands, so that a crash before the first cadence still has a sequence to
resume from. It takes none while a message waits for its dead letter.

A rule gives a tenth of its time to its snapshots, as long as one takes less
than 7 s. After one, the next waits nine times as long as that one took, a
minute at most, whatever else says that it is due. Then it comes as above:
`VEJAS_SNAPSHOT_SECS` after the end of the last, or at `VEJAS_SNAPSHOT_ACKS`
messages. So a unit whose snapshot takes 0.2 s takes one every 5 s or so, and
one whose snapshot takes 5 s one every 50 s. Past 7 s the pause stays at a
minute, so that what the rule raises again after a crash comes while the stream
still [drops the copies](#each-alert-once). A `VEJAS_SNAPSHOT_SECS` longer than
the pause is obeyed as it is. The snapshot of a clean stop, of a lease that ends
or of a new version waits for no pause.
When the pause is longer than `VEJAS_SNAPSHOT_SECS`, the log says so, and
again each time the time between two snapshots has doubled: `its snapshot takes
5.2 s (220.0 MB): one every 52 s; after a crash the rule reads again what came
since the last one`. `snapshot_seconds` on `/topology` is how long the unit's
last snapshot took.
The snapshot goes to the bus in parts of 128 KB, up to 16 on their way at
once and fewer on a thin link, so that what else the connection carries (the
renewals of the leases, the emits, the acks) does not wait long behind it.
It is read back the same way, and all the snapshots of a runtime share those
places.

A snapshot says since when each type has been silent. One that 0.8.0 took
does not: at the first start after the upgrade, silence counts from the first
message that the unit reads, or from the start when none comes. An absence
that is open at the upgrade waits for its whole `within` again, once.

On a clean stop each unit settles the messages it has fed, sends their
alerts and acks them, then takes its last snapshot at what it acked and
says so on its log: the next start replays none of it. The runtime waits
for these snapshots `VEJAS_STOP_SECS` at most (5 by default), and names on its log each unit it did not
wait for. A unit takes none while the connection to the bus is down, nor
while a message waits for its dead letter, and says why: its next start
replays what it acked since the snapshot before.

When the store refuses a snapshot, the unit goes on, says it on its log and
tries again after `VEJAS_SNAPSHOT_SECS`, or after the pause when that is
longer. From the second refusal in a row
on, `last_error` says it too: a restart would replay everything since the
last snapshot taken. A unit with state does not run without its store:
while `<stream>_DETECT_STATE` does not open, `last_error` says why, and the
unit starts once the store opens.

On restart the unit restores its snapshot and re-creates its consumer at
the sequence after it. Everything acked since the snapshot replays from
the bus into the restored state: the engine is deterministic in event
time, so a sequence that was open at the snapshot closes on the event that
was to close it. One that closed inside the replay window alerts again,
under the id it had, and the stream drops that copy ([below](#each-alert-once)).

The furthest of the unit's snapshots on the stream as it is now decides,
whichever version of the program took it. One of another version is not
restored, as the state of one program is not the state of another: the unit
starts empty after it, and each stream that both versions keep state for
starts again without what it held, counted in `streams_reset` (below). So a
rule that is edited, then put back as it was, reads nothing again that the
edited one read, and raises nothing again that it raised. A version without
state in between counts too: where it read further than that snapshot on a
subject the rule reads, the rule put back starts after what that one read,
without what it held before. When a message was left to that version, the rule
starts right before the first of them. A unit of
timers alone reads no stream: the last snapshot of its own version decides,
and its schedule goes on from there. Edited to read a subject, it is new on the
bus and starts with the events published from that load on. A rule that had read
a subject before it was made of timers alone goes on from what it had read.

The program is its file without comment lines and blank lines: add or change a
comment and the state is kept. A rule with state also keeps it when its file is
renamed or moved into a package: it has a **place**, the name of the file it
was made for, and its snapshots, its lease and the ids of its alerts are under
that name (`place` on `/topology`,
[ADR-0047](https://github.com/cpoder/vejas/blob/master/docs/adr/0047-where-a-unit-starts.md)).
Named as before, it goes on from where the other name stopped. Two files that
give both names are two rules: one keeps the state, the other is new, and
starts with what comes after its load, its alerts under ids of their own. A
rule's consumers say its place, and a rule without state has one too, for the
ids of its alerts and dead letters. A rule whose text and name change at once
is new.

A **stateless** detection (a threshold,
a filter) keeps no snapshot and resumes at its ack floor, as a flow does.
A snapshot of the unit's version that cannot be put back does not stop the
unit: it reads its state again from the stream
([below](#when-a-snapshot-cannot-be-put-back)).

**Each event once, in the stream's order.** A unit with state makes its
consumer again at each start, and the server numbers what it delivers. A
number that is missing is a message that was sent and never came: the
connection ended with it, or something else reads the unit's consumer. The
unit then takes a snapshot of what it holds and starts again after it, so
that the message is read before those that follow it. `last_error` says
which deliveries never came, and `restarts` counts it. A message delivered
twice, because its ack was lost or late, is acked and not fed again.

**What went before the unit read it.** The bus stream lets messages go by
age, by size, or by a purge. A unit that was down for longer than that finds
at its start that the stream no longer holds what follows what it read. It
goes on from the stream's first message, says on its log which sequences
went, and counts them in `vejas_detect_aged_out_total{unit}`. A unit that is
too slow for its traffic loses messages the same way while it runs: for as
long as more waits for it than it received, it asks the stream at each
snapshot cadence, and says and counts what went. The count is the most it can
have missed: sequences are those of every subject on the stream, and how many
were the unit's is not known any more. A snapshot says how far the unit had
read, so what others publish while a unit is quiet is not counted; after a
crash, some of it can be. Keep the stream (`VEJAS_STREAM_MAX_AGE_SECS`)
longer than a runtime may be down.

Three losses of a unit with state can go unsaid. In a cluster, when a stream
has one replica and its server comes back without its last writes while the
runtime is connected to another server, the unit does not read the messages
that take the lost sequences: give the stream three replicas. A start that
has no snapshot to restore does not see that the stream was cut back, as
only a snapshot says when the message it stands at was stored. And the times
at which the server stored its messages decide what is read again after a
cut: a server whose clock was set back at that moment can cost messages.

A bus stream deleted and made again under the same name is another stream,
which the server tells by the time it made it, and a snapshot's sequence
says nothing of it. Two servers of a cluster can give one stream two times:
a stream made before the last message that the unit took was stored, or that
holds one as old, is the stream that stored it, whatever time a server gives.
A unit that finds at its start that the stream was made again since its
snapshot keeps its state, reads the new stream from its first message, takes
a snapshot of the new stream at once, says so on its log, and counts it in
`streams_reset` (below). What the old stream held after the snapshot, if
anything, was never read. A snapshot taken by
0.8.0 or earlier does not name its stream and cannot tell: when the stream
ends before the snapshot's sequence, the consumer starts at the stream's
end, the unit says so, counts it in `streams_reset`, and takes a snapshot
there at once; otherwise the consumer resumes after the sequence. The next
snapshot names the stream. `e2e/detect-remade.sh` makes the stream again
under a unit and restarts it on the stream untouched.

A stream put back from its own backup is the stream it was: the unit goes on
from where it stands, or reads what is stored after the backup when that ends
before. A stream that is replaced, under the same name, by the backup of
another stream which holds older messages is taken for the same one. Before
such a restore, remove the unit's snapshots
(`nats object ls VEJAS_DETECT_STATE` lists them, `detect:<name>` and
`detect:<name>/<holding>`, and
`nats object rm VEJAS_DETECT_STATE <object> -f` removes one), or give the unit
another name.

A bus server that comes back without its last writes, after a power cut or
with its files put back from a copy, gives the sequences of the messages it
lost to others. A unit knows it by the time its last message was stored: it
asks the stream for the message at that sequence as it starts, and each time
its connection to the bus was replaced. When another message has the
sequence, or the stream ends before it, the unit keeps what it holds, reads
what the stream stored since, says so on its log, and counts it in
`streams_reset`. When the snapshots went back with the stream, as when all
the server's files are put back from one copy, the unit goes back too: it
starts from the copy's snapshot. `e2e/detect-position.sh` takes a unit
through this, through deliveries that are lost, a server killed under load,
and a rule edited and put back.

A consumer deleted while the unit runs, alone or with its stream, delivers
nothing again. The unit learns it from the server: a pull that waits on the
consumer is told, and a pull that no consumer answers, which the server
drops or answers with a 503 depending on its version, makes the unit ask
whether the consumer is still there. The unit then takes a snapshot at
what it acked, goes to `restarting` with `last_error` saying the consumer
is gone, and starts again on its backoff: it makes its consumer again after
that snapshot, or reads a stream made again from its first message, as
above. A stateless unit that has no other consumer makes a new one from the
moment its file was loaded: what it read since is read, and alerts, again.
When it has another, of another subject, the new one starts after where the
unit stands.
`e2e/detect-lifecycle.sh` deletes the stream and then the consumer alone
under a running unit, and stops a unit while events arrive.

After a crash a unit replays everything acked since its last snapshot, up
to `VEJAS_SNAPSHOT_SECS` of traffic, or the pause when its snapshots are slow
(a minute at most, see [above](#snapshot-and-resume)). A lower cadence
replays less; a snapshot costs a write to the object store at a batch
boundary.

`vejas_snapshots_total`, `vejas_snapshot_seq`, `vejas_snapshot_bytes`,
`vejas_restores_total` and `vejas_restore_seq` on `/metrics` say what a
unit is doing about it.

A window by number of events has no clock: with a `.partition_by()`,
`.window(3)` keeps a key until its three events have come, and
`.window(3, sliding: 1)` keeps it for good. A key that never comes back, such
as an id that each event has to itself, makes the state grow without end:
`vejas_snapshot_bytes` shows it. A window of time lets go of each key.

### When a snapshot cannot be put back

The engine can refuse a snapshot, or fail on it twice. Its bytes can be
damaged, or gone from the store. Or the store holds no snapshot of a unit
whose consumer says that it read the stream. The unit then reads its state
again from the bus stream: the messages its rule still needs, up to the last
one it had read. It publishes nothing of what they raise, as that was
published when they were read first. It takes a snapshot, then goes on from
there: a sequence that was open can close, and an absence that was open is
raised at its time.

The unit reads back from the last message of its own topics that it had read,
by the longest `within` or join window of its rule, plus
`VEJAS_IDLE_CLOSE_SECS`, plus one hour for events that come late. Of a source
that had gone quiet before that point, it also reads the hour up to its last
message. A source whose events come more than an hour late is not covered: the
state can then lack some of them. A unit that had read no message of its own
topics, on a stream that still holds that far back, has nothing to read again:
it starts, says so on its log and counts nothing.

What the unit holds decides whether it can be read again:

| The unit holds | When its snapshot cannot be put back |
|---|---|
| a sequence, an absence, `and`, `or`, a closure after a first step, each with a `within` | it is read again |
| a join | it is read again, over twice its window for an outer join |
| a window of any kind, `.trend_aggregate()`, a `timer()` | it starts again without what it held |
| a pattern without a `within`, a closure alone (`all A`), a trend (`.increasing()`, `.decreasing()`), `.stnm()` | it starts again without what it held |

One stream of the last two rows is enough for the whole unit to start again.
It then starts after the last message it had read, says so on its log and
counts it in `streams_reset` ([below](#what-the-engine-loses-counted)). It
does the same when the bus stream was made again or cut back since. A rule
that must not lose what it holds goes in a unit without these.

When the stream let go of some of these messages, by age, by size or by a
purge, the unit reads what is left. What was open from before that is lost:
the log says so, and `streams_reset` counts it. Keep the stream
(`VEJAS_STREAM_MAX_AGE_SECS`) longer than the longest `within`, the grace and
the hour together.

While it reads, the unit's status in `/topology` is `rebuilding`, and
`rebuilding` beside it gives the messages `read`, the sequence it is `at` and
the one it goes `to`. The unit's new alerts wait for the end, and the other
units go on. The log says from where it reads and, at the end, how many
messages it read. `vejas_detect_rebuilt_total{unit}` counts it. A stop, or a
lease that is lost, ends the reading and stores nothing: the next start reads
again. A message the engine fails on meanwhile starts the unit again and is
left out of the state; it makes no dead letter.

Three things can differ from a snapshot that is put back:

- With no snapshot left in the store, nothing says what silence had closed
  near the last message the unit read, or after it: such an alert can come a
  second time. So can what silence raised since the last snapshot, when that
  snapshot is lost too. Where an alert has the id it had, the stream drops the
  copy that comes within its duplicate window ([next](#each-alert-once)).
- A rule that was edited not long ago takes in what came before the edit too.
- A sequence that the cap on open sequences let go of can be open again.

`e2e/detect-lease-bucket.sh` empties the store of a unit that holds open
sequences, then kills one in its first backlog, and `e2e/detect-poison.sh` has
the engine fail twice on a snapshot.

### Each alert once

An alert that a message raises has an id, which the runtime sends as
`Nats-Msg-Id`
([ADR-0043](../../../adr/0043-an-emit-has-an-id-and-its-options-are-never-dropped-in-silence.md)):
`<stream>:<sequence>:<number>:<unit>:<hash>`. It names the message and the
unit; the hash is of what the alert says and of when the message was stored,
and the number counts the alerts of that message that say the same, from 0,
whatever the order they are raised in. An alert that silence raises, for an
absence or a window that no message closed, has one too. It names the last
message that the engine was fed before the silence, with a `t` after it:
`<stream>:<sequence>:t:<number>:<unit>:<hash>`.

A unit that starts again after a crash, the runtime's or the bus's, reads its
last messages again and raises the same alerts under the same ids. The stream
drops each copy of an alert that it stored within its duplicate window, two
minutes unless the stream says otherwise.
`vejas_emit_duplicates_total{flow="detect:<name>"}` counts
the copies, and the trace record shows `duplicate: true` on each. An alert
of a stateless unit, raised again by a message delivered again, is dropped
the same way. Two alerts that say the same, raised by one message or by two,
are both kept.

An alert can still come twice after a crash, and in one case after a clean
stop. What reads it tells the copy by its own key or by the alert's fields.
It happens:

- **over what is left**: a unit starts again from a snapshot, and the stream
  has let go of messages that followed it. A window that had closed closes
  again with the ones that are left: the second alert has other numbers, so it
  is no copy, and `vejas_detect_aged_out_total` counts what went;
- **past the duplicate window**: the runtime or the bus was down for longer
  than that, or the stream could not be reached.
  `nats stream edit VEJAS --dupe-window 10m` widens it;
- **when no snapshot could be taken for longer than that window**, even if
  the unit then stopped cleanly: the store refuses them, or a dead letter
  waits. `last_error` says both;
- **to an alert that a timer raised**: no message names it, so it has no id;
- **when no stream stores the alert's subject**, or with
  `VEJAS_EMIT_IDS=off`.

## Several runtimes

Runtimes on one bus can run the same detect units.

A stateless unit (a filter, a threshold) shares its durable consumers,
`detect_<name>` the first, among them, as a flow does: each runtime takes
part of its events, and the others take the share of one that stops. Two
versions of it that read other subjects run side by side, each on its own
([Durable consumers](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers)).

A unit with state (a `->`, a window, a join, a timer) runs on one runtime
at a time. That runtime holds the unit's key in the lease bucket
`<stream>_LEASES`, as a singleton source does
([ADR-0020](https://github.com/cpoder/vejas/blob/master/docs/adr/0020-clustering-zero-downtime.md),
amendment of 2026-12-10), and the others stand by: `/topology` says `standby` for the
unit there, and `held_by` names the holder. Two runtimes that both fed it would each see part of its
events, and lose most of its matches.

The holder reads a consumer of its own, named after the unit and its holding
of the key, `detect-seq-41-9f3a2c1b0e7d6a54`: the revision the key was taken
at and a random number, so that no two holdings share a name, even when the
lease bucket is made again and its revisions start again from one.
`/topology` names it under `consumer`. A new holder notes where each
consumer of the unit acked, then deletes all but its own. A runtime that
stalled past its lease (a pause, a frozen process) wakes to a consumer that
is gone: it can pull or ack none of the new holder's messages. Each holding
keeps its snapshot under its own object too, and the one that stands
furthest on the stream as it is now decides of a start, whichever holding
and version stored it. Of those at one place, one of the unit's own version
comes first, then the one taken last. A late snapshot from such a runtime
can make a start replay events, never skip one. Once a holder stored its
first snapshot, and a renewal says it still holds its key, it deletes those
that stand no further, and those of another stream than the one it reads: a
unit that stands still, a timer's alone or one whose stream is quiet, keeps
one. It never deletes the one under the unit's name alone that names no
stream, which a release with no lease stored ([the way
back](#several-runtimes)). An object of the unit's name that holds no
snapshot is left aside, and the log says so.

With no snapshot of its version to restore, a holder starts after the
furthest point the unit reached on the stream as it is now: the furthest a
snapshot of any version stands for, and the furthest a consumer of the
unit acked. A unit edited to keep no more state starts its durables there
too. A runtime that runs a unit unleased deletes no consumer and no
snapshot of a holding.

When the holder stops cleanly, it takes its last snapshot, then releases
the key: another runtime takes the unit within about two seconds, from
that snapshot. A reload hands the unit over the same way inside one
runtime: the new version starts from the snapshot the old one took as it
stopped. When the holder's process ends with no stop (a `kill -9`, a
lost machine), its key ages out a TTL after its last renewal
(`VEJAS_LEASE_TTL_SECS`, 10 s): another runtime takes the unit and replays
what came after the last snapshot. It raises the alerts of that stretch
again, and the stream drops the copies ([Each alert once](#each-alert-once)).
A lone runtime started again waits as long: to the lease, it is another
instance.

When the holder loses its lease while it runs, it feeds nothing more,
settles what it fed (its alerts and acks), takes its last snapshot, and
stands by. Its consumer stays, so that the next holder reads where it got
to; that holder deletes it. A removal that gets no answer is asked again
while the new holder runs, about once a minute. When a holder loses its lease
as it starts, before it read anything, it deletes the consumer it made.

When the lease bucket is deleted while no runtime holds the unit's key, the
runtime that stands by says so on its log and makes the bucket again, then
takes the key.

Before any upgrade,
[check the workspace with the new image](../reference/command-line.md#checking-a-workspace):
it says which units the new version refuses.

To upgrade runtimes from a release before units with state took a lease,
stop every runtime of the earlier release before the first upgraded one
starts. An earlier release runs the unit on its durable, with no lease; an
upgraded runtime deletes that durable as it takes the key, and the earlier
one then reads the stream again from its start.

A deployment whose stream has another name than `VEJAS` does not take the
detect snapshots that 0.8.0 stored: they name no stream. A sequence open at
the upgrade is not finished there.

When the snapshot that 0.8.0 stored cannot be put back, the upgraded unit
[reads its state again](#when-a-snapshot-cannot-be-put-back) from the stream.
It does so too for a unit with a join, of which 0.8.0 kept nothing, when the
whole of its state can be read again (the table there). Otherwise the unit
goes on from what 0.8.0 saved with its joins empty: a pair whose first event
came before the upgrade is not found.
The alerts of 0.8.0 have no ids to tell a copy by: one that silence raised in
the minute before that snapshot, or since the last message that the unit read
when the store holds none, can be stored a second time.

To go back to that release, stop every upgraded runtime first. An upgraded
runtime keeps the snapshot that the earlier release stored in
`<stream>_DETECT_STATE`, under the unit's name alone, `detect:<name>`. A unit
whose rule was not edited since goes on from it: it reads again what came
after it, and raises those alerts again, without ids. A unit with state
whose rule was edited since reads the stream again from its first message,
and raises again what its rules find there. Upgraded once more, a unit goes
on from the snapshot that the earlier release took last.

The snapshot stays in the bucket, one for each unit with state. Once you
will not go back, remove it with
`nats object rm VEJAS_DETECT_STATE detect:<name> -f`. A runtime that runs a
unit unleased (`VEJAS_CLUSTER` not set, and the lease bucket does not open:
its log says `running unleased`) stores its own snapshots under that name,
over the earlier release's.

A NATS user with a publish allow-list needs these subjects on it for a unit
with state (`<stream>` is `VEJAS` by default, and starts the names of the
deployment's buckets):

- `$JS.API.CONSUMER.LIST.<stream>`: the unit lists the consumers of the bus
  stream at each start. A stateless unit reads its durable alone without it,
  and says so on its log. It also needs what [every unit that shares a
  durable](https://github.com/cpoder/vejas/blob/master/docs/SUBJECTS.md#durable-consumers)
  needs. In a cluster, a consumer that elects its leader does not answer for
  some seconds, and the list comes without it. While a consumer of the unit is
  missing, the start asks again for ten seconds, then fails with `the consumers
  of <stream> cannot be listed whole: <name> does not answer` and is tried
  again.
- `$JS.API.STREAM.INFO.<stream>`: the unit asks where the stream starts and
  ends, and which stream it is, at each start and once its connection was
  replaced.
- `$JS.API.STREAM.MSG.GET.<stream>`: the unit looks up the message it stands
  at, at the same times.
- `$JS.API.CONSUMER.INFO.<stream>.*`: the unit asks whether it has read all
  that the bus stored for it, at each start and while no message comes. Its
  timers, and what silence closes, wait for the answer.
- `$JS.API.STREAM.INFO.OBJ_<stream>_DETECT_STATE`: it opens the store of its
  snapshots, and `$JS.API.STREAM.CREATE.OBJ_<stream>_DETECT_STATE` makes it
  when the account has none.
- `$JS.API.STREAM.MSG.GET.OBJ_<stream>_DETECT_STATE` and
  `$JS.API.CONSUMER.CREATE.OBJ_<stream>_DETECT_STATE`: it finds its snapshots
  there and reads them.
- `$O.<stream>_DETECT_STATE.>`: it writes them.
- `$JS.API.STREAM.PURGE.OBJ_<stream>_DETECT_STATE`: it takes away the parts of
  a snapshot that a new one replaces.

Without one of them, a unit with state does not start, or each of its snapshots
waits ten seconds for an answer that does not come. The log names every subject
that the bus refuses.

Two more serve the read of a snapshot, and the unit starts without them:

- `$JS.API.CONSUMER.MSG.NEXT.OBJ_<stream>_DETECT_STATE.*`: it reads the
  snapshot a few parts at a time, so that its lease is renewed meanwhile.
  Without it the first two reads of a process wait ten seconds each; then the
  unit reads its snapshots all at once, and the log says so.
- `$JS.API.CONSUMER.DELETE.OBJ_<stream>_DETECT_STATE.*`: it deletes the
  consumer of such a read. Without it that consumer goes by itself after 30 s,
  and the log says each refusal.

It also reads and writes the record of places, the key `places` of
`<stream>_OFFSETS`: `$JS.API.STREAM.INFO.KV_<stream>_OFFSETS`,
`$JS.API.STREAM.MSG.GET.KV_<stream>_OFFSETS`,
`$JS.API.DIRECT.GET.KV_<stream>_OFFSETS.$KV.<stream>_OFFSETS.places`,
`$KV.<stream>_OFFSETS.places`, and
`$JS.API.STREAM.CREATE.KV_<stream>_OFFSETS` when the account has no such
bucket. Where the bus refuses one of them, the rule runs under its file's name
once its questions have had no answer, up to half a minute after each start,
and the log says that a renamed one can start anew.

A rule without state reads that record too, and never makes it or its bucket:
`$JS.API.STREAM.INFO.KV_<stream>_OFFSETS`,
`$JS.API.STREAM.MSG.GET.KV_<stream>_OFFSETS` and
`$JS.API.DIRECT.GET.KV_<stream>_OFFSETS.$KV.<stream>_OFFSETS.places`. Without
them it runs under its file's name.

A runtime that stops as it writes or deletes a snapshot can leave parts of it
in the store. A runtime with a unit with state looks at its start, then once a
day, for the parts that no snapshot names and whose last was stored more than a
day ago, purges them, and says how many MB it took away. That takes no other
permission than those above.

A start that [reads the state again](#when-a-snapshot-cannot-be-put-back), or
that finds the bus stream cut back, needs `$JS.API.CONSUMER.CREATE.<stream>`
too. Without it, that start fails and is tried again until the user has it.

With `VEJAS_CLUSTER=1`, a unit with state never runs without its key: while
the bucket cannot be opened, it stands by. Without it, a runtime that
cannot open the bucket runs the unit unleased, as a single runtime always
did, and says so on its log. `e2e/detect-lease.sh` runs two runtimes under
load through a stop, a `kill -9` and a frozen holder, and
`e2e/detect-lease-bucket.sh` through a lease bucket made again, a key lost
while the holder runs, a holder of another version, snapshots that all
stand at one place, a NATS user refused one of the requests above, an
object that holds no snapshot, a store that lost what it held, and a holder
whose lease ages out as it starts.

Two units whose names give the same durable (`detect:pkg:x` and
`detect:pkg_x` both give `detect_pkg_x`) are not loaded when both read the
bus: `/topology` lists each as `failed`, with why. Rename one of the two
files. A unit of timers alone reads no durable, and runs beside one whose
name gives the same.

## A message the engine fails on

When the engine fails on a message without returning an error, the unit
stops and starts again a second later, where other failures wait a backoff
of 1 s that doubles up to 30 s: `restarting` in `/topology`, the failure in
`last_error`. The message goes back to the bus as the unit starts again, and
comes back at once. The unit rebuilds the engine from its snapshot and the
bus, then feeds that message once more, alone. The messages before it go
first: their alerts are sent and they are acked. A unit with state then
takes a snapshot that stands for all of them before it feeds the message
again, so that a second failure does not feed them again. When it cannot
take that snapshot, because the store refuses it or the dead letter queue
refuses the letter of an earlier message, it waits at the message: `waiting`
in `/topology`, the reason in `last_error`. It tries again after 1 s, then
twice as late each time up to 30 s, the letters first, from the payloads it
holds, then the snapshot. While it waits it reads, replays and feeds
nothing, so no alert comes again, and its timers wait with it. Once the
snapshot is taken, it feeds the message, and its status and `last_error` are
back to what they were.

If the engine fails on the same message a second time, in the same version
of the program, the unit does not feed it again. The message becomes a dead
letter on `vxdlq.<unit>` in `<stream>_DLQ`, with the failure in `last_error`,
`attempts: 2` and its stream sequence in `original_seq`. A unit with state
takes a snapshot that stands for it, the message is acked, and the unit goes
on with the next one. The panel lists the letter with the other dead
letters, `vejas_dlq` lists it over MCP, and `vejas_dlq_replay` sends it back
to the unit once the cause is fixed. A new version of the program gets two
tries of its own. The unit knows a message by its stream sequence and the
time the stream stored it, and keeps up to 16 failing messages at a time,
each counted on its own.

Three messages written as dead letters in a row this way, with no message
fed since the first of them, stop the unit before a fourth (ADR-0015,
Amendment E): the fault is then more likely the unit's than the messages'.
The unit waits at the fourth message, unacked, status `waiting`, its
`last_error` saying that the last three failed in a row, and reads nothing
more until a reload, which gives the message two tries of its own.
`held` is published on `<root>.flow.events` as it starts waiting and
`stopped` as the wait ends, with `service` null and `in_a_row`, and
`vejas_flow_held{unit,service=""}` is 1 while it waits.
`vejas_breaker_trips_total` counts these stops. The count starts again at
each message fed without failure, and at a new version or a reload.

The message is the only one left out of the unit's state. The restart after
the first failure can raise again the alerts of the messages acked since the
last snapshot, as any restart after a crash can
([Each alert once](#each-alert-once)). The wait raises none, and the restart
after the second failure feeds none of them again.

Each dead letter a detect unit writes for a message carries a fixed
`Nats-Msg-Id`, made of the unit, the version, and the message's stream,
sequence and stored time. JetStream drops a second letter with the same id
only inside the duplicate window of `<stream>_DLQ`, 2 minutes by default.

- After a second failure, a unit with state takes a snapshot right after
  the letter. Until a snapshot stands for the letter, the unit also keeps
  it in memory: a restart of the unit, after another message failed, acks
  the message without feeding it. The id covers a runtime that stops
  between the letter and that snapshot and starts again within the window,
  and nothing more.
- A unit without state moves past the message with its ack. When a
  runtime stops between the letter and the ack, the unit is fed the message
  again after the start, and writes the second letter at its third delivery
  after the start, each an ack wait apart (`VEJAS_ACK_WAIT_SECS`, 30 s by
  default): the id drops it if the restart and three ack waits fit in the
  window.
- A letter for a payload that is not an event, or for an engine error,
  waits for the snapshot cadence. The unit keeps it in memory until then:
  a restart of the unit reads both messages again, so that the state is
  rebuilt as it was, and writes neither letter again.
  A runtime that stops before that snapshot and starts again after the
  window can write one a second time. A second letter of a message adds
  noise to the queue and loses nothing.

A snapshot the engine fails on twice as the unit restores it is left aside:
the unit reads its state again from the stream
([When a snapshot cannot be put back](#when-a-snapshot-cannot-be-put-back)).
A failure with
no message and no snapshot in hand, in a timer for one, starts the unit
again after the same backoff, and is said on the log.
`vejas_detect_panics_total` on `/metrics` counts these failures, each one a
restart. `e2e/detect-poison.sh` takes a sequence, a filter, a restore, a
store that refuses snapshots, a dead letter queue that refuses letters,
two failing messages in a row and four through these cases, on a build with
test faults that no release build has.

A message whose headers cannot be read is a dead letter too: a header that
is not UTF-8, a space or an accent in a header's name. No delivery brings
such a message: a unit with state finds it on the stream, writes the letter
with its payload and without its headers, and starts again after it. While
the queue refuses that letter the unit waits at the message, and tries again
on its backoff; `last_error` says why.

Any other dead letter the queue refuses, of a payload that is not an event
or of an engine error, does not stop a unit with state. It keeps the letter
with its message, un-acked, and tries again after 1 s, then 2, 4, and so on
up to 30 s. `last_error` says what the queue answered and when the next try
is. Until the letter is written the unit takes no snapshot, so that a restart
reads the message again. A consumer has a thousand messages un-acked at most:
past that many refused letters the unit reads nothing more until the queue
takes them. A stateless unit gives the message back to its consumer for the
same time.

## A rule that is refused at load

A unit whose file the engine or the runtime refuses is stopped, and it alone:
the other units run. The log says it once, and `/topology`, the panel and
`vejas_topology` give it the status `failed` with the refusal as its
`last_error`, which names the code, the line and the hint. `/metrics` has
`vejas_unit_up` at 0 for it. It is not started again until a reload takes its
corrected file (`POST /reload`). Its snapshot is left as it is, and the corrected rule takes it up if it
still fits (see [Snapshot and resume](#snapshot-and-resume)). `vpl-check`
gives the same verdict before a unit is started.

## What the engine loses, counted

A pattern keeps at most 10 000 sequences open at once (per partition for a
partitioned one). Those that wait for a source that lags count in it past
their `within`. At that number the sequences that nothing can complete any
more leave first, then those past their `within` whose next event is not on
its way: its source is in time, or has been read over half of the `within`
already. Where none can go, a new first step opens no sequence. Over all the
partitions, no more than 10 000 sequences past their `within` stay.

`runs_dropped` counts each sequence that is not opened, and each that is let
go of and whose source then gives an event from between its start and its
end. The alerts of those may be missing, and the count can be far above the
number of alerts missed. `VEJAS_DETECT_MAX_RUNS` sets the cap for every
detect unit of the runtime, or `.partition_by()` gives each key its own: size
it from the formula below, and partition before you raise it.

These counters say what was lost without an error, per unit, on `/metrics`
as `vejas_detect_losses_total{unit, kind}` and under `losses` in
`/topology`, one per kind the engine counts:

- `runs_dropped`: sequences not opened, or let go of, because the cap was
  reached, whose alerts may be missing.
- `runs_evicted`: open sequences closed early to make room (only under an
  eviction strategy, not the default).
- `join_events_evicted`: events a join let go of while a match could still
  take them. It holds 1 000 events of a key at most for each of its sources.
- `and_events_evicted`: events an `and` let go of while its other side could
  still take them. A sequence holds 20 that wait at most.
- `filters_without_value`: events a `.where()` or a step's condition could
  not judge, a field missing or of another type, and took as not matching,
  events without the key of a `.partition_by()`, and window results a
  `.having()` could not judge, which it drops.
- `timer_periods_skipped`: timer periods that came due while the unit was
  late or down, and did not fire on their own (see [Timers](#timers)).
- `calls_cut`: evaluations that failed because a function call nested past
  the engine's limit (256 calls), because they took more steps or memory
  than an evaluation or its event may, or because a list or a map nested too
  deep: a condition that matched nothing, an emit that gave nothing. Also
  matches past what one event may complete.
- `values_left_out`: fields an `.emit()` or a `.select()` left out
  because the expression had no value on the event (a field it does not
  carry, a division by zero, an integer past 64 bits), and events an
  aggregate skipped for the same reason. `sum(x)` and the other numeric
  aggregates pass over an event without `x`, or with `x` null, and do not
  count it; one where `x` is not a number is counted.
- `outputs_without_topic`: alerts not published because the topic their
  `.to()` computes had no value.
- `statements_without_value`: statements of a function's body that decided
  without the value they read: an `if` whose condition has none, a `for`
  over what is not a list.
- `times_unreadable`: events whose time fields hold no time in an accepted
  form, placed at the latest time the unit has read.
- `times_unreadable_replaced`: events whose time fields hold no time in an
  accepted form, and that took their message's record time instead (see
  the order above). They have a usable time; the count says that a
  producer writes a time field the unit cannot read.
- `times_ahead`: events stamped more than a minute after the bus stored
  them. The clock that stamped them is ahead, or the field is not when they
  happened. Each is read at the time the bus stored it.
- `late_events`: events dropped for coming late, after the window they
  belong to gave its result, behind a stream's `.allowed_lateness()`, or
  past what a join still holds.
- `streams_reset`: streams that started again without what they held,
  because the unit dropped a snapshot of another version of its program,
  or because its snapshot could not be put back and [the stream does not give
  it back](#when-a-snapshot-cannot-be-put-back) either, or not all of it.
  Also each join of a unit that goes on from a snapshot of 0.8.0, when the
  stream cannot give its state back. 1
  when nothing says how many. Also 1 each time a unit finds that the bus
  stream was made again since its snapshot, or lost the last message the
  unit read: its streams keep what they held, and what the bus stream held
  after that message, if anything, was never read.
- `sequence_steps_out_of_order`: events a sequence's open run did not take
  because they were stamped before the latest event the run had taken,
  when the run could have taken them in a step: a `Payment` stamped before
  its run's `Login` does not follow it. Such an event can still start a
  run. An event a run ignores only as an absence it is stamped before, or
  that would have broken its `.strict()` contiguity, is not counted: the
  run is right to ignore it. A source with no time field that lags makes it
  grow (see "Stamp every source a sequence reads" above).
- `events_read_early`: events a stream read without waiting for what was
  due before them, because 10 000 waited already. A type that stays behind
  holds the others back that long.
- `inputs_cut`: events whose payload is past a limit of the engine's, and
  that came in without the rest: 1 024 fields of an object, 262 144 bytes of
  a text, 10 000 elements of a list, 32 levels of nesting.
- `closure_events_unasked`: events a closure (`all B as b`) took past the
  20 it lists, where a later step or a condition asks each of its events:
  the match each would have given does not come.
  Where nothing asks each of them, a closure still lists its first 20 events:
  the matches of those past them do not come and nothing counts them. The
  check says it (W003), and so does the unit's log as it loads.
- `late_runs_cut`: open sequences that may miss an event for want of room. A
  sequence keeps what it has read for a later step until the sources of the
  steps before have caught up: about 100,000 events for a program and 10,000
  for a step, the earliest leaving first. Counted when a sequence takes an
  event stamped before one that left. A sequence that came late and waits past
  its deadline, for an absence or for the end of a closure, also counts here
  when it ends to make room at the maximum of open ones: its alert is given
  though an event still to come could forbid it. So does one whose closure
  holds more than the 20 events it lists when the event that ends it comes
  late: which of the others came after that one is not known.
- `events_by_one_name`: Windows events that name no type and that the engine
  could name in two ways, after their log or after their `EventID`, so that
  some streams do not see them. A unit names each event by its `event_type`,
  or by its `.from()`, so this count stays at 0.

The totals count since the runtime started and do not go back when a unit
restarts or reloads. Every kind but `filters_without_value`,
`values_left_out` and `statements_without_value` is also said: the first,
then at most one a minute (a loss held back is said once the minute has
passed, or as the unit stops), as a line on the log naming each kind lost
with its total, and a `losses` event on `<root>.flow.events` with every total.
Those three are counted, not said: on a source that mixes event shapes they are
the normal course, and the count says how often. A kind a later engine counts
is reported and said the same way, with no change to Vejas.

The engine refuses at load what it would not run: `import`, `context`,
`.enrich()` and `.alert(webhook: ...)` are errors (E100, E101, E103, E104),
not warnings, and so is a `timer()` whose period or `initial_delay` is not a
duration literal, or whose period is zero (E102). The load runs the
engine's validator too, so a unit refuses what `vpl-check` refuses: an
operator after `.emit()` that would act on nothing it outputs (E023), a
closure that nothing ends (E045), an operator the engine does not run as
documented (E090), `x == null` or `x != null` (E064: write
`x is null` or `x is not null`), an operation on literals that has no
value, `sum(x) / 0` among them (E062), an output field named `timestamp`,
where an output carries the event's time (E048), two output fields with one
name (E049), and the others the engine lists.

### Joins

A `join()` pairs events of two or more types that have the same key and lie
close in time, whichever comes first. A sequence, `A as a -> B as b`, matches
a `B` that follows its `A` only.

```vpl
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    order_id: str
    total: float
event Payment:
    order_id: str
    amount: float

stream Orders = Order
    .from(Bus, topic: "vx.shop.order")

stream Payments = Payment
    .from(Bus, topic: "vx.shop.payment")

stream Settled = join(Order, Payment)
    .on(Order.order_id == Payment.order_id)
    .window(5m, lag: 10m)
    .emit(order: Order.order_id, total: Order.total, paid: Payment.amount)
    .to(Bus, topic: "vx.shop.settled")
```

`.on()` names one key field for each source, and `.window()` says how far
apart in time the events of a match can be. A key field declared `timestamp`
or `duration` is compared by its time, however each source writes it; the
other keys (`.partition_by()`, `count_distinct`, windows) take the value
that came. An event that finds its key on every other source gives one
result, with the latest event the join took from each. The result is dated
at the latest of its events, and its fields are read by source.

Two subjects are not read in the order of time when one source is late, a
payment system that sends what it has every few minutes. `lag:` says how far a
source can run behind the newest one, and the join keeps the events of the
others that long, plus the window. It is one window when not set.

What a join holds is part of the unit's state: its snapshot keeps it across a
restart. It holds 1 000 events of one key at most for each source, and the
earliest leave first, counted in `join_events_evicted`. `left_join`,
`right_join` and `full_join` also give an event that found no match, once none
can come ([the engine's reference](https://github.com/varpulis/varpulis/blob/98c7784fe389d35df7e0d864f0afdcaf0d59a40d/docs/reference/joins.md#outer-joins)).

Write a sequence instead when the order of the two events matters, or when
each `A` that waits must give its own result.

A detect unit takes no `.forecast()`. The probability it gave counted
the types of the events and not the conditions of the pattern's steps, so
it is not the chance that the pattern completes. The engine refuses it at load
(E090), until it is rewritten. To be warned before the last step, write a
detect on the first steps of the pattern.

## What it costs

A pattern with 8 sequences waiting or more looks up the sequences an event
can advance instead of visiting each one: equality, order and range
conditions between the event and what a sequence captured are indexed.
Without `.partition_by` the index covers the pattern's sequences (since
engine 6d40466). With it, each partition gets its own index (since engine
b09ff7e): a partition builds one once it holds 8 sequences, drops it under
4, and a partition of one or two sequences, the usual `partition_by id`
shape, never builds one. The index stays off under a negation that spans
the pattern, and covers those conditions only; other sequences are visited
as before. The engine itself measures about 1.4 to 1.6 KB a waiting
sequence.

**Order of matches.** The matches one event completes come out in the
order their sequences opened, within a partition as without one, and so do
those a deadline confirms (a negated step). Before b09ff7e a partition
emitted them in the order of its run list, which removals reshuffled. When
one event completes several sequences, a `.limit()`, `.distinct()` or count
window after the pattern can keep different matches than it did then.

A stateless rule runs at about 30 000 events/s in 10 MB (measured on
engine 1cb201b). A correlation is sized by how many of its sequences are
**open at once**, first steps still waiting for their second:

```
open at once  =  first steps per second  x  how long a first step waits
```

A first step that nothing answers waits its `within`, and as long as the next
step's source lags behind it.

Measured on 2026-11-28 with `PROGRAM=sequence bench/detect.sh` (a two-step
correlation over 500 hosts, partitioned on the host), engines 0d1c7b0 and
b09ff7e alternating on the same box, two runs each:

| Open at once | 0d1c7b0 | b09ff7e | RSS |
|---:|---:|---:|---:|
| up to 100 | 20 300 – 21 200/s | 20 300 – 21 200/s | 22 – 23 MB |
| 1 000 | 20 300 – 20 400/s | 19 600/s | 24 – 25 MB |
| 10 000 | 18 900 – 19 100/s | 18 800 – 18 900/s | 44 – 62 MB |
| 30 000 | 15 700 – 16 200/s | 15 000 – 15 100/s | 87 – 107 MB |
| 100 000 | 11 500 – 11 800/s | 11 800 – 13 300/s | 307 – 424 MB |
| 1 000, unpartitioned | 20 200 – 20 500/s | 20 300 – 20 900/s | 23 – 24 MB |

The two engines are within the noise here. The bench's pairs share the
partition key, so every sequence of a partition passes the condition and
the index has nothing to narrow. It pays when a partition holds many
sequences an event cannot advance (a key of low cardinality, or many orders
waiting under one key). For that shape the engine's own bench gives one
event completing a sequence plus one reopening it at 179 µs with 1 000
sequences in one partition before b09ff7e, and about 2 µs after. What
bounds a unit is memory, about 3 to 4 KB an open sequence, and how long its
snapshot takes on this bus: a large state, or a bus far away, makes snapshots
rare, and a crash makes the unit read a longer stretch again
([snapshot and resume](#snapshot-and-resume)). `snapshot_seconds` on
`/topology` says it.

Before any index (engine 1cb201b, an earlier session on the same box, when
a unit kept 28 600/s with one sequence open), `.partition_by` was worth
about six times the throughput at 1 000 open: 26 000/s against 4 300. The
table shows that gap is gone. Partition a correlation on the field its
steps share all the same: the cap of 10 000 sequences counts per
partition, and the sequences the index cannot file stay within their own
key.

One process saturates near 44 000 events/s whatever the unit count; beyond
it, add instances for the stateless units, which share their consumers. A
unit with state runs on one runtime at a time, under its lease (see
[Several runtimes](#several-runtimes)): another runtime gives it a
stand-by, and no more throughput. The measurements and the method are in
[`bench/README.md`](https://github.com/cpoder/vejas/blob/master/bench/README.md).

## See it

`e2e/detect-demo/run.sh` is four beats on one bus, each asserted: two units
boot; a lazy attacker runs PsExec under its own name and both a
signature-style rule and a behavioural sequence fire; the attacker renames
the binary and the signature goes quiet while the sequence still fires; and
the runtime is killed with `-9` between the two halves of a sequence, after
which the alert still arrives out of the snapshot. It runs in about forty
seconds, brings up its own bus, and `PAUSE=manual` walks it beat by beat.

## What is not there yet

The panel lists detect units in `/topology` under `detects` and their events
in the trace; it does not yet draw them in the pipeline graph.

A unit with state runs on one runtime at a time: it cannot spread its
events over several, by key or otherwise.

## Tools

- `vejas-runtime vpl-check <file>` — the engine's verdict, `ok` or the
  refusal, exit code to match, with the engine's warnings on stderr before
  the `ok`; the same check every `.vpl` in the repo gets in CI, where a
  warning fails it as a refusal does.
- `vejas_vpl_check` over MCP — the same verdict for an agent writing a
  detect unit, with the warnings in `warnings`.
- The Varpulis LSP and VS Code grammar work on `.vpl` files as they are.
