# ADR-0047: where a unit starts

Status: Accepted. Date: 2026-12-25.

## Context

A flow, an output (a sink) and a rule without state read the bus through a
durable consumer named after their file. The bus stream keeps what was
published, everything by default. So something has to say where a unit that
has no consumer begins: one that was just added, or one whose file was
renamed or moved into a package.

## Decision

1. **A unit that is new on the bus starts with what comes next.** It reads
   what was stored after its file was loaded: at the start of the process, or
   by the reload that brought it. All the units of one load share that moment,
   so that what a source or a flow of the load publishes is read by the units
   beside it. The log says once how many older messages are there. A sink
   that cannot start yet (a secret that is missing, a setting that is
   refused) has its place all the same, unless its `SUBJECT` is computed.
2. **A renamed unit goes on.** A consumer says in its metadata (`vejas_text`) a
   digest of its unit's text, without comment lines and blank lines, and the
   unit's name. A unit that no file gives any more is known by its consumers
   that carry the new unit's text: when they read the new unit's subjects, it
   starts where they stand. They say which unit goes on from them (`vejas_now`)
   before that unit's own are made: a runtime killed between the two leaves
   none that a file given that name back would take for its place. All that the
   former unit has is deleted when nobody reads it; while another instance may,
   it stays, and the log says so. A deploy taken back goes on where the
   furthest of its names stopped, not where they were left. What a unit is to a
   name is asked of all its consumers, also those of a subject that it does not
   read any more. Files that give both names end the tie: they are two units
   from then on, also when one of them goes or is renamed. The new unit's
   consumers say its former names, and until when it had each (`vejas_was`): it
   takes the replays and the dead letters that those names left in its time,
   and a new unit under one of them those of its own.
3. **The past is asked for.** `POST /units/start` gives a flow, a sink or a
   rule without state what its subjects hold from the first message, a
   sequence or a time on.

A rule with state is new when it has neither a consumer nor a snapshot. What
it keeps follows its file (the amendment below).

## Weighed

- **Read everything.** A new output would then send to its system every
  message the stream still holds, and a renamed file would do it all again.
- **A setting in each file** (`START = "first"`). The wish holds for one
  start, and a file says what a unit does for as long as it runs. It would
  also be read again at each rename.

## Consequences

- Whoever adds an output to catch up on the past asks for it, and so does a
  script that publishes before its unit is there.
- A file that is renamed and edited at once is new. The log says where the
  former one stopped.
- A NATS user with a list of permissions needs to create and delete
  consumers of the bus stream and to list them.

## Amendment, 30 December 2026: what a source or a rule keeps follows its file

A source keeps things on the bus outside the bus stream: the offsets and the
shares of `kafka-in`, the schedule of a timer or of a poll, the lease of a
source that runs on one instance, the id of an MQTT session. They follow the
file through its names too.

So does a rule with state: its snapshots, its lease, and the ids of its
alerts and dead letters.

The consumers of a rule with state go with its place: each says it
(`vejas_place`), and a rule finds its own by it, or by the unit it names where
it says no place. The names go with the place: a rule with state says on its
consumers those it had (`vejas_was`) and since when it has its own
(`vejas_since`), as the other units do. A rule without state has a place too,
for the ids of its alerts and dead letters and for where it starts. It keeps
nothing under it, takes no hold on it, and reads the record without making it
or its bucket: where there is none, or the bus refuses the read, its place is
its name. So a new file under a former name of a rule is a new rule, and takes
nothing of what the renamed one read or raised.

What a rule without state read is on its consumers, as for a flow and a sink,
and these go by name (point 2). A name keeps its consumer when its unit is
removed: a file that takes this name later reads on from there. It also does
where the unit of that name is renamed in the same load: what waited there is
then read by the new file, and the renamed one starts as a new unit. A rename
in a load of its own, the new file in the next, gives each its own.

A source, or a rule with state, has a **place**: the name of the file it was
made for. A place never changes, and what is kept is under it. One record says
which text ran under which name at which place: the key `places` of
`<stream>_OFFSETS`.

1. A file whose text was running goes on where it ran, whatever its name is now.
2. An edited file goes on where its name was running.
3. A file that comes back goes on where its text ran last, or else where its
   name was. The record keeps two former texts of each name, a thousand in all.
4. Otherwise the source gets a place of its own: the name of its file, with a
   number where that place is another's or reads as another's: a lease writes
   `:`, `.`, `-` and `_` alike, so no new place differs from another by these
   alone.
5. One place has one source or rule.
6. Two sources that run on one instance do not come to share a turn by a
   rename: the sources that take a lease, and the MQTT sources and sinks, whose
   names there fold these. One does not go on under another name from a place
   that reads like one that the load gives already to another of them, or like
   one that another of them keeps under its own name (the place it would take
   first). None takes a place under its own name that reads like one given under
   another name. Those that keep their names keep their places, so two that ran
   before the first record go on sharing a turn: the log says so. A rule with
   state and `kafka-in` keep what they keep under the whole name.

A file of comments alone keeps the place of its name, and no other file is
taken for it.

A rule's text is its file without comment lines and blank lines, and its
snapshots say a digest of it: a comment added keeps the state. A snapshot
taken before snapshots said it is told by the digest of the whole file. A
rule whose text and name change at once is new, as an edited rule starts
without its state. Its log, its metrics, its traces and the unit of its dead
letters stay under the name of its file. After a kill, a renamed rule raises
again what it raised since its last snapshot, under the same ids. One whose
file takes the name of a removed rule without state goes on after what that
one read of the same subjects, without what it held, and the log says it.
