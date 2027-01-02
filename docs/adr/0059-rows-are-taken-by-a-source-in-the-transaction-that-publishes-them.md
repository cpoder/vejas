# 0059 — Rows are taken by a source in the transaction that publishes them

- Status: Proposed
- Date: 2027-01-02

## Context

An application that writes in PostgreSQL has rows that have to become messages.
A source that keeps a place in the table (`updated_at > the last one seen`)
misses rows in silence: a transaction gives its rows the time of its beginning,
and they are seen once it commits, so rows with an earlier time appear after
later ones were read.

## Decision

**A connector of `driver "sql-poll"` runs one statement that takes rows out of
their table and returns them, publishes a message for each, and commits once
the bus has every one. It uses the client, the statements, the types and the
limits of ADR-0055. There is no cursor.**

1. **The statement takes the rows** (`delete … returning`, or `update … set` a
   mark `… returning`), and the database is the only place that says what is
   left to send. A statement that returns rows and writes nothing is refused.

2. **The bus has them before the commit.** Any failure on the way undoes the
   transaction. What the server has said since is read before the commit is sent:
   a session that it ended meanwhile is a take that was undone, for certain. A
   turn is one take after the other until one gives no row, then
   `INTERVAL_SECS`.

3. **The take is written on the bus before anything of it is published**: its
   mark, the number of its transaction, and for each row a digest, the id of
   its message and a digest of its key, over the revision that was read. A row
   whose take was undone comes again under the id that it had. Any other row gets
   an id made from the take's mark, the row and its rank among equal rows. The
   key of the row cannot be that id: a row that is marked to be sent again keeps
   its key, and the bus, a sink with `ONCE` or a flow with `remember` would drop
   it as a copy. The contents alone cannot either, for the same reason.

   **An id is kept for a row that is as it was.** Once the row comes with
   another content, its first id is let go: changed back later, it is another
   message, which the bus would drop under that id. What tells the row is the
   primary key of its table. The server says which table and column each column
   of an answer comes from, and the connector asks for the keys of these tables.
   Where the statement does not return the whole of a key, an id is kept until a
   take finds nothing, and for two minutes at most once takes go through again.

   **The next state of a row is offered under its former ids first.** A message
   that was sent in a take that was undone may still be on its way, and reach the
   bus after a later state of its row. The id of a state that is over is kept as
   a former one of its key, for as long as what is owed. A take offers a row
   under them, the oldest first, and under its own id once the bus has answered
   that it holds each of them: where it stored the row, the former message is
   dropped when it comes. A row that was published under a former id has not
   answered for its own one, so a committed take leaves, for a key that had
   former ids, the own ids of its rows.

4. **One take of a unit at a time, by a lock that the server holds**
   (`pg_advisory_xact_lock`, until the end of the transaction, whatever becomes
   of the session). So the former take has ended when the next one begins, and
   how is known: heard, or asked of the server (`pg_xact_status`). The
   transaction is `read committed`, so that what is asked after the wait sees
   what ended during it. A server that crashed can have forgotten a transaction
   and given its number to another one: what it says then may be wrong.

## Consequences

- Delivery is at least once, and no row is taken without its message. A row
  comes twice under two ids in four cases: the server loses a transaction, in a
  crash, a change of server or a restored backup; somebody else holds a row
  locked when the id of its undone take is let go; `SQL` is changed while rows
  are owed; more than 10,000 of them are owed. One more: a row that changed
  after an undone take comes twice when the take that publishes it is undone
  too.
- A row without the whole key of its table can have a former state come after
  its last one.
- A statement that makes several rows of one key (the items of an array) can,
  after such a take, give one of them twice, or a former one last.
- The rows that have former ids leave before the others of their take, and each
  round of them waits for the answer of the bus.
- Without the key of its table, a row that is changed and changed back after a
  take that was undone can have its last state dropped as a copy.
- The rows are locked while they are published.
- A row that is larger than a message stays, and nothing of its take passes
  until it is changed.
- A column whose value changes at each try gives its row another id each time.
- PostgreSQL 13 or later.
- The release binary has some 180 kB more, of 29.9 MB.

## Not in it

Change data capture (logical replication), `LISTEN`, another database than
PostgreSQL, a source for a database that may only be read.

## Alternatives considered

- **A cursor on a column.** It loses the rows of a transaction that commits
  after a later one was read. A delay behind the present only moves the limit.
- **The list of the transactions in progress.** `pg_current_snapshot` shows
  only those that have written; `pg_locks` shows all of them, a long backup
  too, and the places already read would have to be kept while one runs.
- **A time limit in place of the lock** on how long a lost session may last.
  It cannot be known from outside when a server is frozen or a network cut.
- **Ending every id at the first take that is committed.** A `limit` leaves rows
  in the table that are still to come.
- **A small transaction of its own before the rows are published**, so that the
  server has their number on its disk whatever happens. It is one more write on
  that disk for each take, against a crash in the middle of one.
