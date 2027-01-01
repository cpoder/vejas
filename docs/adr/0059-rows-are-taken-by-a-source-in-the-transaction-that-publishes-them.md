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
   transaction. A turn is one take after the other until one gives no row, then
   `INTERVAL_SECS`.

3. **The take is written on the bus before anything of it is published**: its
   mark, the number of its transaction, and for each row a digest and the id of
   its message, over the revision that was read. A row whose take was undone
   comes again under the id that it had. Any other row gets an id made from the
   take's mark, the row and its rank among equal rows. The key of the row
   cannot be that id: a row that is marked to be sent again keeps its key, and
   the bus, a sink with `ONCE` or a flow with `remember` would drop it as a
   copy. The contents alone cannot either, for the same reason.

4. **One take of a unit at a time, by a lock that the server holds**
   (`pg_advisory_xact_lock`, until the end of the transaction, whatever becomes
   of the session). So how the former take ended is always known when the next
   one begins: heard, or asked of the server (`pg_xact_status`). The
   transaction is `read committed`, so that what is asked after the wait sees
   what ended during it.

## Consequences

- Delivery is at least once, and no row is taken without its message. A row
  comes twice under two ids in three cases: the server loses, in a crash or a
  change of server or a restored backup, the transaction of a commit; somebody
  else holds a row locked at the take that follows an undone one; `SQL` is
  changed while rows are owed.
- The rows are locked while they are published.
- A row that is larger than a message stays, and nothing of its take passes
  until it is changed.
- A column whose value changes at each try gives its row another id each time.
- PostgreSQL 13 or later.
- GitHub's release binary goes from 29,723,024 bytes to 29,806,808 (83,784
  more).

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
