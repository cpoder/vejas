# 0058 — Messages are written in a database by a sink

- Status: Proposed
- Date: 2027-01-01

## Context

Much of what arrives on a subject has to become rows. A flow can call a
service of `sql-rpc` (ADR-0055) for each message, which is one transaction and
one commit a message, and a flow that says nothing more than the statement.

## Decision

**A connector of `driver "sql-out"` writes each message of a subject by the
statements of its manifest. It uses the client, the statements, the values and
the limits of ADR-0055, and the holds and dead letters of ADR-0040.**

1. **One message, all its statements or none.** `{name}` is a value of the
   message, `{@body}` the message as it came, `{@id}`, `{@key}`, `{@time}` and
   `{@subject}` what came with it. Rows that a statement gives are read and
   dropped.

2. **The messages in hand go in one transaction**, in the order of the stream,
   64 at most and 1 MiB of payload, and are acknowledged after its commit. The
   reason is the price of a commit. With `pgbench` on one connection, a server
   in a container on the development machine made 160 to 260 commits a second
   with one message each, and took 4,800 messages a second with 64 to a commit.
   There is no setting. A list that sets the isolation level, sets something
   for the transaction, makes a table or calls a function by a statement that
   writes nothing itself (`select`, `call`, `do`) has one message in each.

3. **A transaction that fails is undone whole.** When the server says which
   message it refused, those before it are written without it, and it is then
   the first. Else the first is written alone. So each failure is told of its
   message. A transaction that its time ends makes the next ones smaller.

4. **What a code means for a message** follows ADR-0040, point 7. What no
   later try changes (a constraint, a value that cannot be read) is a dead
   letter at once. What is wrong with the database for every message (no
   connection, a refused login, a missing table or right, a full disk) holds
   the connector, and so does whatever the server refuses before it has the
   values. A conflict, a lock, a time limit and a commit that is not answered
   are tried again, and the message behind says whose fault it was.

5. **`ONCE` is a table of the user's database.** The name of the message is
   inserted in the message's own transaction: the name and the rows are
   committed together or not at all. No record on the bus can say that, since
   the bus and the database do not commit together. The name is the emit's id
   (ADR-0043) and when its stream was made, or the message's place on the bus
   and when it came. A message whose name is there is settled as sent. With
   `ONCE`, no message becomes a dead letter before its table was asked whether
   it is written, and while it cannot be asked the connector holds. The user
   makes the table, gives the role `select` and `insert` on it, and removes its
   old rows.

6. **At its start** it connects, has each statement described and tries the
   table of `ONCE`. What is missing is the connector's error, before a message
   is taken.

## Consequences

- Delivery is at least once. A statement that only adds a row needs `ONCE`.
- The order holds within one life of one instance. After a crash, what was in
  hand comes again behind newer messages (ADR-0040, point 9), as a replayed
  dead letter does, and several instances write side by side. A statement that
  keeps the newest state compares a time of the message.
- `now()` is the same for the messages of one transaction, and equal
  notifications are sent once.
- A connector that is renamed takes another name in the table of `ONCE`.

## Not in it

Statements that depend on the message (one connector has one list; another
shape is another subject, or a flow), the headers of a message, a setting for
the size of a transaction, a table made by the connector, `copy`, another
database than PostgreSQL.

## Alternatives considered

- **A flow that calls a service of `sql-rpc`.** It writes one message in each
  transaction, and stays the way when the logic depends on the message.
- **The names of `ONCE` kept on the bus.** A process that stops between the
  commit of the database and the write on the bus would leave a message written
  and not named.
