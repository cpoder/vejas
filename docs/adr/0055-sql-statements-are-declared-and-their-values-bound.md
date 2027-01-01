# 0055 — SQL statements are declared, and their values are bound

- Status: Proposed
- Date: 2027-01-01

## Context

Much of what an integration flow reads and writes is in a database. A flow
calls a system that answers through a declared service (ADR-0032): the
declaration holds the address and the credentials, and the flow holds the
logic. A database has to fit the same door, and keep what a flow promises: a
message handled at least once, a system that is down holding its messages, a
tool that acts waiting for a person (ADR-0045).

SQL put together from the values of a message is the oldest way to have one of
them change what a statement does.

## Decision

**A statement is written in a declaration and read when the file is read. Its
values are bound by the server. One call is one transaction.**

### Built

1. **A driver for a service.** `driver "sql-rpc"` takes `URL`, `USERNAME`,
   `PASSWORD`, `TLS` (on unless said) and `SQL`, a statement or a list of
   statements. PostgreSQL only.

2. **Values.** `{name}` in a statement is an argument of the call. It is sent as
   a parameter of the statement, never as text of the SQL, and the server says
   which type it is. `{name?}` is NULL when the call does not give it. The
   arguments are the names of the statements and nothing else.

3. **One transaction.** The statements of a list are done together or not at
   all. `READS = true` makes the transaction read only, and the server refuses
   a write. The commit of a transaction that writes is sent by itself, once
   every answer has been read and judged: one more round trip, and a call that
   fails before it is known to have written nothing.

4. **Nothing cut or guessed in silence.** More rows than `ROWS_MAX` or an
   answer of more than 8 MiB is refused, and nothing is written. A value that a
   number of the flow cannot hold exactly stays the text that the server
   writes. A day or a time is given in the forms of ISO 8601, and refused in
   another: PostgreSQL would read `01/02/03` by a guess. What a `date`, a `time`
   or a `timestamp` would drop of a value is refused, and an instant without an
   offset too, each with the cast that says what is meant. A column's own cast
   stays the server's: `numeric(10,2)` rounds, and the guide says so.

   A statement is described once for each connection. Each call compares what
   the server says of it then with what the values were written for, before the
   commit, and describes it again where a table has changed. A domain is read
   as the type that it is over, and an array of any type as a list: the runtime
   asks the server's catalogue once for a type that it does not know.

5. **Errors by their code.** The code of PostgreSQL says whether the call is
   tried again. In a `catch`, `e.code` holds it. The text of an error holds the
   code and the message, and not the detail, which holds values.

6. **Our own small client.** It speaks version 3 of the protocol over the
   standard library's sockets and the TLS library that the runtime already
   has, and logs in with SCRAM-SHA-256. Every value travels as text. A password
   is prepared as the server prepares it (SASLprep), by a crate of Unicode
   tables that the runtime had already for its URLs.

### Refused, when the declaration is read

- Two statements in one text: a list says where each one ends.
- `{name}` between quotes, which the server would take for the text itself, and
  a parameter written by hand (`$1`).
- A statement that would open or end the transaction (`begin`, `commit`,
  `savepoint`, `prepare`, and the others), since a call is one transaction.
- What would stay on the connection for the calls that come after (`set`
  without `local`, `listen`, `discard`, `reset`).
- `copy`, which the client does not carry.

## Why not a builder of queries in the language

A builder would be a second language for what SQL says already. It would cover
joins, conflicts and the functions of a database little by little, and each one
missing would send the author back to text. A person who knows the database
reads and tries the statement as it is written. A declaration also keeps the
statements of a flow in files that a reviewer reads, and that a flow cannot
change at run time.

## Why our own client

The usual library of this protocol for Rust brings 26 crates that the runtime
does not have (counted on Linux on the day of this record), an asynchronous
runtime for each unit, and values in their binary forms: each type then needs
code that reads it. In text form every type has a text, and the server does the
conversions. The protocol is documented, and what a call needs of it is
short.

It adds 0.5 MB to the runtime: 28.9 MB before it, 29.4 MB with it.

## Consequences

- A statement is tried against the server before a flow uses it: the connector
  test describes it and runs nothing.
- A query whose columns or conditions depend on the message is not written:
  one service for each statement, and `{name?}` for a condition that may be
  absent.
- The client is ours to keep. Another way to log in than SCRAM-SHA-256 or a
  password over TLS needs code.
- A call is made at least once: a statement that writes has to stand being run
  twice.

## Not covered

- Another database than PostgreSQL.
- A transaction over several calls, and a cursor.
- `listen` and other ways for a database to tell a flow of a change.

## Alternatives considered

- **SQL as a text of the flow**, with the values bound. The statements would be
  spread over the flows, and no reviewer could read in one place what is run on
  a database.
- **A program run by the `exec` driver**, with a database client of its own. It
  works, and leaves to each user the binding of values, the transaction, the
  limits and what an error means.
