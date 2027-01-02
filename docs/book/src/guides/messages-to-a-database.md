# Messages into a database

A [connector](../concepts/connectors.md) that declares `driver "sql-out"`
writes each message of a subject in a PostgreSQL database. It needs no flow:
the statement is written in its manifest, and the message gives it its values.
To read the database, or to write from a flow, see [a database from a
flow](databases.md).

## A row for each message

Every example on this page runs on this database. On an empty one, run these
statements with an account that may create tables and roles:

```sql
create table customers (id int primary key, name text not null);

create table orders (
  id         text          primary key,
  customer   int           not null references customers,
  total      numeric(10,2) not null,
  changed_at timestamptz   not null
);

create table order_log (
  order_id text  not null,
  body     jsonb not null,
  message  text, key text, sent_at timestamptz,
  subject  text  not null
);

insert into customers values (1, 'Ada Martin');

create role orders_writer login password 'change-me';
grant select, insert, update on orders to orders_writer;
grant insert on order_log to orders_writer;
```

Put the role's password in the secret store as `sales/password`. From the
environment, that is `VEJAS_SECRET_SALES_PASSWORD=change-me`.

The connector is a file in `connectors/`:

```
# connector: orders-db
driver "sql-out"
SUBJECT = "vx.shop.orders"
URL = "postgres://db.example:5432/sales"
USERNAME = "orders_writer"
PASSWORD = secret("sales/password")
SQL = "insert into orders (id, customer, total, changed_at) values ({id}, {customer}, {total}, {changed_at}) on conflict (id) do update set total = excluded.total, changed_at = excluded.changed_at where orders.changed_at < excluded.changed_at"
```

The `URL` names a server reached over the network and leaves `TLS` out: it is
on. For a database on your machine that has no TLS, write its address and add
the line `TLS = false`.

Send it a message:

```bash
nats pub vx.shop.orders '{"id": "A-1", "customer": 1, "total": 40, "changed_at": "2027-01-04T09:15:00Z"}'
```

The row is there:

```sql
select * from orders;
```

```text
 id  | customer | total |       changed_at
-----+----------+-------+------------------------
 A-1 |        1 | 40.00 | 2027-01-04 09:15:00+00
(1 row)
```

The `where` at the end of the statement keeps the newest order: after a crash,
at the replay of a dead letter, or with several instances, an older message can
come after a newer one. The time compared is the message's own. For a message
that has none in its body, `{@time}` is the time that its source or the `emit`
of a flow gave it. A message published without one has no `{@time}`.

`{name}`, `{order.id}` and `{lines[0].sku}` are values of the message's JSON
document, bound by the server [as those of a service](databases.md#values). A
value that may be absent is written `{name?}`. When the connector starts, the
server describes each statement and none is run: a table or a column that is
not there is the connector's error, and no message is taken.

## Several statements

`SQL` can be a list. The statements of one message are all done, or none.
Besides the values of the document, a statement may name `{@body}`, the message
as it came (for a `json`, `jsonb`, `text`, `varchar` or `bytea`), `{@id}`,
`{@key}`, `{@time}` and `{@subject}`, the subject it came on.

This one writes the order and keeps each message in a log:

```
# connector: orders-db
driver "sql-out"
SUBJECT = "vx.shop.orders"
URL = "postgres://db.example:5432/sales"
USERNAME = "orders_writer"
PASSWORD = secret("sales/password")
SQL = [
  "insert into orders (id, customer, total, changed_at) values ({id}, {customer}, {total}, {changed_at}) on conflict (id) do update set total = excluded.total, changed_at = excluded.changed_at where orders.changed_at < excluded.changed_at",
  "insert into order_log (order_id, body, message, key, sent_at, subject) values ({id}, {@body}, {@id?}, {@key?}, {@time?}, {@subject})"
]
```

```bash
nats pub vx.shop.orders '{"id": "A-2", "customer": 1, "total": 12.5, "changed_at": "2027-01-04T10:00:00Z"}'
```

```sql
select order_id, body->>'total' as total, message, key, sent_at, subject from order_log;
```

```text
 order_id | total | message | key | sent_at |    subject
----------+-------+---------+-----+---------+----------------
 A-2      | 12.5  |         |     |         | vx.shop.orders
(1 row)
```

A statement that gives rows (`returning`, or a `select` of a function) runs to
its end, and the rows are not kept. A statement that sets the isolation level
of the transaction, such as `set transaction isolation level serializable`,
comes first in the list.

## Each message once

Delivery is at least once. A message is acknowledged after its transaction is
committed, so one whose commit is not answered, or whose runtime stops before
the acknowledgement, is written again. Without `ONCE`, a message whose commit
is not answered is written once more at each try, as each try is a transaction
of its own: a server that keeps commits waiting, as for a standby that is away,
may commit all of them later. The upsert of `orders` can run more than once. A
statement that only adds a row cannot: a payment, or a line of `order_log`.

`ONCE` names a table that keeps the name of each message that is written. Make
it, and let the role add to it:

```sql
create table vejas_done (
  unit    text,
  message text,
  at      timestamptz not null default now(),
  primary key (unit, message)
);

grant select, insert on vejas_done to orders_writer;
```

Then add this line to the connector:

```
ONCE = "vejas_done"
```

```bash
nats pub vx.shop.orders '{"id": "A-3", "customer": 1, "total": 7, "changed_at": "2027-01-04T11:00:00Z"}'
```

```sql
select unit, count(*) from vejas_done group by unit;
```

```text
   unit    | count
-----------+-------
 orders-db |     1
(1 row)
```

The name is written in the same transaction as the statements. A message whose
name is there is not written again, and its trace says `already written
(vejas_done)`. The name is the id of the message, or else its place on the bus.
Two messages with one id are one message.

Nobody removes the old rows of `vejas_done`. Keep them longer than the longest
time that the bus may be away, or brought back from a copy. This removes those
older than seven days, every hour, with a timer, a
[service](databases.md#writing) and a flow:

```sql
grant delete on vejas_done to orders_writer;
```

```
# connector: forget_tick
driver "timer"
SUBJECT = "vx.shop.forget"
INTERVAL_SECS = 3600
```

```
# service: forget_written
driver "sql-rpc"
URL = "postgres://db.example:5432/sales"
USERNAME = "orders_writer"
PASSWORD = secret("sales/password")
SQL = "delete from vejas_done where unit = 'orders-db' and at < now() - interval '7 days'"
```

```
# flow: forget_written_messages
source "vx.shop.forget"

invoke forget_written()
```

## What the database refuses

| The refusal is about | Examples | What the connector does |
|---|---|---|
| this message | a key that is taken, a parent row that is missing, a value that its type refuses, a message that is no JSON document where a value of it is named | a [dead letter](dlq-replay.md) at once, with the code; the next messages go on |
| the database | it is away, the login is refused, a table or a right is missing, the disk is full | the connector holds: nothing is lost, and it goes on by itself |
| nobody can say | a commit that is not answered, a deadlock, a lock or a statement that takes too long | the message is tried again, and what becomes of the next one says whether the fault is this one's |

This order names a customer that is not there:

```bash
nats pub vx.shop.orders '{"id": "A-4", "customer": 2, "total": 30, "changed_at": "2027-01-04T12:00:00Z"}'
```

It is a dead letter, and nothing of it is in the tables:

```bash
curl -s http://localhost:8686/dlq | jq -r '.dead_letters[].last_error'
```

```text
statement 1: Postgres 23503: insert or update on table "orders" violates foreign key constraint "orders_customer_fkey"
```

Put right what was wrong, then send the letter again:

```sql
insert into customers values (2, 'Bob Leroy');
```

```bash
curl -s -X POST http://localhost:8686/dlq/replay -d '{"unit": "connector:orders-db"}'
```

```sql
select id, customer, total from orders where id = 'A-4';
```

```text
 id  | customer | total
-----+----------+-------
 A-4 |        2 | 30.00
(1 row)
```

A connector that holds is `held` in `GET /topology` and on its page of the
panel, with the last error. [The hold](../concepts/connectors.md#while-its-system-is-down-a-sink-holds)
says how to have it try now (`POST /hold/probe`) or let go of its first message
(`POST /hold/release`).

## How fast

Messages that wait are written together, in their order, in one transaction:
64 at most, and 1 MiB of messages. A message that finds nothing else waiting is
written alone. A statement can see it: `now()` is the same time for all of them
(`clock_timestamp()` is not), and equal notifications (`pg_notify`) are sent once.

A list in which a statement sets something for the transaction (`set_config`,
or a `set local` that does not come first) or makes a table writes each message
in a transaction of its own, which is slower. So does a list that sets the
isolation level. So does a list with a statement that calls, as
`select load_order(…)` or `call load_order(…)` does: the statement does not
show what the function does in the transaction. Such a statement starts with
`select`, `call`, `do`, `values` or `table`, or with `with` and has no
`insert`, `update`, `delete` or `merge`.

## The role and the connection

The [account and its connections](databases.md#the-account-and-the-connections)
are as for a service: a role of its own with the rights that its statements
need, and TLS unless the manifest says `TLS = false`. With `ONCE`, the role
needs `select` and `insert` on that table. An instance holds one connection,
closed after 60 seconds without a message.

The [settings](../concepts/connectors.md#sql-out) are listed with those of the
other drivers. `TIMEOUT_MS`, 10 seconds unless set, is the time of one
transaction; where a commit is not answered, a try can last twice that. [The
connector test](databases.md#trying-a-declaration) describes the statements and
runs none.

## What to know

- A statement that finds no row is no failure: the message is done, and its
  trace says `0 rows`. Where that has to be seen, the statement keeps it itself,
  in the same transaction. With a table `orders_missed (id text, total numeric)`
  that the role may insert into, this one changes an order, or keeps the message
  of an order that is not there:

  `with changed as (update orders set total = {total} where id = {id} returning id) insert into orders_missed (id, total) select {id}, {total} where not exists (select from changed)`

- The table of `ONCE` must not be `unlogged`: a crash of the server would empty
  it.
- A role with `synchronous_commit = off` may lose an answered commit in a crash.
- A row that a policy of row security refuses holds the connector.
- What a function that an `insert` or an `update` calls sets or makes for the
  transaction (`set_config`, a temporary table `on commit drop`) is seen by the
  messages written after it in the same transaction.
- `ONCE` keeps the name of the connector. After a rename, a message written and
  not yet acknowledged is written again.
- The id of a flow's `emit` is made from the place of the message that the flow
  read. If the stream that your flows read is deleted and made again, the places
  begin at 1 again: delete the connector's rows from the table of `ONCE`.
- With `ONCE`, no message becomes a dead letter before the table was asked
  whether it is written: while it cannot be asked, the connector holds. So a
  message that makes the whole server stop each time is for a person to release.
