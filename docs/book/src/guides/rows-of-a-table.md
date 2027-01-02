# Rows of a table into messages

A [connector](../concepts/connectors.md) that declares `driver "sql-poll"`
takes rows out of a PostgreSQL table and makes a message of each one. It needs
no flow: the statement is written in its manifest, and what it returns is
published. The other way is [messages into a
database](messages-to-a-database.md).

## A table of messages to send

The application writes a message in a table, in the same transaction as its own
rows, and the connector takes it out. The examples run on this database. On an
empty one, run these statements with an account that may create tables and
roles:

```sql
create table orders (id text primary key, customer text not null, total numeric(10,2) not null);
create table outbox (id bigserial primary key, kind text not null, body jsonb not null);

create role order_feed login password 'change-me';
grant select, update, delete on outbox to order_feed;

create table invoices (id text primary key, total numeric(10,2) not null, issued_at timestamptz not null, sent_at timestamptz);
grant select, update on invoices to order_feed;
```

Put the role's password in the secret store as `store/password`. From the
environment, that is `VEJAS_SECRET_STORE_PASSWORD=change-me`.

The connector is a file in `connectors/`:

```
# connector: orders-outbox
driver "sql-poll"
URL = "postgres://db.example:5432/store"
USERNAME = "order_feed"
PASSWORD = secret("store/password")
SQL = "with taken as (
  delete from outbox where id in (select id from outbox order by id limit 100 for update skip locked)
  returning id, kind, body)
select id, kind, body from taken order by id"
SUBJECT = "vx.shop.orders"
INTERVAL_SECS = 1
```

The manifest leaves `TLS` out: it is on. For a database on your machine that has
no TLS, write its address and add the line `TLS = false`.

The application writes an order and its message in one transaction, so the
message exists if and only if the order does:

```sql
begin;
insert into orders values ('A-1', 'Ada Martin', 40);
insert into outbox (kind, body) values ('order.placed', '{"id": "A-1", "total": 40}');
commit;
```

The message is on the bus, and the row has left the table:

```bash
nats stream get VEJAS --last-for vx.shop.orders --json | jq -r '.data | @base64d'
```

```text
{"body":{"id":"A-1","total":40},"id":1,"kind":"order.placed"}
```

## Without touching the application

A trigger can fill the same table:

```sql
create function order_to_outbox() returns trigger language plpgsql as $$
begin
  insert into outbox (kind, body) values ('order.' || lower(tg_op), to_jsonb(new));
  return null;
end $$;

create trigger order_to_outbox after insert or update on orders
  for each row execute function order_to_outbox();

insert into orders values ('A-2', 'Bob Leroy', 12.5);
```

```bash
nats stream get VEJAS --last-for vx.shop.orders --json | jq -r '.data | @base64d'
```

```text
{"body":{"customer":"Bob Leroy","id":"A-2","total":12.5},"id":2,"kind":"order.insert"}
```

The trigger runs with the rights of whoever writes the order: that role needs
`insert` on `outbox`, and `usage` on the sequence `outbox_id_seq`.

## A mark in place of a table

When a row is to be sent once, a column that says that it was sent is enough.
The table `invoices` has one:

```
# connector: invoices-mark
driver "sql-poll"
URL = "postgres://db.example:5432/store"
USERNAME = "order_feed"
PASSWORD = secret("store/password")
SQL = "with marked as (
  update invoices set sent_at = now()
  where id in (select id from invoices where sent_at is null order by id limit 100 for update skip locked)
  returning id, total, issued_at)
select id, total, issued_at from marked order by id"
SUBJECT = "vx.shop.invoices"
INTERVAL_SECS = 1
KEY_FIELD = "id"
TIME_FIELD = "issued_at"
```

```sql
insert into invoices values ('F-1', 40, '2027-01-04T09:15:00Z');
```

```bash
nats stream get VEJAS --last-for vx.shop.invoices --json | jq -r '.data | @base64d'
```

```text
{"id":"F-1","issued_at":"2027-01-04T09:15:00.000Z","total":40}
```

To send a row again, take its mark away:

```sql
update invoices set sent_at = null where id = 'F-1';
```

```bash
nats stream subjects VEJAS vx.shop.invoices --json
```

```text
{
  "vx.shop.invoices": 2
}
```

It is then another message, with an id of its own. The rows that a take marks
stay locked while they are published, some milliseconds: on a table that others
write, they wait that long.

## What a message is

A message is the row as a JSON object, each column under its name, with the
[types that a service gives](databases.md#types). A `json` or `jsonb` column is
a document inside it.

`KEY_FIELD` names the column that gives the
[key](../concepts/connectors.md#what-a-message-carries-beside-its-body), and
`TIME_FIELD` the one that gives the time: a `timestamptz`, or milliseconds since
1970 (a `timestamp` has no zone and gives none). The invoice has both:

```bash
nats stream get VEJAS --last-for vx.shop.invoices --json | jq -r '.hdrs | @base64d' | grep -E '^Vejas-(Key|Time):' | sort
```

```text
Vejas-Key: F-1
Vejas-Time: 1799054100000
```

Rows are published in the order that the statement returns them. `delete …
returning` alone has none: hence the `order by` around it. A transaction that
commits late gives its rows to a later take, whatever their numbers, and they
are not missed.

## Once

One take is one transaction, committed once the bus has every row: no row is
taken without its message. A take may be undone after its rows were published,
by a cut connection or a killed runtime. They come again with the same ids,
which the bus (for its duplicate window), the
[`ONCE`](messages-to-a-database.md#each-message-once) of a sink and a flow that
does `remember envelope.id` know. A row that was changed meanwhile is another
message, and it comes after the former one.

What was sent of the former one may still be on its way. So the connector
offers the new state under the former ids of the row first. The bus stores one
message of an id: when the former one comes late, within the duplicate window,
it is dropped. Where the former one had come, the new state follows it under an
id of its own. After such a take, the rows that were changed may come before the
others.

**Return the primary key of the table, as it is**, as the two statements above
do with `id`. A row can be changed after such a take, published as it is then,
and changed back. By its key, the connector knows that this is another message.
Without the whole key (an expression in its place, a view, a table that has
none), the row keeps the id of its first message until a take finds nothing
more, or for two minutes, and the bus can drop its last state as a copy. A
former state that was still on its way can also come after the last one: compare
the time in the upsert, as
[Messages into a database](messages-to-a-database.md) does.

A row can come twice, under two ids, in these cases:

- the database's server crashes, or its machine stops, while a take is published
  or committed; or a copy that had not received the commit takes over; or a
  backup is restored;
- after a take that was undone, somebody else holds the row locked until the
  takes find nothing more, or for two minutes;
- `SQL` was changed while rows of a take that was undone were still to come;
- a row was changed after a take that was undone, and the next take is undone
  too;
- `SQL` makes several rows of one key, as of the items of an array, after a take
  that was undone, and a former one of them can then also come last;
- more than 10,000 rows of such takes are still to come, or have changed since.
  The log says it, and a former state of such a row may then come last.

## When something is wrong

The log says it once, and `GET /topology` has it as the unit's `last_error`.

| What you see | What happens |
|---|---|
| `Postgres at db.example:5432: …` | the database is away: the rows wait in the table, and the next turn tries again |
| `the bus does not keep what the take is` | the bus is away or does not answer: nothing is taken, and the rows wait |
| `SQL gives rows and writes nothing` | a statement that only reads: refused, and nothing is published. Use `delete … returning` or a mark |
| `row 1 of the take … and a message of the bus takes …` | that row is too large. Its take stays undone, and nothing is taken before it is shorter, or out of the table |
| `SQL gives more than 1000 rows` | put a `limit` in the statement, or raise `ROWS_MAX` |
| `TIMEOUT_MS has passed before the first of its rows could be published` | the statement, or the bus, took the whole time of the take. Raise `TIMEOUT_MS`, lower the `limit`, or look for the index that the statement needs |
| `its rows are published, and not committed` | the take failed at its end, or the connection was lost there. The next one learns how it ended, and its rows come again under the same ids if it was undone |
| `another take of this unit has not ended on the database's server` | a session that was lost still holds its transaction. It ends within `TIMEOUT_MS`, and the unit goes on |

## How fast

The `limit` of the statement is how many rows leave in one transaction. A turn
takes one after the other until nothing is left, and `INTERVAL_SECS` counts only
between two turns.

On an 8-core machine, 20,000 rows of 200 bytes left at some 6,000 a second with
`limit 100`, and some 11,000 with `limit 1000`.

Use one unit for a table. Two that share it take different rows, but a row whose
take was undone by one may be taken by the other, under another id. To go
faster, put a larger `limit`.

## A database that may only be read

Ask for the table of messages and its trigger. If nobody can, a flow can look
for the recent rows at each tick of a timer and publish those that it has not
seen:

```sql
create table shipments (id text primary key, created_at timestamptz not null default now());
create role order_reader login password 'change-me';
grant select on shipments to order_reader;
```

```
# service: recent_shipments
driver "sql-rpc"
URL = "postgres://db.example:5432/store"
USERNAME = "order_reader"
PASSWORD = secret("store/password")
READS = true
SQL = "select id, created_at from shipments where created_at > now() - interval '10 minutes' order by created_at, id"
```

```
# connector: shipments_tick
driver "timer"
SUBJECT = "vx.shop.look"
INTERVAL_SECS = 1
```

```
# flow: new_shipments
source "vx.shop.look"

recent = invoke recent_shipments()
for row in recent.rows:
  if not seen(row.id):
    emit "vx.shop.shipments", row
    remember row.id for "1d"
  end
end
```

```sql
insert into shipments (id) values ('S-1');
```

```bash
nats stream get VEJAS --last-for vx.shop.shipments --json | jq -r '.data | @base64d | fromjson | .id'
```

```text
S-1
```

This is a second best. A row has the time at which its transaction began, so one
that commits ten minutes later is missed, as is what is written while the
runtime is away that long. More than 1,000 rows in ten minutes fail the call.

## The role

Give the connector a role of its own: `select, update, delete` on a table of
messages, `select, update` on a table with a mark. `for update` asks for
`update`. The connection, TLS and the secrets are as for [a
service](databases.md#the-account-and-the-connections), and the
[settings](../concepts/connectors.md#sql-poll) are with those of the other
drivers. `TIMEOUT_MS` (10 seconds) is the time of one take, publishing included.
The connector test describes the statement and does not run it.

## What to know

- Return the columns of the message, and not `*`: a column that is added to the
  table would be in the messages too, and a row that comes again would have
  another id. So it has with a column that gives another value at each try, such
  as `clock_timestamp()`.
- Two equal rows are two messages.
- An `update` with no `where` that leaves out what it marked gives the same rows
  again and again. Its turn ends soon after the first ones that come again, the
  log says so, and the next turn is after the interval. Such a statement may
  give some rows many times and others never, since PostgreSQL gives them as
  they lie: the `where` is what makes each row leave once.
- So give each row of an `update` something of its own among its columns, as
  its key: a row that is equal to one that its turn has given can end the turn
  like a row that comes again.
- PostgreSQL 13 or later.
- A `delete` on a foreign table is refused as a statement that writes nothing.
- With `synchronous_commit = off`, a server that crashes may give rows again.
- One instance of a cluster takes at a time.
