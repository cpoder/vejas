# A database from a flow

When each message of a subject is to become rows, no flow is needed: see
[messages into a database](messages-to-a-database.md).
When each row of a table is to become a message, no flow is needed either: see
[rows of a table into messages](rows-of-a-table.md).

A flow reads and writes a PostgreSQL database through a
[service](../concepts/composition.md) that declares `driver "sql-rpc"`. The
statement is written in the declaration, and the flow gives it its values:

- a value is bound by the server and is never pasted into the statement;
- one call is one transaction;
- the password stays in the [secret store](../concepts/secrets.md), and the
  flow never sees it.

## The shop

Every example on this page runs on this database. On an empty one, run these
statements with an account that may create tables and roles:

```sql
create table customers (
  id    int  primary key,
  name  text not null,
  email text not null unique
);

create table orders (
  id        text          primary key,
  customer  int           not null references customers,
  status    text          not null default 'new',
  total     numeric(10,2) not null,
  placed_at timestamptz   not null default now()
);

create table order_lines (
  order_id text          not null references orders,
  line     int           not null,
  sku      text          not null,
  quantity int           not null,
  price    numeric(10,2) not null,
  primary key (order_id, line)
);

insert into customers values
  (1, 'Ada Martin', 'ada@example.com'),
  (2, 'Bob Leroy', 'bob@example.com');

insert into orders values
  ('A-1', 1, 'paid', 40.00, '2026-12-28 09:15:00+00'),
  ('A-2', 1, 'new', 12.50, '2026-12-30 17:40:00+00');

create role vejas login password 'change-me';
grant select, insert on customers, orders, order_lines to vejas;
grant update (status) on orders to vejas;
```

Put the role's password in the secret store as `shop/password`. From the
environment, that is `VEJAS_SECRET_SHOP_PASSWORD=change-me`.

The declarations below name a server reached over the network,
`db.example`, and leave `TLS` out: it is on. To run them against a database on
your machine that has no TLS, write its address in `URL` and add the line
`TLS = false`.

## Reading

A service is a file in `services/`. This one holds the statement that gives a
customer's orders. `{customer}` is the value that a call gives:

```
# service: orders_of
driver "sql-rpc"
URL = "postgres://db.example:5432/shop"
USERNAME = "vejas"
PASSWORD = secret("shop/password")
READS = true
SQL = "select id, status, total, placed_at from orders where customer = {customer} order by placed_at desc limit 20"
```

A flow calls it by its name, here behind an
[API](expose-an-api.md#sync-a-flow-that-is-an-api):

```
# flow: customer_orders
api "GET /customers/{id}/orders"

o = invoke orders_of(customer: id)
respond 200, o
```

The service gives `rows`, one document for each row with the columns as its
fields, and `count`. As for any service, the answer also holds the arguments
that the call passed, here `customer`:

```text
GET /api/customers/1/orders
200 {"count":2,"customer":"1","rows":[{"id":"A-2","placed_at":"2026-12-30T17:40:00.000Z","status":"new","total":12.5},{"id":"A-1","placed_at":"2026-12-28T09:15:00.000Z","status":"paid","total":40}]}
```

For one row, the flow takes the first one and says what happens when there is
none:

```
# service: customer_by_id
driver "sql-rpc"
URL = "postgres://db.example:5432/shop"
USERNAME = "vejas"
PASSWORD = secret("shop/password")
READS = true
SQL = "select id, name, email from customers where id = {id}"
```

```
# flow: one_customer
api "GET /customers/{id}"

c = invoke customer_by_id(id: id)
if c.count == 0:
  respond 404, {error: "no such customer"}
else:
  respond 200, c.rows[0]
end
```

```text
GET /api/customers/2
200 {"email":"bob@example.com","id":2,"name":"Bob Leroy"}
GET /api/customers/9
404 {"error":"no such customer"}
```

## Values

`{name}` stands for a value, never for a piece of SQL. The server receives the
statement and the values apart, so a value cannot change what the statement
does. Write it without quotes, and build a pattern with `||`:

```
# service: find_customers
driver "sql-rpc"
URL = "postgres://db.example:5432/shop"
USERNAME = "vejas"
PASSWORD = secret("shop/password")
READS = true
SQL = "select id, name from customers where name ilike '%' || {q} || '%' order by id"
```

```
# flow: customers_search
api "GET /customers"

respond 200, invoke find_customers(q: request.query.q ?? "")
```

A quote in a value is only a character of the value:

```text
GET /api/customers?q=mar
200 {"count":1,"q":"mar","rows":[{"id":1,"name":"Ada Martin"}]}
GET /api/customers?q=%27%20or%20%271%27%3D%271
200 {"count":0,"q":"' or '1'='1","rows":[]}
```

The name of a table or of a column cannot be a value: `"{table}"` is refused,
and in `from {table}` the server answers a syntax error. Write one service for
each statement.

A value that the statement names has to be given by the call. With `{name?}`
the call may leave it out, and the statement then gets NULL. This one gives
every order, or those of one status:

```
# service: search_orders
driver "sql-rpc"
URL = "postgres://db.example:5432/shop"
USERNAME = "vejas"
PASSWORD = secret("shop/password")
READS = true
SQL = "select id, status from orders where ({status?}::text is null or status = {status?}) order by id"
```

```
# flow: orders_search
api "GET /orders"

respond 200, invoke search_orders(status: request.query.status)
```

```text
GET /api/orders
200 {"count":2,"rows":[{"id":"A-1","status":"paid"},{"id":"A-2","status":"new"}],"status":null}
GET /api/orders?status=paid
200 {"count":1,"rows":[{"id":"A-1","status":"paid"}],"status":"paid"}
```

A list is the value of an array, so `= any({ids})` takes as many as there are:

```
# service: orders_by_id
driver "sql-rpc"
URL = "postgres://db.example:5432/shop"
USERNAME = "vejas"
PASSWORD = secret("shop/password")
READS = true
SQL = "select id, total from orders where id = any({ids}) order by id"
```

```
# flow: orders_pick
api "POST /orders/pick"

respond 200, invoke orders_by_id(ids: ids)
```

```text
POST /api/orders/pick {"ids": ["A-1", "A-2", "A-7"]}
200 {"count":2,"ids":["A-1","A-2","A-7"],"rows":[{"id":"A-1","total":40},{"id":"A-2","total":12.5}]}
```

The arguments of a call are the names that the statement writes, and nothing
else. An argument that no statement names, one that has the name of a setting
(`URL`, `SQL`), and a missing one that has no `?` are refused before the
database is reached. `vejas-runtime vjs-check` says so without a run:
`invoke orders_of: the argument more appears nowhere in its SQL`. `{order.id}` and `{lines[0].sku}` go into a
document that the argument `order` or `lines` holds.

## Writing

`SQL` can be a list of statements. They run in order in one transaction: all of
them are done, or none. The answer is then `{results: […]}`, one `{rows, count}`
for each statement.

The lines of an order can go in one statement:
`jsonb_to_recordset({lines}::jsonb)` reads a list of documents as rows.

```
# service: place_order
driver "sql-rpc"
URL = "postgres://db.example:5432/shop"
USERNAME = "vejas"
PASSWORD = secret("shop/password")
SQL = [
  "insert into orders (id, customer, total) select {id}, {customer}, sum(quantity * price) from jsonb_to_recordset({lines}::jsonb) as l(quantity int, price numeric) on conflict (id) do nothing",
  "insert into order_lines (order_id, line, sku, quantity, price) select {id}, line, sku, quantity, price from jsonb_to_recordset({lines}::jsonb) as l(line int, sku text, quantity int, price numeric) on conflict (order_id, line) do nothing"
]
```

```
# flow: new_order
api "POST /orders"

r = invoke place_order(id: id, customer: customer, lines: lines)
respond 201, r
```

The second time, the same order changes nothing:

```text
POST /api/orders {"id": "A-3", "customer": 2, "lines": [{"line": 1, "sku": "cup", "quantity": 2, "price": 4.5}, {"line": 2, "sku": "pot", "quantity": 1, "price": 18}]}
201 {"customer":2,"id":"A-3","lines":[{"line":1,"price":4.5,"quantity":2,"sku":"cup"},{"line":2,"price":18,"quantity":1,"sku":"pot"}],"results":[{"count":1,"rows":[]},{"count":2,"rows":[]}]}
POST /api/orders {"id": "A-3", "customer": 2, "lines": [{"line": 1, "sku": "cup", "quantity": 2, "price": 4.5}, {"line": 2, "sku": "pot", "quantity": 1, "price": 18}]}
201 {"customer":2,"id":"A-3","lines":[{"line":1,"price":4.5,"quantity":2,"sku":"cup"},{"line":2,"price":18,"quantity":1,"sku":"pot"}],"results":[{"count":0,"rows":[]},{"count":0,"rows":[]}]}
```

The server describes all the statements of a list before the first one runs, so
a statement cannot use a table that another one of the list creates. The first
can say how the transaction is isolated, as in `"set transaction isolation level
serializable"`.

Write statements that can run twice, as here with `on conflict … do nothing`,
or an `update` that sets a value and adds nothing. A call can be made again
after it was done:

- a flow handles a message again when it was stopped between the commit and
  the acknowledgement of the message, or when a later step of the run failed;
- a connection can be lost after the transaction was sent. The answer is then
  lost, and the transaction may have been committed.

## Errors

A call that fails fails the run, unless the flow catches it. In a `catch`,
`e.code` is the code that PostgreSQL gave: 23505 says that a unique value is
already there.

```
# service: add_customer
driver "sql-rpc"
URL = "postgres://db.example:5432/shop"
USERNAME = "vejas"
PASSWORD = secret("shop/password")
SQL = "insert into customers (id, name, email) values ({id}, {name}, {email}) returning id, name"
```

```
# flow: new_customer
api "POST /customers"

try:
  r = invoke add_customer(id: id, name: name, email: email)
  respond 201, r.rows[0]
catch e:
  if e.code == "23505":
    respond 409, {error: "this customer is already there"}
  else:
    respond 422, {error: e.error}
  end
end
```

```text
POST /api/customers {"id": 3, "name": "Chloé Petit", "email": "chloe@example.com"}
201 {"id":3,"name":"Chloé Petit"}
POST /api/customers {"id": 4, "name": "Ada", "email": "ada@example.com"}
409 {"error":"this customer is already there"}
POST /api/customers {"id": 5, "name": "Dan", "email": null}
422 {"error":"add_customer: Postgres 23502: null value in column \"email\" of relation \"customers\" violates not-null constraint"}
```

The second customer has an email that is taken. The third has none, which is
another code. The text of an error has the code and the message of the server, and not its
detail, which holds values.

What is tried again goes by the code, and a service of `sql-rpc` takes the
settings of the [hold](../concepts/composition.md#while-a-system-is-down-the-hold):

| What happened | What the runtime does |
|---|---|
| the system is down: no connection or a lost one, a server that stops or has no room (08, 53, 57P01 to 57P04, HV00N), and whatever it refuses before it has the values: a login (28, 3D000), a statement that it cannot read | tried again: a flow on the bus holds its message until the call goes through |
| the database is not as the statement wants it: a name that is not there or that the role may not touch (42, 3F000), something not supported (0A) or not in this transaction (25001, 25006, 2D000), a table that is not ready (55000, unless a `raise` in the database gives it), a sequence at its end (2200H), a server that has no transaction number left (54000), damaged data (XX001, XX002) | tried again in the same way |
| a conflict with another transaction or a time limit (40001, 40P01, 55P03, 57014, 57P05, 25P03, 25P04), and the time of the call that ran out | tried again in the same way |
| every other code, such as a value that cannot be read (22) or a constraint (23), and `raise exception` | no later try changes it: `catch` takes it at once, or the message is a dead letter |

In an `api` flow nothing is tried again: the caller gets 502, or 504 after a
timeout.

A call takes at most `TIMEOUT_MS`, 10 seconds unless set. The server has a limit
of its own, a fifth of that time before the end and one second at most: it ends
the statement itself, and its word comes back in time.

A statement that gives more than `ROWS_MAX` rows (1,000 unless set) is
refused, and so is an answer of more than 8 MiB. Nothing is cut in silence, and
a call that is refused for one of these wrote nothing.

```
# service: mark_late
driver "sql-rpc"
URL = "postgres://db.example:5432/shop"
USERNAME = "vejas"
PASSWORD = secret("shop/password")
ROWS_MAX = 2
SQL = "update orders set status = 'late' where status = 'new' or status = 'paid' returning id"
```

```
# service: slow_count
driver "sql-rpc"
URL = "postgres://db.example:5432/shop"
USERNAME = "vejas"
PASSWORD = secret("shop/password")
TIMEOUT_MS = 500
SQL = "select count(*) from orders, pg_sleep(2)"
```

```
# flow: late_orders
api "POST /orders/late"

respond 200, invoke mark_late()
```

```
# flow: count_slowly
api "GET /slow"

respond 200, invoke slow_count()
```

`mark_late` would change three orders where two rows are the most, so the call
is refused and every order is as it was. `slow_count` is ended by the server:

```text
POST /api/orders/late
502 {"error":"mark_late: more than 2 rows: add a limit to the statement, or raise ROWS_MAX"}
GET /api/slow
504 {"error":"slow_count: timeout after 500 ms: Postgres 57014: canceling statement due to statement timeout"}
GET /api/orders
200 {"count":3,"rows":[{"id":"A-1","status":"paid"},{"id":"A-2","status":"new"},{"id":"A-3","status":"new"}],"status":null}
```

## Types

A value goes to the server as a text, and the server reads it as the type that
the statement wants there. A row comes back by the type of each column:

| PostgreSQL | The flow reads | The flow gives |
|---|---|---|
| `boolean` | `true`, `false` | `true`, `false` |
| `smallint`, `integer`, `bigint` | a number | a whole number, or its text |
| `numeric` | a number when a number holds it exactly, else its text | a number, or its text |
| `real`, `double precision` | a number; `"NaN"`, `"Infinity"` and `"-Infinity"` as texts | a number, or its text |
| `json`, `jsonb` | the value | any value |
| `timestamptz` | an instant, `2026-12-28T09:15:00.000Z` | the same text, or one with another offset |
| `timestamp` | `2026-12-28T09:15:00.000`, with no zone | the same, with no offset but UTC |
| `date` | `2026-12-28` | the same text |
| `time` | `09:15:00` | the same text |
| `bytea` | the base64 of its bytes | a base64 |
| an array | a list: of these, or of texts for another type | a list |
| every other type, and `infinity` or a date before Christ | the text that PostgreSQL writes | the text that PostgreSQL reads |

`null` is NULL both ways. A domain is read and given as the type that it is over.

```
# service: as_types
driver "sql-rpc"
URL = "postgres://db.example:5432/shop"
USERNAME = "vejas"
PASSWORD = secret("shop/password")
READS = true
SQL = "select 9007199254740993::bigint as big, 12.50::numeric as price, 12345678901234567.89::numeric as long, 'NaN'::numeric as nan, '2026-12-28 10:15:00+01'::timestamptz as at, '2026-12-28 10:15'::timestamp as local, '2026-12-28'::date as day, '\\x00ff'::bytea as bytes, '{1,2,null}'::int[] as list, '{\"a\": 1}'::jsonb as doc, '1 day 02:00'::interval as wait"
```

```
# flow: types
api "GET /types"

respond 200, (invoke as_types()).rows[0]
```

```text
GET /api/types
200 {"at":"2026-12-28T09:15:00.000Z","big":9007199254740993,"bytes":"AP8=","day":"2026-12-28","doc":{"a":1},"list":[1,2,null],"local":"2026-12-28T10:15:00.000","long":"12345678901234567.89","nan":"NaN","price":12.5,"wait":"1 day 02:00:00"}
```

A document goes only where the statement takes `json` or `jsonb`. A number of a
document that a flow cannot hold exactly comes as its text, and goes back as a
text. A document that has a key twice comes whole as its text.

PostgreSQL drops without a word what a type has no place for: the hour of an
instant that a `date` takes, its day for a `time`, its offset for a `timestamp`
or a `time`. The runtime refuses such a value and says what to write. To store
the day that an instant is in Paris, the statement says so:
`({at}::timestamptz at time zone 'Europe/Paris')::date`. An instant needs its
offset: where a system sends a local time, the statement names the zone,
`{at}::timestamp at time zone 'Europe/Paris'`. A number is refused for these
types: `to_timestamp({at})` takes the seconds since 1970.

A day or a time is given as the table writes it, with or without the `T`, the
seconds and a fraction, or without the separators (`20261228T101500Z`).
PostgreSQL reads many other texts, some by a guess (`01/02/03` is a day of
February 2001), so they are refused here. `{day}::text::date` leaves the reading
to the server, and `to_date({day}, 'DD/MM/YYYY')` says the order.

A column that holds fewer digits than it is given rounds, as PostgreSQL does:
12.345 in a `numeric(10,2)` is stored as 12.35. What a statement takes out of a
document (`jsonb_to_recordset`) is read by PostgreSQL alone, and nothing of this
is checked there. A session is in UTC: `current_date` is the day in UTC.

## The account and the connections

Give the runtime a role of its own, with the rights that its statements need
and no more, as the `grant` lines above do. A flow reaches the database only by the
statements of the declarations, and the server refuses what the role may not do.

`READS = true` makes the transaction read only: the server refuses a write, and
a [tool that only reads](../concepts/agents-mcp.md#tools-that-only-read) may
call the service. A read only transaction does not stop a function that acts
somewhere else, such as `pg_notify`, a lock of the session
(`pg_advisory_lock`) or a call to another server. Do not write `READS = true`
on a statement that calls one.

A service that only reads can also [keep its answers for a
while](../concepts/composition.md#an-answer-that-is-kept) (`CACHE_SECS`).

An instance opens at most `CONNECTIONS_MAX` connections for each service (4
unless set). Calls past that wait, inside their time limit. An idle connection
is closed after 60 seconds, or as soon as its server says that it has no room
for another.

The server has to hold them all: for each instance, one connection for a service
called now and then, up to `CONNECTIONS_MAX` for a busy one. PostgreSQL takes
100 in all unless told otherwise. A pooler brings the number down.

A transaction whose runtime disappears before the commit, with its machine or
its network, is ended by the server once the time limit of the call has passed
again: it keeps no row locked.

When the role gets another password, change the secret too. While the server
refuses the login, a flow on the bus holds its message, and goes on once it has
read the new secret. The connections opened with the former password close
within a minute.

When a table changes while the runtime runs, each call still writes a value as
the type that its column has then: before the commit, what the statement takes
and gives is compared with what the server described.

A call leaves nothing in its session, unless a function that it calls does: a
setting, a temporary table, a lock of the session. So a pooler in transaction
mode between the runtime and the server, such as PgBouncer, changes nothing for a
service.

TLS is on unless the declaration says `TLS = false`, which sends everything in
clear: keep it for a server on the same machine or a private network. The
server's certificate is checked against the host of `URL`. `CA`, `CLIENT_CERT`
and `CLIENT_KEY` are [those of the other
drivers](../concepts/connectors.md#a-connectors-own-authority-and-certificate).
The role's password has to be stored as `scram-sha-256`, the default of
PostgreSQL; a server that asks for `md5` is refused.

## Trying a declaration

The connector test connects and asks the server to describe the statements. It
runs none of them, and says what each value and column is. It is
`POST /connectors/test`, and `vejas_test_connector` for an agent:

```text
POST /connectors/test {"file": "services/orders_of.vjs"}
200 {"detail":"PostgreSQL 17.11, as vejas on shop, without TLS; takes customer (int4); gives id (text), status (text), total (numeric), placed_at (timestamptz)","ok":true}
POST /connectors/test {"file": "services/place_order.vjs"}
200 {"detail":"PostgreSQL 17.11, as vejas on shop, without TLS; takes id (text), customer (int4), lines (jsonb); statement 1 gives no rows; statement 2 gives no rows","ok":true}
```

A table or a column that does not exist is said here, before a flow meets it.

## What it does not do

- Another database than PostgreSQL.
- `copy`: write `insert … select from jsonb_to_recordset(…)`.
- `listen`, and anything else that would last on the connection after the call
  (`set` without `local`).
- A transaction over several calls: put the statements in one list.
- A cursor: ask for the rows with `limit`.
