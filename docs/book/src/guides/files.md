# Files in a folder

Two [connectors](../concepts/connectors.md) work on a folder of the machine
that the runtime runs on, or of [a server that is reached by
SFTP](#on-an-sftp-server):

- `file-poll` takes the files that come into it, publishes each on a subject and
  puts it away;
- `file-out` writes a file for each message of a subject.

A flow reads and writes subjects, as with any other connector.

## Take the files that come

A partner drops CSV files of orders in `/data/in`. The connector takes them:

```
# connector: orders_in
driver "file-poll"
URL = "file:///data/in"
SUBJECT = "vx.orders.file"
PATTERN = "*.csv"
BODY = "text"
AFTER = "done"
```

A flow reads each file and sends one message for each order:

```
# flow: orders
source "vx.orders.file"

ORDER = {id: "string", amount: "number"}

for order in read_csv(event.body, ORDER):
  emit "vx.orders", order
end
```

Put a file
`orders-17.csv` in the folder:

```csv
id,amount
A-1,40
A-2,12.50
```

At its next turn the connector publishes the file, then moves it to
`/data/in/done/`. The flow sends the two orders:

```text
vx.orders.file {"name":"orders-17.csv","size":27,"modified":"2027-01-01T16:23:06.609Z","body":"id,amount\nA-1,40\nA-2,12.50\n"}
vx.orders {"amount":40,"id":"A-1"}
vx.orders {"amount":12.5,"id":"A-2"}
```

The message of a file has its `name`, without the folder, its `size` in bytes,
the time it was last written in `modified`, and its content in `body`.

### What `body` holds

`BODY` has to be said:

| `BODY` | `body` is |
|---|---|
| `"text"` | the text of the file. It is read as UTF-8, or as `CHARSET` says, with the names of [`decode()`](../reference/vejascript.md), as `CHARSET = "windows-1252"` |
| `"json"` | the JSON document that the file holds |
| `"base64"` | the base64 of the bytes, for any file |

### Which files, and how often

- `PATTERN` takes the names, with `*` for any characters and `?` for one. It is
  `*` unless set. A name that begins with a dot is taken only by a pattern that
  begins with a dot. The files are those of the folder itself: a pattern that is
  empty or holds a `/` is refused. Letters count: `*.csv` does not take
  `ORDERS.CSV`.
- A link, a pipe or a folder whose name the pattern takes is no file: it is left
  where it is, and a link is not followed. The folders of `AFTER` and `FAILED`
  are left aside. The log says such names when they appear or change, and the
  connector's test counts them:

  ```text
  2 names that PATTERN takes are not files, and are left: "a.pdf" (a link), "old" (a folder)
  ```
- `INTERVAL_SECS` is the time between two turns, 60 seconds unless set.
- The oldest file goes first, by the time it was last written.
- A file goes whole in one message, so the message has to fit on the bus: about
  1 MiB of message on a bus that has its default limit. A larger text can be
  [published in parts](#larger-than-a-message).

## Larger than a message

With `SPLIT`, the records of a file come as several messages, in order, and a
flow reads each part as it reads a small file. A record is a line, or more than
one where a field between quotes holds a line break.

```
# connector: stock_in
driver "file-poll"
URL = "file:///data/stock"
SUBJECT = "vx.stock.file"
BODY = "text"
SPLIT = 1000
HEADER = true
AFTER = "done"
```

```
# flow: stock
source "vx.stock.file"

ITEM = {id: "string", amount: "number"}

for item in read_csv(event.body, ITEM):
  emit "vx.stock.item", item
end

if event.last:
  emit "vx.stock.done", {name: event.name, parts: event.part}
end
```

Each message has three more fields: `part`, from 1 on, `last`, true in the last
one, and `first_record`, the number of its first record in the file, the header
not counted. `name`, `size` and `modified` are those of the file. A unit with
`SPLIT` says them for a small file too, which is one part.

| Setting | What it says |
|---|---|
| `SPLIT` | the most records in one message, 1 to 1,000,000. A part is closed sooner where one more record would not fit a message of the bus |
| `HEADER` | needed with `SPLIT`. `true`: the first record names the columns, and it stands at the head of each part |
| `QUOTES` | `true` unless set. `false`: no field is between quotes, and each line is a record, as for a log or one JSON document a line |
| `SEPARATOR` | `","` unless set. What stands between two fields, as the option of `read_csv`. It is asked to know where a field begins, so where a quote opens one, and is refused beside `QUOTES = false` |

`SPLIT` goes with `BODY = "text"`, with any encoding but the three of UTF-16.
An empty line is no record, as for `read_csv`.

- The file is read twice. The first reading cuts it whole and publishes nothing:
  a quote that is never closed, a byte that the encoding does not have or a
  record that no message can hold sends the file to `failed`, and no part of it
  is on the bus.
- Then the parts are published one after the other. A large file is held in
  memory by pieces of 4 MiB, not as a whole.
- The log has one line when a file is cut in more than one part, and one when
  its last part is stored:

```text
"stock.csv" is cut in 3 parts: 3000010 bytes
"stock.csv": its last part, 3, is stored
```

After a stop of the runtime or of the bus, the file is read again and goes on
after the last part that the bus has. A part that was published twice has the
same id both times. If the file is removed or written again before its last part
is published, the rest is not published, the parts that are on the bus stay
there, and the connector says it:

```text
"stock.csv" was published up to part 2, and the file is another one now: the rest of it is not published
```

A file that was removed is said to be `gone now`. After a stop the line says
`up to at least part 2`: the bus may have one part more than was written down.

A change of its rights or of its times alone, as a `chmod` or a backup tool
makes, is not another file: it is read again, and when it holds what it held
the parts go on after the last one.

The new file is then taken as any other. One case has no such line: the runtime
was killed as the bus stored the first part, and the file was removed or renamed
before it started again.

If `SPLIT` is taken out of the declaration in the middle of a file, the file is
taken again as a whole. If `SPLIT` changes, the parts that follow have the new
bounds, and if `SUBJECT` changes they go to the new one. If `HEADER`, `QUOTES`,
`SEPARATOR` or `CHARSET` changes, the parts are published again from the first.

`last` says that the file has no more parts, not that the flow is done with the
others: a part that fails is delivered again after those behind it. A part that
the bus refuses for good sends the file to `failed`, and the line says how many
parts are on the bus.

`file-out` writes one file for each message. A part of a file that `SPLIT` cut is
no file: its message is a [dead letter](dlq-replay.md), and only a file in one
part is written. A flow that writes each part emits `{name, body}` with a name
of its own.

```text
this is part 2 of a file that SPLIT cut, and a file with this name would hold that part alone: a flow that writes each part emits {name, body} with a name of its own
```

## When a file is whole

A file is in the folder while it is still being written. Say how the connector
knows that it is complete:

| The partner | Set | The file is taken |
|---|---|---|
| writes the file elsewhere on the same file system, or under a name that `PATTERN` does not take, then renames it | `SETTLE_SECS = 0` | as soon as it is seen |
| writes a second file when the first is done, as `a.pdf.done` for `a.pdf` | `READY = "{name}.done"` | once the second file is there; that one is removed with it |
| says nothing | nothing, or `SETTLE_SECS` | once its size and its time have not changed for `SETTLE_SECS`, 10 seconds unless set |

Take one of the first two when the partner can do it. With the third, a writer
that stops for longer than `SETTLE_SECS` in the middle of a file has its half
file taken: give it more than the longest pause.

The second file speaks for whatever has the name of the first. A partner that
writes `a.pdf` again before the first one was taken removes `a.pdf.done` first,
so that no half file is taken. `READY` and `SETTLE_SECS` do not go together: a
connector that sets both is refused.

A file can stay in the folder because its second file never comes, or because it
changes each time it is looked at. Once it has waited for ten minutes and for
three turns, `file-poll` says so in the log and as a failure of the connector,
once as long as the file waits without a break:

```text
"a.pdf" has waited for 10 minutes: its ready file "a.pdf.done" is not there
```

Files that reach this in the same turn share one line for each reason, which
names two of them. A restart begins the count anew.

With `READY`, a ready file whose file is not in the folder has such a line too,
by the same count, with the time the ready file was written. It covers the
partner who sends no file, and a file of theirs whose own name has the form of a
ready file, which is not taken:

```text
"to_ship.csv" is announced by "ready_to_ship.csv" since 2027-01-04T09:15:00Z, and is not there
```

With `CRON`, the turns of the calendar are the ones counted, and such a file
does not have a turn tried again.

With a second file, the connector for PDF documents reads:

```
# connector: scans_in
driver "file-poll"
URL = "file:///data/scans"
SUBJECT = "vx.scans.file"
PATTERN = "*.pdf"
BODY = "base64"
READY = "{name}.done"
AFTER = "delete"
```

## What becomes of a file

`AFTER` has to be said:

- `"done"`, or another name: the file is moved to the folder of that name inside
  the one that is read. The folder is made when it is missing. A file of the
  same name that is there already is kept, and the new one gets the time added:
  `orders-17.csv.1798820612181`.
- `"delete"`: the file is removed.

A file that cannot be published goes to the folder `failed`, or to the one that
`FAILED` names. It is said in the log and as a failure of the connector, with
the name and the reason:

```text
"latin.csv" goes to "failed": these bytes are no utf-8 from byte 13
"bad.json" goes to "failed": BODY is "json", and the file is no JSON: expected ident at line 1 column 2
"big.json" goes to "failed": more than a message of the bus takes: 1200002 bytes, 1048491 at most
```

Nothing takes it from there. Correct the file or the setting, and move the file
back.

A file that somebody puts back into the folder, from `done` or from `failed`,
is published as a new message. A file that the partner writes again under the
same name while the first one is being taken is left in the folder, and the next
turn takes it, also when it has the size and the time of the first.

## Once, and when twice

For each file the connector publishes the message, then writes down on the bus
that the file is taken, then puts the file away. A stop of the runtime or of the
bus loses nothing: at the next turn the connector ends what it had begun.

A power cut is no stop. What was put away in the last seconds before it can be
back in the folder and come again, under the same id, which the bus drops for
three minutes. A bus on the same machine loses what
[What the bus keeps](../concepts/bus.md#what-the-bus-keeps) says it loses, and
among it the message of a file that `AFTER = "delete"` has removed.

One stop makes a file published a second time: the one that comes after the
bus has the message and before it is written down. The second message has the
same id as the first, and the bus drops it while it remembers the id, three
minutes on the stream that the runtime makes, with the default ack wait. A
`chmod` or a `chown` made on a file that is published as one message, while the
runtime is stopped in the middle of its take, sends it again too, as a new
message.

In a cluster, an instance that was held longer than its lease, frozen for one,
may still be in its turn when another instance begins one. It leaves that turn
as soon as it sees the other at work: it logs `another instance takes the files
of this folder now: this one leaves the rest of its turn`. A file that it had
just published comes at most twice, under one id.

Where a second time matters, the flow remembers what it has done
([`seen`](../concepts/flows.md)):

```
# flow: orders
source "vx.orders.file"

ORDER = {id: "string", amount: "number"}
key = f"{event.name} {event.modified}"

if not seen(key):
  for order in read_csv(event.body, ORDER):
    emit "vx.orders", order
  end
  remember key for "7d"
end
```

This flow also ignores a file that is put back from `done` within seven days,
since it has the same name and the same time.

## Write a file

`file-out` writes the file that a message describes, with its `name` and its
`body`. This flow makes one message for each order:

```
# flow: order_slips
source "vx.orders"

emit "vx.slips", {name: f"order-{event.id}.json", body: event}
```

```
# connector: slips_out
driver "file-out"
URL = "file:///data/out"
SUBJECT = "vx.slips"
BODY = "json"
```

With the two orders above, `/data/out` then holds `order-A-1.json` and
`order-A-2.json`:

```json
{"amount":40,"id":"A-1"}
```

`BODY` and `CHARSET` say how `body` is written: a text, a JSON document, or the
bytes of a base64. A message of `file-poll` is a message that `file-out` writes,
so a copy of the files of one folder into another needs no flow: give both the
same `SUBJECT`, and `BODY = "base64"`, which copies the bytes as they are. With
`"text"` and `"json"`, the file that is written holds the text or the document
that was read: a byte order mark of UTF-8 is not written, and `utf-16` is written
little-endian, with its mark. `SPLIT` does not go with a copy, as
`file-out` writes no part of a file.

A file is written under a name that begins with `.vejas-`, then renamed. A
reader of the folder sees the whole file or none. Have it leave out the names
that begin with a dot. What a stop leaves under such a name is removed as later
files are written, once it is ten minutes old.

### A name that is there

`EXISTS = "replace"`, which is the default, writes over a file of that name.
With `EXISTS = "refuse"` a file that is there with the same content means that
the message is done, and with another content the message is a
[dead letter](dlq-replay.md):

```text
"note.txt" is there with another content, and EXISTS is "refuse"
```

Several messages with one name leave the file of the one that is written last,
which after a stop of the runtime may be an older one. A file that holds a state
needs a name of its own each time, or the date of the state in its name.

A file that is there and that the runtime may not read, to compare it, is a dead
letter too.

On a share that ignores the case of letters, two names that differ by it alone
are one file.

A name that the folder refuses is tried again, and is a dead letter once a later
message passes. So it is for the file of another user in a folder with the
sticky bit, as `/tmp`.

### A name that is refused

A name is one file of the folder. A message is a dead letter when its name is
empty, longer than 255 bytes, begins with a dot, or holds `/`, `\` or a control
character, and when `name` or `body` is missing or `body` is not what `BODY`
says:

```text
"../x.json" is no name of a file: it holds a / or a \
```

### While the folder takes nothing

A folder that is missing, full, read-only or refused is a system that is down:
the connector [holds its
messages](../concepts/composition.md#while-a-system-is-down-the-hold) and writes
them once the folder is back. On a folder of the machine, so does every error of
the system that does not speak of the file's name or size: a share that times
out or whose machine is down, a network that is down, too many open files. A
name that the file system refuses, a file that is too large for it and a folder
under the file's name are faults of the message.

```text
held while its system is down: "held.json" cannot be written: No such file or directory (os error 2)
```

After a stop between the rename and the acknowledgement of the message, the same
file is written again. A partner that takes a file away as soon as it sees it
can then get it twice.

## The folder

- One unit reads a folder. Two units that read one folder may both publish a
  file.
- With several instances of the runtime, the folder is one that all of them
  mount. On a folder of each machine's own, `file-out` spreads its files over
  the machines, and `file-poll` looks at the one of the machine that has its
  turn.
- The user that the runtime runs as reads, writes and renames in it. Where it
  cannot rename a file, the file is published once and stays, and nothing else
  is taken until it can: `"r.csv" is published, and it cannot be put away:
  Permission denied (os error 13). The other files wait until it can`. Where it
  cannot write in `done` alone, the file waits under a hidden name: `"r.csv" is
  published, and it cannot be moved to "done": Permission denied (os error 13);
  it is ".vejas-….gone.r.csv" until then. The other files wait until it can`.
- In a folder with the sticky bit, as `/tmp`, a file of another user can be
  moved by its owner alone. `file-poll` does not take it, says so at each turn,
  and takes the others. Have the folder belong to the user of the runtime, or
  take the bit off.
- `file-out` has to write in its folder and to enter it, and does without
  listing it, as in a drop box with the rights `0733`. The connector test then
  says what that costs: `the folder can be written · it cannot be listed: after a
  power cut, the name of a file just written can be missing`. What a stop leaves
  there, `.vejas-….part`, stays.
- The names that begin with `.vejas-` are the runtime's own, for a file that is
  being written or put away. Leave them: it goes on with them after a stop.
- `done` and `failed` are folders on the same file system as the one that is
  read. A link in their place is not followed.
- In a container, mount the folder as a volume and give it to the user of the
  container. The [protected deployment](protected-deployment.md) runs as the
  user 10001.
- For a share of the network, point `URL` at a folder inside the share. A share
  that is not mounted is then a folder that is missing, and not an empty one.
- While the folder is away, each turn of `file-poll` fails, and the next one
  tries again: `the folder /data/in cannot be read: No such file or directory
  (os error 2)`.
- A folder can also stop answering, as a share whose server is gone, with no
  error. The runtime
  [says it](observability.md#a-folder-that-does-not-answer), and the connector
  test has an end.
- `URL` is `file://` followed by the path as it is written: no host, no `%`
  escapes.

## On an SFTP server

A partner leaves its files on a server, `files.example.com`, where the user
`partner` logs in. The same two connectors take and write them there:

```
# connector: partner_in
driver "file-poll"
URL = "sftp://files.example.com/in"
USERNAME = "partner"
PASSWORD = secret("partner/password")
HOST_KEY = "ssh-ed25519 AAAA…"
SUBJECT = "vx.partner.file"
BODY = "text"
AFTER = "done"
```

What this page says of a folder holds on a server too: when a file is whole,
once and when twice, what becomes of a file, how one is written. These settings
go with `sftp://`, and are refused with `file://`:

| Setting | What it says |
|---|---|
| `URL` | `sftp://host/folder`, or `sftp://host:port/folder` when the port is not 22. The folder is given from the root of the server, and from the folder of the login with `sftp://host/~/folder` |
| `USERNAME` | the user that logs in |
| `PASSWORD` | its password, or else `KEY` |
| `KEY` | the text of its private key, as `ssh-keygen` makes it |
| `KEY_PASSWORD` | the passphrase of that key, when it has one |
| `HOST_KEY` | the public key of the server, or several with commas between them |
| `TIMEOUT_MS` | how long the server may take for the login, then for each answer: 30 seconds unless set |

The passwords and the key are given with
[`secret()`](../concepts/secrets.md). No part of them is an argument or a
variable of a program, nor a file in a folder, and the log does not show them.

### The key of the server

`HOST_KEY` is how the runtime knows that it speaks to the partner's server and
to no other. To find it, test the connector without it. The answer has each key
that the server shows, and its SHA256:

```text
POST /connectors/test {"file": "connectors/partner_in.vjs"}
200 {"detail":"HOST_KEY is needed. files.example.com shows the keys below. Ask the server's owner for the SHA256 of theirs: where one is the same, write that key as HOST_KEY · ssh-ed25519 AAAA… is SHA256:… · ssh-rsa AAAA… is SHA256:…","ok":false}
```

Ask the partner for the SHA256 of its key by another way, such as the telephone. It
reads it on the server:

```bash
ssh-keygen -l -f /etc/ssh/ssh_host_ed25519_key.pub
```

Where the two are the same, write the key as `HOST_KEY`, its type and its text.
A server that shows another key is never logged in to:

```text
the server's key is not that of HOST_KEY: it shows SHA256:m3dtb7Cm9tnr5+Rg/Dfer5L9eSET00FMAsfxquafxIQ. The login was not tried
```

When a partner says that its key will change, write both with a comma between
them, and take the former one away later.

### To log in with a key

Make a key for this connector alone. The file `partner_key` is the private one,
and the partner puts `partner_key.pub` on its server:

```bash
ssh-keygen -t ed25519 -f partner_key
```

Store the text of `partner_key` and the passphrase that you gave it in the
[secret store](../concepts/secrets.md), then remove the file. This connector
writes files with them:

```
# connector: partner_out
driver "file-out"
URL = "sftp://files.example.com:2222/~/out"
USERNAME = "partner"
KEY = secret("partner/key")
KEY_PASSWORD = secret("partner/passphrase")
HOST_KEY = "ssh-ed25519 AAAA…"
SUBJECT = "vx.partner.out"
BODY = "text"
```

### What the machine needs

The runtime logs in with the program `ssh` of the machine, of OpenSSH 8.4 or
later. Its image has it. Elsewhere it is a package, `openssh-client` on Debian
and Ubuntu. Nothing of the machine's own configuration of `ssh` is read, nor of
its user's.

`ssh` runs only for a user that `/etc/passwd` names. The image names the user
10001, as which the [protected deployment](protected-deployment.md) and the
[Helm chart](kubernetes.md) run it. For another user of a container the
connector says `No user exists for uid 12345`: add the line.

### When the server is away

`file-poll` opens a session at each turn and closes it at the end. `file-out`
keeps one while messages come, and closes it after a minute without any. A
session that is lost in the middle of a turn ends it, and the next turn goes on
from there. A file on which three turns have ended lets the others go first,
and the log says so. `file-out` [holds its
messages](../concepts/composition.md#while-a-system-is-down-the-hold) until it
can log in again. A session that is lost in the middle of a write is an error
of that message, which is tried again. When its last try is lost so and the
message after it passes, it is a [dead letter](dlq-replay.md), and nothing is
wrong with it: replay it.

A server that was slow or hung can do a thing long after the session that asked
for it was lost. No file is harmed by that. One that was set aside so has its
name back at the next turn, and the log says it:

```text
"orders-17.csv" was set aside and left there, as when a server does late what a lost session asked: it has its name back
```

A login that the server refuses is tried again too. Once its password or its key
is another one in the [secret store](../concepts/secrets.md), the connector
starts again with that one. Some servers lock a user after a few refusals, and
each try is one: remove the connector until you have the right secret.

What is said then is what `ssh` or the server says:

| The connector says | What it means |
|---|---|
| `ssh is not installed on this machine: it comes with the package openssh-client` | see above |
| `ssh: Could not resolve hostname files.example.com: Name or service not known` | no such name |
| `ssh: connect to host files.example.com port 22: Connection refused` | nothing listens on that port |
| `ssh: connect to host files.example.com port 22: Connection timed out`, `Connection timed out during banner exchange`, or `the server gives no answer within 30s` | the server, or something on the way to it, does not answer |
| `the server refuses the login: partner@files.example.com: Permission denied (publickey,password).` | the user, its password or its key. What the server takes stands between the parentheses |
| `No such file` | the folder of `URL` is not there for this user |

### How many files

One session does one file at a time, so the distance to the server counts more
than the line. Measured with an answer that takes 50 ms to come, on a busy
machine with eight cores:

| Files a minute | taken | written |
|---|---|---|
| of 1 KB | 159 | 267 |
| of 900 KB | 111 | 206 |

With a server on the same machine, 7,900 files of 1 KB were taken in a minute,
and 4,800 written.

### What differs from a folder of the machine

- A server says the time of a file in whole seconds, and nothing else that tells
  a file from another one of the same name. A file that is written again during
  its own take, with the same size in the same second, counts as the one that
  was published.
- A file that is put back as it was, with its time, is no new message while the
  bus remembers the first one, three minutes with the default ack wait. It is
  put away again, and the log says `it is not published twice`. To send it again
  sooner, give it another time, as `touch` does.
- After a stop between the moment a file is written down and the end of its
  take, a file with the same name, size and second is read before it is put
  away. With another content it is a new file, and it is published.
- A file that replaces another one, in `file-out`, does it in one step on a
  server of OpenSSH. Another server may have no such operation and refuse a name
  that is taken. The former file is removed first there, and the name is without
  a file for a moment. Where the session is lost just then, and the server
  removes the file late, the new one can go with it: on such a server, give each
  file a name of its own.
- A server has one answer for a disk that is full and for most of what else can
  be. `file-out` then asks how much room there is, which a server of OpenSSH
  says, and holds its messages while there is too little. Where the server does
  not say it, a file that is too large for the room is a dead letter once a
  smaller one passes.
- The folders `done` and `failed` are on the same disk of the server as the one
  that is read. Where they are not, the first file is published, cannot be moved
  and is said, and nothing else is taken.

It is played with the servers of OpenSSH 9.2 and 10.0.

## Trying a declaration

The connector test looks at the folder and tries to write in it. It publishes
nothing. It is `POST /connectors/test`, and `vejas_test_connector` for an agent:

```text
POST /connectors/test {"file": "connectors/orders_in.vjs"}
200 {"detail":"0 files of the folder match \"*.csv\" · the folder can be written","ok":true}
POST /connectors/test {"file": "connectors/slips_out.vjs"}
200 {"detail":"the folder can be written","ok":true}
```

Every setting of the two connectors is listed under
[`file-poll`](../concepts/connectors.md#file-poll) and
[`file-out`](../concepts/connectors.md#file-out).

## What it does not do

- Leave the files where they are: a file is moved or removed.
- Walk subfolders.
- Follow links.
- Open several sessions to a server at once, go through another server to reach
  it, or log in with a one-time code.
- Reach a server by FTP or FTPS.
- Append to a file.
