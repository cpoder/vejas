# Files in a folder

Two [connectors](../concepts/connectors.md) work on a folder of the machine
that the runtime runs on:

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
  empty or holds a `/` is refused.
- `INTERVAL_SECS` is the time between two turns, 60 seconds unless set.
- The oldest file goes first, by the time it was last written.
- A file goes whole in one message, so the message has to fit on the bus: about
  1 MiB of message on a bus that has its default limit.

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

One stop makes a file published a second time: the one that comes after the
bus has the message and before it is written down. The second message has the
same id as the first, and the bus drops it while it remembers the id, three
minutes on the stream that the runtime makes, with the default ack wait. A
`chmod` or a `chown` made on the file while the runtime is stopped in the middle
of a take sends it again too, as a new message.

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
same `SUBJECT` and the same `BODY`.

A file is written under a name that begins with `.vejas-`, then renamed. A
reader of the folder sees the whole file or none. Have it leave out the names
that begin with a dot.

### A name that is there

`EXISTS = "replace"`, which is the default, writes over a file of that name.
With `EXISTS = "refuse"` a file that is there with the same content means that
the message is done, and with another content the message is a
[dead letter](dlq-replay.md):

```text
"note.txt" is there with another content, and EXISTS is "refuse"
```

A file that is there and that the runtime may not read, to compare it, is a dead
letter too.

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
them once the folder is back.

```text
held while its system is down: "held.json" cannot be written: No such file or directory (os error 2)
```

After a stop between the rename and the acknowledgement of the message, the same
file is written again. A partner that takes a file away as soon as it sees it
can then get it twice.

## The folder

- The user that the runtime runs as reads, writes and renames in it. Where it
  cannot move a file, the file is published once and stays, and nothing else is
  taken until it can: `"r.csv" is published, and it cannot be put away:
  Permission denied (os error 13). The other files wait until it can`.
- In a folder with the sticky bit, as `/tmp`, a file of another user can be
  moved by its owner alone. `file-poll` does not take it, says so at each turn,
  and takes the others. Have the folder belong to the user of the runtime, or
  take the bit off.
- `file-out` has to write in its folder and to enter it, and does without
  listing it, as in a drop box with the rights `0733`. The connector test then
  says what that costs: `the folder can be written · it cannot be listed: after a
  power cut, the name of a file just written can be missing`.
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
- `URL` is `file://` followed by the path as it is written: no host, no `%`
  escapes.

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
- Reach a server by SFTP or FTP: the folder is one of the machine.
- Append to a file.
