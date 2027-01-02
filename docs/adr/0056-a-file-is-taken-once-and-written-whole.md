# 0056 — A file is taken once, and written whole

- Status: Proposed
- Date: 2027-01-01

## Context

Much of what two companies exchange is still a file in a folder. A partner, or
another program on the machine, puts it there, and a flow has to read it. The
other way, a flow gives a name and a content, and somebody takes the file away.

A folder says nothing about its files. A file that is there may still be
written, the one who wrote it may write it again under the same name, and a
reader can open what is half written. The runtime can stop between any two
things it does, and what it has published it cannot take back.

## Decision

**Two connectors, `file-poll` and `file-out`, on a folder of this machine. A
file is published, then written down as taken, then put away. A file is written
under another name and then given its own.**

Both carry one document, `{name, size, modified, body}`: what one publishes,
the other can write. `body` is the text, the JSON document or the base64 of the
bytes, as `BODY` says, and it has to be said.

### When a file is whole

The runtime cannot know it from the file. Three ways, by what the writer does:
it renames the file into the folder (`SETTLE_SECS = 0`), it writes a second
file once the first is done (`READY`), or it says nothing, and the file is
taken once its size and its time have not changed for `SETTLE_SECS`. The time
of the file is compared with itself and not with the runtime's clock: a copy
can keep an old time.

### A take

1. The file is read, no link followed, and looked at again. A file that changed
   meanwhile is left for a later turn.
2. It is published, and the bus answers. The id of the message is made of the
   unit's place, of the file's name, size, time of last write and time of
   last change, and of the digest of what was read.
3. The take is written on the bus, among the places of the sources: the file
   and the ready file, as they were listed.
4. The file is put away: the ready file first, then the file.
5. The record is removed. It holds a take under way, or nothing.

A stop may come between any two steps. Each turn begins with what the record
holds, and ends it before it takes another file.

**The record is on the bus and not in the folder.** It is where the other
sources keep their place, so another instance that takes the unit over reads
it. In the folder it would be one more file that the writer of the folder sees,
and can change or remove.

**The id holds the content.** A folder may keep its times to the second, as
some file systems do, and two files of one name and one size written in one
second then differ by what they hold alone. A file read again after a stop
holds the same, so it has the same id.

**The id holds the time of the last change.** A file that a person moves back
into the folder has the same name, size and time of last write, and it is
another message: the move changed the file system's time of last change. A file
read a second time after a stop kept that time, so it has the same id, and the
bus drops the copy while it remembers the id.

**A file is set aside before it is moved.** Whoever writes in the folder can
give the name to a new file at any moment. The runtime renames the file to a
name of its own, which begins with `.vejas-` and ends with the name of the file,
and looks at what it got. A newer file has its
name back and waits for its turn. The published one goes on to `done`,
`failed` or is removed. A published file that cannot be moved holds back the
next ones. Where the folder says it beforehand, as the sticky bit does of a file
of another user, the file is not taken and the others are.

**A file is known by more than its size and its time.** A copy can be given the
time of the file that it replaces. So the number of the file on its disk and
the time of its last change count too, and any difference while the file is read
leaves it for a later turn. After the read, a `chmod` gives the same content
another last change: the file is read again then, and it is put away when it
holds what was published. A mounted share can give a file another number once it
is renamed: where the number alone differs then, the content decides too. What
was read is kept in memory: after a stop, a file with another last change is a
new one.

**A name is given by an operation that fails when it is taken**: a hard link,
then the other name is removed. No file of `done` or `failed` is written over;
a name already there gets the time added. Where no link can be made, on a file
system that has none or for another user's file, it is a look and then a
rename.

### A write

The file is written in the folder under `.vejas-….part`, a name made of the
unit's place, the message's sequence and a number that is used once. It is
flushed to the disk, and renamed. A reader of
the folder sees the former file or the whole new one. With `EXISTS = "refuse"`
the name is given by the operation above, and a file that is there with the
same content means that the message is done. What a try leaves when the folder
goes away in the middle of it is removed before another file is begun. What a
stop leaves is removed when its message comes again, or when a file is written
ten minutes later: another instance of the unit may be writing it until then.

## Consequences

- **A file can be published twice.** A stop between the publish and the record
  leaves the file in the folder, and it is read again under the same id. Past
  the time the bus remembers an id, it is a second message. A flow for which
  that matters remembers what it has done.
- A `chmod` or `chown` on a file while the runtime is stopped, between the
  record and the move, makes it a new file, and it is published again.
- Some file systems keep no time of last change, as those that show a remote
  store as a folder. There a file that is written again during its take, with
  the same size and the same time, counts as the one that was published.
- **One file at a time** for a unit, and one instance of it at a time: the
  record has room for one take. The order is that of the time of last write.
- After a stop between the rename and the acknowledgement, `file-out` writes
  the same file again. Whoever takes files away at once can see it twice.
- The folders `done` and `failed` are on the file system of the folder that is
  read: a move across two is a copy, and a copy can be cut.

## Left out

- Keeping the files where they are, for a folder that the runtime may only
  read.
- Subfolders, and links, which are not followed: whoever writes in the folder
  would have the runtime read with its own rights.
- FTP and other servers than those of the amendment below. The two connectors
  go to their folder through one small set of operations, which a server can
  implement.
- Appending to a file, and writing one from several messages. A file larger than
  a message of the bus is read in parts: see the amendment of 2027-01-02.

## Amendment (2027-01-01): a folder on an SFTP server

**`URL = "sftp://host/in"` is a folder on a server. The runtime speaks the file
protocol itself, SFTP version 3, over the pipes of the system's `ssh`, which
does the connection, the login and all the cryptography.**

The protocol is small, fifteen requests and six kinds of answer, and a client
of it here knows what each failure means for a take or a write. The command
`sftp` answers with sentences for people. A library that speaks SSH brings its
own cryptography with it, which would have to be followed and released for each
of its defects. `ssh` is kept up to date by the distribution of the machine or
of the image, where it takes 3.1 MB.

### What the protocol does not say

Everything above holds on a server, but for what it cannot say:

- **Times are whole seconds, and a file has neither a number nor a time of its
  last change.** Of what the id holds, the content alone tells two files of one
  name, one size and one second apart. A file that somebody puts back as it was has the id of its first
  message, and is no second one while the bus remembers it. A file that is
  written again during its own take, with the same size in the same second,
  counts as the one that was published.
- **No operation gives a name only when it is free, on every server.** The name
  is looked at, then given. Where the server has OpenSSH's own operation, a file
  that `file-out` replaces is replaced in one step. Elsewhere the name is
  without a file for a moment.
- **The server does not say which disk a folder is on.** That `done` and
  `failed` are on another one is known by the first move that is refused: that
  file is published, is not put away, and holds back the next ones.

- **One answer stands for most failures**, a full disk among them. Where a
  server says how much room its disk has, it is asked after a write that it
  refused: no room is a system that is down, and no fault of the message.
- **Some servers copy a file to rename it**, and it has another time then. The
  first time that this matters, the runtime renames a small file of its own to
  learn it, and then goes by what was read of the file. A ready file is not
  read: there, one that the partner writes again during the take cannot be told
  from the first and goes with it, and its file is said to wait.

A session that is lost is an error, never an empty folder. It ends the turn,
and the next one begins with the record, as after a stop. Once three turns have
ended on one file, the others go before it.

### What a lost session asked is done late

What `ssh` has sent goes on without it. Over a line that is cut, the system sends
it again for some hundred seconds after `ssh` was killed, and the server does it
once it arrives. A server that hung does it when it comes back. Waiting is no
remedy. So:

- **No name of the runtime's own is used twice.** A late request to begin a part
  again, or to give it its name, finds nothing that a later try has made.
- **What a try left is removed before the next one begins, and the answer is
  heard.** From then on a late rename finds no file. A part that is begun again
  late is empty, and is removed ten minutes later.
- **A file is known, under the name by which it was set aside, by its content**:
  the record holds the digest of what was read. When nothing is being put away,
  a file under such a name was set aside late. It has its name back, or goes to
  `failed` when the partner wrote that name again, and the log says it.
- A rename that replaces a file is asked for first, and the file that is there is
  removed only where the server refuses. That removal is the one request that
  harms when it is done late: it takes the next file of that name. It is asked
  for on a server without OpenSSH's operation alone.

### The login

**The key of the server is given, and no other is ever taken.** `HOST_KEY` is
needed. Without it, the connector test says which keys the server shows, with
the SHA256 by which a person compares them with what the server's owner gives.
Nothing is trusted because it came first.

**No secret is in an argument, in a variable or in a file of a folder.** `ssh`
takes a private key and the keys of servers from files, and a password from a
program that it starts. Those files are in memory and have no name; the password
is in a pipe, and is read from it once. A process that only waits holds the
three, and `ssh` opens them by its entry in `/proc`. The runtime cannot hold
them itself: its own entry is closed to the other programs of its user. The
program that `ssh` asks for the password is the runtime's own, which then
prints what the pipe has and ends. Asked a second time, it has nothing to give,
and the login ends there: `ssh` would send an empty password, which a server
counts as one more refusal. The process that waits is killed at the
first answer of the server, and ends by itself when the runtime is killed
before. This needs Linux, and OpenSSH 8.4.

Nothing of the configuration of `ssh` on the machine is read, its keys and
its agent neither: what a connector does is in its manifest.

### Its price

- One session does one thing after the other. A file takes seven exchanges with
  the server to be taken and four to be written, so the distance counts more
  than the line: with 50 ms an exchange, 159 files of 1 KB a minute are taken
  and 267 written.
- `file-poll` logs in at each of its turns, and `file-out` when a message comes
  after a minute without any. An idle session would be one more thing that is
  lost in silence.

Left out: several sessions at once, a jump host, compression, a login with a
second question, as a one-time code is, and the algorithms that OpenSSH no
longer offers by itself.

## Amendment (2027-01-02): a file larger than a message

With `SPLIT`, a text is published as several messages, each a run of its records,
with the header before them where the file has one. The cut is made on bytes, by
what `read_csv` reads as a record. The file is read twice by windows of 4 MiB,
so the memory holds no more than a window and a part. The first reading
publishes nothing and refuses what cannot be cut. The second one publishes a
window only once its digest is the one of the first, since over SFTP a file
written again can look the same. After each part that the bus has confirmed, the
take says how far it is, and after a stop the first reading is made again and
has to give the same file. The content of a part is in its id: a part sent again
is dropped by the bus, and one with other bounds is another message. A file that
is gone or changed in the middle leaves its published parts on the bus, and the
connector says it: nothing can take them back.

## Amendment (2027-01-02): a take is written by the one that holds the folder

An instance can be held past its lease and wake in the middle of a turn. The
record is therefore written, and removed, over the one that this instance read
or wrote, and over no other. Before a turn publishes a file or gives a name
back, it writes over the record that it read, and so does a start that ends a
take. An instance whose write is refused, or that has something to say of a
file and finds the record written since, leaves the rest of its turn.

A server says no time of last change. After a stop, a file that has the name,
the size and the second of the one in the record is read, and is put away only
if it holds what was read then.
