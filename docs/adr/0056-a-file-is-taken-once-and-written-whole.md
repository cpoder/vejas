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
   unit's place and of the file's name, size, time of last write and time of
   last change.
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

**The id holds the time of the last change.** A file that a person moves back
into the folder has the same name, size and time of last write, and it is
another message: the move changed the file system's time of last change. A file
read a second time after a stop kept that time, so it has the same id, and the
bus drops the copy while it remembers the id.

**A file is set aside before it is moved.** Whoever writes in the folder can
give the name to a new file at any moment. The runtime renames the file to a
name of its own, `.vejas-….gone`, and looks at what it got. A newer file has its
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

The file is written in the folder under `.vejas-….part`, made of the unit's
place and the message's sequence, flushed to the disk, and renamed. A reader of
the folder sees the former file or the whole new one. With `EXISTS = "refuse"`
the name is given by the operation above, and a file that is there with the
same content means that the message is done.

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
- SFTP and other servers. The two connectors go to their folder through one
  small set of operations, which a server can implement.
- Appending to a file, and a file larger than a message of the bus.
