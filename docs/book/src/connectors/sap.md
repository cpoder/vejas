# SAP

The hard case that shaped the connector doctrine: a native protocol, a C
SDK, IDocs — none of it belongs in the core binary.

The SAP connector is a **standalone binary** (`connectors/sap-rfc`,
`vejas-sap-rfc`) that loads SAP NW RFC at runtime (hand-declared FFI +
`dlopen`, ADR-0014 — the same move later reused for IBM MQ): the build needs
no SAP anywhere; only the run needs the SDK. It runs in three modes, each for
one driver of the [exec bridges](exec.md):

| `CMD` | Driver | What it does |
|---|---|---|
| `vejas-sap-rfc idoc-server` | `exec-stream-source`, with `CONFIRM = true` | registers at the SAP gateway and publishes each call SAP makes, IDocs first |
| `vejas-sap-rfc sink` | `exec-sink` | one request a message: an IDoc to send, a BAPI to call |
| `vejas-sap-rfc` | `exec-rpc` | requests and replies, for the `sap_*` tools |

The settings are in the environment, given by the manifest's `ENV`:
`SAP_ASHOST`, `SAP_SYSNR`, `SAP_CLIENT`, `SAP_USER`, `SAP_PASSWD`, `SAP_LANG`
for the logon; `SAP_PROGRAM_ID`, `SAP_GWHOST` (by default `SAP_ASHOST`) and
`SAP_GWSERV` (by default `sapgw` and `SAP_SYSNR`) for the server;
`SAP_LIB` for a library that is not on the loader's path. Credentials come
from `secret()`, never inline.

## Calls from SAP

Each call is one record: `func`, `import`, `tables`, and `tid`, the
transaction id SAP gave it, when the library tells it. The call is answered to
SAP once the runtime says that the bus has it
([a source that is told](exec.md#a-source-that-is-told)). Until then SAP
waits. When the runtime stops or is gone, when a field, a table or the
function's description cannot be read, or when the record is not taken, SAP
is told the call failed, with the reason, and keeps it: it is made again. After
such an answer the program ends and is started again. A call can reach the bus
twice; `tid` tells the second one.

`CONFIRM = true` is required: without it the program says so and does not
register.

A record larger than the largest message the bus takes (1 MB by default) is a
dead letter that keeps only its beginning, and SAP is told the call passed. If
your IDocs are large, raise the server's `max_payload`.

## Requests

```json
{"op":"call","func":"BAPI_SALESORDER_CREATEFROMDAT2","import":{…},"commit":true}
{"op":"calls","calls":[{"func":…,"import":…},…],"commit":true}
{"op":"send_idoc","control":{…},"data":[…],"tid":"…"}
{"op":"confirm","tid":"…"}
```

`describe`, `list` and `ping` are there too. A request is answered
`{"ok":true,…}`, or `{"ok":false,…}` with the stage, SAP's code, key and
message.

### A BAPI and its commit

SAP saves what a BAPI changes only when the session that called it commits.
`"commit": true` does both as one unit of work: after the call, its `RETURN`
is read, a structure or a table. With a type `E` or `A` the change is rolled
back and the answer is `ok:false` with SAP's messages. Otherwise
`BAPI_TRANSACTION_COMMIT` runs with `WAIT = "X"`, and its `RETURN` is read the
same way. `calls` runs several calls in one unit: the first that fails ends
it, with the rollback, and `at` says which. A commit or a rollback as a call
of its own is refused. Nothing is left in a session from one request to the
next.

A call during which the connection is lost is not made again: the answer is
`the connection was lost during the call: it may have been done`.

### An IDoc once

SAP takes one IDoc for one transaction id, until the id is confirmed. The id
is the request's `tid` when it has 24 characters; any other text of it is sent
as 24 hexadecimal digits of its SHA-256. A sink's request with no `tid` takes
one from the message's id (`VEJAS_EMIT_ID`, given with `OPTIONS = "id"`, else
`VEJAS_MESSAGE`), so that a message tried again, after a stop, a crash, a slow
answer or a lost connection, is the same IDoc. In request/reply, a request
with no `tid` gets a new one from SAP.

The connector does not confirm an id when it sends it. SAP keeps the ids
until they are confirmed or its own reorganization removes them. A caller
that has noted that its request passed sends `{"op":"confirm","tid":"…"}`.

### Values

In a request, `null` sets nothing, `true` is `X` and `false` an empty text.
A row of a table has to be an object.

In an answer and in a call from SAP, a table is always
`{"rows", "total", "returned"}`, empty too, wherever the function has it, and
a structure may hold structures and tables. Integers, floats and packed
numbers are JSON numbers with the digits SAP gives (a minus sign goes first);
`NUMC`, dates, times and codes stay texts; a `STRING` keeps the blanks at its
end. A field that cannot be read makes the answer `ok:false`.

## A sink's statuses

The reason is the last line of the standard error
([when the command of a sink fails](exec.md#when-the-command-of-a-sink-fails)).

| status | when | the sink |
|---|---|---|
| 0 | the answer is `ok` | acks |
| 65 | not JSON, an operation or a parameter that does not exist, a value a field cannot hold, a commit by itself | a dead letter at once |
| 75 | no connection, lost, too long, the library not found | holds |
| 77 | the logon is refused | holds, and tries again after 10 minutes |
| 1 | SAP answered an error: an ABAP message, an exception, a `RETURN` of type `E` or `A` | tries again, then the next message tells |

A sink gives a message again after status 75. An IDoc stays one. A BAPI whose
connection was lost during the call may have been done, and is then done
twice: put a reference of your own in it that SAP or your flow can check.

A manifest of `exec-sink` with no `sink` in its `CMD` runs the request/reply
mode, which ends with 0 whatever SAP answered: keep `sink`.

A refused logon ends the program with 77 in the three modes, so that it is not
tried again for 10 minutes: SAP locks a user after a few refused logons.

## Clusters

The request/response path (`rpc:exec`) is cluster-safe through a queue group:
each instance holds its own SAP logon, the bus distributes.

## What is tested

CI has no SAP and no SDK. `e2e/sap.sh` runs the real binary under the real
runtime over a stand-in library (`connectors/sap-rfc/stand-in`), which keeps a
BAPI's change only on a commit in its session, takes one IDoc for one id and
plays the calls of a gateway. It proves what the connector does, not what SAP
does. On a real SAP NetWeaver AS ABAP (kernel 7.53), on 2026-08-23, `ping`,
`describe`, `list`, `call` and an inbound IDoc passed; the commit, the
transaction ids, the answers to SAP and the statuses above have not been run
against a real SAP. The connector has no recipe in the
[certified catalog](catalog.md).
