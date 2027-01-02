# Secrets

The rule is absolute (ADR-0008): **a credential never appears as a literal**
— not in a flow, not in a manifest, not in the panel, not in `git diff`.

`secret("path/key")` resolves at run time, fail-closed, from one store: Vault
when `VAULT_ADDR` is set, else the file when `VEJAS_SECRETS_FILE` is, else the
environment.

- `VEJAS_SECRET_<PATH>` environment entries (containers, CI);
- a file store (`VEJAS_SECRETS_FILE`) for dev. Sets take turns on a lock
  beside the file, `<file>.lock`, and each writes the file whole beside it
  and renames it in: the runtime writes in the file's directory. A file
  mounted alone (a single-file bind mount) cannot be renamed over: there a
  set takes the file itself, reads it again and writes it in place, so that
  containers that each mount the file take turns on it. The room for the new
  text is reserved first, so a set that a full file system refuses leaves the
  file as it was. In one runtime, the
  set waits for the gets under way, and the gets that come after it wait
  for its write and its sync: tens of milliseconds on a local disk, longer
  with many gets at once. Between runtimes that mount the same file, a
  steady stream of gets in one can hold back a set in another, and the gets
  that come after the set there. Mount the directory to keep the rename;
- HashiCorp Vault (`VAULT_ADDR` / `VAULT_TOKEN` / `VEJAS_VAULT_MOUNT`).
  The store follows no redirect, which would take the token along:
  `VAULT_ADDR` names the active node, or a balancer that reaches it, since a
  standby node answers 307. A reference is `path/key`: one that holds `..`,
  `#`, `?`, `%` or a control character is refused.

## Secrets and values of a machine

`secret("erp/password")` and `config("erp/url")` both keep the project's files
the same on every machine. A secret is a credential: it comes from the store
above, is read as a run needs it, and is never shown. A value of `config` is
anything else that differs: it comes from
[the file of the environment](../guides/two-machines.md), is read at the start
and at each reload, and the panel shows it. A file of an environment that
holds a credential is refused.

## When a value is read

The runtime keeps the value of each reference in use in one table, and every
reader reads the table: `secret()`, a unit's settings, `/secrets`. The store
is asked at the first read, then every 30 seconds by one thread, so no run
waits for it after that first read. Vault gets one request for each path,
whatever the number of keys and of runs. A secrets file that changes is read
at the next `secret()`. A set from the panel is in the table at once.

**Every secret of the workspace is read before anything is shown.** At the
start, before a unit runs and before the HTTP server listens, and again after
a reload for what is new, the runtime reads each reference that a file or a
promoted version names, so that its masks know the values. It waits two
seconds at most: a store that has not answered by then holds no unit back,
and each reads what it needs. Until every reference has had an answer, a value
or that there is none, what shows the content of messages says so in its
place: `/dlq`, `/events`, `/traces`, `/traces/{id}`, time travel, a preview, a
replayed literal, the canary, "save as a test" and the MCP tools that do the
same answer `503` with `the secret store has not answered yet (…): messages
are shown once it has`. `/topology`, `/healthz`, `/metrics`, `/secrets` and the
pages of code answer as usual. A path that the token may not read, while it
reads others, holds nothing up: what it holds was given to no run of this
process; the log and the Secrets page name it. A token that may read none of
the paths, or one that has expired, keeps those surfaces at `503`.

The runtime's own credentials are masked too: `VEJAS_TOKEN`, the approval
token, the agent's, `VAULT_TOKEN`, `VEJAS_MQ_PASSWORD`, the password or token
in `NATS_URL`, the password in `VEJAS_AMQP_URL`, what follows the host in
`SLACK_WEBHOOK_URL`, and a key in the OTLP exporter's headers. One that is a
plain word (`root`, `nats`) is taken out wherever that word stands alone:
give it a value of its own.

**A value that was rotated away** is known to no process once the runtime
restarts. A dead letter remembers where its payload held a secret, and what is
there is taken out of what is shown (see [DLQ](../guides/dlq-replay.md)). Its
headers and its key are masked with the values known when they are shown. A
letter that is replayed after a rotation and a restart runs again as its
message was, so the new run, its trace and a letter it may leave show the
former value, as a time travel does. A message of the stream itself carries no
such mark: a value rotated away can be read in older messages, by a time
travel after a restart, until the stream drops them.

**A value that changes in the store is used within 30 seconds**, or at once
when a system refuses a credential: on a 401, 403 or 407, or where a database
or an SFTP server refuses the login, the store is read again, at most once
every 5 seconds, and no request waits for it. A flow reads
it at its next run. A connector read its settings when it started: it is
restarted, as a set from the panel restarts it. The messages wait on the bus
meanwhile, as long as the stream keeps them
([its limits](../guides/observability.md#what-waits-near-the-streams-limits)). A secret that is removed changes too: a flow that reads it fails,
and a connector that reads it is restarted and does not start until the
secret is back.

**A store that gives no answer changes nothing**: the value read last stands.
No answer is: no connection, a time-out, a 429, a 5xx, a sealed Vault, a 401
or a 403 (a token that expired), any other status but Vault's own 404, a body
that is not Vault's, a secrets file that cannot be read or is not JSON.
`GET /secrets` then says `unreadable` and why, and one line in the log says
when it begins and one when it ends. A reference never read yet fails its
`secret()` as a failure that may pass.

**A store that answers that it has no such secret** makes it missing:
`secret()` fails, and `/secrets` says `missing` and why. An empty value is
missing. A number or a boolean is read as its text (`5432`, `true`); an
object, a list or null is an error that says so.

With the environment store, a reference is read from a variable named after
it, in upper case with every other character as `_`. Two references of the
workspace that would read one variable (`client-a/key` and `client_a/key`)
are both an error, which names the other and the variable: write them the
same way.

A secrets path that is a link is followed: a set writes the file it points
to, and the link stays.

What keeps the rule real, rather than aspirational:

- **One pattern, three enforcement points.** The credential-shaped-key
  pattern is a single constant in the runtime (`vejas-runtime
  secret-pattern` prints it); the panel masks with it, CI lints every
  certified recipe with it (env-file recipes included), and the agent
  generation contract embeds it. A key is read with camelCase as
  snake_case, so `accessToken` is masked as `ACCESS_TOKEN` is. The pattern
  was chosen on a labeled benchmark of 98 names, 43 of them camelCase, and a
  CI test pins the exact profile: changing it reopens the decision with
  data, never silently.
- **What the runtime shows is masked as the trace record is.** The events
  in Activity and `/events` (a hop's preview, a sink's answer, an error),
  dead letters, a unit's last error, the events a shadow replay, a time
  travel or a canary replays, a proposal's evidence and a connector test's
  detail leave the runtime with credential-named keys and pairs masked and
  every value a secret store handed out taken out, for the panel and for
  agents alike. The panel masks what it shows on top of that. The runtime's
  log, the `last_error` of a letter and an answer that says an error are
  masked the same way.
- **An error tells no more of a value than it must.** An error of a flow's
  code quotes a text, 40 characters at most, when the flow read it by a path
  (`order.status`, `event["status"]`) none of whose names reads as a
  credential's. Any other text is told by its size, `a text of 22
  characters`, a list or a document by its count. The rule reads names: a
  credential copied into a variable of another name is quoted, and taken out
  only if a store handed it out.
- **Pairs.** In a trace record and in what the runtime shows, a value whose
  sibling names a credential is masked too: `{"name": "Authorization", "value": "…"}` in a header list,
  `{"name": "DB_PASSWORD", "value": "…"}` in an environment list,
  `{"Key": "clientSecret", "Value": "…"}` in tags.
- **Standalone binaries** follow the deployment's own machinery (env from a
  secret store, CCDT/TLS keystores) — their recipes are linted the same:
  a credential-shaped env key must be a `${VAR:?}` reference, never a
  value.
- **Keep a user's name or a port out of the vault.** A short word or number
  the store handed out is taken out wherever it stands alone, so the events
  that use that word read with it taken out.
- **Keep each credential as a secret of its own.** The masks know a secret as
  the store gives it, without the white space at its ends, and as `base64()`
  and `encode()` make it, alone or in a text of 256 bytes at most. A part that
  a flow takes of one, with `split` for instance, is not known to them, nor is
  the base64 of a longer text that holds one.
- Secret **paths** are listed (`GET /secrets`), each `ok`, `missing` or
  `unreadable`; values are never returned.
- **Shadow runs hold no value.** Whatever shows a run instead of performing
  it (preview, `vejas_run_flow`, shadow-replay, time-travel,
  canary, golden capture) resolves `secret()` to the placeholder
  `<secret:path/key>`. It stays fail-closed: a missing secret still aborts.
  A call of a flow's tool resolves it the same way, shown or run; a run that
  calls a system sends the settings of its declaration with their true values.
  The real events a shadow replay, time travel, the canary or a golden
  capture reads are masked first: a credential-named field or a pair reads
  `<masked>`, a value a store handed out `<secret>`. Flags and nulls stay
  as they are, so a branch on them goes as it goes live. A result names in
  `hidden` the fields its code reads that the run did not see, and the
  panel says so under its verdict: a rule on one of them may go another way
  live. A candidate is
  arbitrary code, so it cannot be left to a filter on the output, and the
  value never enters the run. One consequence to know when
  reading a diff: a branch that compares with a secret takes the not-equal
  path in shadow.

## At the doors that write

`/file/set`, `/surface/set`, `/provision`, the version of a cluster and their
MCP tools read each place of a script that gives a text to a name: a constant
or an assignment (`out.token = …`), a key of a document at any depth, a named
argument of an `invoke`. The text counts when it is written out alone: a
string, an f-string without a hole, or a `+` of such. `"Bearer " +
secret("crm/token")` and `f"Bearer {TOKEN}"` are not.

The name counts when it ends as a credential's does, camelCase read as
snake_case: with `password`, `passwd`, `secret`, `apikey`, `api_key`,
`authorization` or `webhook_url`, or with `token` or `auth` as a whole word.
`AUTH_TYPE`, `PASSWORD_FIELD` and `SECRET_PATH` do not. A constant whose name
holds `BODY` or `PAYLOAD` is test data and is left alone.

- A text of letters and `_`, with two digits at most at its end and 32
  characters at most (`guest`, `oauth2`, `nextPageToken`), is taken. The
  answer, `check` and the log warn: if it is a credential, store it.
- Any other text is refused: store it (`POST /secrets/set`,
  `vejas_set_secret`) and write `secret("path/key")`, in templates too.
- What a file held already does not refuse a save of it, or an edit of another
  literal in it. The answer warns.

A file read from the disk runs as it is. `check` warns of a flow, a service and
a connector; the log warns of a flow and a connector when it loads.
