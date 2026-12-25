# Salesforce

The Salesforce connector is a program of its own (`connectors/salesforce`,
`vejas-salesforce`) that speaks OAuth 2.0 and Bulk API 2.0 through `curl`. It
is tested against a stand-in of the API (`e2e/salesforce.sh`).

It has two modes. Its settings are environment variables, given by the
manifest's `ENV`; credentials with `secret()`.

**Export** (no argument): runs one query job and prints each row on its
standard output, `{"stream":true,"source":"salesforce","row":{…}}`. Run it by
[`exec-source`](exec.md) with `INTERVAL_SECS`, whose schedule is kept on the
bus. Each run gives every row of the query: say in the query since when
(`WHERE SystemModstamp >= YESTERDAY`), and let what reads the rows bear one
twice. `exec-stream-source` runs it too, with `SF_INTERVAL_SECS` above 0.

A value has the type that the object's describe gives its field: a boolean is
`true` or `false`; an int, double, currency or percent is a number; an empty
cell is null, whatever the type; anything else is text. A path such as
`Account.Owner.IsActive` follows relationships that lead to one object. A column
that is no field (an alias, an aggregate) stays text, and is named once on
standard error; when the describe is refused, every column stays text.

**Ingest** (`vejas-salesforce ingest`): run by [`exec-sink`](exec.md), writes
the rows of one message in one job. The body is a list of objects, an object
with a `rows` or `accounts` list, one object, or JSON lines; a row may be
wrapped in `row` or `fields`. A body that is none of these, or that holds the
text `#N/A`, is refused before anything is sent. In an `update` or an `upsert`
a null sets the field to null, and a key that a row does not have leaves the
field as it is. In an `insert` both are empty.

Give the manifest a `TIMEOUT_MS` as long as a job may take (`3600000`).

## Settings

| Variable | Default | |
|---|---|---|
| `SF_LOGIN_URL` | `https://login.salesforce.com` | |
| `SF_GRANT_TYPE` | `password` | `client_credentials` needs no user |
| `SF_CLIENT_ID`, `SF_CLIENT_SECRET` | | |
| `SF_USERNAME`, `SF_PASSWORD` | | with the `password` grant |
| `SF_ACCESS_TOKEN`, `SF_INSTANCE_URL` | | both, in place of a login |
| `SF_API_VERSION` | `v60.0` | |
| `SF_JOB_TIMEOUT_SECS` | `3600` | a job that has not ended by then is aborted |
| `SF_QUERY` | required | export: the SOQL |
| `SF_QUERY_OPERATION` | `query` | export: `queryAll` adds deleted and archived records |
| `SF_MAX_RECORDS` | `10000` | export: rows a page |
| `SF_INTERVAL_SECS` | `0` | export: 0 runs once; above, the program runs on, and an export that fails is tried again after one minute, doubling up to the interval |
| `SF_OBJECT` | `Account` | ingest |
| `SF_OPERATION` | required | ingest: `insert`, `update`, `upsert` or `delete` |
| `SF_EXTERNAL_ID` | required with `upsert` | ingest: the external id field |

A value that cannot be read stops the program with the setting's name.

## What is asked again

A request that fails on the network, or with 408, 429, 5xx or the org's
`REQUEST_LIMIT_EXCEEDED`, is made again after 1 s, 2, 4, up to 30 (or after
`Retry-After`). A login and the creation of a job get 4 tries; a poll, a page
and the list of refused rows, as long as the job's time lasts. A 401 gets one
new login. An upload whose answer is lost is given to a new job, the first one
aborted. A closing whose answer is lost is decided by the job's state.

## How a run ends

The last line of standard error says why. Under `exec-sink`:

| Status | When | The message |
|---|---|---|
| 0 | every row is taken, or the list is empty | done |
| 65 | a part of the rows is refused | dead letter with `{"rows":[…],"errors":[…]}`: the refused rows as the message had them, each with its reason at the same place. A replay sends those rows alone |
| 65 | rows are refused and their list cannot be read | dead letter with the whole message; the reason names the job |
| 65 | the body is not rows | dead letter, nothing sent |
| 75 | the org is not reached, or answers 5xx or 429 to the login or the creation of the job | held; nothing was sent |
| 77 | the login is refused | held |
| 1 | anything else, every row refused included | tried again |

An export ends with 0, 77 or 75 in the same cases, and 1 otherwise. With
`SF_INTERVAL_SECS` above 0 only a refused login ends it.

## Once

An `upsert` given twice leaves one record. An `insert` may be done twice when
the runtime is stopped while a job runs, or when an answer is lost. Use
`upsert` on an external id wherever a message can come twice.
