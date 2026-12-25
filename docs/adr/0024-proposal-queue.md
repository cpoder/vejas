# 0024 — The proposal queue: governed change, from agents and the fleet

- Status: Accepted. Amended by ADR-0045: the kind `action`, every transition made with a compare-and-set, ids that do not collide across instances, a retention bound on the bucket, and events that carry no payload.
- Date: 2026-08-23

## Context

Every ingredient of a governed self-healing loop now exists and is measured:
version-tagged dead letters (ADR-0015/0021), time-travel and shadow canary
(ADR-0021), audited cluster-wide promote and rollback (ADR-0018/0021). What
does not exist is the seam the thesis demands between *how* and *what it
means*: today an MCP-connected agent with write access **lands** changes
directly — governance is a conversational convention, not a product step.
The human's approval must be first-class.

The fleet side already specified this shape: CONTROL.md v2 defines tier-3
**proposals** for remote collectors (propose → local panel approves), with
approval deliberately *not* a remote command. That spec predates clustering
and stores proposals on disk; this ADR unifies local agent proposals and
fleet proposals into one mechanism, on the bus.

## Decision (proposed)

### One queue, on the bus

A **proposal** is `{id, kind, payload, author, created_at, baseline,
evidence, status}` in a `VEJAS_PROPOSALS` JetStream KV bucket (bounded
history) — cluster-visible by construction, like versions and leases. The
KV is the **live queue** (transient, watchable, mutated on transition) and
nothing more: the durable record of who approved what is the ADR-0018
audit trail — a proposal aging out of the bounded KV history never takes
the proof of its approval with it. KV = queue, audit = memory. Kinds
v1: `set_literal`, `version` (a candidate flow version — the flagship),
`package_update` (fleet). `author` is the **channel** (`mcp`, `ctl:<hub>`,
`panel`), never a claimed identity (the CONTROL.md rule: the human behind a
channel is logged at that channel's edge, not asserted on the wire).

This supersedes CONTROL.md's on-disk `proposals/` detail (a per-instance
decision from before clustering); fleet proposals arriving over `vxc.` land
in the same bucket and the same panel queue. One list, or the operator
misses things.

### Approval is a human act

`vejas_propose` and `vejas_proposals` join the MCP tools. **Approve and
reject do not** — they are panel actions (`POST /proposals/{id}/approve|reject`),
by design: an agent that can propose *and* approve is not governed. The
existing `VEJAS_AUTO_APPROVE` (local-only, zero-touch fleets) is honored
and stays local-only. On approve, the **existing** paths execute — a
`version` proposal promotes through ADR-0021 (cluster-wide, 60 ms) — and
the audit record carries the proposal id; a reject is audited the same way.

### Evidence rides the proposal

A `version` proposal carries what the agent proved: time-travel results
(`{events, changed}`) and canary stats. The panel shows the evidence next
to the Approve button — and shows **"no evidence"** loudly when absent. The
generation contract (tool descriptions) makes attaching evidence the norm.

### The governance knob — gated on the write, not the door

`VEJAS_REQUIRE_APPROVAL=1` gates **every mutating path** — the MCP tools
AND the raw HTTP endpoints (`/surface/set`, `/file/set`, promote, …) —
answering "submit a proposal instead". Gating only the MCP door would be
decorative: an agent with HTTP access simply walks through the other one.

**Approval requires a credential the agent does not hold.** `VEJAS_TOKEN`
is not it — the agent uses that very bearer to reach `/mcp`. Approve and
reject therefore require a **distinct** `VEJAS_APPROVAL_TOKEN` (set
alongside REQUIRE_APPROVAL; the panel prompts for it once and holds it in
the operator's browser). Two credentials, two roles: the machine writes
proposals, the human writes approvals. Without the distinct token,
REQUIRE_APPROVAL refuses to start — a governance mode with a shared key
is a governance mode in name only.

**Approve re-verifies at execution (TOCTOU).** The approve action
atomically re-checks the proposal's `baseline` hash against the current
effective source at the moment it executes — a race between "baseline
moved" and "human clicked" resolves to `expired`, never to landing a
change the evidence never saw.

Default off: dev deployments keep direct-write freedom. The ADR-0020
cluster guard message gains "or submit a proposal".

### Staleness reuses the baseline rule

A proposal records the `baseline` it was made against — the hash of the
**effective source the evidence actually saw** (overlay-or-baseline via
`resolve_source`, ADR-0021), not merely the git file: a promote landing
under the proposal expires it exactly like a deploy does. Same rule as
overlay eviction and canary auto-stop: baseline moves → **auto-expire,
loudly** (status `expired`, audited, re-proposable) — plus the atomic
re-check at approve time above. Prerequisite shared with ADR-0021: the
content hash must be **stable across binary versions** (a std
`DefaultHasher` may change between releases — rolling deploys would
mass-expire spuriously); the hash function is fixed (FNV-1a), a one-time
KV eviction at the changeover being the accepted cost.

### Notifications are flows

Every proposal transition emits an event on `vx.proposals.events`. How does
the on-call human hear about a pending proposal? The platform's own answer:
a flow — route it to Slack, PagerDuty, email with the connectors that
already exist. No notification subsystem; dogfood.

**Amendment A (2026-11-06, normative):** dead letters are in scope of "every
mutating path". Replay and purge had stayed on `VEJAS_TOKEN` as operational
actions, which left them in the agent's hands: a replay re-runs side effects, a
purge destroys what the agent's work is judged on, and dead letters are
untrusted content that agent reads. No proposal kind carries them, so in
governed mode they sit on `VEJAS_APPROVAL_TOKEN`: refused over MCP, and
`POST /dlq/replay|purge` want the `X-Approval-Token` header. On those routes
and on approve/reject, a valid approval token also answers the write gate. A
human approves with that token and not with `VEJAS_TOKEN`, so with both set, the
documented production posture, approving from the panel failed with a 401 from
the write gate until this change.

## The loop this enables (the acte-6 recipe)

A message dies (DLQ, version-tagged) → an agent reads `vejas_dlq`, drafts a
candidate, proves it (`vejas_time_travel` over the window that killed it,
`vejas_canary` on live traffic) → `vejas_propose` with the evidence → the
human sees diff + evidence in the panel, **approves** → promote fans out in
60 ms → DLQ replay: the dead messages pass under the new version, the
transition recorded in their envelopes. Self-healing, with the human owning
exactly one step: the meaning.

## Consequences

- Governance becomes a product surface, not a convention — the missing half
  of "the agent owns how, the human owns what it means."
- CONTROL.md v2 is discharged by unification (transport differs, queue and
  panel are one); the fleet console lists the same queue.
- New bus object: `VEJAS_PROPOSALS` KV, bounded like DLQ/audit; no new
  dependency.
- The panel gains its most consequential card: the approval queue.

## Rejected

- **Agent-approvable proposals** — defeats the purpose; approval is the
  human step.
- **Disk-based proposals** (CONTROL.md v2's original detail) — per-instance
  state in a clustered world; the bus is the shared truth.
- **A separate fleet queue** — two lists means missed approvals; the
  channel is a field, not a silo.
- **A notification subsystem** — the platform routes events; proposals are
  events.

## Open questions (for review)

1. Expiry semantics on *literal* proposals whose literal still exists after
   an unrelated baseline change — auto-rebase (the ADR-0021 follow-up) or
   expire-always for v1? Leaning expire-always: simple, safe, loud.
2. Panel approval and multi-user: v1 has one operator identity (the panel).
   Real RBAC/SSO is acte-5 territory — this ADR must not block on it, only
   leave the `approved_by` field ready.
3. Bounds: KV history depth, expired-proposal retention. *Answered by
   ADR-0045 point 8:* the bucket keeps a record `VEJAS_PROPOSALS_MAX_AGE_SECS`
   after its last change (7 days by default) and holds at most
   `VEJAS_PROPOSALS_MAX_BYTES`, with room kept for the decisions on every
   proposal the cap lets wait. A pending proposal expires, audited, once it
   waited half that age, before the bucket drops it. The audit keeps the
   proof of every decision and every expiry, whatever the bucket keeps.

## Amendment (2026-12-03): a proposal does not take a file that declares a driver

A driver decides what a unit reaches and with which credentials. A
connector's manifest declares one, and so does an answering service
(ADR-0032: `driver "http-rpc"`, its `BASE_URL`, and `HEADERS` that may carry
`secret()`). A proposal does not take such a file, in any mode, and a
`version` whose candidate declares a driver is refused too, so a version
cannot give a plain service one. Such a file changes in the repository. A
driver may opt in by name later (`PROPOSABLE_DRIVERS`). None does, so a new
driver stays closed until it is named.

In governed mode the panel's edit (`/surface/set`) is refused to everyone
and the panel submits no proposal, so a human changes such a file in the
repository there, as before.

The rules are checked when a proposal is submitted, when the queue is
listed and when a proposal is approved. A pending proposal they refuse, one
queued before a rule changed, expires with an audit record
(`proposal-expired`, with `refused`) and an event, as a moved baseline
expires one.

## Amendment (2026-12-03): a person approves the change they read

A person approves what they read, and all of it.

**The change is computed when the proposal is submitted.** The runtime
computes what approving the proposal writes: a `version`'s candidate, or the
source with the literal set. The source is the one the flow runs: its
version when one runs, otherwise its file. Approving writes where that
source comes from: a version where one runs, and in a cluster always a
version; otherwise the file. The runtime keeps the line diff of the two
with the proposal (`change`), next to the `baseline` hash of that source:
each changed line with three unchanged ones around it, a value the panel
masks (ADR-0017) read as `hidden`. It refuses, with the reason, a `version`
whose candidate does not parse, a proposal that changes nothing, a proposal
that changes a value the panel masks, and a change too big to read before
approving it: more than 500 lines, or more than 64 KiB of text, or a source
whose values have more than 4 MiB of paths, or one path of more than 4 KiB. Such a
change is proposed in parts, or made in the repository.

**A proposal never changes a value the panel masks.** What is masked cannot
be read, so it cannot be approved. A credential is masked at its own value:
a string under a name the panel masks, the literal's or a key's on the way
to it, at any depth of a table or a list, or the value of a pair that names
one (`{name: "Authorization", value: …}`). The rest of the entry shows, a
URL beside a token included. A flag, a number and `null` are
never masked, so `REQUIRE_AUTH = false` and `PASSWORD_MIN_LENGTH = 1` show
as they are. A proposal that adds, removes or changes a masked value is
refused when it is submitted, and again when it is approved, on the values
themselves and not on the text shown. Of a name or a key written twice
the last definition runs, so a proposal that adds, removes or moves a
definition of a masked value's path, or of a path above it, among the
others is refused the same way: it changes the value that runs, while every
line can read the same. A number under a credential's name is not masked,
as said above, so it shows in every change to its file. A person changes a
credential in the secret store or in the repository. The check at approval also refuses a
masked value changed in the queue after the change was shown, so the text
of a change needs no fingerprint of what it masks.

**The panel shows the whole change before Approve.** Every line, raw, long
lines wrapped and nothing cut. The control characters, the format characters
(the bidirectional controls among them), the characters that print nothing,
the spaces other than the ASCII one, and the specials from U+FFF0 to U+FFFF
(the object and the replacement characters among them) show as escapes
(`\u{202E}`), so no character can hide or reorder what a line says. The set
is one table in the runtime (`review::ESCAPED`), served to the page. On a
changed line, each character outside ASCII is marked, its code point on
hover, a combining mark shows as an escape, and a word that mixes scripts
(Latin and Cyrillic, say) is flagged. A line is laid out in the order its
characters are stored. The agent's evidence comes below the change, marked
as written by the agent, with the same escapes.

**Nothing moves under the pointer.** The review page never draws its lists
again on its own. A proposal or a dead letter that arrives while it is open
waits behind "N new: show", in a corner of the window, and joins the page
when the person asks, in a list at its end, below every card drawn, so that
no card lands above one drawn before. The changes proposed come first on
the page, then the dead letters, and the changes decided recently last. A
card shows its proposal's id. One decided or handled elsewhere is greyed
where it stands. On a narrow screen, where the menu sits above the page,
the review count keeps its width whatever its value, so a poll that changes
it moves no card. Approve takes two steps. The first click opens a confirmation, in a
fixed place, that names the proposal: its file, its kind, its id and the
counts of lines added and removed. It is bound to the id and the SHA-256
taken at that click, its own button approves, and it closes when its
proposal is decided elsewhere. A click within a second of the page being
drawn, of a decision or of the confirmation opening does nothing, and
neither does the second click of a double click. The same holds for a dead
letter's Replay and Discard.

**An approval is bound to what was shown.** The text of a change is the kind
and the file, then each line with its sign, a masked value read as `hidden`.
The panel computes the SHA-256 of the text it renders, and
`POST /proposals/{id}/approve` carries it: `{"diff_sha256": "<hex>"}`. The
runtime recomputes the change from the source as it is and the proposal. An
approval without the hash is refused, and the proposal stays pending. If the
hash differs, if the source has moved off the baseline, or if the change
touches a masked value, the approval is refused and the proposal expires,
with an audit record (`proposal-expired`, with both hashes, both baselines
or the reason) and an event. An approval writes the change it recomputed,
the one that was shown, and its audit record carries the hash. A proposal
queued before proposals carried their change expires the same way, as no
one was shown what it writes.

**Approvals of one file run one at a time.** A proposal is kept under the
name the runtime gives its file, its path from the root: `flows//route.vjs`
and `flows/./route.vjs` are kept as `flows/route.vjs`, and one kept under
another name expires. The runtime holds a lock per file from the baseline
check to the write and the proposal's new status, keyed on the file itself,
so the names of one file share it, a link's included. The queue's listing
takes it to expire a proposal. It writes a file whole: the text to a file
beside it, then a rename over it. A file that is a link stays a link: the
file it leads to is written, beside itself, and a link that leads out of
the root is refused. Of two
approvals of one file at once, one writes and the other is refused, as the
file moved under it. The lock holds within one runtime; across the
instances of a cluster, approving writes a version, and two approvals of
one flow at once on two instances are not yet ordered.

This settles open question 1 for now: a literal proposal whose file moved
expires, since what was read is no longer what approving writes.

**ADR-0045's action card reuses it.** That card shows text from the agent and
from systems raw, with the same escapes, and binds an approval to the SHA-256
of its preview. The panel's pieces (`rawHtml`, `sha256Hex`) and the
runtime's (`review::escaped_class`, `review::sha256_hex`) serve both.

## Amendment (2026-12-04): decisions across instances, and bounds (ADR-0045 point 8)

Every transition is a compare-and-set on the record's revision. A
submission creates its key, under an id with 64 random bits, and never
replaces a record. Approve, reject and expiry each move a record from
`pending`. An approval first writes to the audit what it will apply
(`proposal-approving`), naming the write that will claim the proposal, and
nothing moves when the audit refuses it: the answer is 503 and the proposal
stays pending. Then it claims the proposal, `approving`, writes the change,
and records its outcome, `approved`, or `failed` with the reason when the
write fails. A write whose answer was lost is read back before anything is
recorded. Of two decisions at once, on one instance or two, one is taken
and the other is refused with what the proposal became; an expiry that
loses to a decision writes and audits nothing. `created_at` is the time the
bus stamped on the record.

A claim lives ten minutes, or as long as a proposal waits when that is
shorter, and an approval writes only within the first half of it. Past it,
a claim whose approval did not record its outcome (its instance stopped, or
the bus refused the outcome or did not answer the write) is resolved by the
queue's sweep, by what became of the change. The claim names where the
change is written (`writes`) and, for a version, the write of the flow's
key the approval read (`version_at`). The record becomes `approved`, "found
applied", when the file runs the change, or "found applied, replaced
since", when the key's history holds it after `version_at`. Otherwise it
becomes `failed`, "not applied", once no write of the approval can land:
while the key's last write is still `version_at`, the sweep first writes
the key over it itself, the value as it is or a delete marker where there
is none, and the approval's write, which expects `version_at`, is refused
from then on. The audit names that fence before it is written
(`proposal-fencing`, with the key and `version_at`), and the sweep writes
none when the audit refuses the record. The fence carries the record's
`write` in its `Vejas-Fence` header, so the sweep's record of the
resolution names it (`fence`), whether this sweep wrote it or an earlier
one that stopped before it recorded the outcome. A version write is a
compare-and-set on the key's last write, a delete marker's included, never
a create, which would take a key over a marker. Either way the sweep's
record says what it found (`proposal-resolved`). `failed` is final and
nothing applies the change again, so a late approval loses its
compare-and-set and its intent record stays in the audit. The same rule
will serve the `running` state of ADR-0045's actions.

No move of a record lands without a record in the audit. An approval's
claim, a rejection, an expiry and the sweep's resolution first write their
intent (`proposal-approving`, `proposal-rejecting`, `proposal-expiring`,
`proposal-resolving`), which names the id their write carries (`write`, the
record's `write_id`), and write nothing when the audit refuses it; the
outcome is audited once the record is known to have moved. The approval's
outcome is audited before it is recorded: `proposal-approved` and
`proposal-failed` say what the approval found, the change applied or not,
and name the write that records it. When the audit refuses that record, the
record stays claimed and the sweep resolves it, its own records first, so a
failure never lands unaudited; when the write that records it does not
land, the sweep records what the claim became. A move whose answer never
came, the record read back as it was, may land still: a rejection answers
503 and says so, and the listing shows what the record became. A claim
whose answer never came is answered 503 too, and nothing is written under
it: if it lands, the sweep resolves it, "not applied". In a cluster a
promote writes its intent to its flow's audit (`promote-intent`) before its
version, and nothing when the audit refuses it; a rollback reads past it.
At start the runtime says when its clock runs 2 s or more ahead of the
bus's, since the queue reads a record's age by this clock against the time
the bus stamped on it, and when `VEJAS_PROPOSALS_MAX_AGE_SECS` is under
120, which leaves a claim less than a minute.

This has a price. While the audit refuses records, nothing in the queue
moves: an approval and a rejection answer 503, an expiry is not written and
the sweep logs it at every pass, a claim is not resolved, the records keep
counting against `VEJAS_PROPOSALS_PENDING_MAX`, and in a cluster a promote
answers 503. A record the bucket drops meanwhile
(`VEJAS_PROPOSALS_MAX_AGE_SECS` after its last change) leaves no outcome in
the audit. And a move that lands while its outcome record is not written,
its answer lost or its instance stopped between the two, has its intent
record only, and its event on `vx.proposals.events` is not sent either.

The bucket is bounded (open question 3, above), a proposal takes at most
512 KiB of JSON, its evidence included, and at most
`VEJAS_PROPOSALS_PENDING_MAX` wait at once. `vx.proposals.events` carries
the id, the kind, the file, the status and the times, never the payload,
the evidence or the change. In governed mode `GET /proposals` takes
`VEJAS_TOKEN` or the approval token. The checks of the listing and of a
decision are per kind: a kind this release does not know expires, audited,
when it is listed or decided, or once it waited like any other, and is
shown by the fields every kind has.

This orders the two approvals of one flow on two instances that the
amendment above left open. Of two approvals of one proposal, the claim lets
one write. Two proposals of one flow approved at once on two instances each
claim their own, and each reads the flow's version with the source it
replaces. Approving writes the new version over the entry it read, a
compare-and-set too, so one writes and the other fails with the reason.
