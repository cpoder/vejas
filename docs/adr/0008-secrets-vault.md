# 0008 — Secrets via a Vault, never in literals

- Status: Accepted
- Date: 2026-08-19

## Context

Connectors and flows need credentials (webhook signing keys, API tokens, DB
passwords). Two hard constraints collide with the platform's design: the
business surface makes literals editable in the dashboard and versionable in
git (ADR-0005) — so a secret must **never** be a literal — and the runtime is
all-Rust, single-process (ADR-0009), so the secret path must be in-process, not
a sidecar.

## Decision (built)

- A **`SecretStore` trait** (`core/src/secrets.rs`): **VaultStore** (HashiCorp
  Vault KV v2, when `VAULT_ADDR` is set) and **EnvStore** (dev default:
  `secret("a/b")` → env `VEJAS_SECRET_A_B`). The backend is chosen at startup,
  not a code dependency; cloud KMS is a future backend.
- Secrets are referenced, never inlined: the `secret("path/key")` builtin
  resolves at run time (fail-closed: a missing secret aborts the run). The
  value is used by the flow/connector but is **never a literal**, so it never
  enters the business surface, the file, or the panel. A connector manifest
  resolves the same way: its config is produced by **evaluating** the manifest,
  so `WEBHOOK_URL = secret("slack/webhook")` yields the real value into the
  driver's config while the manifest file holds only the reference.
- Static `NAME = secret("…")` references are captured (`Program.secret_refs`)
  and surfaced via `/graph` and the `vejas_secrets` MCP tool — references only,
  never values.
- **Built since:** a writable `FileStore` backend (0600 JSON file via
  `VEJAS_SECRETS_FILE` — the on-prem collector's store) and a **write-only
  `set`** on the trait (Vault KV v2 write-through with merge; env stays
  read-only). Setting a value restarts the units referencing it. The panel's
  Secrets card lists references with a resolve-status (probed, value
  discarded) and takes values without ever displaying one.

## Consequences

- "The whole script is editable and versionable" stays true without leaking
  credentials into git or the dashboard.
- Rotation is a Vault concern, transparent to flows.
- **Cost:** a resolution + caching layer with careful failure semantics (a
  missing secret must fail closed, loudly); Vault becomes an operational
  dependency for deployments that use it (the dev backend avoids that locally).
- **Open questions:** caching/TTL (Amendment B) and revocation; per-package scoping of secret
  paths (a package should not read another's secrets — mirrors ADR-0004's
  private-by-default stance); audit of secret access.

**Amendment A (2026-11-06, normative):** a secret value never enters a run
that is shown rather than performed. v0.3.6 evaluated preview, time-travel,
shadow-replay and canary with the real store, so their results carried the
value: a time-travel candidate gave it to an agent holding only `VEJAS_TOKEN`,
and `GET /preview` gave it to anyone who reached the port. Those paths now use
`Engine::shadow`, where `secret()` stays fail-closed and yields
`<secret:path/key>`. `Engine::live` is the only way to a value and there is no
default constructor, so a new proof path has to choose.

**Amendment B (2026-12-24, normative):** one table in the process holds the
value of each reference in use, and every reader reads it
(`core/src/secrets/table.rs`). It answers the open question of caching.

- The store is asked at the first read of a reference, many at once asking
  once, then every 30 s by one thread for the process (Vault: one request for
  each path). A secrets file that moved (time, size, inode) is read at the next
  read. A set updates the table at once. An entry that no unit names and no run
  read for an hour goes.
- **A store that gives no answer changes nothing**: the value read last stands,
  and the reference is `unreadable`. No answer is anything but a value or the
  store's own word that there is none: no connection, a time-out, 429, 5xx, a
  sealed Vault, 401, 403, a body that is not the store's, a file that cannot be
  read or parsed. An answer that there is none (Vault's 404, a key not at its
  path or not in the file) makes the reference missing.
- Empty is missing; a number or a boolean is its text; an object, a list or
  null is an error. Two references that read one environment variable are both
  an error.
- A value that changed restarts the units whose file names the reference, by
  the path a set from the panel takes. A flow needs none.
- The trace record's masks learn a value when the table takes it.

The cost: a secret revoked in the store is used for up to 30 s more, and one
revoked by refusing the runtime's token is used for as long as the runtime
runs.

Added 2026-12-24: a 401, 403 or 407 from a system called over HTTP has the
thread read the store again at once, unless a read began less than 5 s before.
The call that was refused does not wait.

## Alternatives considered

- **Env vars only** (today's stopgap): fine for one Slack webhook, doesn't
  scale to many connectors, no rotation, leaks into process listings.
- **Secrets as encrypted literals in the file:** keeps one-file simplicity but
  puts ciphertext in git and couples key management to the repo — rejected.
- **A secrets sidecar/agent:** reintroduces a second process against ADR-0009.
