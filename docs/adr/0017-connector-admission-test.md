# 0017 — The connector admission test

- Status: Accepted
- Date: 2026-08-22

## Context

The manifesto's counter-bet on catalogs: a small catalog + a good SDK +
agents may compound faster than hand-built catalogs ever did. For that to be
credible, "we have a connector for X" must mean something verifiable — not a
`.vjs.example` that parses and nothing more. ADR-0010 solved the same
problem for language transforms with an admission test; this is the
connector equivalent. The cookbook validation pass (2026-08-22) showed
agents produce good recipes fast; what is missing is the bar they must
clear to be *counted*.

## Decision (proposed)

A connector recipe is **certified** when it ships as a directory —
`docs/examples/connectors/<name>/` — holding four things, all enforced by a
CI admission job:

1. **The manifest** (`<name>.vjs.example`) — parses (`vjs-check`, already in
   CI), declares a `driver` from the live catalog, and its doc header states:
   purpose, subjects in/out, every secret path it expects, and the remote's
   pagination/rate notes when relevant.
2. **The credential rule, linted** — any literal whose key matches the
   credential pattern must be a `secret()` reference; the lint fails the
   admission job on a literal credential. The pattern (chosen empirically,
   2026-08-22, on a 55-key labeled benchmark of real harvested keys — repo,
   agent-generated, production deployment — plus common env conventions):

   `pass(wd|word)|secret|(^|[_-])token$|api[_-]?key|^auth$|[_-]auth$|^auth[_-]|authorization|webhook_url`

   Two measured subtleties: `token` matches as a **suffix only** — real
   tokens end with it (`GITHUB_TOKEN`, `ACCESS_TOKEN`) while plain config
   keys prefix or pluralize it (`TOKEN_URL`, an observed production false
   positive of the previous pattern; `MAX_TOKENS`) — and `_key$` was
   **rejected on data**: it would mask real business keys observed in our
   own corpus (`JIRA_PROJECT_KEY`, `FRAMEWORK_KEY`). Benchmark result vs
   the previous pattern: missed credentials 12→8, false masks 3→1. The
   benchmark itself is committed (`e2e/admission/pattern-bench.py`) and
   re-measures the profile whenever the single-sourced const changes. **Single-source requirement**: today that regex lives only in
   the panel's JS (`isSecretKey`, panel.html) — duplicating it in a Rust
   lint would create two definitions whose divergence is a security hole.
   The decided mechanism: a `pub const SECRET_KEY_PATTERN` in `secrets.rs`
   becomes the source of truth; the lint consumes it, and the runtime
   injects it into the served panel (placeholder substitution in the
   `include_str!`'d page). One definition, two consumers — the claim is
   true only once that extraction lands, and the extraction is part of
   implementing this ADR.

   **Stated limit of the heuristic**: it matches key *names*, not values,
   and the benchmark shows an irreducible floor — `PASSPHRASE`,
   `CREDENTIALS`, `BEARER`, `DATABASE_URL` (embedded password),
   `SERVICE_ACCOUNT_JSON` and the bare `PRIVATE_KEY`/`SIGNING_KEY` family
   slip any name pattern that does not also flag real business keys. That
   floor is covered by the other layers: the generation contract
   (empirically, agents used `secret()` unprompted in every validation run)
   and ADR-0008 as the documented rule. The lint also descends into
   doc-literal sub-keys (`ENV = {SAP_PASSWD: …}`), matching the panel's
   masking scope.

   **camelCase, decided on 2026-11-26.** The benchmark held only UPPER_SNAKE
   names, and `(^|[_-])token$` needs a separator: `accessToken`,
   `refreshToken` or `idToken` in a JSON payload passed the record's mask in
   the clear. Every reader of the pattern now reads a key with an underscore
   where a lowercase letter or a digit meets an uppercase one
   (`secrets::key_as_read`: `accessToken` reads `access_Token`), so a name is
   masked the same in either convention. On 43 labelled camelCase names, as
   JSON APIs spell them, credentials missed went from 18 to 3 (`privateKey`,
   `accessKey`, `masterKey`: the floor above), against 9 false masks: the
   pagination tokens (`nextPageToken`, `pageToken`, `NextToken`,
   `continuationToken`, `syncToken`), push addresses (`deviceToken`,
   `registrationToken`) and `authType`, `authMethod`, which their snake_case
   spellings already gave. The founder took the trade-off; the benchmark now
   holds the 43 names and pins it. The record also masks the value of a
   pair whose name names a credential, `{"name":"Authorization","value":…}`
   in a header list, an environment list or tags.
3. **A golden fixture** (`fixture.json`) — one real-shaped sample of what
   the connector publishes (source) or consumes (sink), envelope included
   when the driver adds one. This is what downstream flows are golden-tested
   against, and what the cookbook shows.
4. **A probe mock** (`mock.mjs`, where the remote can be mocked) — a
   minimal local stand-in for the remote API (the `e2e/mock-*.mjs` pattern).
   The admission job boots a throwaway runtime, starts the connector against
   the mock with dummy secrets, and requires a green `vejas_test_connector`
   probe plus at least one published message matching the fixture's shape.
   Where the remote cannot be mocked meaningfully (SAP's RFC gateway), the
   recipe is certified **with a stated exception** — the README says what
   was verified instead (e.g. the recorded live demo) — never silently.

The public claim follows the test: the connector counter (vejas.dev, README)
counts **certified recipes only**, and links each to its directory. A recipe
that fails admission is a draft, not a connector.

## Consequences

- "Agent writes a connector in hours" becomes "agent writes a **certified**
  connector in hours" — the admission job is the reviewer that never tires.
  The generation loop can even run it: an agent iterates until admission
  passes, unattended.
- The six existing flat recipes (Slack, ServiceNow ×2, Jira ×2, Workday)
  migrate to directories and pass admission first; the flat `.vjs.example`
  form stays valid for *drafts* only.
- CI grows one job (`admission`) — per recipe: a dedicated `nats-server`
  (**with `-js`** — without it the probe dies on "no responders"), a
  throwaway runtime on recipe-disjoint ports (parallelizable), dummy
  secrets via the existing `EnvStore` (`secret("a/b")` ← env
  `VEJAS_SECRET_A_B` — nothing to build), readiness by polling `/healthz`
  (never a fixed sleep), teardown by captured PID or `pgrep -x` (never
  `pkill -f` with a pattern the script itself contains). Measured ~3 s per
  recipe, bounded, no real credentials in CI ever. The probe is the
  existing `vejas_test_connector` (`{file} → {ok, detail}`).
- The catalog's growth rate becomes measurable and honest — the number on
  the site is the number of directories that pass, nothing else.

## Rejected

- **Certification by review** (a human reads the recipe): does not scale
  with agent-speed production, and the reviewer's bar drifts. The test is
  the bar.
- **Live-API certification in CI** (real credentials against real SaaS):
  flaky, secret-hungry, rate-limited, and it would make third-party
  contributions impossible to verify. Mocks + the probe contract cover the
  seam; the `vejas_test_connector` probe against the *real* remote remains a
  deploy-time act (panel "Test" button), where the real credentials live.

## Amendment, 2026-12-25: the masks know the values before anything is shown

The record's masks take out the values a secret store handed out, so they
know a value only once the process has read it. The runtime therefore reads
every reference of the workspace, those of a running version included, at the
start and after a reload, and waits two seconds for it. Until each has had an
answer, a surface that shows the content of messages answers `503` instead.
A path that the token may not read, while it reads others, holds nothing up:
what it holds was given to no run of this process; the log and the Secrets
page name it. The runtime's own credentials are among the values. A trace is masked again
as it is read. A dead letter keeps the places of its payload that held a
value (`masked`), which outlive a rotation; a message of the stream carries
no such mark.
