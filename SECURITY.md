# Security

## Report a vulnerability

Use the private form: the **Security** tab of this repository, then
**[Report a vulnerability](https://github.com/cpoder/vejas/security/advisories/new)**.
Only the maintainers see the report. Please open no public issue for it.

What helps:

- the version (`vejas-runtime version`) and how it runs: the image or the
  binary, governed mode or not, the names of the settings you gave;
- the steps, and what they give;
- a proof when you have one, on data that you made up.

Never send a real credential or real messages.

## What happens next

| Step | When |
|---|---|
| An answer that says the report was read | within 48 hours |
| What we make of it, and how serious it is | within 7 days |
| A release with the fix, when it is critical or high | best effort within 30 days |
| A release with the fix, otherwise | best effort within 90 days |

The fix comes out with an advisory on this repository. It names you if you wish.
You may publish what you found 90 days after the report, or once the fix is
released, whichever comes first.

## Versions

Fixes go into the latest release. There is no older line that gets them: an
upgrade within `0.x` is described in
[Upgrading](https://vejas.dev/docs/guides/upgrading.html).

## In scope

The runtime, its image, the connector crate and the connectors of this
repository:

- a request that writes, approves or runs something without the credential that
  the [HTTP API](https://vejas.dev/docs/reference/http-api.html) asks for it;
- an agent that does, in [governed mode](https://vejas.dev/docs/guides/governed-mode.html),
  what waits for a human;
- a credential shown in a log, an event, a trace, a dead letter or an answer;
- a message, a webhook, a request or a file that stops the runtime, or that
  makes it take memory or time without bound;
- a webhook taken although its signature is wrong.

## What the runtime trusts

These are choices, documented, and no vulnerability by themselves:

- **Without `VEJAS_TOKEN`, every route is open.** The binary listens on
  `127.0.0.1` until `VEJAS_HTTP_ADDR` says otherwise, the bundled compose file
  publishes the port on localhost only, and the runtime warns when it listens
  further with no token.
- **`VEJAS_TOKEN` protects what writes, `VEJAS_READ_TOKEN` what reads.** Without
  the second, the reads show messages, dead letters and the code of the
  workspace to whatever reaches the port: set it, or keep the port on localhost
  or behind a proxy that asks who is there.
- **Whoever writes the workspace's files can run commands**: an `exec` connector
  is a command. So can the holder of `VEJAS_TOKEN` outside governed mode.
- **The bus is behind the runtime's doors.** Whoever can publish on it, or read
  it, goes around them. Give it its own credentials, and publish its port to
  nobody who does not need it.

Files that put TLS, these credentials and a password on the bus around the
runtime are in [`examples/protected`](examples/protected), with
[their guide](https://vejas.dev/docs/guides/protected-deployment.html).
Where no proxy stands, the runtime serves TLS itself from a certificate and its
key (`VEJAS_TLS_CERT_FILE`, `VEJAS_TLS_KEY_FILE`).

## What is in place

- Writes, the agent's calls and the approvals each have a credential of their own.
- A workspace names its credentials and never holds them. The runtime masks them
  in its log, events, traces, dead letters and answers
  ([Secrets](https://vejas.dev/docs/concepts/secrets.html)).
- A webhook's port can ask each request for its sender's signature (`SIGNATURE`
  of the `http-in` connector), and answers 401 without it.
- Every lockfile of the repository is checked against the RustSec advisories on
  each pull request and each day (`.github/workflows/audit.yml`). An advisory
  that is set aside is named in `.cargo/audit.toml`, with the reason.
- From the release after v0.9.1 on, the binary and the image carry a signed
  statement of the commit and the workflow that built them:

  ```bash
  gh attestation verify vejas-runtime-X.Y.Z-linux-x86_64 --repo cpoder/vejas
  gh attestation verify oci://ghcr.io/cpoder/vejas-runtime:vX.Y.Z --repo cpoder/vejas
  ```
