# Test certificates

Made by `sh make.sh` with `openssl`, valid for 100 years but for `ended.pem`. Their keys are public
and are for the tests of this repository alone: `core/src/tests/http_limits.rs`,
`core/src/tls.rs` and `e2e/tls.sh`.

| Files | What |
|---|---|
| `ca.pem` | the authority a test's client trusts |
| `server.pem`, `server-key.pem` | the runtime's pair, for `localhost` and `127.0.0.1` |
| `other.pem`, `other-key.pem` | a second pair, for a renewal (key in SEC1) |
| `rsa.pem`, `rsa-key.pem` | an RSA pair (key in PKCS#1) |
| `ended.pem`, `ended-key.pem` | a pair signed by itself whose certificate ended in 2020 |
| `self-ca.pem`, `self-ca-key.pem` | a pair signed by itself, an authority's own (`CA:TRUE`) |
| `self.pem`, `self-key.pem` | a pair signed by itself with `CA:FALSE` |
| `client-ca.pem` | the authority of the clients |
| `client.pem`, `client-key.pem` | a client's pair |
| `stranger-ca.pem` | another authority of clients |
| `stranger.pem`, `stranger-key.pem` | a client of that authority |
