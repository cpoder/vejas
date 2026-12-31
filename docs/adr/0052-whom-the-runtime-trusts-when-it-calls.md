# ADR-0052: whom the runtime trusts when it calls, and how it says who it is

Status: Accepted. Date: 2026-12-31.

## Context

An internal system often has a certificate that the company's own authority
signed, and some partners ask their callers for a certificate. The binary
carries the public authorities. The bus connection already goes by the
machine's store, and Kafka's drivers have settings for an authority and a client
certificate.

## Decision

1. **What the machine trusts is trusted**: beside the public authorities, those
   of the machine's store, or of `SSL_CERT_FILE` and `SSL_CERT_DIR`, for every
   TLS connection the runtime opens that has no `CA` of its own.
2. **A connector can have its own**: `CA`, `CLIENT_CERT` and `CLIENT_KEY`, the
   three settings of Kafka's drivers, on the HTTP and MQTT drivers too. `CA`
   alone then says who signs. The key is a text given with `secret()`.
3. **They go with TLS.** Where nothing would read them, they are refused.
4. **Renewed files are taken with no restart** by the HTTP drivers, within the
   hour, or within a minute once a certificate was refused, and by MQTT at each
   connection. A new key in the secret store starts the connector again. A file
   that does not go with the key leaves an HTTP connector on those it read
   before, so a certificate with a new key is written before its key.
5. **An error of a certificate says what to do.**

## Why

A company that runs its own authority has already put it in its machines'
stores: the runtime then needs no setting. A `CA` that stands alone lets one
connector trust one authority and no other.

## Consequences

- An authority that the machine trusts can sign for any system the runtime
  calls without a `CA`.
- The machine's store is read once: a change to it takes a restart.
- A connector that gives any of the three has an HTTP agent of its own. 32 are
  kept, and each serves an hour.
- With the key first, the connector stops until its file is there: a pair made
  from another key is never used in its place.
- Kafka reads its files when the unit starts.
- Kafka's errors keep the words of its client.

## Left out

- Revocation lists.
- A path for the key, and keys in hardware.
- `slack-out`, which calls a public address, has no settings of its own.
- The standalone bridges, which run in their own processes.
