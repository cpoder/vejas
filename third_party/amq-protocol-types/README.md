# amq-protocol-types 1.2.0, patched for Vejas

This is [amq-protocol-types](https://github.com/amqp-rs/amq-protocol) 1.2.0 as
published on crates.io (upstream commit
`bebc1a9e8e8d99ec4fd6aa343d36044734950a86`), the one that amiquip 0.4 reads
AMQP with. The AMQP bridge takes it through `[patch.crates-io]` in
`connectors/amqp/Cargo.toml`. It is BSD-2-Clause, like upstream: `COPYING` is
upstream's, unchanged.

Only `Cargo.toml`, `src/` and `COPYING` were copied, without the integration
tests. The first commit that added this directory holds the published source
unchanged. Every changed place carries a `Vejas patch` comment.

## The patch

A short or a long string that is not UTF-8 is read as `hex:` and its bytes in
hexadecimal, and every property and header behind it is read at its place
(`src/parsing.rs`). AMQP's strings are bytes: a `correlation_id` that is a
binary number is a message like any other. Nothing else is changed. The bridge's
own tests read such strings (`connectors/amqp/src/main.rs`).

The fork is dropped with amiquip, or once a release that amiquip takes reads
such a string.
