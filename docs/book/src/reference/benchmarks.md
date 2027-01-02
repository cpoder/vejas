# Benchmarks

Every number quoted in these docs is reproducible from
[`bench/`](https://github.com/cpoder/vejas/tree/master/bench) — scripts, not
claims. Machine of record: an 8-core dev machine under WSL2; run them on
yours. The first three rows are of January 2027, the others of August to
December 2026.

## Current numbers

| Metric | Value | Reproduce with |
|---|---|---|
| Cold start (spawn → healthz) | 35 ms | `bench/cold.py` |
| Runtime RSS under load | 21 MB (86 MB with 50 flows, each with a backlog) | `bench/flow-only.sh`, `bench/multi-flow.sh 50` |
| Binary | 19.3 MB | `ls -l core/target/release/vejas-runtime` |
| e2e latency, uncongested (webhook→flow→sink) | **p50 2 ms, p99 3 ms** | `bench/paced.sh 20 15` |
| e2e paced sustained ~1 900/s | p50 14 ms, p99 36 ms, 20 000/20 000 | `bench/paced.sh 2000 15` |
| e2e saturated (32 conns) | ~4 900/s ingest, ~2 650/s delivered (sink-bound) | `bench/run.sh 15 32` |
| Isolated flow hop | 13 652/s (13 746/s aggregate over 10 flows) | `bench/flow-only.sh`, `bench/multi-flow.sh` |
| Tracing, runtime CPU per flow hop | 72.5 µs before tracing; +1.5 µs with no exporter (1.5 to 4.5 over four series), +10.5 µs exporting every span, +4 µs one trace in ten | `bench/trace-cost.sh` |
| Trace record, runtime CPU per flow hop | 74 to 75.5 µs with the record off; +17.5 to +20 µs recording every hop, +12 to +13.5 µs without payloads, +3.5 to +4 µs one trace in ten (two series) | `bench/trace-cost.sh` |
| Trace record's steps, runtime CPU per flow hop | +3.5 to +5.5 µs over the record without them, about 2 of it on the record's thread, on a flow of eleven statements (two series of eight alternating pairs) | `bench/pairs.sh` |
| Emit ids (ADR-0043), CPU per flow hop | with each emit's id and its hash, the default: +4.5 µs in the runtime (of 105) and +9 µs in the NATS server over the runtime before them; +4.5 µs and +6 µs over the same runtime with `VEJAS_EMIT_IDS=off`, itself +2.5 µs and +3 µs over before (three series of eight alternating pairs; a pair moves by up to 20 µs, the medians by 2) | `bench/pairs.sh` |
| Emit ids, NATS memory | about 300 bytes an id held for the stream's duplicate window (three minutes on the stream the runtime makes, with the default ack wait): 31 to 43 MB more for 120 000 ids of 50 characters (four pairs), 40 to 58 MB for 200 000 emits of a flow (three pairs) | `bench/flow-only.sh 200000` |
| Emit options (ADR-0042), runtime CPU per flow hop | +12.5 µs for an emit with a key, two headers and a time over one without, half of it on the record's thread, which masks the headers by name too and keeps what it read of a name: +19 µs without that (eight alternating pairs) | `bench/pairs.sh` |
| Trace record, NATS memory per trace kept | 200 to 450 bytes (the subject index) | `bench/trace-subjects.py` |
| MQTT loopback, QoS 1 both ways, real mosquitto | 2 070 rt/s, 5 000/5 000 | `bench/broker-mqtt.sh 5000` |
| Cluster: instance kill -9 under load | 20 000/20 000, zero loss | `bench/cluster.sh` |
| Cluster: singleton failover | at most 2 s graceful / 4–5 s crash at a TTL of 3 s (the crash is TTL-bound) | `bench/cluster-gaps.sh` |
| Cluster-wide version promote | 20 ms convergence, lossless mid-burst | `bench/cluster-promote.sh` |

Every hop persisted in JetStream throughout — the guarantee never moved
while these numbers were earned. Methodology, the five ceilings that fell
(and their causes), and the honest comparison table against Redpanda
Connect and n8n:
[`bench/README.md`](https://github.com/cpoder/vejas/blob/master/bench/README.md)
and [`bench/compare/`](https://github.com/cpoder/vejas/tree/master/bench/compare).
