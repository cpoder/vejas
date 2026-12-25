# No queue manager in CI — invariants are CI-tested against a fake broker
A meaningful mock of an IBM MQ queue manager would be a queue manager. What
CI verifies instead: the env-file credential lint (above); the crate's tests
(connectors/mq), with the source's commit order against a fault-injecting fake
queue (no loss on a crash before MQCMIT, consume only after commit) and the
layout of each #[repr(C)] descriptor (size_of == its MQ*_LENGTH_1); and
e2e/mq.sh, which runs the real binary against a real bus and a stand-in of the
client library (connectors/mq/stand-in): the text of code pages 819 and 500, a
message with properties, one that cannot be converted, a connection that breaks
before the commit, and the settings. "No loss" stands on the order get under
syncpoint, stored by the stream, then MQCMIT, and on the queue manager's
syncpoint behaving as the stand-in does.
What to verify against a real queue manager before production: the MQI
semantics the fake models (MQGET syncpoint / MQCMIT / MQBACK behavior on
YOUR qmgr version), channel auth + TLS for your channel, and one end-to-end
message each way. Upgrade path: an ibmcom/mq Developer-container CI leg if
real usage warrants it (noted in ADR-0023, not built).

## Verified against a real queue manager (out of band)
2026-08-23, an earlier build of the connector, against the free MQ Developer container (icr.io/ibm-messaging/mq,
QM1): source drained real MQPUTs to the bus in order (CURDEPTH 5→0), sink
landed bus messages as real MQPUTs (contents read back with amqsget), and
the backout invariant held live — with the bus down, thousands of real
MQGET→MQBACK cycles lost nothing; the message reached the bus the moment it
recovered. Found and fixed, then re-verified live: password auth via MQCSP
(MQCNO v5 — the layout needs ConnectionId before SecurityParms; verified
end to end against CHCKCLNT(REQUIRED): valid password connects and drains,
wrong password and no-credentials both fail clean with 2035), and a
progressive backoff on repeated MQBACK. Packaging: the redistributable
client needs its full directory structure — lib64 alone segfaults inside
libmqic.
