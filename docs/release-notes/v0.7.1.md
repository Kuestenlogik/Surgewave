---
title: A consumer that stops at once, and a new topic that survives its leader
version: 0.7.1
---

0.7.1 closes two gaps that 0.7.0 left open. A native consumer that is stopped ends within a round trip instead of
waiting out the fetch it had cancelled, and a new partition starts with its live replicas in sync, so it has a
successor for its leader from the moment it is created. Both are changes in the broker: a cluster gets them by
upgrading its brokers, a client alone does not.

## Fixes

### A consumer's dispose no longer waits behind the fetch it cancelled (#308)

A broker carries out the requests of a connection one after another. A fetch that finds no data waits for some,
for as long as the client asked for, and whatever the client sent behind it waited with it. A consumer whose
`ConsumeAsync` was cancelled and that was then disposed sent its last commit behind the fetch it had just
cancelled, and `DisposeAsync` returned when the fetch's wait was over: about 3.5 seconds on an idle topic, and a
host that stops several consumers one after another needed that for each of them.

A fetch that waits now gives way to a request that is not a fetch and waits behind it on the same connection: it
is answered at once with what there is, and the request behind it is carried out. Measured against an embedded
broker, the dispose of such a consumer takes 1 to 10 ms instead of 3.5 s. A fetch that waits is not ended by
another fetch behind it, so a client with several partitions on one connection keeps its waits. The fix is in the
broker; the client is unchanged.

### A new topic survives the loss of a leader from the moment it is created (#306)

A partition started with its leader as its only in-sync replica; the other replicas joined the ISR when the leader
had seen them fetch. For that long the leader was the partition's last in-sync replica, and since 0.7.0 a leader
that fails then leaves the partition without one until it is back. A new partition now starts with every replica
the controller holds to be alive in its ISR, as in Kafka: their logs are as empty as the leader's. A replica that
is in the ISR and never fetches is taken out by the leader after its lag time, as before; until then an `acks=all`
produce waits for it.
