---
title: <what this delivery is about, as a sentence — it is the release's heading, not its version>
version: <X.Y.Z, no leading v>
---

<One-sentence summary of what the release is about. Sets the frame
before Highlights drops into specifics.>

## Highlights

### <Headline of the first major change> (#issue)

<2-4 sentences. What changed, why it matters to the user, where to
look in the docs / settings.>

### <Headline of the second major change> (#issue)

<...>

## Fixes

### The brokers of an embedded cluster are started together and handed back ready (#264)

`SurgewaveRuntime.StartAsync` hands back a broker caught up with its metadata log only where that broker is its
whole quorum; a broker of several gets there once a majority runs, and whoever embedded a cluster started its
brokers one after the other and found out for itself when the cluster could be used. `SurgewaveRuntime.StartClusterAsync`
takes the options of all brokers, starts them and returns once each has caught up and is registered with the
controller; if one does not start, those that did are stopped and the failure is the caller's.
`WaitForMetadataCaughtUpAsync` now reports a cluster component that failed to start instead of waiting it out.
The client listener of a broker started on its own with `StartAsync` still opens before the broker has caught up.

### One controller and brokers that do not vote: the controller elects itself (#259)

A broker that is the only voter of the declared controller quorum, and is told of other brokers through its
cluster nodes, waited for a peer before its first election. None of those brokers is a voter, so it was never told
of one and never became the controller: a cluster of one controller and several brokers did not start. A declared
quorum now says who is waited for; the cluster nodes do only where no quorum is declared.

### A broker is ready only once the controller has registered it (#271)

A broker reported ready, and answered clients, as soon as it had caught up with the metadata log; its lifecycle
loop registered it with the controller a moment later. Registration is now part of the startup handshake, as a
Kafka broker starts processing requests only once the controller has registered it: the broker accepts clients,
`/health/ready` answers 200 and the ready line is logged once its own registration is in the metadata log and applied
on the broker itself. A registration an earlier run of the broker left in the log does not count.

A broker that started before the other voters also never registered where one voter stayed down: the attempts it
had made before a controller existed were counted against the controller named afterwards, which was then never
asked. A broker now counts against a controller only what that controller failed to answer, and asks it again once
the other voters did not answer either.

### A topic is not created with fewer replicas than asked for (#315)

A topic asked for with more replicas than the cluster has brokers was created with as many replicas as there were
brokers, and the client was told nothing: three replicas asked for on two brokers were two, for good. Such a request
is now refused, as Kafka refuses it: `INVALID_REPLICATION_FACTOR` over the Kafka protocol and gRPC, also for a topic
that would be auto-created with a default replication factor the cluster cannot carry, and `InvalidRequest` over the
native protocol. A broker on its own, without a cluster, is unchanged.

### A broker that joined is unfenced by the controller (#316)

The shipped broker reported no metadata position with its heartbeats, so the controller never held a broker that
had joined to be caught up and it stayed fenced; DescribeCluster on the controller reported it so. The broker now
reports its Raft node's commit index, as the embedded runtime did.

### A stopping broker does not tell its leader that their logs differ (#266)

A broker that stops ends its Raft node before the server that takes the other brokers' requests. For that moment
the leader's requests were answered "not accepted", which is a follower's word for a log that does not match: the
leader lowered that follower's position by one with every heartbeat and counted the answers as contact. A stopped
node now leaves such a request unanswered, as a broker that is gone does. The controller's stop also waits for what
it had started beside its loop — taking office, creating the internal topics, a rebalance — which used to run on
after the stop had returned, and stopping the queue of replica transitions a second time no longer throws.

### <Grouped fix headline> (#issue, #issue)

<1-3 sentences per group.>

## Breaking changes

<Only when real. Each change has been on a back-compat ramp through the
prior minor and is removed in this release.>

### <Title of the breaking change> (#issue)

<What changed on the wire / API / package surface, what to do to migrate.>

## Acknowledgements

<Optional. Short. Names contributors who exercised the rc series or
reported the bugs that landed as fixes.>
