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

### A broker is ready only once the controller has registered it (#271)

A broker reported ready, and answered clients, as soon as it had caught up with the metadata log. The controller
places the replicas of a new topic on the brokers that are registered, and a broker registers a moment after it has
caught up: a topic a client created through a broker in that moment was placed without that broker, with fewer
replicas than asked for where no other broker made up for it. Registration is now part of the startup handshake, as
a Kafka broker starts processing requests only once the controller has registered it: the broker accepts clients,
`/health/ready` answers 200 and the ready line is logged once its own registration is in the metadata log and applied
on the broker itself. A registration an earlier run of the broker left in the log does not count.

A broker that started before the other voters also never registered where one voter stayed down: the attempts it
had made before a controller existed were counted against the controller named afterwards, which was then never
asked. A broker now counts against a controller only what that controller failed to answer, and asks it again once
the other voters did not answer either.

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
