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

### A new topic survives the loss of a leader from the moment it is created (#306)

A partition started with its leader as its only in-sync replica; the other replicas joined the ISR when the leader
had seen them fetch. For that long the leader was the partition's last in-sync replica, and since 0.7.0 a leader
that fails then leaves the partition without one until it is back. A new partition now starts with every replica
the controller holds to be alive in its ISR, as in Kafka: their logs are as empty as the leader's. A replica that
is in the ISR and never fetches is taken out by the leader after its lag time, as before; until then an `acks=all`
produce waits for it.

## Breaking changes

<Only when real. Each change has been on a back-compat ramp through the
prior minor and is removed in this release.>

### <Title of the breaking change> (#issue)

<What changed on the wire / API / package surface, what to do to migrate.>

## Acknowledgements

<Optional. Short. Names contributors who exercised the rc series or
reported the bugs that landed as fixes.>
