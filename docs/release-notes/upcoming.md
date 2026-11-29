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

### A broker stops when it is told to, whatever is connected to it (#256, #255, #304)

A broker that was stopped waited for its connections for the whole shutdown timeout — thirty seconds with the
default — and only then told them to end. A connection with nothing under way held it for that long: a client
between two requests, a peer's pooled connection, a port probe that had sent nothing. The broker now tells its
connections first: none takes a further request, each answers what it has read and closes, and a fetch that waits
for data is answered with what there is. The shutdown timeout is what a request under way is given, no longer
what every stop costs.

A broker that runs alone also waited out half that timeout for another broker to take over the controller's
office, which none could. A controller that is the only voter steps down and goes on; one that leaves a cluster
hands its partitions only to brokers that are alive, and stops trying once a decision does not commit.

And the shipped broker ended its connections after the host had taken its logging down, so that the end of each
connection was logged to a disposed event log on Windows, and the process ended with an unhandled exception
instead of exit code 0. The connections now end while the host stops, the stop returns when their handlers have,
and the end of a connection by the broker's own stop is not logged as a client's error.

## Breaking changes

<Only when real. Each change has been on a back-compat ramp through the
prior minor and is removed in this release.>

### <Title of the breaking change> (#issue)

<What changed on the wire / API / package surface, what to do to migrate.>

## Acknowledgements

<Optional. Short. Names contributors who exercised the rc series or
reported the bugs that landed as fixes.>
