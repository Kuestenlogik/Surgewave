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

### Plugins can bring native libraries

A `.swpkg` only took the `.dll` files next to the plugin, so a native library such as DuckDB's was missing and the plugin
failed when it was used. Packing takes `runtimes/<rid>/native/` along now, installing extracts it, and the broker loads the
library for its platform. A plugin with native libraries has to be packed again and needs this version of the broker.

## Breaking changes

<Only when real. Each change has been on a back-compat ramp through the
prior minor and is removed in this release.>

### <Title of the breaking change> (#issue)

<What changed on the wire / API / package surface, what to do to migrate.>

## Acknowledgements

<Optional. Short. Names contributors who exercised the rc series or
reported the bugs that landed as fixes.>
