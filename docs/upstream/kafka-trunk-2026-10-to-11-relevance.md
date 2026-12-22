# Kafka trunk 46dc4b51f7..8cdab7aace (2026-10-20 .. 2026-11-30) — Surgewave relevance

341 commits since the last comparison. 13 touch the wire protocol, 29 change behaviour, 32 fix bugs a compatible broker
could share, 7 change what clients send. The rest is build, documentation, tests, Streams and Connect internals or
refactoring. The next comparison starts at `8cdab7aace`.

Each entry was looked up in the Surgewave code before anything was changed (#319).

## Followed

| Upstream | Surgewave |
|---|---|
| KAFKA-21468 (`1ef5a0ac25`) — SyncGroup while the coordinator loads | REBALANCE_IN_PROGRESS |
| KAFKA-21349 (`b1093f64c0`) — a coordinator loads up to the high watermark | the loaders stop there |
| KAFKA-21160 (`ade61633ad`) — request versions above the advertised maximum | refused; ApiVersions gets its v0 answer |
| `058f67ef5c` — ShareFetch `MaxRecords` | negative is INVALID_REQUEST, 0 applies acknowledgements only, and the limit holds over all partitions of the fetch |
| KAFKA-21344 — a share session's partitions take turns | each fetch begins one partition further |
| KAFKA-21566 — the server assignor is chosen by vote | the most votes; a tie keeps the one in use |
| KAFKA-21317 — timestamp lookup after DeleteRecords | never an offset below the log start |
| KIP-1388 (`e74cae57d0`) — ListGroups v6 | served |
| KAFKA-21648 (`7c46508d6c`) — DescribeGroups during a rebalance | no assignment until the group is stable |
| `70aee9eba3`, `1fde64a6bb` — SCRAM iterations, PLAIN timing | bounded; an unknown user takes as long as a known one |
| `787c2b4d9f` — reserved telemetry client ids | INVALID_REQUEST |
| KAFKA-21370, KAFKA-21422, KAFKA-21252, KAFKA-21410, `d09bd9666a`, `6adbf155a6`, `ff8a331dc8`, `02b6fa6c18` | same behaviour |

## Not followed

- KAFKA-21583 (`5cfff222d8`), INVALID_COMMIT_OFFSET_SIZE: the coordinator log has no size limit here, so no commit is
  refused for its size.
- KAFKA-20925 (`72319c2010`), request header v3 with Produce v14, Fetch v19 and ApiVersions v6: still marked unstable
  upstream. The header's tag is read already; the advertised maxima follow once upstream marks them stable.
- KIP-939 (`67f9286f11`), two-phase commit participation: `Enable2Pc` and `KeepPreparedTxn` are refused.
- Assignor offloading (`5b648ca9cb`, `e7ff9d815d`, `b0aff20800`): Surgewave computes the target assignment within the
  heartbeat, which the protocol allows.
- KIP-1279, cluster mirroring: its error codes, config resource type 64, `mirror.version` and `__mirror_state`.
