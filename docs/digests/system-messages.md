# SYSTEM messages

Verification: `63a1c94dc1c9fb77beb5b51408ebb8c7523bc9be` and accompanying changes. Re-read cited symbols when behavior changes.

[FACT] The SYSTEM capability requires message tags, server time and batch
support together. Publishing checks the authenticated account's current
grant and the whole target list before admitting work. A wildcard grant
can publish to all active channels, including unoccupied ones. The pair
of rate buckets charges by destination count. Message text and data are
bounded before storage. [1](#source-1) [2](#source-2)

[FACT] Schema 7 adds a distinct record type after S1's archive migration.
The store stamps the publisher, timestamp and per-channel msgids and commits
the fan-out atomically. Live SYSTEM retention counts its own unprotected rows.
Archive protects retained rows of both types. The actor acknowledges committed
storage and delivers to joined, opted-in readers. [2](#source-2) [3](#source-3)

[FACT] Classic history uses member-only indexes and filters before reference
resolution and page selection. Opted-in readers get both types in sequence
order. A SYSTEM row keeps its verified publisher and msgid in replay. The
current server name supplies its IRC prefix. [3](#source-3) [4](#source-4)

[FACT] The named client renders a SYSTEM header and human text. Live records
are actionable in messages mode. Mentions mode tests that text for an
address. Historical SYSTEM messages are context. JSONL v2 exposes typed
records only after opt-in. The publish operation has its own pending result,
correlated with an authoritative server label. [5](#source-5) [6](#source-6)

[FACT] Tests cover CAP dependencies, two publishers of the same kind,
legacy history isolation, typed fan-out acknowledgements, named wake
behavior and retained mixed rows after a 60-day simulation.
[7](#source-7) [8](#source-8) [9](#source-9)

## Sources

1. <a id="source-1"></a> [src/system.rs](../../src/system.rs#L20-L196) — capability prerequisites, target validation, the envelope and trusted record shape.
2. <a id="source-2"></a> [src/server/core/system.rs](../../src/server/core/system.rs#L13-L189) — rate accounting, admission, acknowledgement and live delivery.
3. <a id="source-3"></a> [src/store/system.rs](../../src/store/system.rs#L11-L74) — migration, separate pruning and commit.
4. <a id="source-4"></a> [src/store/history.rs](../../src/store/history.rs#L49-L353) — visibility-sensitive index, range and reference selection.
5. <a id="source-5"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L407-L448) — live and historical SYSTEM ingestion. `render_system` at L641–651 renders the header.
6. <a id="source-6"></a> [src/client.rs](../../src/client.rs#L716-L1130) — explicit JSONL option, typed ring events and pending correlation.
7. <a id="source-7"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L234-L488) — raw wire and typed JSONL fixtures.
8. <a id="source-8"></a> [src/store.rs](../../src/store.rs#L815-L970) — rollback and mixed retention fixtures.
9. <a id="source-9"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L1085-L1155) — live SYSTEM and the two named wake modes.
