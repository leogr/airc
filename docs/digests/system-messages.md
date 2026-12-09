# SYSTEM messages

Verification: `79e72428a691beb627c8d18c85f12d07dc8cb22f` and accompanying changes. Re-read cited symbols when behavior changes. Citations re-read at `c13f980c`.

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

[FACT] The control socket's `system_publish` request carries a source name,
the envelope fields and one target form. Its task checks them with the
constructor the IRC path uses, a canonical source, a supplied `data` as an
object, and a `to` object with exactly one member, checked as it is read so
a repeated name is refused: `all` true, or a non-empty list of distinct
canonical accounts. The actor refuses a
source that is a configured account and an unknown account. `all` means
every active channel; an account list means the active channels whose
configured members include one of them, each once. [10](#source-10) [11](#source-11) [12](#source-12)

[FACT] The actor builds each frame with server tags only and adds
`airc.dev/system-origin=local`. It charges a per-source bucket kept apart
from account buckets and sharing the server bucket, and stores through the
same commit. It queues live copies, then returns each channel's msgid.
A record without the tag is `account`; another value invalidates it. JSONL v2
reports `origin`. [1](#source-1) [6](#source-6) [12](#source-12)

[FACT] Tests cover both forms, unoccupied and archived channels, 129
accounts sharing one channel, refusals, a departed caller, store failure,
rates, an account setting the tag, restart, a running `aircd`, and named
wakes and replay. [13](#source-13) [14](#source-14) [15](#source-15) [16](#source-16) [17](#source-17)

## Sources

1. <a id="source-1"></a> [src/system.rs](../../src/system.rs#L22-L222) — capability prerequisites, target validation, the shared envelope constructor `Envelope::new`, `Origin` and trusted record shape.
2. <a id="source-2"></a> [src/server/core/system.rs](../../src/server/core/system.rs#L11-L309) — rate accounting, account admission, acknowledgement and live delivery.
3. <a id="source-3"></a> [src/store/system.rs](../../src/store/system.rs#L11-L77) — migration, separate pruning and commit.
4. <a id="source-4"></a> [src/store/history.rs](../../src/store/history.rs#L49-L353) — visibility-sensitive index, range and reference selection.
5. <a id="source-5"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L498-L548) — live and historical SYSTEM ingestion. `render_system` at L736–747 renders the header.
6. <a id="source-6"></a> [src/client.rs](../../src/client.rs#L729-L1146) — explicit JSONL option, typed ring events with `origin` and pending correlation.
7. <a id="source-7"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L301-L553) — raw wire and typed JSONL fixtures.
8. <a id="source-8"></a> [src/store.rs](../../src/store.rs#L842-L997) — rollback and mixed retention fixtures.
9. <a id="source-9"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L1561-L1634) — live SYSTEM and the two named wake modes.
10. <a id="source-10"></a> [src/server/control.rs](../../src/server/control.rs#L32-L231) — the `system_publish` request, `operation` and `local_publish` checks.
11. <a id="source-11"></a> [src/server/mod.rs](../../src/server/mod.rs#L69-L90) — `ControlOp::SystemPublish`, `LocalPublish` and `LocalTarget`.
12. <a id="source-12"></a> [src/server/core/system.rs](../../src/server/core/system.rs#L41-L293) — local buckets and `charge`; `local_system_publish`, `system_frames` and `relay_system` at L186–L293.
13. <a id="source-13"></a> [src/server/core/system.rs](../../src/server/core/system.rs#L312-L478) — actor targets, store failure and rate tests.
14. <a id="source-14"></a> [src/server/control.rs](../../src/server/control.rs#L233-L292) — one envelope rule table run through both paths.
15. <a id="source-15"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L3507-L3923) — wire fan-out, refusals, departed caller, origin forging, restart and JSONL `origin`.
16. <a id="source-16"></a> [tests/managed.rs](../../tests/managed.rs#L1607-L1815) — reloaded membership, the running `aircd` binary and an archived channel.
17. <a id="source-17"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L1455-L1559) — named wakes and quiet replay of a local record.
