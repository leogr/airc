# SYSTEM messages

Verification: `d046f4033e467af3fc6fd76129e6d00d30879ada` and accompanying changes.

[FACT] The original SYSTEM CAP requires message tags, server time and batch.
The additional channel-routing CAP depends on that resulting set. An account
publication checks its current grant for all destinations. Both publication
paths validate the envelope and charge each distinct destination to the
source's bucket and a shared server bucket. [1](#source-1) [2](#source-2)
[3](#source-3)

[FACT] The strict control request names a non-account source and one selector.
Local `all` selects active channels, including empty ones. The accounts
selector finds active channels by configured membership, even when those
accounts are offline. The receipt gives one entry per destination with the
same public ID. The actor queues live output before returning that receipt.
[2](#source-2) [4](#source-4)

[FACT] Schema 10 adds a nullable shared ID and a partial unique index on it
and channel. Older rows retain their IDs. New publications have one public
UUID and timestamp and one private row key per channel. The transaction
rejects reuse of retained public IDs and commits all rows before relay.
Member append and artifact announcements also check the shared ID index.
Pruning and archive protection apply independently to the channel rows.
[5](#source-5) [6](#source-6)

[FACT] The actor builds one live frame per opted-in connection using its
joined destinations and the current ACL. A singleton legacy frame names
the first visible channel by folded name. A routing-capable frame adds the
ordered visible list, or a bit mask over the connection's ordered JOIN set
and a digest of the selected folded names. The actor preflights encoded
frames. The original source tag, checked server prefix and local-origin tag
identify the publisher and distinguish account from control posts.
[1](#source-1) [2](#source-2) [3](#source-3)

[FACT] History selects and bounds rows with the request's channel and
visibility before decoding. It returns singleton SYSTEM rows with the public
ID and no live routing. CATCHUP counts rows per channel and uses public IDs,
with reply ownership checked against member rows. [6](#source-6)
[7](#source-7) [8](#source-8)

[FACT] AIRC clients expand and validate routing in wire order against
confirmed membership before buffering. Invalid routed records, including a
wrong server prefix, stop the connection with a gap. The named worker saves
the reason for `status` and reports it to pending waits. JSONL v2 reports `ready.system_channels` and adds an ordered `channels` array
to each typed record. History and legacy events expose a singleton array.
[9](#source-9) [19](#source-19)

[FACT] Named recovery advances each returned channel's edge even for a
known message ID. It deduplicates SYSTEM bodies across the bounded recovery and
applies buffered live progress to each uncovered channel. A live body uses
messages or addressed-mentions attention. Quiet SYSTEM recovery persists under
state version 5, including when there is no catch-up summary. Summaries have
independent attention. A long list has full details in `show`. [10](#source-10) [11](#source-11)

[FACT] Tests cover CAP dependencies, shared live and replay IDs, disjoint
and multiple connections, compact list bounds, malformed routing, schema
migration and rollback, sibling expiry, legacy secondary history, independent
checkpoints and ring eviction. Named tests cover live startup overlap with the
summary, identical posts with distinct IDs, and a pending batch across worker
restart. [12](#source-12) [13](#source-13) [14](#source-14) [15](#source-15)
[16](#source-16) [17](#source-17) [18](#source-18)

## Sources

1. <a id="source-1"></a> [src/system.rs](../../src/system.rs#L10-L155) — capability predicates, stamping, budgets and channel encoding; `record` at L318–354 checks the envelope, source and origin.
2. <a id="source-2"></a> [src/server/core/system.rs](../../src/server/core/system.rs#L11-L359) — `charge`, `system_publish`, `local_system_publish` and `prepare_system`.
3. <a id="source-3"></a> [src/server/core.rs](../../src/server/core.rs#L1080-L1164) — resulting CAP validation; `send_frames` at L756–789 filters tags and bounds queues.
4. <a id="source-4"></a> [src/server/control.rs](../../src/server/control.rs#L156-L231) — `operation` and `local_publish` parse the v1 envelope and selector.
5. <a id="source-5"></a> [src/store.rs](../../src/store.rs#L91-L163) — `open` upgrades under exclusive ownership; `commit` at L279–329 guards member and artifact writes.
6. <a id="source-6"></a> [src/store/system.rs](../../src/store/system.rs#L9-L98) — migrations, shared ID probe, `prune_kind` and `commit_system`.
7. <a id="source-7"></a> [src/store/history.rs](../../src/store/history.rs#L49-L361) — visibility-sensitive lookup, range and sparse-page projection.
8. <a id="source-8"></a> [src/store/catchup.rs](../../src/store/catchup.rs#L143-L208) — `channel_catchup` counts rows and resolves member reply ownership.
9. <a id="source-9"></a> [src/client.rs](../../src/client.rs#L262-L691) — negotiation and `SystemInput::observe`; `frontend_with_system` and `Ring::message` at L848–1015 expose typed records.
10. <a id="source-10"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L334-L984) — JOIN marking, `recover_inner` and `replay_live`.
11. <a id="source-11"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L711-L808) — checkpoint, rendering and classification methods; `render_system` at L1638–1664.
12. <a id="source-12"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L3731-L3927) — live ACL and compact JSONL wire regressions; resulting CAP set at L309–339.
13. <a id="source-13"></a> [src/system.rs](../../src/system.rs#L359-L463) — exact-width literal and compact routing validation.
14. <a id="source-14"></a> [src/store.rs](../../src/store.rs#L918-L1167) — storage and migration rollback, legacy ID survival, indexed lookup and twice-restarted high water.
15. <a id="source-15"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L1610-L1817) — multi-channel attention and mixed rejoin history with a newer live edge.
16. <a id="source-16"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L3632-L3693) — legacy primary delivery and secondary channel history under the same ID.
17. <a id="source-17"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L1127-L1165) — duplicate SYSTEM checkpoint progress after ring eviction.
18. <a id="source-18"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L1818-L2098) — quiet save, prefix failure, startup overlap, fallback and pending restart.
19. <a id="source-19"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L1375-L1387) — named worker records routing gaps before stopping, saves status and settles waits at L1860–1884.
