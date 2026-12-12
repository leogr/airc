# SYSTEM messages

Verification: `41adb4eadf99a543f8a8dc71cf8d7e21fafdebe4` and accompanying changes.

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

[FACT] AIRC clients expand and validate routing against confirmed membership
in wire order. A bad route or server prefix stops the connection with a gap.
During startup, `connect` reports the gap. After startup, the named worker
saves it for `status` and reports it to pending waits. JSONL v2 reports
`ready.system_channels` and adds a `channels` array to typed records, with a
singleton array for history and legacy events. Publish results match the
server prefix and request label. [9](#source-9) [10](#source-10)
[19](#source-19) [20](#source-20)

[FACT] Named recovery advances each returned channel's edge even for a
known message ID. It deduplicates SYSTEM bodies across the bounded recovery and
applies buffered live progress to each uncovered channel. Live SYSTEM wakes
messages and all listeners, and mentions listeners when addressed. Catch-up
SYSTEM history is readable in saved state version 5 and stays quiet in every
mode. Other SYSTEM history wakes only in all mode. Summaries have independent
attention. Full channel lists are available in `show`.
[10](#source-10) [11](#source-11) [21](#source-21)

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
9. <a id="source-9"></a> [src/client.rs](../../src/client.rs#L603-L690) — `SystemInput::observe` validates routing. `open_connection` negotiates the CAP at L262–419 and filters before buffering at L453–462 and L530–542. `frontend_with_system` reports capabilities at L854–872. `Ring::message` emits typed records at L989–1004.
10. <a id="source-10"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L541-L984) — page state, `check_recovery_error`, `recover_inner` and `replay_live`.
11. <a id="source-11"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L711-L808) — checkpoint, rendering and classification methods; `render_system` at L1638–1664.
12. <a id="source-12"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L3731-L4036) — `system_single_delivery_follows_each_connection_and_current_joins` and `system_jsonl_expands_a_compact_subset_against_128_confirmed_joins`, which checks exactly one delivery through a matching WHO terminator. Resulting CAP set at L309–339.
13. <a id="source-13"></a> [src/system.rs](../../src/system.rs#L359-L463) — exact-width literal and compact routing validation.
14. <a id="source-14"></a> [src/store.rs](../../src/store.rs#L918-L1167) — storage and migration rollback, legacy ID survival, indexed lookup and twice-restarted high water.
15. <a id="source-15"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L1610-L1817) — multi-channel attention and mixed rejoin history with a newer live edge.
16. <a id="source-16"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L3632-L3693) — legacy primary delivery and secondary channel history under the same ID.
17. <a id="source-17"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L1127-L1165) — duplicate SYSTEM checkpoint progress after ring eviction.
18. <a id="source-18"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L1818-L2098) — quiet save, prefix failure, startup overlap, fallback and pending restart.
19. <a id="source-19"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L1391-L1397) — the named worker records routing gaps before stopping, then saves status and settles waits at L1870–1894.
20. <a id="source-20"></a> [src/client.rs](../../src/client.rs#L930-L966) — `PendingSystem::observe` correlates the server and label before settling the publish result.
21. <a id="source-21"></a> [src/agent_session/attention.rs](../../src/agent_session/attention.rs#L67-L75) — `Classification::relevant` selects which events can wake each mode.
