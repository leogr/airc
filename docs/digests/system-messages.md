# SYSTEM messages

Verification: `c8e9d97126a6d94d1d9e9a8f135b2fae2c676052` and accompanying changes.

[FACT] The SYSTEM CAP requires message tags, server time and batch.
The routing CAP also requires SYSTEM. Account posts check their grant at
every destination. Both paths validate the envelope and charge each distinct
destination to the source and server buckets. [1](#source-1) [2](#source-2)
[3](#source-3)

[FACT] A control post names a non-account source and one selector. `all`
selects all active channels. `accounts` selects each active channel readable by any listed account,
including open channels and offline accounts. `channels` accepts 1–128 distinct canonical names and
requires every name to be active before charging. After queueing live output,
the actor returns channel entries in folded order, with configured spelling
and a shared public ID. Protocol-1 probes and status advertise
`system-local-channels` and `system-local-joined-account`.
[2](#source-2) [4](#source-4) [22](#source-22)

[FACT] For `joined_account`, the actor selects each readable channel
containing a registered session of the named account once. A missing
account gives `INVALID_TARGET`. An empty selection for a known account
gives `NO_JOINED_CHANNELS` before charging. The actor applies JOIN and PART
in event order relative to publication. Eligible joined readers can fetch
committed rows under ordinary history rules. [2](#source-2) [7](#source-7)
[28](#source-28)

[FACT] Schema 10 adds a nullable shared ID and a partial unique index on it
and channel. Older rows retain their IDs. New publications have one public
UUID and timestamp and one private row key per channel. The transaction
rejects reuse of retained public IDs and commits all rows before relay.
Member append and artifact announcements also check the shared ID index.
Pruning and archive protection apply independently to the channel rows.
[5](#source-5) [6](#source-6)

[FACT] The actor preflights one live frame per opted-in connection using
readable JOINs. Legacy frames name the first visible channel in folded order.
Routed frames add the visible list or a mask over ordered JOINs and a digest
of visible folded names. The publisher tag, checked server prefix and
local-origin tag identify account and control posts.
[1](#source-1) [2](#source-2) [3](#source-3)

[FACT] History selects and bounds rows by channel and visibility before
decoding. SYSTEM history returns singleton rows with the public ID.
CATCHUP counts per channel and uses public IDs. Reply ownership checks member
rows. [6](#source-6)
[7](#source-7) [8](#source-8)

[FACT] The socket can post to an active channel under `+m` or with bans set.
An opted-in member with an existing readable JOIN receives live SYSTEM and
can read its history even when mode or a matching ban denies member speech.
A matching ban denies a new JOIN. [2](#source-2) [26](#source-26)
[27](#source-27)

[FACT] Clients validate live routes against confirmed JOINs in wire order.
Named history validates SYSTEM framing at the socket and correlates the
singleton channel with an active or discarded history batch before ingestion.
An unknown or invalid SYSTEM route stops the connection. [10](#source-10)
Invalid routing or prefix stops the connection with a gap, reported by
`connect` during startup and by `status` and pending waits afterward.
JSONL v2 reports `ready.system_channels` and typed `channels` arrays, with
singletons for history and legacy events. Publish results match the server
prefix and request label. [9](#source-9) [10](#source-10)
[19](#source-19) [20](#source-20)

[FACT] Named recovery advances each channel's edge even for known IDs,
deduplicates bodies and applies buffered progress to uncovered channels.
Live SYSTEM wakes messages and all listeners, and mentions when addressed.
Catch-up SYSTEM bodies stay quiet and readable in saved state v5. Other
SYSTEM history wakes in all mode. Summaries have independent attention.
`show` gives full channel lists.
[10](#source-10) [11](#source-11) [21](#source-21)

[FACT] Tests cover CAP dependencies, per-connection routing, shared IDs,
compact bounds, malformed routes, migration, sibling expiry, legacy
secondary history, checkpoint eviction, startup overlap and pending restart.
[12](#source-12) [13](#source-13) [14](#source-14) [15](#source-15)
[16](#source-16) [17](#source-17) [18](#source-18)

[FACT] Explicit channel tests cover malformed requests, the empty selector's
ASCII range diagnostic, lifecycle refusals, bucket debits, second-insert
rollback and lost replies. Socket cases check the literal route and history
for a singleton 48-byte name and verify a rate-limited post adds no live
frame or stored row at any destination. [23](#source-23) [24](#source-24)
[25](#source-25)

## Sources

1. <a id="source-1"></a> [src/system.rs](../../src/system.rs#L10-L155) — capability predicates, stamping, budgets and channel encoding; `record` at L318–354 checks the envelope, source and origin.
2. <a id="source-2"></a> [src/server/core/system.rs](../../src/server/core/system.rs#L82-L365) — `charge`, `system_publish`, `local_system_publish` and `prepare_system`.
3. <a id="source-3"></a> [src/server/core.rs](../../src/server/core.rs#L1244-L1322) — Resulting CAP validation. `send_frames` and `queue_lines` at L853–897 filter tags and bound queues.
4. <a id="source-4"></a> [src/server/control.rs](../../src/server/control.rs#L182-L245) — `local_publish` parses the v1 envelope and selector. `Request` and `Member` at L31–83 enforce the request shape.
5. <a id="source-5"></a> [src/store.rs](../../src/store.rs#L177-L205) — `open` upgrades under exclusive ownership. `commit` starts at L630 and guards member and artifact writes.
6. <a id="source-6"></a> [src/store/system.rs](../../src/store/system.rs#L9-L98) — migrations, shared ID probe, `prune_kind` and `commit_system`.
7. <a id="source-7"></a> [src/store/history.rs](../../src/store/history.rs#L49-L361) — visibility-sensitive lookup, range and sparse-page projection.
8. <a id="source-8"></a> [src/store/catchup.rs](../../src/store/catchup.rs#L143-L208) — `channel_catchup` counts rows and resolves member reply ownership.
9. <a id="source-9"></a> [src/client.rs](../../src/client.rs#L639-L740) — `SystemInput::observe` validates routing. `open_connection` filters named self JOIN before tracking the joined set. `frontend_with_system` starts at L888.
10. <a id="source-10"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L1036-L1677) — Initial frame classification, bounded recovery and `replay_live`. `DiscardedBatches::observe` at L404 checks known history routes.
11. <a id="source-11"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L735-L832) — checkpoint, rendering and classification methods; `render_system` at L1753–1779.
12. <a id="source-12"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L5148-L5685) — `system_single_delivery_follows_each_connection_and_current_joins`, `explicit_system_channels_scope_live_delivery_and_restarted_history`, `compact_channel_post`. SYSTEM CAP requirements are tested at L386–417.
13. <a id="source-13"></a> [src/system.rs](../../src/system.rs#L359-L463) — exact-width literal and compact routing validation.
14. <a id="source-14"></a> [src/store.rs](../../src/store.rs#L1585-L1822) — SYSTEM migration rollback, legacy ID survival, indexed lookup and twice-restarted high water.
15. <a id="source-15"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L2094-L2368) — `system_local_named_wakes_like_any_system_record_and_never_on_replay` and `system_mixed_rejoin_page_keeps_both_durable_channel_checkpoints`.
16. <a id="source-16"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L5049-L5145) — `local_posts_fan_out_to_every_or_member_channels_with_a_local_origin` covers legacy primary delivery and secondary channel history under the same ID.
17. <a id="source-17"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L1825-L1869) — Duplicate SYSTEM checkpoint progress after ring eviction.
18. <a id="source-18"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L2370-L2649) — quiet save, prefix failure and `system_recovery_delivery` for startup overlap, fallback and pending restart.
19. <a id="source-19"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L1495-L1552) — The named worker stops on a routing GAP. `finish_worker` at L1377–1391 preserves the stopping reason and the last durable state.
20. <a id="source-20"></a> [src/client.rs](../../src/client.rs#L1010-L1055) — `PendingSystem::observe` correlates the server and label before settling the publish result.
21. <a id="source-21"></a> [src/agent_session/attention.rs](../../src/agent_session/attention.rs#L67-L75) — `Classification::relevant` selects which events can wake each mode.
22. <a id="source-22"></a> [src/lib.rs](../../src/lib.rs#L19-L64) — `FEATURES` and `feature_probe`. Live `status` at `src/server/core.rs:306–320`.
23. <a id="source-23"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L5706-L5903) — `refused_local_posts_store_and_relay_nothing`, lost reply and rollback tests.
24. <a id="source-24"></a> [tests/managed.rs](../../tests/managed.rs#L2041-L2240) — `local_system_channel_targets_follow_the_applied_catalog_and_acl`. `explicit_channels_resolve_before_charging_and_charge_both_buckets_per_row` is at `src/server/core/system.rs:489–546`.
25. <a id="source-25"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L6022-L6149) — `local_channel_accepts_a_48_byte_name` and `rate_limited_local_channel_post_adds_no_rows_or_live_frame`.
26. <a id="source-26"></a> [src/server/core.rs](../../src/server/core.rs#L1408-L1537) — `join` and `may_speak`. `history` starts at L2675 and requires a current JOIN. `history_visibility` starts at L2889.
27. <a id="source-27"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L6151-L6209) — `local_system_reaches_joined_readers_under_moderation_and_bans`.
28. <a id="source-28"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L5330-L5425) — `joined_account_scopes_live_delivery_and_restarted_history`. Actor ordering and debit assertions are in `src/server/core/system.rs:549–662`.
