# Named channel controls

Verification: `787484e9943fb8b70fe08d24de4d3e9d8865b8cb` and accompanying changes.

[FACT] Saved state version 2 adds a required `channels` object: followed
display names sorted by IRC fold, current-epoch membership, refusals,
quarantine, topic snapshots, at most one pending control and 32 control
receipts. Validation bounds the union of channel keys, including a key
reserved by a pending JOIN or PART, to 128. It checks folded keys, operation
IDs, epochs, 200-byte topics and 256-byte reasons, and requires the pending
control to match exactly one pending receipt. Version 1 must omit
the object and stays readable; `upgrade` seeds follows from the original
configured channels only on an explicit connect. A new connection clears
membership/topic evidence. [1](#source-1) [2](#source-2)

[FACT] For a retained managed Unix client, the input-only
`previous_space_seed` flag permits one config identity transition. If the
current hash differs, the worker requires an empty seed, version 1–5, the
same saved account and nick, and an exact old hash with only `["#space"]`
restored. Only version 1 seeds follows from that old configuration. The
worker holds the owner lock and saves the upgraded state and current hash
together before connecting. Explicitly empty saved follows, pending delivery,
holds and receipts survive. [3](#source-3) [12](#source-12) [13](#source-13)

[FACT] Version 6 can attach a validated inviter label to a folded key in the
saved follow set and store moderation receipts with a validated target nick.
Those records stay within the same 16 MiB state file bound. Serialization
omits an empty annotation map.
[1](#source-1) [12](#source-12)

[FACT] The worker authenticates with the original configuration, then joins
followed, unquarantined channels. Each JOIN has ten seconds within the
20-second registration and membership envelope. The reader matches self
JOIN to a dispatched target and label. The worker saves 403/473/474 refusals
and observed departures during startup. Recovery retains its previous durable
history checkpoint when it saves a channel departure mid-replay. Setup replies
stay in socket order and use no live-event buffer slots. Generic JSONL startup waits for 366. [3](#source-3) [4](#source-4)
[5](#source-5)

[FACT] IPC version 2 supports `join`, `part`, `topic`, `invite` and `kick` with a
required 32-hex `operation_id`; topic text distinguishes absent, empty and
nonempty, and null is rejected. The CLI generates a random ID per invocation.
`begin` returns a saved outcome for a retained identical ID, refuses a
conflicting binding, decides idempotent JOIN/PART and refusals locally, and
otherwise saves the receipt and intent before the worker writes once. Busy,
unknown-membership and setup-pending refusals are bound receipts too. A lost
reply names the ID for `status`. [1](#source-1) [6](#source-6) [7](#source-7)

[FACT] `resolve` matches a self JOIN, PART or topic change by connection
identity and target. Numerics also require the registered server and recipient.
A labelled JOIN or topic query requires its reply ID. An unconfirmed mutation
closes the connection after ten seconds. An unanswered query records uncertainty
and frees the slot. An unanswered legacy query drains its reply on that
channel before another command on that target can inherit the reply. [1](#source-1) [6](#source-6)

[FACT] Setup tracks the topic snapshot and end of NAMES independently of
confirmed membership. After ten seconds a capable peer receives one bounded
probe for each missing part. The worker keeps newer TOPIC evidence over older
snapshots. Legacy reads wait for outstanding setup replies to end and can then
fetch missing evidence. A self KICK clears membership and setup, cancels
history, and keeps the follow preference with a quarantine. A private self-KICK
confirmation saves both departure and control outcome before the IPC reply.
Inviting or kicking a different session leaves caller membership and follow
untouched even if the outcome is uncertain. [1](#source-1) [2](#source-2) [6](#source-6)

[FACT] `JoinHistory` bounds its queue to 128 requests and 16 KiB, and keeps one
active collector. A live JOIN page uses the server's advertised limit up to 20
and up to 2 MiB of text. Replay stays private until a matching close, and
discards retired pages without touching their anchors. A labelled timeout
permits one replacement within the 20-second live queue-inclusive budget.
Legacy peers drain only the affected target before a safe replacement. Reads
on other targets remain available. History context preserves newer live
checkpoints and reports scoped gaps. [8](#source-8) [2](#source-2)

[FACT] Unit tests cover strict state and receipts, ID/text validation,
idempotence, forged confirmations, refusals, KICK quarantine, both review
schedules at the state level, setup expiry, interruption and journal bounds.
Integration fixtures cover 128 operator JOINs, controls, a dropped final IPC reply
with an identical second command, partial and all-refused startup, KICK,
an unconfirmed PART and a delayed setup with a newer topic. [9](#source-9)
[10](#source-10) [11](#source-11)

## Sources

1. <a id="source-1"></a> [src/agent_session/channels.rs](../../src/agent_session/channels.rs#L246-L1625) — Request and saved-state validation, `start_setup`, `track`, `consume_read`, `setup_tick`, `begin`, `settle`, `resolve` and `describe`.
2. <a id="source-2"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L1545-L1902) — `start_channels`, `track`, `ingest_live_at`, expiry and dispatch. Saved state validation starts at L214 and page application is at L533–631.
3. <a id="source-3"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L1350-L1421) — `worker` config identity, registration envelope, named setup, recovery and save order.
4. <a id="source-4"></a> [src/client.rs](../../src/client.rs#L269-L675) — `connect_named`, socket registration and `ExpectedJoin`. `topic_message` starts at L2030.
5. <a id="source-5"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L1051-L1299) — `startup_frame`, the live-buffer bound, `join_startup` and independent channel saves in `Recovery::buffer`.
6. <a id="source-6"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L1488-L1653) — `expire_control` and durable control settlement before IPC output. Named control dispatch is at L1863–1883 and the periodic check is at L2096–2098.
7. <a id="source-7"></a> [src/bin/airc.rs](../../src/bin/airc.rs#L172-L200) — Channel control commands; dispatch with fresh IDs at L566–645.
8. <a id="source-8"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L16-L914) — Bounds, `Page`, `DiscardedBatches`, `JoinHistory`, cancellation and replacement.
9. <a id="source-9"></a> [src/agent_session/channels.rs](../../src/agent_session/channels.rs#L1637-L2202) — Channel state, legacy drains, scoped errors and control unit tests.
10. <a id="source-10"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L1951-L2732) — `JoinHistory`, membership, buffer limits, recovery and fallback regressions.
11. <a id="source-11"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L3171-L3791) — Channel controls, delayed snapshots, 128 operator JOINs and history limits. PART-timeout and delayed setup faults are in `fault_proxy`.
12. <a id="source-12"></a> [State version and identity transition](../../src/agent_session/state.rs#L1533-L1568) — `upgrade`; validation at L214–228 and identity hashing at L2085–2087. `src/client.rs:59–94` decodes the input-only hint. `src/agent_session/storage.rs:12,102–123` bounds and syncs the file.
13. <a id="source-13"></a> [Retained store regressions](../../tests/named_sessions/retained_seed.rs#L45-L286) — Two reconnects, rejected identity edits, failed authentication after migration, exact pending bytes and optional legacy reader. The version and hold matrix is at `src/agent_session/state.rs:2723–2938`.
