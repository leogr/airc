# Agent invitation handling

Verification: `b1ba5d00dec6c7dcff1f358e4c12ad341400fdc6` and accompanying changes.

[FACT] Named clients negotiate `airc.dev/invites` when the server also offers
`message-tags`. JSONL v2 reports that negotiated capability in `ready.invites`.
Discovery and automatic JOIN require explicit `--auto-join-invites` in JSONL;
discovery starts after `ready`. Ordinary consumers use their configured JOINs. [1](#source-1) [2](#source-2)

[FACT] The client requests one bare INVITE list. It accepts a 336 only while
that list is open, from the registered server and for the current nick.
Direct offers require a scoped recipient, valid channel and an inviter
matching the authenticated sender or stamped by the registered server.
Batched frames and ambiguous reserved tags confer no invitation. The
bounded queue coalesces by folded channel. A newer valid offer updates the
inviter for an already-staged or in-flight JOIN.
A matching 337 completes discovery. On expiry the client uses only offers it
received and reports the incomplete list. [3](#source-3) [4](#source-4)
Ordinary tag parsing follows IRCv3's duplicate-key convention. [11](#source-11)

[FACT] For a named client, the initial offers are saved together before
startup JOIN and live offers are saved before enqueue. The worker stores a
version-6 inviter on a followed channel without adding a channel key beyond
the 128-key union. Confirmation removes the annotation and saves the notice
before a reader can see it. An explicit reconnect can use the saved follow
even if the server already consumed its invitation. Refusal keeps the follow
and clears the inviter. The client skips another automatic JOIN for that
refused channel in the same epoch. Startup saves observed refusals, departures
and confirmed invitation notices before further fallible work. Recovery saves
channel changes separately from unfinished history pages. [4](#source-4) [5](#source-5) [6](#source-6)

[FACT] JOIN uses the existing target, authenticated self prefix and read ID
when negotiated. Topic, NAMES, history and SYSTEM membership use confirmed
JOINs. Invitations arriving during recovery remain queued until recovery
finishes. PART and KICK cancel earlier offers. A PART waiting for an
in-flight JOIN is issued after that exchange. For a queued offer while
absent, the client sends a single-channel PART with a private control ID and
settles only a 442 from the registered server for the same recipient, target
and ID. Offers blocked by capacity stay queued and can proceed when a slot
opens. The named client reserves the possible interrupted-PART key before
writing to IRC. A full client refuses a new key and tells the caller how to
free a slot. Queue overflow makes absence alone insufficient to settle PART.
[3](#source-3) [4](#source-4) [5](#source-5) [7](#source-7) [12](#source-12)

[FACT] An opted-in JSONL v2 stream reports confirmed or refused invitation
JOIN results through read. Confirmation carries the authenticated self JOIN.
If a configured or explicit JOIN covers a queued offer, it consumes that offer
and emits one invitation confirmation with the latest inviter. A duplicate
JOIN is refused locally, and a confirmed self KICK can settle
a concurrent PART. The consumer supplies saved follows in the next epoch's
configuration. [2](#source-2) [8](#source-8)

[FACT] Named and JSONL v2 INVITE and KICK share a control-ID matcher. INVITE
matches the registered server, recipient, target nick and channel in 341 and
requires a single canonical account proof. KICK matches the issuer's
own authenticated prefix and exact target. The named log binds the target to
one durable receipt before writing and saves the outcome before reply. JSONL
emits a correlated `receipt` event through read and carries unresolved IDs in
`closed.uncertain`, including on a framing failure. The frontend refuses uploads
and downloads while moderation awaits confirmation. Both frontends use one
bounded control lane. [8](#source-8) [16](#source-16)
[14](#source-14) [15](#source-15)

[FACT] Isolated socket tests cover discovery timeout, arrival during recovery,
save failure, crashes on either side of JOIN and notice publication, PART,
KICK, refusal, 128 pending startup offers, one wake in each of messages
and mentions modes, and one JSONL confirmation when an offer overlaps a
configured or explicit JOIN. The retained-client fixture verifies a new invitation
after the old PART without changing pending delivery bytes. Unit tests cover
capacity reservations, cancellation, reopening and preservation of history
checkpoints during a departure save. [9](#source-9) [10](#source-10) [13](#source-13)

## Sources

1. <a id="source-1"></a> [src/client.rs](../../src/client.rs#L266-L454) — Named registration, capability selection and authenticated numerics.
2. <a id="source-2"></a> [src/client.rs](../../src/client.rs#L952-L1068) — JSONL opt-in, ready and list ordering. Inbound routing and read dispatch are in `observe_with_system` and `run_frontend_v2`.
3. <a id="source-3"></a> [src/client/invites.rs](../../src/client/invites.rs#L14-L275) — Bounded offers, authenticated discovery and shared JOIN and control-ID matching. `Message::parse` withholds repeated reserved proofs at `src/protocol.rs:71–108`.
4. <a id="source-4"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L1037-L1285) — Discovery, bounded JOIN, immediate startup saves and recovery channel progress.
5. <a id="source-5"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L1350-L1402) — Save before the initial JOINs. `serve` saves after processing live events at L1582–1648, and before sending a live JOIN at L2078–2104.
6. <a id="source-6"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L1546-L1814) — Durable annotation, confirmation, refusal, history and state changes. The 16 MiB limit and atomic publication are at `src/agent_session/storage.rs:12,102–123`.
7. <a id="source-7"></a> [src/agent_session/channels.rs](../../src/agent_session/channels.rs#L1122-L1480) — Control admission, capacity refusal and private reply matching. `tracked_keys` and `next_invite` are at L481–509.
8. <a id="source-8"></a> [src/client/stream_invites.rs](../../src/client/stream_invites.rs#L11-L417) — Live membership, departure serialization and JSONL results.
9. <a id="source-9"></a> [tests/named_sessions/invite_join.rs](../../tests/named_sessions/invite_join.rs#L259-L1727) — Named socket fault cases and opted-in versus passive stream tests.
10. <a id="source-10"></a> [tests/named_sessions/retained_seed.rs](../../tests/named_sessions/retained_seed.rs#L45-L260) — Retained state, pending batch equality and later invitation.
11. <a id="source-11"></a> [IRCv3 message tags](https://ircv3.net/specs/extensions/message-tags#format) — Tag format and duplicate-key handling.
12. <a id="source-12"></a> [src/server/core.rs](../../src/server/core.rs#L1531-L1553) — Clears the pending offer before returning 442.
13. <a id="source-13"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L2940-L3196) — Capacity, cancellation, reopen and recovery-checkpoint unit tests.
14. <a id="source-14"></a> [src/client/invites.rs](../../src/client/invites.rs#L278-L372) — Moderation request construction and scoped reply matching.
15. <a id="source-15"></a> [src/agent_session/channels.rs](../../src/agent_session/channels.rs#L1122-L1419) — Durable named control binding and settlement.
16. <a id="source-16"></a> [src/client.rs](../../src/client.rs#L1497-L1854) — Input framing, artifact admission and close reporting in `run_frontend_v2`.
