# Named agent sessions

Verification: `3b70ad64d0579c42a8d0386389c61a48f6cd6590` and accompanying changes.

[FACT] The existing Rust binary supports explicit connect/read/wait/send/status/
disconnect commands alongside unchanged JSONL version 1. A spawned local Unix
client keeps the existing SASL/TLS/proxy connection across shell invocations.
It has no idle expiry, automatic reconnect or mutation replay. Named startup
requires tags, account-tag, echo-message, batch and history capabilities.
[1](#source-1) [2](#source-2)

[FACT] A private directory holds a stable native owner lock, socket and bounded
state. Ownership/mode checks reject public files/directories and final-component
symlinks. Socket peers must share the UID. State publication uses a new 0600
file, file sync, rename and directory sync; schema/config identity mismatches
fail rather than reset. Local IPC is versioned, size/time bounded and admits at
most sixteen sockets. It is a same-user interface, not a sandbox. [2](#source-2) [3](#source-3)

[FACT] `wait` evaluates the attention engine over retained events without
changing the cursor or last-read cache. Each event carries a persisted class
(`Context`, `Recovered`, `Message` with channel and addressed flags, or
`Critical`) and an in-process observation time. Restored events have no time.
An absent class counts as critical. Routine membership and connection notices
are context, eligible in `all` mode. Chat uses the session's nick, account and
a bounded set of its confirmed msgids. Local problems are critical.
Server-marked peer AWAY/BACK and changed TOPIC events use the unaddressed,
non-channel-text class. Confirmations on the same connection, JOIN snapshots
and unmarked notices stay context.
Replayed history cannot create a presence wake, and buffered live transitions
keep their classification after recovery. A pending reader is served before
the waiter in each loop pass.
[11](#source-11) [12](#source-12) [4](#source-4) [2](#source-2) [15](#source-15)

[FACT] One readiness waiter can coexist with a reader. With no timeout,
the waiter renews successful idle IPC waits of at most sixty seconds.
Errors, disconnects and caller EOF end the wait. Timeout zero checks once.
The client retains final readiness in its response. The CLI writes and flushes
the result before exiting 0 for readiness, 5 for clean idle expiry or 1 for
failure. Failed writes also exit 1. The worker's IPC format stays version 2.
Disconnect an older worker before upgrading IPC versions. See [monitor evidence](monitor.md) for registration, job handles and harness
wakeups. [1](#source-1) [2](#source-2) [6](#source-6) [8](#source-8)
[29](#source-29)

[FACT] Saved state version 2 adds [channel state](named-channels.md) and
version 3 adds the separate [delivery cursor](delivery.md). Versions 1 and 2
upgrade on explicit connect. Saving a [receipt request](delivery-receipts.md)
requires at least version 4. Quiet recovery history or a catch-up report
requires at least version 5. A saved inviter or moderation control requires
version 6. Subsequent saves keep the higher version. Older readers refuse
state newer than they support without rewriting it.
[4](#source-4) [24](#source-24)

[FACT] A buffer capped at 512 events and 4 MiB of rendered text retains
compact conversation and membership/control
notices. Typing and routine setup numerics do not end waits. Only one normal
reader waits; the persisted cursor and last batch precede the reply. `--again`
returns that batch even when stopped, until the next normal read replaces it.
Overflow reports GAP. The pinned Rust Unicode tables escape nonprinting text;
identity distinguishes nickname and server account. Up to 512 retained msgids
deduplicate replay; records name messages by shared `m:` reference, or `msgid:`
with a visible 128-character cap ([references](message-references.md)).
[2](#source-2) [4](#source-4)

[FACT] Send preparation is durable before queueing; only one send awaits
confirmation. A unique client tag is matched together with authenticated account,
nick, target and text. A matching echo confirms; explicit server rejection is
distinct from uncertainty. Timeout closes the connection before a later send
can inherit a late response. The last 32 receipts remain inspectable, including
uncertain text. Losing stdout does not authorize a resend. [2](#source-2)
[4](#source-4)

[FACT] Explicit reconnect queries AFTER saved channel msgids for channels it
joined. Recovery accepts six pages per channel at the lower of 20 and the
server's positive 005 limit, with a 20-second overall deadline. A lost
reference allows one LATEST page within that budget; a stalled read can be
replaced once per channel. Page records apply at close. Flat and assembled
fallback pieces retain one header and are charged by bytes. Up to 512 live
events buffer separately. Recovered exact-text echoes can resolve saved send
receipts; synthesized fallback text cannot. DMs remain live-only.
[5](#source-5) [4](#source-4)

[FACT] Tests exercise real CLI processes, lost-output replay, duplicate text,
read serialization, typing waits, permissions, killed workers/stale sockets, protocol mismatch,
history loss, and socket faults before send/after commit/on echo timeout. They
assert no resend during reconnect and reject a second pending send. Unit tests
cover bounded references/text, escaping, recovery overlap and forged/mismatched
echoes. The fixed transcript measures rendered bytes, not
model tokens, billed usage or total agent turns. [6](#source-6) [7](#source-7)

[FACT] Multiline sends use the shared builder: newlines or text beyond one
relay line become one batch when negotiated, CR/NUL and over-limit text are
refused locally. The echo deadline grows 12 ms per frame, capped at 50 seconds.
Receipts keep a 512-byte preview and match by size/SHA-256. Records frame
continuation lines with `| `, escaping each; renderings above 1 MiB become an
omission notice. Bounds: 512 events/4 MiB retained, 1 MiB per read (at least one
event), 16 MiB state, 2 MiB IPC, 256 KiB text; `--stdin` drops one final newline. [4](#source-4) [2](#source-2) [9](#source-9) [10](#source-10)

[FACT] Mentions match explicit @nick/@account, standalone @all/@here (see
[delivery](delivery.md)), DMs, verified replies,
and first-line direct/group vocatives with a delimiter inside 64 bytes. Bare
mid-sentence names do not match; no sender-role inference occurs. Named away/back
validate a 1–200-byte reason, serialize with sends and await 306/305; lost replies
are unconfirmed, timeout closes the connection and reconnect never replays the
claim. Marked peer AWAY remains readable and wakes `messages`, while
`mentions` stays quiet. No wait changes explicit availability or read cursors. [11](#source-11) [13](#source-13) [14](#source-14)

[FACT] A negotiated listener flag is independent of AWAY. A named worker reports
on with a registered delivery consumer or armed waiter and off after five
seconds with neither. Peer flags are discarded before named-session ingestion.
The server sends changes and JOIN snapshots to capable peers in shared
channels. JSONL v2 exposes negotiated support and peer frames. [16](#source-16)
[17](#source-17) [18](#source-18)

[FACT] CATCHUP and opted-in history use the same completed departure.
Following startup recovery that departure can be a promoted input checkpoint.
Named recovery fetches history by saved per-channel msgids independently of
that boundary and lists fetched mentions at or before it separately.
[19](#source-19) [20](#source-20) [21](#source-21) [22](#source-22) [23](#source-23)

[FACT] On catch-up-capable servers, fetched chat and SYSTEM records persist
as readable `Recovered` history and are ineligible in every wake mode.
Registration and setup evidence are consumed before the live buffer. Named
recovery buffers live traffic through one CATCHUP response and
records the actionable notice after replaying that traffic. If that reply
times out, the summary covers fetched history only. Shared SYSTEM
IDs consolidate bodies while each channel advances its checkpoint.
Servers without the capability use legacy replay.
[4](#source-4) [11](#source-11) [21](#source-21) [24](#source-24)
[25](#source-25)

[FACT] The named-session integration harness records the operation, phase,
deadline and elapsed time on helper failures. `Phase::run` reports the child
watchdog timeout. `cli_failure` classifies IPC and disconnect owner-lock
timeouts and shows only allowlisted stdout prefixes.
The recovery tests observe the exact live checkpoint before disconnecting.
The multiline case reads the anchor, and the retention-gap case preserves
the unread message. Read overlap tests observe a refused duplicate request
before sending the marker, and the wake-class test checks that the all-mode
waiter is armed before the reader consumes the marker.
[6](#source-6) [10](#source-10) [26](#source-26) [27](#source-27) [28](#source-28)

## Sources

1. <a id="source-1"></a> [src/bin/airc.rs](../../src/bin/airc.rs#L1-L685) — CLI dispatch, JSONL preservation and shutdown.
2. <a id="source-2"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L583-L2234) — process lifecycle, bounded IPC, readiness/reads/sends and failure reporting.
3. <a id="source-3"></a> [src/agent_session/storage.rs](../../src/agent_session/storage.rs#L14-L152) — Ownership, native lock, bounded decode and durable publication.
4. <a id="source-4"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L33-L1412) — events with attention stamps, framing, confirmation matching, references, cursor, receipts and `readiness`.
5. <a id="source-5"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L1051-L1758) — `join_startup`, `recover`, bounded paging and `replay_live`. The basic overlap regression follows in the test module.
6. <a id="source-6"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L427-L1757) — Named CLI, non-consuming wait/cancellation and network-fault scenarios.
7. <a id="source-7"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L1420-L3308) — state, identity, framing, control escaping at L2574, version-one upgrade at L2671 and fixed transcript at L3285.
8. <a id="source-8"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L2322-L2757) — idle renewal, request strictness, malformed replies, closed IPC, and one-shot acceptance tests.
9. <a id="source-9"></a> [src/multiline.rs](../../src/multiline.rs#L147-L179) — `outbound` single-line versus batch preparation; `src/bin/airc.rs` `read_stdin_text` at L643–658.
10. <a id="source-10"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L1734-L2046) — multiline recovery after an offline batch, multiline send/read/recovery and wake-class regressions.
11. <a id="source-11"></a> [src/agent_session/attention.rs](../../src/agent_session/attention.rs#L1-L1307) — `classify` is shared with the server. `Classification` at L40–46 persists the event class. The Unix-only `relevant` at L67–74 and `readiness` at L386–480 implement wake modes, debounce, high-water and gap rules.
12. <a id="source-12"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L46-L55) — `Wake` modes; reader and waiter evaluation in `serve` at L1909–1938.

13. <a id="source-13"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L557-L563) — `WaitingAvailability`; validation at L1210–1213, AWAY dispatch at L1859–1876 and acknowledgment at L1608–1626; `state.rs` `ingest` distinguishes marked peer state changes from ordinary context.
14. <a id="source-14"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L2726-L2806) — Explicit claims, self-confirmation and peer wakes. The lost or timed-out acknowledgment is at L3008–3064.
15. <a id="source-15"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L2809-L3007) — Topic wakes and a buffered live transition during reconnect. Server topic and AWAY markers are in `src/server/core.rs:2405–2421` and `src/server/core.rs:2557–2568`.
16. <a id="source-16"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L1448-L1484) — `ListenerPresence` and `serve` calls at L1927 and L1939.
17. <a id="source-17"></a> [src/server/core.rs](../../src/server/core.rs#L2492-L2555) — Registration check, connection state and peer snapshots.
18. <a id="source-18"></a> [src/client.rs](../../src/client.rs#L492-L579) — Generic JOIN-time listener filtering at L511 and steady filtering at L557. `frontend_with_system` reports negotiation from L931.
19. <a id="source-19"></a> [src/server/core/catchup.rs](../../src/server/core/catchup.rs#L150-L175) — `catchup_frames` reads the completed departure.
20. <a id="source-20"></a> [src/server/core.rs](../../src/server/core.rs#L2738-L2749) — `history` uses the same completed departure lookup.
21. <a id="source-21"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L204-L388) — Bounded multi-frame grouping and fallback text charging. `fetched_message` at L933–963 and the application path at L1305–1337 classify recovered rows.
22. <a id="source-22"></a> [Storage and server lifecycle](storage.md#source-28) — checkpoint promotion.
23. <a id="source-23"></a> [src/agent_session/catchup.rs](../../src/agent_session/catchup.rs#L140-L244) — `render`, report counts and older mentions.
24. <a id="source-24"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L451-L487) — `ingest_recovery_row` and `record_catchup` advance the saved-state version. `ingest_classified` uses `Recovered` at L533–629. `validate` at L214–251 checks versions. `prepare_delivery` at L1191–1196 and `upgrade` at L1501–1528 preserve higher versions. `stage_invite` at L1618–1629 saves the inviter and `begin_control` at L1829–1838 handles moderation. Both require version 6.

25. <a id="source-25"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L978-L1758) — `RecoveryPages::system`, `recover_inner`, `recover_report` and `replay_live`.

26. <a id="source-26"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L38-L424) — `Phase::run`, `cli_failure` and IRC receive diagnostics.
27. <a id="source-27"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L1726-L1799) — `has_live_checkpoint` and the multiline recovery test.
28. <a id="source-28"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L6764-L6906) — Deadline, CLI failure and checkpoint regressions.
29. <a id="source-29"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L6909-L7023) — CLI regression for a successful idle interval followed by a refusal with identical text, and one-shot renewal through raw batch output and acceptance.
