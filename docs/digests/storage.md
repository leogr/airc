# Storage, transport and server lifecycle

Verification: `47bce6621bdfb7f522149fc237a895a29d17e462` and accompanying changes.

[FACT] Strict TOML configuration validates identifiers, account/channel references,
resource limits and remote plaintext opt-ins before listeners start. Relative
database/TLS paths resolve against the configuration directory. Authentication
compares a supplied random token's hash; channel access uses the authenticated
account. Initialization creates private files without overwriting existing paths.
[1](#source-1) [2](#source-2) [11](#source-11)

[FACT] The server owns one blocking state actor and SQLite connection. Socket
sessions use bounded input/output channels, retain partial read futures across
concurrent output, and apply write deadlines. Shutdown closes clients and joins
the actor. The actor queues pre-encoded frame groups, so a multiline batch is
written contiguously, and counts unwritten bytes per connection. A full queue or
exceeding `outbound_bytes` sets that client's cancellation signal. Validation
requires the byte budget to hold two worst-case multiline relays plus one history
page. [2](#source-2) [3](#source-3) [1](#source-1)

[FACT] SQLite rejects newer schemas and opens with exclusive locking, WAL and
FULL synchronization. The schema-2 migration adds bans; schema 3 marks multiline
storage. Schema 5 adds pins with cascading foreign keys to original messages
and channels. Schema 6 adds persisted channel incarnations and protection of
messages and published artifacts. Schema 7 distinguishes member and SYSTEM
records, with separate count limits and member-only history indexes. Schema
10 adds an indexed shared SYSTEM ID while retaining each channel row and
the IDs of older SYSTEM rows. Schema 11 adds upload intents and receipts.
Schema 12 stores invite-only mode, founding accounts and durable grants keyed
by channel and account, with an optional pending offer. Opening an older store
imports the complete applied rosters in the schema transaction. Archive clears
grants and restore grants the founder. Startup and reload treat an unchanged
standalone founder as creation history. A new designation, a transfer or a
managed founder requires an eligible grant. Applied account removal drops grants,
open intents and stages. The offline remap records the destination and clears
pending offers in one transaction. Its read-only status command observes that
marker and the schema version in one SQLite snapshot. [37](#source-37) [38](#source-38)
A live mode or grant mutation checks the stored channel incarnation before
changing rows. Closing removes open intents and stages for ungranted accounts.
Revocation removes that account's offer, open intents and stages for the
channel. Published files and receipts are retained. The actor updates its
access snapshot and evicts sessions after commit. [39](#source-39) [40](#source-40)
The server activates reserved listener endpoints after the schema transaction
commits. [2](#source-2) [4](#source-4)
An append sets the UUID and timestamp, applies count and age pruning to unprotected rows and commits before broadcast. Expired
unprotected rows count toward the count limit until pruning. Artifact bytes
commit with their announcement. Freed pages remain available to SQLite.
[4](#source-4) [21](#source-21) [24](#source-24) [25](#source-25) [27](#source-27) [36](#source-36)

[FACT] CHATHISTORY filters expired unprotected rows and decodes only the selected page.
LATEST with `*` walks the sequence index backwards, selects up to its row
limit after filtering, and restores ascending order. It can inspect more
entries than it returns when some have expired. TARGETS fetches one row per
authorized channel. Other forms resolve message IDs within the requested
channel and select bounded ranges in sequence order. Shared SYSTEM IDs use
the partial channel index. On first open with ordinal indexing,
the store numbers retained rows independently for each channel in sequence
order. A trigger assigns each append the previous surviving ordinal plus one.
Timestamp ranges walk nonempty blocks of channel ordinals in sequence order
and step the time index alongside them. An expression index seeks the requested
timestamps within each block. A full sequence page
wins immediately. If the time range ends first, the server uses its best
matching sequences for the requested edge. AROUND fills its window with
bounded reads on each side of the anchor. [22](#source-22) [23](#source-23) [26](#source-26)

[FACT] Moderation, topics and bans persist; session roles are ephemeral. Ban
writes commit before state changes and broadcast. Startup rejects invalid or
oversized persisted lists. Explicit `removed_channels` intent deletes the
channel row, messages, published and staged artifacts, and bans in one
transaction at reload or startup. Archive instead protects retrievable rows and
discards staged files. Protection survives restore and later pruning. Purging
an archived identity deletes its data and keeps a lifecycle receipt. [5](#source-5)
[12](#source-12) [13](#source-13) [14](#source-14) [20](#source-20) [25](#source-25)

[FACT] IRC supports server TLS and certificate-validated client TLS with an
optional additional CA. Artifact HTTP authenticates Basic/Bearer tokens, bounds
uploads and concurrent transfers, and delegates permissions to the actor. Upload
requires a joined speaking session, including ban/voice checks; download rechecks the verified credential and current channel access at the actor.
Attachment responses set no-store and nosniff. [6](#source-6) [7](#source-7) [5](#source-5) [3](#source-3)

[FACT] Artifact announcements store server-owned `airc-artifact` (UUID),
`airc-artifact-name`, `airc-artifact-bytes` and `airc-artifact-sha256` tags in
that same transaction. They are delivered to message-tags clients and survive
history/restart without a schema change. Normal message input and multiline
openers strip non-client tags; tagged multiline data frames are rejected.
Client-only lookalikes never become reserved metadata. The body remains readable
for older clients. Artifact metadata does not verify media type. [5](#source-5)
[15](#source-15)

[FACT] Schema 4 adds a `staged` table and artifact owner/msgid columns. Staging,
on its own HTTP route, needs upload access, stores the bytes for one account and
folded channel with a 10-minute expiry, never deduplicates, and is never
announced or downloadable. Marked v2 upload refusals describe the attempted
submission. Resolve errors only refuse the lookup. A lost PUT actor reply
breaks the HTTP exchange before response headers. Quotas count live rows per account (8, 8 × `max_bytes`) and all stored rows
server-wide (64 MiB); startup, pruning and bounded sweeps delete expired rows
with their bytes. A channel PRIVMSG whose `+airc-attach` offsets hold ordered
`[Image #k]` markers publishes only this account's live rows: one transaction
stores the message with reserved `airc-artifacts` and moves the rows, after a
`MAX_TAGS` check; any refusal is a definite FAIL that stores nothing.
[16](#source-16) [17](#source-17) [18](#source-18) [19](#source-19)

[FACT] Integration tests exercise unauthorized artifact access, upload limits,
moderation, restart persistence and TLS trust/hostname rejection. A state-actor
test verifies a full output queue cancels the slow client while a draining peer
continues receiving. [8](#source-8) [9](#source-9) [10](#source-10)

[FACT] Schema 8 adds departures and per-channel retention markers. Schema 9
adds one provisional checkpoint per account. Startup promotes surviving
checkpoints and clears them in the opening transaction. Both fields survive
promotion, including sequences whose message rows expired. [4](#source-4) [28](#source-28)

[FACT] An ordinary last registered disconnect or orderly server shutdown
records the current time and message sequence. If idle timeout, socket write
timeout or output queue overflow ends the account's last registered
connection, the boundary is that connection's last input. Messages with later
sequences remain eligible for catch-up. The write-timeout regression covers
both paths. [29](#source-29) [30](#source-30) [35](#source-35)

[FACT] On ticks at least ten seconds apart, the actor batches changed sequence
pairs using the lowest registered-session last-input sequence, with ties by
connection ID. The stored UTC persists on a sequence tie. Final departures
replace the completed pair and clear the checkpoint atomically. After a write
error the next eligible tick rereads the table, promoting survivors for offline
accounts. [28](#source-28) [29](#source-29) [30](#source-30) [31](#source-31)

[FACT] The library's socket-ownership test holds a shared guard from the first
bind through immediate reacquisition. The checkpoint child and shell-word
tests acquire the same guard when launching processes.
[32](#source-32) [33](#source-33) [34](#source-34)

## Sources

1. <a id="source-1"></a> [src/config.rs](../../src/config.rs#L186-L444) — `load_with_digest` and `validate`; authentication/access at L447–461, token generation and private writes at L492–513.
2. <a id="source-2"></a> [src/server/mod.rs](../../src/server/mod.rs#L297-L505) — `start`, `start_file` and `start_inner`. `RunningServer` is at L95–126 and `session` is at L519–593.
3. <a id="source-3"></a> [src/server/core.rs](../../src/server/core.rs#L88-L884) — session roles, batch state, event handling, timeouts, pruning and output queues.
4. <a id="source-4"></a> [src/store.rs](../../src/store.rs#L172-L483) — `open`, `change_channels`, schema ownership and `initialize_database`. `commit` is at L599–700, history selection and decoding at L860–908, and periodic pruning at L927–944.
5. <a id="source-5"></a> [src/server/core/uploads.rs](../../src/server/core/uploads.rs#L26-L324) — begin, PUT and resolve enforce upload and receipt permissions. PUT persists the artifact before broadcasting.
6. <a id="source-6"></a> [src/transport.rs](../../src/transport.rs#L11-L107) — TLS acceptor and verified connection.
7. <a id="source-7"></a> [src/server/http.rs](../../src/server/http.rs#L34-L486) — Routes, authentication, transfer limits. `dispatch` and `actor_failure` are at L384–434.
8. <a id="source-8"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L1278-L1346) — Artifact ACL, moderation and size tests.
9. <a id="source-9"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L1752-L1796) — Direct and proxied TLS trust and hostname rejection.
10. <a id="source-10"></a> [src/server/core.rs](../../src/server/core.rs#L2927-L2990) — `slow_output_disconnects_only_that_client`.
11. <a id="source-11"></a> [src/bin/aircd.rs](../../src/bin/aircd.rs#L98-L179) — `init` private directory, credentials and configuration creation.
12. <a id="source-12"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L2027-L2104) — Schema-1 migration retains history, topic/moderation and artifacts. Newer schema refusal preserves data.
13. <a id="source-13"></a> [src/server/core.rs](../../src/server/core.rs#L140-L176) — Persisted channel and ban state loading.
14. <a id="source-14"></a> [src/server/core.rs](../../src/server/core.rs#L2127-L2338) — Ban queries and persist-before-broadcast mode mutation.

15. <a id="source-15"></a> [src/server/core.rs](../../src/server/core.rs#L845-L918) — Outgoing capability filtering. `relay` at L1464–1593 and the multiline input handlers strip or reject forged metadata. `tests/collaboration.rs:2678–2753` covers forgery and L3353–3441 covers atomic announcements and replay.
16. <a id="source-16"></a> [src/store.rs](../../src/store.rs#L562-L847) — `publish`, `commit`, `sweep_staged`, `stage_upload`, `staged` and `published`. Schema 4 migration is in `open`.
17. <a id="source-17"></a> [src/server/core.rs](../../src/server/core.rs#L1694-L1777) — Attachment publication checks, tag-count probe and `refuse_attachments`. `src/server/core/uploads.rs` checks staging permissions and calls the store. HTTP intake, refusal markers and lost PUT replies are at `src/server/http.rs:355–442`.
18. <a id="source-18"></a> [src/attachments.rs](../../src/attachments.rs#L1-L210) — tag grammar, bounded offsets, marker positions, reserved encoding, record summary and detail.
19. <a id="source-19"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L3371-L4332) — Publication, refusals, multiline offsets, worst-case tag size, CLI staging and typed refusals.
20. <a id="source-20"></a> [src/store.rs](../../src/store.rs#L977-L987) — `purge`, called by `open` and `change_channels` through the lifecycle transition.
21. <a id="source-21"></a> [src/store.rs](../../src/store.rs#L1958-L2036) — Reopening schema 5 and count-before-age retention.
22. <a id="source-22"></a> [src/store/history.rs](../../src/store/history.rs#L6-L361) — ordinal backfill, insert trigger, `history_page`, reference resolution and indexed selection.
23. <a id="source-23"></a> [src/server/core.rs](../../src/server/core.rs#L2616-L2832) — `history` and `history_targets` request paths.
24. <a id="source-24"></a> [src/store/pins.rs](../../src/store/pins.rs#L6-L27) — `install` and pin foreign keys.
25. <a id="source-25"></a> [src/store/channel_lifecycle.rs](../../src/store/channel_lifecycle.rs#L10-L186) — `migrate`, `archive` and `apply` implement lifecycle and protected row retention.
26. <a id="source-26"></a> [src/store.rs](../../src/store.rs#L1158-L1219) — Schema-6 reopen and interleaved ordinals regression.
27. <a id="source-27"></a> [src/store/system.rs](../../src/store/system.rs#L9-L98) — migrations for SYSTEM rows and shared IDs, pruning by kind and atomic SYSTEM publication.
28. <a id="source-28"></a> [src/store/catchup.rs](../../src/store/catchup.rs#L7-L141) — migrations, startup recovery, checkpoints and departure storage.
29. <a id="source-29"></a> [src/server/core/catchup.rs](../../src/server/core/catchup.rs#L14-L125) — `CHECKPOINT_INTERVAL`, `record_last_departure`, `finalize_departures`, `checkpoint` and `checkpoint_departures`.
30. <a id="source-30"></a> [src/server/core.rs](../../src/server/core.rs#L590-L646) — `close` and `shutdown`. `handle` at L648–811 handles timeouts and output overflow. `input` records the last input at L813–832. `disconnect` passes the disposition to departure recording at L943–974. `register` seeds the first checkpoint at L1158–1178.
31. <a id="source-31"></a> [src/store/catchup.rs](../../src/store/catchup.rs#L210-L224) — `finalize` upserts the exact or promoted departure and clears its checkpoint.
32. <a id="source-32"></a> [src/server/mod.rs](../../src/server/mod.rs#L690-L706) — `socket_ownership_is_serialized_by_a_stable_lock`; shared `TEST_PROCESS_SPAWN` in `src/lib.rs:70`.
33. <a id="source-33"></a> [src/server/core/catchup_tests.rs](../../src/server/core/catchup_tests.rs#L643-L656) — process-death parent acquires the guard for each child launch.
34. <a id="source-34"></a> [src/agent_session/delivery.rs](../../src/agent_session/delivery.rs#L865-L876) — `shell_words_never_expand_split_or_execute` guards each shell invocation.
35. <a id="source-35"></a> [src/server/core.rs](../../src/server/core.rs#L3242-L3274) — `catchup_write_timeout_keeps_messages_since_last_input_but_clean_close_does_not` covers the disconnect boundaries.
36. <a id="source-36"></a> [Upload table migration](../../src/store/uploads.rs#L11-L43) — `migrate` and `identity`.
37. <a id="source-37"></a> [Channel access storage](../../src/store/channel_access.rs#L19-L367) — schema, legacy import, grant initialization, founder reconciliation, pruning and validation.
38. <a id="source-38"></a> [Offline grant remap](../../src/store/channel_access.rs#L365-L535) — private map intake, read-only status snapshot and remap transaction.
39. <a id="source-39"></a> [Live access transaction](../../src/store.rs#L264-L349) — `change_channel_access` checks identity, enforces an eligible operator and commits access with upload cleanup.
40. <a id="source-40"></a> [Access application](../../src/server/core/channel_modes.rs#L139-L184) — Updated access mirror, account-scoped eviction and cancellation of matching batches.
