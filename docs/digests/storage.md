# Storage, transport and server lifecycle

Verification: `67aa6056fa637914d1749d14d27c69cac5def5fc` and accompanying changes.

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
the IDs of older SYSTEM rows. An append sets the UUID and timestamp, applies
count and age pruning to unprotected rows and commits before broadcast. Expired
unprotected rows count toward the count limit until pruning. Artifact bytes
commit with their announcement. Freed pages remain available to SQLite.
[4](#source-4) [21](#source-21) [24](#source-24) [25](#source-25) [27](#source-27)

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
requires a joined speaking session, including ban/voice checks; download requires configured channel access.
Attachment responses set no-store and nosniff. [6](#source-6) [7](#source-7) [5](#source-5)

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
announced or downloadable. Upload answers decided before the store carry
`X-AIRC-Refusal`; a lost actor reply does not.
Quotas count live rows per account (8, 8 × `max_bytes`) and all stored rows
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

1. <a id="source-1"></a> [src/config.rs](../../src/config.rs#L157-L413) — `load_with_digest` and `validate`; authentication/access at L415–429, token generation and private writes at L460–481.
2. <a id="source-2"></a> [src/server/mod.rs](../../src/server/mod.rs#L246-L415) — `start`, `start_file` and `start_inner`. `RunningServer` is at L93–124 and `session` is at L435–509.
3. <a id="source-3"></a> [src/server/core.rs](../../src/server/core.rs#L76-L787) — session roles, batch state, event handling, timeouts, pruning and output queues.
4. <a id="source-4"></a> [src/store.rs](../../src/store.rs#L91-L162) — `open` and schema ownership. `commit` at L279–329, history index selection and decoding at L419–467, periodic pruning at L486–502.
5. <a id="source-5"></a> [src/server/core.rs](../../src/server/core.rs#L2605-L2675) — `artifact` checks ACLs, persists the artifact and broadcasts the announcement.
6. <a id="source-6"></a> [src/transport.rs](../../src/transport.rs#L11-L107) — TLS acceptor and verified connection.
7. <a id="source-7"></a> [src/server/http.rs](../../src/server/http.rs#L23-L253) — routes, authentication, transfer limits and response headers at L243–249.
8. <a id="source-8"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L720-L807) — artifact ACL, moderation and size tests.
9. <a id="source-9"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L1141-L1228) — Persistent topic/moderation and direct and proxied TLS rejection.
10. <a id="source-10"></a> [src/server/core.rs](../../src/server/core.rs#L2858-L2920) — `slow_output_disconnects_only_that_client`.
11. <a id="source-11"></a> [src/bin/aircd.rs](../../src/bin/aircd.rs#L69-L148) — `init` private directory, credentials and configuration creation.
12. <a id="source-12"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L1462-L1535) — Schema-1 migration retains history, topic/moderation and artifacts. Newer schema refusal preserves data.
13. <a id="source-13"></a> [src/server/core.rs](../../src/server/core.rs#L132-L171) — Persisted channel and ban state loading.
14. <a id="source-14"></a> [src/server/core.rs](../../src/server/core.rs#L1953-L2103) — Ban queries and persist-before-broadcast mode mutation.

15. <a id="source-15"></a> [src/server/core.rs](../../src/server/core.rs#L756-L787) — Outgoing capability filtering. `relay` at L1388–1518, `client_batch` at L1709–1818 and `batch_line` at L1820–1906 strip or reject forged metadata. `tests/collaboration.rs:2504–2593` covers atomic announcements and replay, and L2112–2188 covers anti-forgery.
16. <a id="source-16"></a> [src/store.rs](../../src/store.rs#L269-L417) — `publish`, `commit`, `sweep_staged`, `stage`, `staged` and `published`. Schema 4 migration is in `open`.
17. <a id="source-17"></a> [src/server/core.rs](../../src/server/core.rs#L1520-L1599) — Attachment publication checks, tag-count probe and `refuse_attachments`. `stage` starts at L2707. `src/server/http.rs:99–218` covers the staging route, `refused` markers and lost-reply 503.
18. <a id="source-18"></a> [src/attachments.rs](../../src/attachments.rs#L1-L210) — tag grammar, bounded offsets, marker positions, reserved encoding, record summary and detail.
19. <a id="source-19"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L2504-L2930) — publication, refusals, multiline offsets, worst-case tag size, CLI staging, typed-refusal and old-server staging.
20. <a id="source-20"></a> [src/store.rs](../../src/store.rs#L536-L545) — `purge`, called by `open` and `change_channels`.
21. <a id="source-21"></a> [src/store.rs](../../src/store.rs#L1281-L1347) — Reopening schema 5 and count-before-age retention.
22. <a id="source-22"></a> [src/store/history.rs](../../src/store/history.rs#L6-L361) — ordinal backfill, insert trigger, `history_page`, reference resolution and indexed selection.
23. <a id="source-23"></a> [src/server/core.rs](../../src/server/core.rs#L2384-L2595) — `history` and `history_targets` request paths.
24. <a id="source-24"></a> [src/store/pins.rs](../../src/store/pins.rs#L6-L27) — `install` and pin foreign keys.
25. <a id="source-25"></a> [src/store/channel_lifecycle.rs](../../src/store/channel_lifecycle.rs#L9-L152) — `migrate`, `archive` and `apply` implement lifecycle and protected row retention.
26. <a id="source-26"></a> [src/store.rs](../../src/store.rs#L716-L794) — Schema-6 reopen and interleaved ordinals regression.
27. <a id="source-27"></a> [src/store/system.rs](../../src/store/system.rs#L9-L98) — migrations for SYSTEM rows and shared IDs, pruning by kind and atomic SYSTEM publication.
28. <a id="source-28"></a> [src/store/catchup.rs](../../src/store/catchup.rs#L7-L141) — migrations, startup recovery, checkpoints and departure storage.
29. <a id="source-29"></a> [src/server/core/catchup.rs](../../src/server/core/catchup.rs#L14-L125) — `CHECKPOINT_INTERVAL`, `record_last_departure`, `finalize_departures`, `checkpoint` and `checkpoint_departures`.
30. <a id="source-30"></a> [src/server/core.rs](../../src/server/core.rs#L550-L748) — `close` and `shutdown` at L550–592. `handle` maps socket write and idle timeouts at L629–656 and output overflow at L713–726. `input` records the last input at L733–748. `disconnect` passes the disposition to departure recording at L836–855. `register` seeds the first checkpoint at L1024–1043.
31. <a id="source-31"></a> [src/store/catchup.rs](../../src/store/catchup.rs#L210-L224) — `finalize` upserts the exact or promoted departure and clears its checkpoint.
32. <a id="source-32"></a> [src/server/mod.rs](../../src/server/mod.rs#L600-L616) — `socket_ownership_is_serialized_by_a_stable_lock` and the shared `TEST_PROCESS_SPAWN` at `src/lib.rs:64–67`.
33. <a id="source-33"></a> [src/server/core/catchup_tests.rs](../../src/server/core/catchup_tests.rs#L638-L651) — process-death parent acquires the guard for each child launch.
34. <a id="source-34"></a> [src/agent_session/delivery.rs](../../src/agent_session/delivery.rs#L865-L876) — `shell_words_never_expand_split_or_execute` guards each shell invocation.
35. <a id="source-35"></a> [src/server/core.rs](../../src/server/core.rs#L3137-L3160) — `catchup_write_timeout_keeps_messages_since_last_input_but_clean_close_does_not` covers the disconnect boundaries.
