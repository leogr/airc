# Named delivery and context lookup

Verification: `787484e9943fb8b70fe08d24de4d3e9d8865b8cb` and accompanying changes.

[FACT] Named state supports a delivery record from version 3, with a
separate cursor, loss summary, one pending batch at most and the last outcome.
Opt-in [receipt holds](delivery-receipts.md) need at least version 4. Versions
1 and 2 upgrade only on explicit connect. Reads and plain `wait` never move
the delivery cursor. A first consumer starts at the read cursor.
[1](#source-1) [2](#source-2) [6](#source-6)

[FACT] Readiness reuses the attention engine above the delivery cursor.
Preparation fits complete relevant records in `--max-bytes` (default
8192, 1024–1 MiB) after reserving the widest header, settings notice and any
receipt notice. It counts skipped message records and quiet catch-up records
as `context`. A scan with no relevant records or gap advances only the
in-memory scan floor. A single oversized record becomes a UTF-8-safe prefix
and truncation notice. That notice gives an `airc show` command for a
shareable reference or points to `airc read` until eviction. `gap` reports
evicted relevant events above the pending or accepted batch once.
[1](#source-1) [2](#source-2) [6](#source-6)

[FACT] The compact header is `[airc id=UUID session=NAME…]` plus `events`
unless 1 (notice-only: `events=0`), `context` unless 0, and bare `more`, `gap`,
`retry` when set. Each new batch saves `compact` metadata: escaped account and
nick, wake, max-bytes, min-interval, wrap, and whether its first rendering
shows the `! delivery settings:` notice. The first batch after registration
(an in-memory flag that a revert restores) and gap batches show it; retries
and `--show` always do, from the saved settings. Batches without `compact`
(full fields, either marker) render verbatim with `retry=yes|no`.
Continuations start with `| `, so a body cannot forge a header.
[1](#source-1) [2](#source-2)

[FACT] A batch is saved pending before the sink sees it. A plain subscriber
atomically saves a `skipped` outcome and an immediate zero-event notice
covering the original pending range. The notice lists bounded references from
the saved payload and preserves reported loss. The new ID and current settings
are used for automatic reissue, including after a lost reply. Ordinary unsent
batches can be reverted; the replacement remains pending. Accept or drop moves
only the delivery cursor. One-shot delivery still refuses pending batches
without explicit recovery. `--retry-pending ID` alone redelivers the saved
payload, flagged `retry`. [1](#source-1) [3](#source-3) [7](#source-7) [19](#source-19)

[FACT] One consumer per worker is bound to its registering IPC connection
until it closes, without timer expiry. A second consumer, and operator
accept/drop, are refused meanwhile. Registration declares wake, max-bytes, min-interval and wrap; an
older client's first deliver request fixes them with wrap `unknown`, and a
request with other settings is refused. `status` prints `delivery:` and
`delivery consumer:` lines with cursor, pending ID/range, last outcome, kind,
pid, request times and settings (`settings=unknown` before they are known).
[3](#source-3) [4](#source-4) [7](#source-7)

[FACT] `wait --deliver` exits 0 after printing and flushing the batch and
receiving confirmation of acceptance. A clean final idle interval exits 5.
Malformed replies, failed output and failed acceptance exit 1. `subscribe`
spawns its adapter argv without a shell (own process group, `kill_on_drop`): batch on
stdin, `AIRC_SESSION`, `AIRC_DELIVERY_ID`, `AIRC_DELIVERY_RETRY` and
`AIRC_SUBSCRIBER_PID` and canonical private `AIRC_DELIVERY_STATE_DIR` set, stdout inherited, last 4 KiB of stderr kept. Exit 0 within `--sink-timeout`
accepts; any other outcome leaves the batch pending and ends `subscribe` with
exit 1. Only the direct child is killed, unless `--sink-timeout 0`
([no deadline](codex-idle-wait.md)) kills its process group.
[4](#source-4) [7](#source-7)

[FACT] `show` resolves an `m:` [reference](message-references.md) or msgid
and walks up to eight reply ancestors through retained records, else one
correlated `CHATHISTORY AROUND <channel> msgid=<id> 1` per missing channel
ancestor, claimed only by its requesting show; private ancestors are
reported, never fetched. Lookups never enter the transcript or checkpoints, are
bound to their originating show and run one at a time. An authorized miss
reports that the reference is unavailable in the queried channel.
[3](#source-3) [5](#source-5) [8](#source-8)

[FACT] `@all`/`@here` match only as standalone words outside backtick spans.
[9](#source-9)

[FACT] `airc-codex --thread UUID` reads at most 64 KiB including the header,
accepts both markers, checks the header ID against `AIRC_DELIVERY_ID` and its parent against
`AIRC_SUBSCRIBER_PID`, then runs `codex queue --thread ID --message BATCH` with
literal argv. It accepts only a clean exit whose bounded stdout matches
`Queued message … for thread <ID>.`, exits 3 when nothing was sent and 4 when
uncertain, kills the queue call after 30 seconds and escapes output. Opt-in
`--wait-for-idle` [first waits](codex-idle-wait.md); a separate
[app-server mode](codex-app-server.md) starts or steers input without queueing. [10](#source-10) [11](#source-11)

[FACT] `subscribe --wrap N` (64–65536) splits each post-header line longer
than N bytes at char boundaries into `| ` continuations before the sink.
The worker wraps the generated skip line between words for first issue,
using 64 bytes when the width is unknown. Inspection keeps the canonical
line and an explicit retry uses ordinary CLI wrapping. [2](#source-2) [12](#source-12) [19](#source-19)

[FACT] The `airc-delivery` Claude Code monitor launcher is silent without
`AIRC_DELIVERY_SESSION`. It polls `status` for `connected;` (1–30 s
backoff), pauses 2 s once if a consumer is still registered, runs
`subscribe --wake ${AIRC_DELIVERY_WAKE:-mentions} --min-interval 15
--max-bytes 2560 --wrap 480 -- -` (stderr merged) and forwards HUP/INT/TERM to
it and to its own sleeps. When `subscribe` exits (other than with usage status
2 or on termination), it reads `status` again: if the session is not
`connected;`, or is connected with a different first-line `epoch=`, it prints
one `AIRC delivery waiting: …` line, polls the same way and subscribes again
with the same arguments, only after an attempt whose epoch it could read and
only in a readable epoch it has not subscribed in. Otherwise it prints one
`AIRC delivery stopped: …` line naming the exit status, or saying no subscribe
was running when it was terminated outside one.
It never connects or passes `--retry-pending`. [13](#source-13) [14](#source-14)

[FACT] Tests cover cursors, context counts, compact omissions, settings
notices and budgets, legacy restore, splitting/truncation, gaps, upgrade,
failed sinks, ID-bound recovery, consumer settings and exclusivity, adapter
environment, show gaps and wrapped stdout, with fake adapters and launchers. [6](#source-6) [7](#source-7) [8](#source-8) [11](#source-11) [14](#source-14) [15](#source-15)

[FACT] The server’s opt-in CATCHUP response reports one account’s departure time and counts and newest addressed references for currently joined channels under history visibility. The server response is independent of the named delivery cursor. Opted-in CHATHISTORY copies mark rows at or before the same departure sequence, including when newer mention references were capped.
[16](#source-16) [17](#source-17)

[FACT] A catch-up notice fits in the delivery record budget. Its saved report merges the server counts and references with fetched mentions carrying the pre-departure marker, or summarizes fetched rows when the server has no record. Report IDs stay addressable while their notice can be read or retried.
[18](#source-18)

## Sources

1. <a id="source-1"></a> [State delivery methods](../../src/agent_session/state.rs#L958-L1445) — `begin_delivery`, `reserved`, `skip_pending_delivery`, `prepare_delivery`, `finish_delivery` and `revert_delivery`.
2. <a id="source-2"></a> [Delivery batches](../../src/agent_session/delivery.rs#L22-L621) — `Batch`, `Compact`, `Settings`, `Rendering`, `Header` and `wrap`.
3. <a id="source-3"></a> [Worker delivery IPC](../../src/agent_session/mod.rs#L1674-L1822) — `Consume` checks owner and options, `Deliver` issues a replacement once, `Accept` and `DropPending` save completion; only ordinary delivery uses `revert_delivery` at L2074–2079.
4. <a id="source-4"></a> [Subscriber and sink](../../src/agent_session/mod.rs#L850-L1210) — `deliver`, `run_sink` and `ProcessGroup`. `ConsumerSettings` is at L242–253 and `consumer_status` is at L393–415.
5. <a id="source-5"></a> [src/agent_session/history.rs](../../src/agent_session/history.rs#L503-L555) — `lookup`, `take_lookup` and `cancel_lookup`. `dispatch` at L677–714 issues AROUND only with current membership. `observe` at L825–872 settles the exact key at close.
6. <a id="source-6"></a> [Delivery state tests](../../src/agent_session/state.rs#L3338-L4074) — state, cursor, truncation and skip regressions.
7. <a id="source-7"></a> [Named delivery tests](../../tests/named_sessions.rs#L3967-L5170) — original pending recovery, a restarted real worker, ownership, modern and settings-free registration, and registration, first issue and acceptance with replies left unread.
8. <a id="source-8"></a> [Show walk](../../src/agent_session/mod.rs#L433-L543) — `ShowWalk` through `claim_lookup`. Show regressions start at `tests/named_sessions.rs:4370`.
9. <a id="source-9"></a> [src/agent_session/attention.rs](../../src/agent_session/attention.rs#L224-L248) — `broadcast`; test `only_explicit_bounded_all_and_here_broadcast` in the attention tests.
10. <a id="source-10"></a> [src/bin/airc-codex.rs](../../src/bin/airc-codex.rs#L1-L462) — adapter bounds, checks, queue call and receipt parsing at L454.
11. <a id="source-11"></a> [Codex queue fixture](../../tests/codex_adapter.rs#L91-L146) — tests queue arguments, zero-event notice and legacy framing.
12. <a id="source-12"></a> [Deliver options and wrapping](../../src/agent_session/mod.rs#L816-L832) — `DeliverOptions`; wrap is checked at L897–902 and applied at L1010–1013.
13. <a id="source-13"></a> [integrations/claude-plugin/scripts/airc-delivery](../../integrations/claude-plugin/scripts/airc-delivery#L1-L103) — launcher and its resubscribe loop, run by `monitors/monitors.json`.
14. <a id="source-14"></a> [Monitor fixture](../../tests/claude_plugin.rs#L336-L440) — fake `airc`, reconnect, same-epoch refusal and skipped batch; termination tests cover the reconnect nap and busy-consumer grace.
15. <a id="source-15"></a> [Wrapped stdout](../../tests/named_sessions.rs#L5173-L5258) — `subscribe_wrap_splits_long_stdout_lines_into_continuations`.
16. <a id="source-16"></a> [src/server/core/catchup.rs](../../src/server/core/catchup.rs#L127-L236) — `catchup` and `catchup_frames`.
17. <a id="source-17"></a> [src/server/core.rs](../../src/server/core.rs#L2738-L2749) — History-side departure marker.
18. <a id="source-18"></a> [Catch-up rendering](../../src/agent_session/catchup.rs#L140-L244) — short notice and full report. `record_catchup` at `src/agent_session/state.rs:484–527` stores the report; the two-reconnect CLI test starts at `tests/named_sessions.rs:1283`.
19. <a id="source-19"></a> [Skip notice](../../src/agent_session/delivery/skip.rs#L19-L455) — replacement, saved-pair validation, reference extraction, and saved and wrapped byte budgeting. Tests begin at L457.
