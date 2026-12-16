# Named delivery receipts

Verification: `3b70ad64d0579c42a8d0386389c61a48f6cd6590` and accompanying changes.

[FACT] `subscribe --receipt-timeout S --receipt-scope UUID` is opt-in: 0, the
default, disables it; enabled values are 1–3600 seconds and at least
`--min-interval`, with one exact lowercase hyphenated UUID as scope, and never
with `--wrap`; the worker also refuses a wrapped `--retry-pending` of a batch
that requested a receipt, whatever the new consumer requests. Client and worker
check these; settings travel in an optional strictly decoded `receipt` field.
[1](#source-1) [2](#source-2) [3](#source-3)

[FACT] The worker keeps the canonical state directory that `connect` passed
it, if printable: absolute, without control or non-printing characters, with
`DIR/SESSION/client.sock` below the 100-byte `Storage::open` bound. Before
anything registers or changes, receipt opt-in is refused without such a
directory, or when the widest header, settings notice and receipt notice would
leave fewer than 256 bytes for records within `--max-bytes`. [2](#source-2)
[4](#source-4) [5](#source-5)

[FACT] A batch made for such a consumer saves its request (store, session,
scope, timeout). First delivery, retry and inspection all render, after the
header and any settings notice, `! receipt requested: scope=UUID timeout=Ss;
check the scope, then report receipt once before other work: airc --state-dir
DIR deliveries SESSION --mark-received ID --receipt-scope UUID`. DIR is the
saved store as one POSIX shell word: bare for ASCII letters, digits and
`/._-`, else single-quoted with `'` as `'\''`. Its bytes are reserved with the
settings notice. Saving a request raises the minimum saved-state version to
4. Quiet recovery history or a catch-up report needs at least version 5.
A saved inviter or moderation control requires version 6. A later receipt or
catch-up save preserves the higher version. Older readers refuse state newer
than they support without rewriting it.
[4](#source-4) [5](#source-5) [14](#source-14)

[FACT] `deliveries --mark-received ID --receipt-scope UUID` (IPC
`mark_received`) works from any same-user connection except the consumer's
own, which only delivers and accepts, also while a consumer runs. It matches
the exact pending batch first, then retained records. Another scope, an
unknown or evicted ID, or a batch without a request is refused unchanged.
The first report time is kept; repeats change nothing. A report on a pending
batch never accepts it or moves the cursor. The worker saves before replying;
a failed save stops it without a reply. After a state save fails, shutdown
does not retry the write with the mutated in-memory state. This also applies
to acceptance, so a failed write before publication leaves the same batch
pending on reconnect without its hold. [5](#source-5) [6](#source-6) [13](#source-13)

[FACT] Accepting a requested batch, by sink or `--mark-accepted`, appends a
metadata record: ID, scope, UTC acceptance, timeout, UTC deadline (acceptance
plus timeout), first report and release. It starts a hold unless the batch was
already reported, which releases it as `received` at acceptance. Dropping or
reverting discards the request and its report. At most 32 records are kept,
the oldest released one is evicted, and only the newest may be unreleased.
Validation refuses duplicates, inconsistent deadlines, bad stores, scopes or
bounds, a `received` release without a report and a pending ID among them.
[4](#source-4) [5](#source-5)

[FACT] The hold ends on its exact report (`received`) or when its monotonic
deadline passes (`expired`, checked every 50 ms worker tick, with or without a
consumer). When a batch is made while it holds, a pending critical or lost
relevant event releases it as `urgent`, else the attention high-water mark
above the delivery floor releases it as `pressure`. Urgent events also bypass
`--min-interval`; pressure does not. Irrelevant-only traffic makes no batch
and ends nothing. A late report for an older record leaves a newer hold.
[5](#source-5) [6](#source-6) [7](#source-7)

[FACT] A process test drives the actual Codex adapter against a simulated
app server. After a receipt expires, the same subscriber sends a fresh
mention once. A later mismatched steer response stops it and retains the
uncertain batch for inspection. [12](#source-12)

[FACT] The hold is session state, honored by every consumer. A new worker
epoch restores it for the time left until the saved UTC deadline, clamped to
zero and the original timeout; that bounds each epoch only, so elapsed time
plus a wall-clock rollback, or repeated restarts, can exceed the timeout.
[5](#source-5)

[FACT] Status adds `receipt-scope=… received=…` to a pending batch and a
`delivery receipt:` line for the newest record; `deliveries` lists every
record, newest first, and the consumer line appends its receipt settings.
`airc features` lists `named-delivery-receipts`. [3](#source-3)
[5](#source-5) [8](#source-8)

[FACT] Tests cover rendering at the longest store that fits the smallest
bound, quoting through `sh`, transitions, ledger bounds, malformed state,
upgrade, pressure, opt-in and wrapped-retry refusals that change nothing,
holds, expiry, bypasses, early reports before a failed sink, failed saves,
connection and IPC strictness, and the printed command run verbatim from
another HOME, XDG_STATE_HOME and directory for default, relative and hostile
stores. The expiry, pressure and urgent cases measure each batch's release
from its own ledger acceptance. A counting harness drives `airc-codex` with a
fake `codex queue` and a simulated FIFO receiver. In the default comparison,
both producers wait for progress on the side without holds between mentions.
The ignored measurement uses fixed spacing. Both comparisons use mocks.
[9](#source-9) [10](#source-10) [11](#source-11)

## Sources

1. <a id="source-1"></a> [src/bin/airc.rs](../../src/bin/airc.rs#L73-L108) — `Subscribe` flags; receipt pairing in dispatch at L458–495, `Deliveries` at L132–152 and L518–536.
2. <a id="source-2"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L1210-L1323) — `validate` rejects a receipt request with `--wrap` at L1282–1286. `ConsumerSettings` and `ReceiptSettings` are at L236–263 and `deliver` at L848–901. The worker opens storage at L1352 and sets its receipt root at L1360–1361. `serve` handles opt-in and wrapped-retry refusals at L1689–1703.
3. <a id="source-3"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L391-L412) — `consumer_status`; `deliveries` at L1334–1348.
4. <a id="source-4"></a> [src/agent_session/delivery.rs](../../src/agent_session/delivery.rs#L25-L327) — limits, `Delivery`, `ReceiptRequest::notice`, `Credit`, `Reason`, `validate_scope`, `valid_store`, `shell_word`; `render`/`validate` at L352–383, `ReceiptOptions` at L419–433; `SOCKET_PATH_BYTES` in `storage.rs` at L14.
5. <a id="source-5"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L983-L1412) — `set_receipt_store`, `receipt_refusal`, `reserved`, `prepare_delivery`, `finish_delivery`, `mark_received`, hold methods, `delivery_pressure` and status lines. Versions are at L41–47, `validate` at L214–275, `begin_epoch` and `restore_hold` at L293–312, and `receipt_request` at L2034–2046.
6. <a id="source-6"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L1785-L1794) — `serve` saves a report before replying; tick expiry and hold gating at L2002–2045; consumer-connection restriction in `handle` at L2198–2206.
7. <a id="source-7"></a> [src/agent_session/attention.rs](../../src/agent_session/attention.rs#L370-L381) — shared `high_water`, used by `readiness` at L386–480.
8. <a id="source-8"></a> [src/lib.rs](../../src/lib.rs#L18-L56) — `FEATURES`.
9. <a id="source-9"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L3818-L4199) — Receipt unit tests, including upgrade at L4153 and pressure at L4186. `delivery.rs` tests start at L780 and L858.
10. <a id="source-10"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L4718-L5579) — helpers that run the printed command, hold, expiry, bypass, early-report, failed-save and IPC regressions; later ones at L5999–6509.
11. <a id="source-11"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L5581-L6006) — `replay` counting harness with drain mode, `receipt_credit_reduces_records_queued_for_a_busy_receiver` and the ignored `receipt_measurement_matrix`.
12. <a id="source-12"></a> [tests/named_sessions.rs](../../tests/named_sessions.rs#L5117-L5276) — `app_server_subscription_survives_receipt_expiry` covers a fresh mention and uncertain response controls.
13. <a id="source-13"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L1431-L1446) — `finish_worker` skips the final write after a state save error. See `Operation::Accept` at L1756–1773 and `failed_accept_save_is_not_replayed_at_writable_shutdown` at L2269–2368. `src/agent_session/storage.rs:102–129` marks save errors and publishes by rename.
14. <a id="source-14"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L214-L251) — `validate` checks supported versions and feature minimums. `ingest_recovery_row` at L451–461 and `record_catchup` at L483–487 require at least 5 for quiet recovery and catch-up. `prepare_delivery` at L1191–1196 requires at least 4. `upgrade` at L1501–1528 preserves higher versions. Saved inviters and moderation controls require version 6 in `stage_invite` at L1618–1629 and `begin_control` at L1829–1838, respectively.
