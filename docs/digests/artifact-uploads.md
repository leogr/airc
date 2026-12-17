# Artifact upload IDs and receipts

Verification: `e7f9b0965bdd9f4e0f27138f7e13c366cd8839f2` and accompanying changes.

[FACT] Schema 11 gives the database a stable UUID, adds bounded open intents
and adds receipt fields to staged and published files. The migration leaves
legacy rows in place. Begin persists an intent for the authenticated account
and channel incarnation with the expected upload metadata. The server
reclaims inactive intents under the 64-per-account and 4096-global caps.
Archive removes stages and intents. Deletion and purge remove channel data
and intents. [1](#source-1) [2](#source-2) [3](#source-3)

[FACT] The v2 PUT rechecks the credential, speaker, identity, size and digest.
The effect transaction consumes the intent, commits file bytes and receipt
fields, and commits the direct announcement. Publication copies staged
receipt fields with the publishing msgid. The actor queues the announcement
after commit. The v1 POST routes return marked 409. The v1 download route
rechecks the verified credential and current channel access at the actor. [2](#source-2) [4](#source-4)
[5](#source-5) [10](#source-10)

[FACT] Resolve looks up the caller's exact pair across open, staged and
published rows before applying visibility. It returns an authorized active
receipt, or closes an open intent or removes an expired file and returns a
bound negative. An empty key gives the same negative. An inconsistent store or scope blocks lookup. A detected disagreement between
the actor's active channel identity and SQLite stops the actor. A verified old
receipt for a replaced channel still receives its typed 404 when the actor
and SQLite agree on the replacement. [1](#source-1) [4](#source-4) [10](#source-10) [11](#source-11)

[FACT] The client allows 120 seconds each for begin and resolve. A separate
PUT reply deadline starts at transport flush after the entire request is
written. A transport break or reply expiry triggers one resolve. The client
never replays the file. Direct uploads sync private state before begin and
complete it before PUT. They use the per-user `.uploads` directory, which
has a separate index lock from named sessions. Stage uploads use no local
record. Manual resolve loads only the requested direct upload's original
binding. A refusal marker must match the HTTP status, route and phase before
it can authorize another submission. Successful begin, PUT and resolve
responses require the header to be absent. A marked PUT or resolve success
leaves the direct upload binding available for a later lookup. [6](#source-6)
[7](#source-7) [8](#source-8) [9](#source-9)

[FACT] For a `no_answer` diagnostic, a canonical match with
`YOLOCTL_CHAT_CONFIG` selects host `yoloctl chat ensure --restart` advice.
The exact `vm-service` backend and a 1–63 byte ASCII name with an alphanumeric
first byte and only alphanumerics, dots, underscores or dashes fill in the
space. Other managed cases print `SPACE`. An unmatched or unavailable path
selects standalone advice. The selector ignores old health and box values.
Child-process tests pin both advice and the begin failure report. A loopback
test cuts the PUT and first lookup, then resolves the same saved reservation
without another PUT. [12](#source-12) [13](#source-13) [14](#source-14)

## Sources

1. <a id="source-1"></a> [src/store/uploads.rs](../../src/store/uploads.rs#L11-L285) — `migrate`, `reserve_upload`, `resolve_upload` and owner-bound `lookup`.
2. <a id="source-2"></a> [src/store.rs](../../src/store.rs#L178-L206) — `open` migration and UUID load; `commit` and stage effects at L635–854.
3. <a id="source-3"></a> [src/store/channel_lifecycle.rs](../../src/store/channel_lifecycle.rs#L63-L153) — archive and purge; `purge` in `src/store.rs`.
4. <a id="source-4"></a> [src/server/core/uploads.rs](../../src/server/core/uploads.rs#L26-L324) — credential, scope, speaker and receipt decisions in the actor.
5. <a id="source-5"></a> [src/server/http.rs](../../src/server/http.rs#L32-L484) — route dispatch, intake, refusal markers and authenticated download.
6. <a id="source-6"></a> [src/client/uploads/http.rs](../../src/client/uploads/http.rs#L44-L405) — bounded POSTs, dedicated PUT and write/flush tracking.
7. <a id="source-7"></a> [src/client/uploads.rs](../../src/client/uploads.rs#L265-L732) — `submit_upload`, receipt validation and `resolve_upload`. `marked` validates the marker at L804–850.
8. <a id="source-8"></a> [src/client/uploads/state.rs](../../src/client/uploads/state.rs#L10-L232) — Private namespace, owner locks, sync and retirement.
9. <a id="source-9"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L4147-L4427) — `artifact_resolve_uses_the_original_private_record_after_an_inconclusive_put` covers contradictory HTTP success responses and recovery from the preserved direct binding.
10. <a id="source-10"></a> [src/server/core.rs](../../src/server/core.rs#L732-L782) — actor admission, upload and download events.
11. <a id="source-11"></a> [src/server/mod.rs](../../src/server/mod.rs#L507-L522) — `run_actor` exits after a fatal consistency error.
12. <a id="source-12"></a> [src/client/uploads.rs](../../src/client/uploads.rs#L747-L796) — `no_answer`, `operator_action` and `valid_upload_space`.
13. <a id="source-13"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L2904-L3071) — `unattended_upload_diagnostics_use_the_opened_config_and_launcher_backend`.
14. <a id="source-14"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L3847-L4036) — `broken_uploads_use_one_lookup_and_do_not_repeat_the_file` covers the original reservation and request counts.
