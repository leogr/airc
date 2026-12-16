# Managed transport and membership control

Verification: `b1ba5d00dec6c7dcff1f358e4c12ad341400fdc6` and accompanying changes.

[FACT] Server configuration takes exactly one of `listen` and `listen_unix`, and
for artifacts exactly one of `listen` and `listen_unix`. Unix IRC refuses TLS,
`allow_insecure` and a TCP artifact listener; Unix artifacts require Unix IRC
and skip the HTTPS origin check for `public_url`. Socket paths resolve against
the file and must be absolute, without `..`, and shorter than 100 bytes.
`control_unix` requires `membership_generation` and may not equal, contain or sit
inside any listener directory. `removed_channels` holds at most 1024 unique
canonical channel names absent from `channels`. [1](#source-1)

[FACT] A Unix listener first takes a stable lock file beside the socket (refusing
a non-regular lock path), so servers sharing the path are serialized. It refuses
an existing non-socket and a socket that accepts a connection, and unlinks only
a socket refusing connections. It binds a private temporary name, sets mode
0600, records that inode and publishes with a hard link, which never replaces an
existing path. Its owner record unlinks the path on drop only while
device/inode still match, and holds the lock for the listener's lifetime. The accept loop wraps Unix
streams without TLS; artifact HTTP serves the same Axum router on either
listener kind. [2](#source-2) [3](#source-3)

[FACT] `start_file` loads the configuration with the SHA-256 of exactly the bytes
parsed and records that digest and a baseline of non-reloadable fields. The
control task accepts at most four concurrent connections, reads one line of at
most 16 KiB with a ten-second deadline, re-reads the source file for reload and
passes the operation to the state actor. Replies are capped at 1 MiB.
[2](#source-2) [4](#source-4) [1](#source-1)

[FACT] Room status reports protocol 1, the committed schema version, features,
a process incarnation, applied generation and digest, listener kinds, the
configured account count and connected accounts with connection counts.
[5](#source-5) [9](#source-9)

[FACT] `channel_status` reports one
channel's persisted ID, lifecycle state and applied proof. Active status adds
the stored mode, ordered grants with pending flags and ordered joined-account
counts, including unlisted sessions. Oversized status returns one
`REPLY_TOO_LARGE` error, counting the encoded JSON and newline. [17](#source-17) [18](#source-18)

[FACT] Private `channel_access` uses the same serialized actor and store
transition as IRC. It validates the active lifecycle UUID and the target
account. A managed close grants accounts joined at execution in the same
transaction that closes the channel. [19](#source-19)
The result gives the committed mode, account or retention effects and the
applied proof. Confirming access for a fully joined account preserves a
pending invitation and reports its stored flag. Control Remove refuses
open channels. [15](#source-15) [16](#source-16) [17](#source-17)

[FACT] Reload excludes
accounts, channels, lifecycle arrays and generation from the invariant baseline.
A changed baseline or unlisted live channel removal returns `RESTART_REQUIRED`.
Lower generations fail, and the same generation requires the same digest.
One store transaction applies deletions, archives, restores and purges, then
loads additions and restored channels with their topics and bans. Storage
failure before commit leaves ACL and lifecycle unchanged. After commit the
actor applies the catalog, digest, persisted access snapshot and shared HTTP
credentials before accepting more channel traffic.
Startup applies the same lifecycle intent. [5](#source-5) [10](#source-10)

[FACT] After applying, sessions whose account is absent or whose token hash
changed lose authority. The actor queues QUIT to peers and `ERROR :Membership
revoked` plus a close sentinel to the session; queue/socket failure or the write
deadline can prevent notification delivery.
Persisted grants determine access at reload. Startup and reload refuse an
active invite-only channel that lacks an eligible granted operator. A lost
channel grant evicts joined sessions from the invite-only channel and aborts
affected channel batches, including batches held by already absent sessions.
A live `MODE -I` evicts the affected account even on an open channel. It
preserves the account's joins and unfinished uploads in other channels.
[15](#source-15) [16](#source-16)
A role eligibility edit strips `+o` from ineligible sessions. Joined sessions
in a deleted or archived channel get a server KICK naming its closure. The
closure aborts all open batches targeting the closed channel. The reply lists deletions in `deleted`. An upload intent binds
the database and persistent channel ID. The actor rechecks access and the
original ID before storing bytes. Archive closes open intents. Restore keeps
the channel ID and a held PUT for a closed intent receives 409.
[13](#source-13) The reply lists
disconnected accounts and up to 1024 kick details, with exact `kicked_count` and
`kicked_truncated`; applied state proof is never truncated. [5](#source-5) [2](#source-2)

[FACT] Client configuration may set `unix` (excluding host, port, proxy,
`ca_certificate` and `allow_insecure`) and `artifact_unix` (requiring `unix`,
excluding `artifact_url`). Unix connections have a ten-second timeout and no TCP
fallback. Artifact HTTP uses the Unix socket directly for PUT and through
reqwest for metadata exchanges and downloads. Its request origin is
`http://airc.local`. `FEATURES` lists implemented features; both binaries print
it through `features`. `client-presence` covers JSONL WHO/away/back and
away-notify negotiation; `server-presence` covers explicit AWAY, WHO and
away-notify. `channel-add-reload`, `channel-delete-reload` and
`channel-archive-reload` cover managed lifecycle. `client-topic` and
`named-channels` cover JSONL version 2 topic and named channel controls.
`client-invites` covers the named and JSONL v2 invitation controls and client
invitation handling. Live control status uses the same build's list. `system-local-channels` advertises
the explicit channel selector for local posts. `system-local-joined-account`
advertises selection by an account's current readable joins. The control
socket authorizes the post, and the actor resolves destinations against the
applied catalog, access rules and live membership.
[6](#source-6) [7](#source-7) [8](#source-8) [12](#source-12) [14](#source-14)

[FACT] Tests run a Unix-only server with no TCP address, check 0600 sockets,
artifact upload/download/announcement over Unix and socket removal on shutdown;
stale/live/file/symlink handling; configuration exclusivity and control placement;
the feature probe from both binaries; and control status, idempotent/conflicting/
stale/restart-required reloads, KICK, account revocation and token rotation.
Revoked sessions reach EOF within a ten-second test guard and any ERROR names
the revocation reason. Tests also check old token refusal over IRC and HTTP,
an open channel addition, continued access after stale roster edits,
and a refused later replacement;
`removed_channels` validation; a
deletion that persists across restart and allows a clean same-name channel;
and held uploads refused across delete/recreate/rejoin while another
channel's succeed. Unit tests cover lock refusal, ERROR after the kill sender
drops, exact kick counts with 1024 details for 1100 kicks, addition/removal/
rename with an injected staging failure, and deletion: rejected reloads purge
nothing, later requests add no rows, a stale batch never posts into a
successor, and startup purges only listed names.
[9](#source-9) [2](#source-2) [5](#source-5) [10](#source-10)

[FACT] The stale-socket test holds a guard shared with CLI launches from fixture
listener creation through replacement and the live-owner, file and symlink
refusal checks. Both archive restarts use the same guard. The first restart
ages SQLite records after shutdown, and the test checks restored history and
artifact access, durable purge, and a new identity on recreation.
[9](#source-9) [11](#source-11)

## Sources

1. <a id="source-1"></a> [src/config.rs](../../src/config.rs#L14-L49) — `MAX_REMOVED_CHANNELS`, `Config` fields; `load_with_digest` at L186–215, `validate` (Unix/control and `removed_channels` rules) at L217–444, and `unix_path` at L465–476.
2. <a id="source-2"></a> [src/server/mod.rs](../../src/server/mod.rs#L72-L313) — `ControlOp`, `Listener`, `OwnedSocket` and locked Unix path reservation and no-replace publication. `start_file` and `start_inner` are at L328–516. `session` is at L536–610, with graceful-close and socket-lock tests at L618–718.
3. <a id="source-3"></a> [src/server/http.rs](../../src/server/http.rs#L34-L78) — generic `serve` uses the same router for either listener. `request_scope` starts at L290.
4. <a id="source-4"></a> [src/server/control.rs](../../src/server/control.rs#L1-L200) — bounded control listener, request handling, reply cap and the reload re-read in `operation`.
5. <a id="source-5"></a> [src/server/core.rs](../../src/server/core.rs#L134-L604) — `reloadable_baseline`, `status`, `reload`, `reloaded` and `close`.
6. <a id="source-6"></a> [src/client.rs](../../src/client.rs#L31-L150) — Unix endpoint fields, absolute-base loading and `validate`. `artifact_origin` and `http_client` are at L2239–2267.
7. <a id="source-7"></a> [src/transport.rs](../../src/transport.rs#L42-L59) — `connect_unix`.
8. <a id="source-8"></a> [src/lib.rs](../../src/lib.rs#L19-L66) — `FEATURES` and `feature_probe`. Both binary entry points implement the `features` command.
9. <a id="source-9"></a> [tests/managed.rs](../../tests/managed.rs#L128-L1377) — Transport, sockets, configuration, probe, control, roster-free addition and deletion tests. Stale-socket replacement and refusal are at L266–303.
10. <a id="source-10"></a> [src/store.rs](../../src/store.rs#L178-L565) — `open`, `channel_status`, `change_channels` and `initialize_database`. `src/store/channel_lifecycle.rs` implements the persisted lifecycle.
11. <a id="source-11"></a> [tests/managed.rs](../../tests/managed.rs#L1390-L1645) — `channel_archive_restores_the_original_history_and_purges_by_identity`. `an_upload_admitted_before_deletion_never_lands_in_a_recreated_channel` is at L1765–1843.
12. <a id="source-12"></a> [src/server/core/system.rs](../../src/server/core/system.rs#L201-L302) — `local_system_publish` resolves channel targets and commits the publication. `tests/managed.rs:2050–2249` exercises the applied catalog and ACL around reloads.
13. <a id="source-13"></a> [src/server/core/uploads.rs](../../src/server/core/uploads.rs#L54-L219) — PUT admission, incarnation and closed-intent checks. Archive clears intents in `src/store/channel_lifecycle.rs:63–87`.
14. <a id="source-14"></a> [src/client/uploads/http.rs](../../src/client/uploads/http.rs#L115-L135) — `post_client` establishes the Unix metadata path. `put_stream` opens the Unix socket directly at L270–307.
15. <a id="source-15"></a> [Live access application](../../src/server/core/channel_modes.rs#L162-L209) — `change_channel_access` evicts only affected sessions and cancels their channel batches.
16. <a id="source-16"></a> [Live grant removal](../../tests/managed.rs#L2250-L2336) — Held HTTP requests and live SYSTEM routing in two channels around a raw grant revoke.
17. <a id="source-17"></a> [Private controller wire](../../src/server/core/channel_control.rs#L14-L302) — Status budget, identity-bound actions, applied proof and mutation results.
18. <a id="source-18"></a> [Controller socket tests](../../tests/managed/channel_control.rs#L124-L608) — Actual close, invite, removal, lifecycle replacement, rollback and status size boundaries.
19. <a id="source-19"></a> [Channel access transaction](../../src/store.rs#L265-L355) — Stores the retained grants and mode together. `finish_access_change` commits or rolls back at L401–412.
