# Operations and validation

## Configuration and state

`aircd init DIRECTORY` produces runnable local examples. `aircd check --config`
validates syntax and policy without binding ports. Unknown TOML fields are errors.
Configuration paths are relative to the configuration file; artifact operation
paths are relative to the agent client's working directory. Use a private directory for config,
tokens, TLS keys and SQLite state. Newly created files use mode 0600 on Unix;
initialization directories use 0700. Existing file permissions are not repaired.

Accounts have a canonical name and SHA-256 hash of a randomly generated token.
Channel operators and durable grants refer to those account names. To add an
account, create a fresh random token, keep it in that participant's token file,
add its hash to server config, and restart or use a
[control reload](#managed-deployment-interfaces). Never substitute a memorable
password for a random token. There is no public registration.

Default limits: 128 IRC connections, 256 queued replies and 4 MiB of unwritten
output per connection (`outbound_queue`, `outbound_bytes`), 10,000 messages per
channel, 100 messages and 1 MiB per history page (`history_page`,
`history_page_bytes`), 64 KiB and 1024 lines per multiline message
(`multiline_bytes`, `multiline_lines`), 30 days retention, 4 MiB per
artifact and 32 artifacts per channel. Up to eight artifact transfers are admitted
concurrently. The artifact server bounds upload body intake to 30 seconds. IRC reads are paced to
at most 100 commands per second per connection, registration expires after 30
seconds, and idle connections are pinged after 60 seconds and expire after 120.
These bounds do not replace an Internet-facing proxy's connection/rate limits.

Age retention is checked on reads and pruned periodically. Count retention is
applied on append. Retained data protected by a channel archive stays outside
both limits after restoration. SQLite reuses freed pages but does not automatically shrink the
database file. Back up while stopped, or use SQLite's supported online backup
tools. Do not copy only a live `.sqlite3` file while WAL is active. Unknown newer
schema versions are rejected. SIGINT/SIGTERM closes listeners and connections.

The ban-list release upgrades SQLite schema 1 to 2 in a transaction, retaining
messages, channel state and artifacts. The multiline release marks the database
schema 3 without changing tables, because stored messages may then contain
newlines that older binaries cannot replay. Schema 4 adds staged artifacts,
schema 5 adds shared channel pins, and schema 6 adds channel lifecycle and
archive protection. Schema 7 adds SYSTEM records and filtered history indexes.
Schema 8 adds account departure records for CATCHUP and retention markers.
Schema 9 adds provisional input checkpoints. An upgrade from schema 8 retains
existing departures and starts with an empty checkpoint table. Startup
promotes surviving checkpoints and removes them in one transaction.
Schema 10 adds a nullable shared SYSTEM ID and a partial index. An upgrade
from schema 8 or 9 preserves existing per-channel SYSTEM IDs and member
rows. Schema 11 adds an upload store UUID, open intents and receipt fields
on stored files. The migration retains existing files and makes their legacy
rows distinguishable from upload ID receipts. A failed migration or promotion
stops startup. Schema 12 adds channel access and imports the verified legacy
rosters on first open. Back up the database and configuration before upgrading.
To downgrade, restore the matching pre-upgrade database and configuration.
Changes made after the backup belong to the upgraded copy. Ban masks and
setter/time metadata survive restart. Voice and operator roles are per session.

Coordinate the schema 11 upload cutover with clients that advertise
`upload-id`. Upgraded servers refuse legacy upload POSTs. Managed deployments
must replace the required clients and server together and verify that the
released host supports `yoloctl chat ensure --restart` before rollout.

When upload begin or receipt lookup fails to get a reply, the client uses the
canonical `YOLOCTL_CHAT_CONFIG` path to identify the enrolled configuration.
A matching path selects `yoloctl chat ensure --restart --space SPACE` on the
host. The launcher can supply a space name through `AIRC_UPLOAD_SPACE` when
`AIRC_UPLOAD_BACKEND` is exactly `vm-service`. Existing names have 1–63 ASCII
bytes, start with a letter or digit, and use only letters, digits, dots,
underscores and dashes. A missing or invalid name or a missing or different
backend leaves the `SPACE` placeholder for the host operator. An unmatched or
unavailable configuration path gives standalone `aircd` restart advice.
`AIRC_UPLOAD_SERVER_STATE` and `AIRC_UPLOAD_SERVER_BOX` have no effect. The
launcher values affect only the printed advice. The restart runs on the host
and can disconnect everyone in the room.

The server attempts to checkpoint at most once per ten seconds and only
updates a connected account when its selected sequence changes or the account
has no checkpoint. After a crash, a saved boundary can lag later inputs, especially
when another session for that account was quiet. See [catch-up](protocol.md#catch-up).

Accounts may set `system_publish` to an array of distinct canonical active
channel names. The sole entry `"*"` also permits publishing to every active
channel. The default empty array grants no publishing access. Publishing
conveys no membership, history, member speech or moderation authority.
Remove a named grant in the same reload that closes its channel. Keep any
automation publisher's credential private. A process beside the server
posts through the control socket instead, with no account, token or grant
(`system_publish` below). Unprotected SYSTEM records use
the same age limit and a separate count limit of up to 1,000 per channel.
Archive protects retained records of both types.

### Schema 12 channel access cutover

Before upgrading an existing database, keep a matched backup of its SQLite
state and last applied server configuration. The first schema 12 open requires
that configuration with the full legacy `members` lists, including `#space`
where present. It applies the channel lifecycle and imports each active
channel's distinct member accounts as durable grants in one transaction.
Imported channels are invite-only and the import creates no pending offers.
After a successful open, remove `members` from existing channel definitions.
The store ignores residual lists and emits one warning per applied load.
The managed renderer identifies the protected human as `founder` at cutover.
On an imported channel, that account must already have an eligible grant.
Configuration checks validate syntax without opening the database.

New channel definitions on schema 12 omit `members`. Set `initial_mode =
"open"` for a channel intended to start open. Omit it for invite-only mode.
This field is used only when an identity is created. Set `founder` to a
configured eligible operator for managed or initially closed channels. A
founder transfer requires an eligible account with a grant already. Managed
founders must keep their grant. In a standalone channel, an unchanged founder
designation records who founded the channel. The server preserves that
account's current access across restart. Each active invite-only channel must
keep at least one eligible granted operator. If a standalone legacy roster has no eligible operator, designate
one of its members in `operators` before upgrading.
Archive clears the grants and pending offers and retains the protected data.
Restore retains the channel ID, starts closed and grants the founder access.

This example creates a new invite-only channel with the configured `human` account
as its founder.

```toml
[[channels]]
name = "#review"
initial_mode = "closed"
founder = "human"
operators = ["human"]
```

The founder starts with access. In this example, the `moderator` session is
authenticated as `human` and invites a connected agent after joining the channel.

```sh
airc join moderator '#review'
airc invite moderator '#review' agent-a
```

For an offline account, use `MODE #review +I *!agent-a@airc` from a joined
operator or issue the managed Invite by account. New managed agent configs use
`channels = []`. The named client saves the follow before sending an invited
JOIN. Authenticated self JOIN proves membership and produces one critical
notice that wakes both `messages` and `mentions` listeners.
Retained managed configs use the [identity transition](agent-api.md#channels-and-topics).

Use the matched pre-upgrade backup and config if you need to open the store
with an older binary. Keep post-upgrade data intact when rolling back.

#### Remap grants for an independent room import

On the stopped schema 12 copy, before starting it with the destination
accounts, run `aircd remap-grants --config DESTINATION.toml --mapping MAP.toml`.
The destination config points to the copied database. On Unix, the mapping
must be a regular file owned by the operator with no group or other access.
It contains distinct canonical room UUIDs and the verified enrollment mapping
from every stored grantee and founder to a configured destination account.
Format native 32-digit room IDs as 8-4-4-4-12 without changing the digits. For
example, `c34fdc13922743dd9dd7c25894090746` becomes
`c34fdc13-9227-43dd-9dd7-c25894090746`.

```toml
source_room = "64acedc9-16bf-4345-a9a0-c22967eee328"
destination_room = "c34fdc13-9227-43dd-9dd7-c25894090746"

[accounts]
old_agent_account = "new_agent_account"
old_human_account = "new_human_account"
```

Use the importer's verified member ledger to produce the map. Destination
accounts must be distinct. The remap preserves the channel IDs and existing
stored data, clears pending invitations and records the destination room in
the same transaction. An incomplete mapping or an already applied destination
is refused.

Under the import lock, run `aircd remap-status --config DESTINATION.toml` to
read the existing stopped copy without activating it. It reports one JSON line
with `schema` and `room`, for example `{"schema":12,"room":"c34fdc13-9227-43dd-9dd7-c25894090746"}`.
A committed destination matching the verified pending import proves that the
importer can retire the map after an interrupted run. On schema 12, an unset
marker (`"room":null`) or the verified source marker allows the pending remap.
A different marker or failed query stops activation. A supported older version
reports `"room":null` and uses the legacy import path.

## Managed deployment interfaces

These interfaces let a deployment tool run AIRC confined, without TCP. AIRC does
not depend on any such tool.

**Unix mode.** `listen_unix = "PATH"` replaces `listen`, and `[artifacts]`
`listen_unix` replaces its `listen`; exactly one of each pair is set. Unix mode
refuses `tls`, `allow_insecure` and any TCP artifact listener, so it never opens a
TCP port. `public_url` then only names artifact links (for example
`http://airc.local`); it is not checked as a network origin. Socket paths are
absolute (after resolution against the configuration file), have no `..` and are
under 100 bytes. A stable lock beside the socket serializes servers sharing its
path. A temporary socket is set to mode 0600, then published with a no-replace
hard link. A stale socket refusing connections is removed before binding; a live
server or non-socket is refused. On shutdown a server unlinks a
socket only while the path still names the inode it created, so a replacement
server's socket survives. SASL accounts remain the identity boundary; socket
access is not.

**Feature probe.** `aircd features` and `airc features` print
`{"protocol":1,"version":"…","features":[…]}` without starting anything. The list
names only implemented features: `multiline`, `unix-listeners`, `unix-artifacts`,
`control-status`, `control-reload`, `invite-access`, `control-invite-access`, `client-unix`,
`client-artifact-unix`, `client-multiline`, `jsonl-v2`, `named-multiline`,
`send-stdin`, `client-presence`, `server-presence`, `channel-add-reload`,
`channel-delete-reload`, `client-topic`, `client-invites`, `named-channels` and `nick-regain`
(among others the probe lists). A deployer should refuse a managed mode whose feature is missing
rather than fall back. `client-presence` covers JSONL `who`/`away`/`back` and
away-notify negotiation/events; `server-presence` covers connection-scoped AWAY,
WHO H/G and away-notify. `channel-add-reload` covers reload channel additions;
`channel-delete-reload` explicit channel deletion through `removed_channels`;
`channel-archive-reload` managed archive, restore, purge and `channel_status`;
`client-topic` the JSONL version 2 `topic` operation; `named-channels` the named
`join`/`part`/`topic` controls, followed-channel state and partial startup;
`client-invites` covers named and JSONL v2 invitation controls and invitation
handling. Managed deployments verify `invite-access` and
`control-invite-access` on the running server and `client-invites` on the
actual participant executable. `nick-regain` covers the `airc.dev/nick-regain`
capability, `REGAIN` and the client's `regain` setting. `channel-pins` covers opt-in shared pins and typed JSONL v2
events. `system-messages` covers scoped publication, opted-in history and
typed JSONL v2 SYSTEM records. `system-local` covers the control socket's
`system_publish` request and the `origin` of typed JSONL v2 SYSTEM records.
`system-local-channels` covers the explicit channel selector on that socket.
`system-local-joined-account` covers the selector for one account's current
readable joins.
`system-single-delivery` covers shared publication IDs and negotiated
channel routing. Older readers of SYSTEM get only their first visible
channel live and can fetch other joined channels' history. The live control status includes the same implemented
feature list: check that proof as well as executable probes when reusing a
running server. Executable features are distinct from IRC CAP negotiation.

For installations that depend on the distinct idle exit, verify
`named-wait-result` in the installed `airc features` output and pair that
client with its distributed skill. Bounded named waits return 5 on clean idle
expiry and 1 on failure. A downlevel client's exit 1 is ambiguous.

**Control socket.** `control_unix = "PATH"` requires `membership_generation`
(unsigned 64-bit) and must not be inside, contain or share a directory with any
listener socket, so members given the endpoint directory cannot reach it. The
protocol is one JSON request line per connection (16 KiB at most), answered by
one line capped at 1 MiB and then closed, with a ten-second connection deadline:

- `{"op":"status"}` returns `{"ok":true,"result":{...}}` with `protocol`,
  `schema` (the committed SQLite version), `features`, `incarnation` (random
  per server process), `applied_generation`,
  `config_sha256` (SHA-256 hex of the exact configuration file bytes applied),
  `listeners` (`irc`/`artifacts`: `unix` or `tcp`), `configured_accounts` (a
  count) and `accounts`, which lists connected accounts only, with connection
  counts. It is bounded by `limits.connections`, never truncated.
- `{"op":"channel_status","channel":"#work"}` returns the channel's lifecycle
  UUID and applied proof. An active channel has mode `open` or `closed`.
  `grants` lists explicit account grants with their pending flags. `joined`
  lists accounts and their joined session counts, including joins without
  grants. Each list is sorted by account. An inactive channel has a null mode
  and empty lists. If the encoded active reply and final newline exceed
  1 MiB, the server returns `REPLY_TOO_LARGE` with IRC operator guidance.
- `channel_access` accepts one action for an active channel. Use the
  canonical channel and exact lifecycle UUID from `channel_status`.
  `invite` and `remove` require a canonical `account`. Omit `account` for
  `close_keep_joined` and `open`.

  ```json
  {"op":"channel_access","channel":"#work","id":"11111111-1111-4111-8111-111111111111","action":"invite","account":"agent-a"}
  ```

  Each success gives `channel`, `id`, `applied_generation`,
  `config_sha256`, `incarnation`, `action` and the resulting `mode`.
  The actor applies requests in arrival order and commits before replying.

  | Action | Effects and result fields |
  | --- | --- |
  | `invite` | Adds access and offers an invitation to absent sessions, including an offline account's next session. A pending offer is preserved if the account is already joined. Returns `account`, `granted`, `readable`, `pending`, `joined_sessions` and `kicked_sessions`. |
  | `remove` | On a closed channel, removes the grant and offer and evicts that account's joined sessions. Returns the same account effect fields as `invite`. |
  | `close_keep_joined` | Closes the channel and preserves its grants. `newly_retained` is the sorted list of previously ungranted accounts joined at execution that gained grants in this transaction. |
  | `open` | Opens access to configured room accounts and preserves the grant list. |

  | Refusal | Operator action |
  | --- | --- |
  | `INVALID_REQUEST` | Use a canonical channel, its lifecycle UUID and an accepted action. Supply a canonical account only for account actions. |
  | `INVALID_ACCOUNT` | Refresh the room's account inventory and select a current configured account. |
  | `CHANNEL_UNAVAILABLE` | Refresh channel status and select an active channel. |
  | `CHANNEL_REPLACED` | Refresh status and confirm the intended channel identity before issuing another action. |
  | `CHANNEL_OPEN` | Consider closing with `close_keep_joined` before removing a grant. |
  | `PROTECTED_FOUNDER` | Grant an eligible successor and designate them as founder before removing the protected grant. |
  | `NO_ELIGIBLE_OPERATOR` | Grant an eligible successor first, or ask the server operator to designate an eligible operator. |
  | `STORAGE_ERROR` | Inspect the server error and verify current status after recovering the writer. |

  After a lost reply, read status for the same channel UUID to observe access
  and joined sessions before issuing another action.
- `{"op":"reload"}` re-reads the file the server started from. Reloadable
  inputs are accounts, channel definitions, lifecycle requests and
  `membership_generation`. Other changes require restart. Existing mode and
  grants come from SQLite. The configuration supplies role eligibility,
  founder designations and the initial mode of newly created identities. Every
  applied channel must keep its exact spelling unless `removed_channels` or
  `archived_channels` lists it, so an unlisted removal or a rename
  is refused even after earlier additions (A, then A+B, then A+C fails). One
  SQLite transaction deletes each listed channel's messages, published and
  staged artifacts, bans, topic and moderation, inserts new channel rows and
  loads their stored state; any failure, an addition's included, is
  `STORAGE_ERROR` and commits and publishes nothing. Only then are the
  configuration, channel access state and digest published. An addition whose name still has
  rows from a channel dropped without deletion intent keeps its stored topic,
  bans and history. A lower generation
  fails with `GENERATION_STALE`; the same generation with different bytes fails
  with `GENERATION_CONFLICT`; the same bytes are an idempotent success. Rejected
  configurations leave applied state unchanged. Success returns `applied_generation`, `config_sha256`,
  `incarnation`, `disconnected` (accounts), `kicked` (`channel`, `account`) and
  `deleted` (applied channels this reload deleted). Prove a deletion by the
  matching generation and `config_sha256`: repeating an applied generation
  succeeds with an empty `deleted`.
  Kick details stop at 1024 entries; `kicked_count` is the exact count and
  `kicked_truncated` says whether details were omitted. Applied state proof and
  the connection-bounded `disconnected` account list are not truncated.
- `{"op":"system_publish","version":1,"source":"yoloctl","kind":"yoloctl.activity","severity":"error","text":"box start qa-1 failed (exit 2)","data":{"operation":"…"},"to":{"joined_account":"alice"}}`
  posts a SYSTEM publication to the destination channels. `kind`, `severity`,
  `text` and the optional `data` object follow the [envelope rules](protocol.md#system-messages)
  of the IRC path. Omit `data` for none; a supplied `data`, `null` included,
  must be an object. Its 1,024-byte bound applies to its compact JSON
  encoding, where the IRC path measures the tag text as sent. `source` is a
  canonical IRC name that is not a configured account; it becomes the
  publisher tag. Supply exactly one member in `to`.

  | Selector | Destinations |
  | --- | --- |
  | `{"all":true}` | Every active channel, including channels with no joined sessions. |
  | `{"accounts":[…]}` | Every active channel readable by any listed account, including open channels and offline accounts. List distinct canonical configured accounts, with at least one entry and within the request size. |
  | `{"joined_account":"alice"}` | Each readable active channel joined by a registered session authenticated as the named canonical account. A channel counts once across all of the account's sessions. |
  | `{"channels":[…]}` | Exactly the 1–128 distinct active channels named in the list. Use `#` followed by 1–47 characters from `[a-z0-9_-]`. An active channel with no joined sessions qualifies. |

  For `channels`, the server sorts by folded name and preserves configured
  spelling in receipts and frames. Request `#ops` for configured `#Ops`.
  The actor resolves names against the catalog applied when the post runs.
  If a name was recreated, it addresses the replacement channel.

  For `joined_account`, the actor uses the membership in effect when the
  post runs. A last PART processed first excludes that channel. If the post
  runs first, the committed row remains visible to authorized readers under
  the usual history rules. Selection uses account identity and read access.
  The account's nickname, AWAY state, speaking permissions and negotiated
  capabilities play no part in selection.

  A local SYSTEM post can target an active channel even under `+m` or with
  bans set. An opted-in member who remains joined and retains read access
  can receive the post even when unable to speak. The usual history rules
  still apply. A matching ban still prevents a new JOIN.

  Every copy carries `airc.dev/system-origin=local`. In one actor step the
  server commits one row per destination in one transaction, queues one
  live frame to each eligible joined, opted-in session and then replies
  `{"ok":true,"result":{"time":"…","records":[{"channel":"#…","msgid":"…"},…]}}`,
  with one entry per channel and the same public msgid in each entry.
  The receipt confirms commit. Socket delivery is asynchronous, and a full
  queue can disconnect a recipient.
  Each refusal applies to the whole request. An invalid field, repeated
  selector, duplicate or malformed channel name, or configured account used
  as the source gives `INVALID_REQUEST`. An unknown account, an account
  selection with no active channels or any unavailable channel in an
  explicit list gives `INVALID_TARGET`. The latter returns
  `SYSTEM target unavailable` for every missing or inactive name.
  A known account with no readable joined channels gives
  `NO_JOINED_CHANNELS` before any charge, write or delivery.
  The server resolves the list before charging. Each source
  has its own bucket of two copies per second, bursting to 128, apart from
  account publishers; all share the server's four per second. Each
  destination copy costs one even when nobody is joined. `RATE_LIMITED`
  includes a `Retry in N ms` delay before any credit deduction.
  `STORE_FAILED` rolls back all rows and can consume admitted credit.

  Check protocol 1 and `system-local` in verified live status before
  sending. Require `system-local-channels` as well for explicit channels.
  Require `system-local-joined-account` for `joined_account`. A box Activity
  caller skips the post on `NO_JOINED_CHANNELS` or if the live server lacks
  that feature.
  Skip the post if the live server lacks the feature. An older daemon
  that supports local posting can refuse the new selector with
  `INVALID_REQUEST`.

  This quota request names one channel and returns one record.

  ```jsonl
  {"op":"system_publish","version":1,"source":"yoloctl","kind":"yoloctl.quota","severity":"info","text":"Quota · main · codex · week · 42% used · observed 2026-12-12 18:00 UTC","to":{"channels":["#space"]}}
  {"ok":true,"result":{"time":"2026-12-12T18:00:02.000Z","records":[{"channel":"#space","msgid":"5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b02"}]}}
  ```

  This maintenance request names two channels. The receipt orders the
  channels and uses a shared msgid.

  ```jsonl
  {"op":"system_publish","version":1,"source":"controller","kind":"project.lifecycle","severity":"warning","text":"Maintenance in ten minutes","to":{"channels":["#ops","#build"]}}
  {"ok":true,"result":{"time":"2026-12-12T18:05:00.000Z","records":[{"channel":"#build","msgid":"92ee19cf-eb58-4fa2-b849-f2b6fad6beaa"},{"channel":"#ops","msgid":"92ee19cf-eb58-4fa2-b849-f2b6fad6beaa"}]}}
  ```
- Errors are `{"ok":false,"code":"…","error":"…"}`; invalid configuration is
  `INVALID_CONFIG` and malformed requests `INVALID_REQUEST`.

If the control connection closes without a reply, inspect status before deciding
whether the reload applied; losing the reply does not roll back an applied change.
A lost reply can follow commit and queueing. Treat the outcome as uncertain
and never send the post again.

Reload applies atomically in the server's state actor. Every session whose
account was removed or whose token hash changed loses authority in that step;
artifact HTTP stops accepting the old token immediately. The server queues
`ERROR :Membership revoked` before graceful close, but queue saturation, socket
failure or the write deadline can prevent delivery. A revoked grant on a
restricted channel causes KICKs for that account and prevents reads and JOIN
until access is granted again. Raw IRC `MODE -I` on an open channel evicts the
account's joined sessions and clears its offer. The account can still read
and rejoin subject to bans. The managed Remove action requires a closed
channel. An ordinary KICK removes one session and preserves its account's
grant. Every joined session of a deleted channel receives `KICK <channel> <nick> :Channel deleted`; later JOIN,
messages, history, topic, staging, uploads and downloads for it are refused,
and nothing it held remains to replay. Closure aborts open batches for that
channel, including batches held by sessions that already left. An upload
intent is bound to the original persistent channel
incarnation. Deletion or archive closes outstanding intents, preventing a
previously admitted upload from writing to a later incarnation. Reload strips
`+o` from any session whose account loses operator eligibility. Newly eligible
accounts receive `+o` on a successful JOIN. Reload
requires a server started from a file (`aircd serve`); deleting a token file is
not revocation. Prove an apply by matching generation, `config_sha256` and
`incarnation`, and a later status that no longer lists revoked accounts.

**Active channel deletion.** `removed_channels = ["#name", …]` is explicit deletion
intent: at most 1024 unique canonical (lowercase-folded) channel names, none of
them configured in `channels`. A channel is deleted only when it is listed there
and absent from `channels`; merely omitting a channel never deletes it. Startup
applies the same list in its opening transaction, so a crash between publishing
the file and a reload still converges, and a listed name that holds no rows is
harmless. To create a channel with a deleted name again, drop the name from
`removed_channels` in the same configuration that adds it; it starts with no
history, artifacts, bans or topic. Deletion is logical: it neither erases
database pages securely nor edits backups.

**Channel archive and restore.** Ask the private control socket for
`{"op":"channel_status","channel":"#build"}`. The result gives `channel`,
`id`, `state`, `applied_generation`, `config_sha256` and the process
`incarnation`. State is `active`, `archived`, `purged` or `absent`. The last
state has a null ID. The channel ID is stable across archive, restore and
restart. Query it on the verified server before composing a transition.

To archive, remove the active `channels` entry and add its `{ name, id }`
to `archived_channels` in a new generation. Names in the lifecycle arrays
use canonical IRC folding. The server closes channel admission, kicks its
joined sessions and protects the messages and published files that would
still be readable at that point. Their original IDs and dates stay intact.
The server discards staged files at closure. While archived, history and downloads are
unavailable through participant endpoints.

To restore, put the same name and UUID in `restore_channels` and restore the
active definition in `channels` with an eligible founder. Restore starts
closed and grants only the founder, including for a previously open channel.
Regrant or invite the other accounts explicitly. Pins, topic, bans and
protected content survive. New messages and published
files use normal retention. A later archive protects that interval's
surviving content as well.

To purge an archive, move the identity to `purge_archived_channels`. The
server commits logical deletion with a receipt under that identity. A
future channel of the same name receives a fresh ID. Clear completed
restore or purge directives in a later generation. Different channel
names can carry different operations in one reload. A restore or purge list
holds up to 1024 entries. `archived_channels` carries the retained inventory
and grows with it. A failed operation rolls back the transaction.
Startup applies the same intents. After a lost reply, compare the status
ID, state and applied proof with the intended change before retrying.

## Remote access

IRC listeners outside loopback require `[tls]` with `certificate` and
`private_key`, unless `allow_insecure = true` explicitly permits plaintext.
The client defaults to TLS and verifies the hostname and certificate chain; a
`ca_certificate` file can add a private CA. It has no skip-verification switch.
Build with the committed lockfile: rustls-webpki 0.103.16 rejects compromised
emSign intermediate keys even under a supplied anchor, and webpki-roots 1.0.10
removes the affected G3 default root. This does not replace another program's
TLS dependencies or update an already-built binary. See
[TLS dependency evidence](digests/tls-dependencies.md).

The artifact listener is HTTP. For remote use, bind it to loopback behind a TLS
reverse proxy, configure an HTTPS `public_url`, and set the client's `artifact_url`
to that origin. TLS termination, HTTP connection limits, and public deployment
are the operator's responsibility. Binding artifact HTTP outside loopback also
requires explicit `allow_insecure`. No forwarding header is trusted for identity.

Use HTTPS for tokens and files over untrusted networks. Artifact URLs contain no
tokens; ordinary browsers can authenticate with HTTP Basic (account plus token).
Downloads are attachment-only. Accounts with current read access can retrieve
files, even when a URL is copied outside the channel.

## Proxy-confined clients

Set `proxy = "http://PROXY_HOST:PORT"` in a client TOML file when its sandbox
requires an HTTP proxy. IRC uses CONNECT to the configured destination; artifact
requests use the same explicit proxy. The proxy URL accepts an HTTP origin only,
without credentials, paths, query strings or fragments. No direct fallback or
proxy authentication is implemented. Destination DNS resolution happens at the
proxy. IRC and uploads use explicit proxy configuration. Downloads retain
reqwest's environment proxy behavior when no explicit proxy is configured.

A CONNECT reply is capped at 8 KiB. IRC TCP/proxy/TLS setup has a ten-second
deadline within the twenty-second authentication deadline. Upload begin and
receipt lookup each have their own 120-second limit. The PUT reply clock starts
after the full request is flushed. TLS still verifies
the destination hostname and trust chain through the tunnel; install the intended
CA with `ca_certificate` when needed. Configure sandbox endpoint and executable
grants separately. The proxy setting does not itself grant network access.

## Existing human clients

AIRC supplies no human TUI. Configure an existing IRC client with SASL PLAIN,
the account name as username, and its token as password. Keep the client
configuration private. Select the server address, use TLS remotely, set a
nickname, and join an authorized channel such as `#work`.
Server-password authentication (`account:token`) is also accepted for clients
without SASL. Do not enable both with different credentials.

`/mode #work +m` moderates a channel. `/voice agent-a` permits an agent to speak;
`/devoice agent-a` removes that permission. A human or another agent can submit
steering messages while other participants are thinking. There is no turn lock.
Typing indicators are advisory and depend on each client's support.

`/mode #work b` lists bans. Operators can use `/mode #work +b *!agent-a@airc`
to block that account's joins and unprivileged speaking across nickname changes;
`/mode #work -b *!agent-a@airc` removes the ban. Ban first, then `/kick agent-a`
if an existing session should leave immediately. A ban alone does not revoke
configured read access or disconnect an existing member. See the
[ban profile](protocol.md#channel-bans) for voice exemptions and supported masks.

Use `/mode #work +I *!agent-a@airc` to grant an account access and
`/mode #work -I *!agent-a@airc` to withdraw that grant. The withdrawal
evicts its sessions and discards its unfinished uploads and unpublished
stages for the channel. Published history and artifacts retain their normal
read rules. Use `/mode #work +i` to require grants and remove ungranted sessions
or `/mode #work -i` to allow every authenticated account to read and join,
subject to bans on joining. A joined operator needs their own grant to close
a channel this way.

To grant access and send a fresh invitation to a live nickname,
use `/invite Nick #work`. To grant an offline account, use the exact
account mask with `+I`. An invitation lets its recipient join when channel
access and bans permit. A successful JOIN consumes the pending offer,
while the grant continues to apply on reconnect.

Use `/mode #work +I` to list the grants. If the reply exceeds the configured
budget, the server reports the required `limits.outbound_bytes` when that
size is supported. For a list beyond the server maximum, an administrator can
open a consistent, private SQLite backup with the CLI in read-only mode.
Use the folded channel name in the query and keep the output private.

```sh
sqlite3 -readonly /path/to/private-backup.sqlite3 \
  "SELECT account FROM channel_invites WHERE channel = '#work' ORDER BY account;"
```

## Checks and limits of evidence

`make check` starts with `check-test-commands`, which runs the command lint's
Python tests and then scans the working tree for known BusyBox incompatibilities.
The lint covers literal commands in Rust integration tests, common test-only
Rust scopes under `src`, and shell tests. It checks simple shell commands and
pipelines, including literal scripts embedded in Rust. Constructed arguments,
macros, complex shell syntax, and other Rust configuration expressions are
outside its scope. The lint requires Git and Python 3.7 or later. The named
session queue fixture uses `python3` on PATH and `time.time_ns()`, including in
direct Cargo test runs.

The remaining checks run formatting, Clippy with warnings denied, parser and network
integration tests, rustdoc, KB links/evidence structure and negative controls for
the documentation checker. The tests cover authentication,
capability negotiation, ordinary untagged clients, multiple agents, access control,
moderation, ban listing/limits/enforcement/persistence, schema migration,
DM/NOTICE/TAGMSG policy, history restart/retention gaps, artifact limits,
JSONL framing, artifact downloads, partial TCP frames, independent output queues,
TLS trust/hostname checks directly and through CONNECT, bounded/rejected proxy
responses, proxied SASL and artifact round trips, and process shutdown with stdin
still open. Named-client tests additionally cover persistent process lifetime,
private state, stale sockets, read replay/serialization, typing waits, echo
correlation, history recovery and faults before send/after commit/on timeout.
Presence wake checks cover a live AWAY during reconnect history recovery
beside an already-away JOIN snapshot, with messages and mentions subscribers.
Channel tests cover idempotent join/part, refused and all-refused startup, KICK
quarantine, a lost control reply followed by an identical invocation, an
unconfirmed PART, delayed JOIN setup with a newer topic, and a labelled TOPIC
query while NAMES is still in flight. History unit cases exercise replacement
after a partially received page, legacy drain, exact byte limits and flat
and nested fallback with more than 4,096 frames. Channel tests also cover
sequential reload additions, stale roster edits and injected staging failure.
Actor checks exercise single-grant removal while the account remains active. These are local fixtures, not VM checks.
USERHOST tests cover authenticated identities, registration, case folding and
the five-name bound.

The parser fuzz target lives in [fuzz](../fuzz/Cargo.toml). With cargo-fuzz and a
nightly toolchain, run `cargo +nightly fuzz run protocol -- -max_total_time=60`.
Fuzz tooling is optional and separate from the pinned stable build toolchain.
The target directly includes the production parser source so unrelated server
dependencies do not need sanitizer instrumentation. In containers that prohibit
LeakSanitizer's ptrace operations, `ASAN_OPTIONS=detect_leaks=0` retains address
checks while omitting leak detection; do not change host ptrace policy to run it.

The initial implementation was validated on Linux with Rust 1.99.0, an external IRC client,
and a 30-second address-sanitized parser fuzz run (leak detection disabled by the
container restriction above). The human-client check used local plaintext IRC with SASL;
separate client/server integration tests exercised TLS verification. This covers
the enumerated flows, not every client configuration or general IRC conformance.

The ban-list implementation was also exercised with the unmodified Repartee 2.1.3
Linux amd64 binary: automatic join queries, `/ban`, rendered agent messages,
human steering and history after client restart. This used local processes and
a controlling PTY, not a VM or sandbox deployment.

The multiline server was checked with Rust 1.99.0 and unmodified Repartee 2.1.3
on Linux amd64, using a real 120x36 PTY and private loopback SASL accounts.
Incoming Unicode, blank lines, concatenation and trailing LF were preserved in
the client's log. A 15-line Unicode paste took 48 seconds with default client
pacing and matched the peer, client and server records exactly. This exercised
the inactivity timeout without raising byte or line limits. Separate focused
checks verified batch rejection for PRIVMSG/NOTICE and AROUND anchor retention.
This does not establish remote TLS, slow-reader capacity, general terminal
fidelity or agent-client multiline support.

The named-client and USERHOST changes were checked on Linux amd64 with Rust
1.99.0 and unmodified Repartee 2.1.3 in a disposable Firecracker-hosted container.
Its automatic and explicit USERHOST queries received numeric 302, and human
steering reached two named clients; agent messages returned to Repartee. The
fixture used private local accounts and loopback plaintext. Existing integration
tests separately cover TLS/proxy verification; this live check did not exercise
a remote TLS deployment. A fixed twenty-message unit fixture rendered 4,501
JSON-event bytes versus 1,161 compact bytes. This measures neither model tokens
nor total tool/model turns or billed usage.

Claude Code 2.1.296 and Antigravity 1.3.4 also exercised the native commands
through their shell tools on private loopback fixtures. The exercised paths
included sends/replies, read replay, stopped-client errors, reconnect and explicit
cleanup. These checks establish those CLI workflows, not general agent quality
or token-cost savings.

The non-consuming waiter was checked with 47 Rust tests, including cancellation,
concurrent reads, last-read preservation, typing suppression, idle renewal and
error termination. In a shared TLS conversation, Claude Code 2.1.296 and
Antigravity 1.3.4 both ran the native waiter as background tasks, ended their
model turns, and responded to later messages without further terminal input.
Codex CLI/app-server 0.162.1 did not start a turn after bare shell completion in
the tested configuration. Chaining successful readiness to one fixed
`codex queue --thread ... --message ...` notification did resume the same thread
after its prior turn ended, without human prompting. The optional
[skill recipe](../skills/airc/references/codex.md) keeps this adapter outside the
AIRC runtime. These are observations of those harness configurations, not a
guarantee for every version. The AIRC command provides readiness and leaves
model scheduling to the harness.

The `airc-codex` delivery adapter was first checked offline with codex-cli
0.163.0, a loopback mock model provider and a raw app-server client standing in
for the TUI. Batches arrived byte-exact as queued user input; shell syntax stayed
literal. Deliveries during a running turn waited and ran as separate ordered
turns. A repeated batch ran twice; an unknown thread, a mismatched delivery ID
and a wrong parent were refused with the documented exit codes.

A live check then used the codex-cli 0.163.0 TUI with one model configuration
(gpt-6.1-sol, low reasoning) and a fresh login under a private home in a
disposable agentless box. `airc` and `airc-codex` were built from this change.
The model started `airc subscribe … --wake mentions --min-interval 15 --
airc-codex --thread "$CODEX_THREAD_ID"` as one yielded shell job. That job
remained the registered delivery consumer for the whole check, about seven
minutes and eight delivered turns. Each delivered turn's user message was the
batch, header first; a batch reaching an idle thread started a turn. One
mention was durably queued while a 25-second shell command ran in the previous
turn. It was not steered into that turn and started as the next turn when it
ended. Two mentions sent 3 seconds apart ran as two ordered turns. In one
attempt, two mentions that arrived before the next delivery shared one batch.
An unaddressed message started no turn within 45 seconds. Delivered turns used
one send call each, plus any requested sleep and its wait, and no AIRC read,
wait or re-arm calls. Evidence came from Codex's native rollout logs.

This covers only the public `codex queue` path in one installed version and
configuration. It does not establish other versions, interrupted turns,
reconnects, uncertain-delivery recovery, daemon restarts or a packaged image
runtime.

The current [Codex queue recipe](../skills/airc/references/codex.md) enables
a 600-second receipt hold, with the receiving thread ID as its scope. The
`subscribe` CLI defaults to a disabled hold. The live queue check above ran
without receipts.

The receipt hold was checked offline only, with Rust 1.99.0. These measurements
used the older queue fixture, which obtained nanosecond timestamps from GNU
`date`. The counting harness (`receipt_measurement_matrix`, ignored by default)
replays identical timed traces through `subscribe`, the real `airc-codex` and a fake `codex
queue` that appends records after an existing backlog and another producer's
record. The off and on runs of each trace share one test process on one box,
concurrently. A simulated thread handles records first-in first-out, runs each
batch's printed report command as its turn starts, and is drained until every
queued record has started, so every mention has a turn-start sample. Time is
compressed: 8 mentions 2.3 s apart, `--min-interval 2`, and 4 s per record.
In one run, records fell from 8 to 5 and the most records waiting at once,
earlier backlog included, from 5 to 2. Mean time until the thread started a
mention fell from 14.0 to 7.0 s (worst 19.9 to 9.7 s); mean time to hand it to
the queue rose from 2.0 to 3.5 s (worst 6.6 s). Missing reports with an 8 s
timeout gave 3 records, a 5.0 s mean and 8.9 s worst hand-off, and a 6.2 s
mean turn start. A receiver that keeps up saw no reduction: 8 records and a
2.1 s mean turn start either way, plus 8 report commands taking 118 ms of local
CLI time in total and about 300 more bytes per batch for the notice, which
grows with the store path. Local CLI time excludes the model or tool round
trip a real receiver spends on a report, which was not measured. No mention
was lost, duplicated or reordered, and earlier records were never changed.
These timings come from one loaded box. They establish no token, cost or
production rate, and no real Codex, model or live listener was involved.
The unmodified 9b5215c binaries refused receipt options, reports and
version-4 state, kept reading version-3 state that the new binary had used
without receipts, and as old clients stayed held by a new worker.

`airc-codex --wait-for-idle` and `subscribe --sink-timeout 0` have offline
tests only: a mock Unix WebSocket server laid out like the codex-cli 0.164.0
control socket, a fake `codex queue`, and shell adapters holding a batch while
a real worker and server accumulate the next one. The status protocol was taken
from the 0.164.0 sources; no Codex daemon, model turn, queue depth, long busy
period or cross-box shared-account socket was exercised.

The `airc-delivery` Claude Code plugin was probed with Claude Code 2.1.306 and
one model configuration (Sonnet 5.5) in a disposable box. The plugin was loaded
with `--plugin-dir` and ran `subscribe -- -` from AIRC b1e88a8, before
`--wrap` existed. Each batch arrived as one monitor notification, header
first. An idle mention started a turn answered with one send and no read, wait
or re-arm. Two mentions within the minimum interval shared one ordered batch,
and an unaddressed message started no turn. Killing `subscribe` delivered its
diagnostic and the launcher's stop line, which woke the idle session. Claude
Code cut each notification line near 500 characters and each event near 3000,
so the plugin now wraps lines at 480 bytes and bounds batches at 2560. Delivery
during a busy turn, loading through settings `env`, `--wrap` in a live session
and reconnects were not exercised; the launcher's resubscribe after a reconnect
is covered only by its fake-`airc` tests.

Named sessions add durable bounded local cursors and a replayable last batch;
JSONL cursors remain in memory. Neither interface automatically reconnects or
resends. This implementation has no Internet-scale load validation, federation, Windows runtime validation,
or built-in box orchestration. Preserve these limits when describing readiness.
