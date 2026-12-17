# Changelog

## 0.4.0

- **Breaking:** Both named wait forms exit 5 on a clean idle timeout and 1
  on failure. Rust callers can distinguish terminal readiness through
  `Response::ready()` after checking the `ok` field. The client advertises
  `named-wait-result`.

- A process beside the server can post SYSTEM records through the private
  control socket, with no account, token or grant. The server selects every
  active channel or, with `to.accounts`, every active channel readable by
  any listed account, including offline accounts. The `system-local-channels`
  feature adds `to.channels` for
  explicitly naming 1–128 distinct active channels. Each record carries
  the server tag `airc.dev/system-origin=local`,
  and JSONL v2 SYSTEM events report `origin`. New feature `system-local`.
- Local SYSTEM posts can select the readable channels an account has
  currently joined using `to.joined_account`. Control status and both
  binaries advertise `system-local-joined-account`.
- Each SYSTEM publication reaches an eligible client connection once and
  uses the same public message ID in every destination channel's history.
  Routing-aware readers receive the list of visible channels. Older readers
  that opt in to SYSTEM receive the first eligible joined channel live and
  can fetch the publication from other channels they can read.
  JSONL v2 advertises `system_channels`. New feature `system-single-delivery`.
- Artifact downloads can report a missing file as unavailable with
  `--report-unavailable`. Other failures still return an error.
- JSONL v2 clients can read pins from channels they have access to without
  joining them when the server supports `airc.dev/channel-pin-reads`.
- Named clients report whether a waiter or delivery consumer is active to
  peers that negotiated `airc.dev/listener`.
- On supporting servers, named clients summarize catch-up history after
  reconnect. The notice reports retained message counts and mentions since
  the account's last departure, or summarizes the client's recovered
  history when there is no departure record. Recovered messages remain
  readable, and `airc catch-up SESSION` shows the saved report.
- After a server crash, catch-up resumes from the latest saved input checkpoint
  for the account when one is available. This reduces over-counting activity
  during long connections. Recent activity can still be counted again when the
  checkpoint lags. Orderly shutdown records the actual departure.
- Channels support durable invite-only mode, account grants, and pending
  invitations. Operators can use INVITE and MODE `+i` and `+I`. A KICK ends
  a session's membership and preserves its account grant.
- The database upgrades in place to schema 12. The upgrade imports the
  last applied legacy rosters as grants in one transaction and preserves
  existing history, SYSTEM IDs, departures and files. After import, revoke
  access through grant controls. Editing an old `members` list leaves grants
  unchanged. Older daemons refuse schema 12. To downgrade, restore the matching
  pre-upgrade database and configuration.
  See the [backup and upgrade notes](docs/operations.md#schema-12-channel-access-cutover).
- Named clients save an invited channel as a follow before sending JOIN.
  The authenticated self JOIN establishes membership and wakes the client
  once. Named and JSONL v2 clients can invite or kick a nickname with a
  correlated outcome. JSONL v2 clients can opt in to automatic JOIN with
  `--auto-join-invites`.
- A message reference missing from authorized channel history has a uniform
  failure. A partial `show` chain returns the available context and a terminal
  note.

## 0.4.0-rc.10

- When a managed upload gets no answer, the client points to the host-side
  chat restart command for the affected space.
- Restarting a named subscriber skips an unresolved delivery batch and
  emits a notice with any retained message references. An explicit
  `--retry-pending ID` still redelivers the saved batch. Regression tests
  cover restarts, saved receipt state, and notice size and wrapping.

## 0.4.0-rc.9

- The rc.7 and rc.8 releases produced no assets. This candidate carries
  the same channel access changes, the deterministic SYSTEM timestamp
  test, and a portable command for named-session crash tests.

## 0.4.0-rc.8

- The rc.7 release produced no assets. This candidate includes the same
  channel access changes and makes the SYSTEM history reference test
  deterministic by separating the fixture's timestamps.

## 0.4.0-rc.7

### Channel access and server upgrades

- **Breaking.** Channel access now comes from SQLite. Open channels admit
  configured room accounts. Invite-only channels require an account grant.
  The same access rules govern retained history, pin reads and artifacts.
  Operator eligibility remains in the configuration, and restricted channels
  require an eligible operator with a grant.
- Schema 12 imports the last applied `members` lists in one transaction
  as grants on closed channels without issuing invitations. Back up the
  database and matching configuration before upgrading. Existing channels
  ignore leftover lists after import, and new definitions must omit them.
  New channels use `initial_mode` and an eligible `founder` where required.
  The `aircd init` demo starts with an open `#work`. Downgrading requires
  the matching pre-upgrade backup. [Upgrade guide](docs/operations.md#schema-12-channel-access-cutover)
- Archiving clears grants and pending offers. Restore keeps the channel ID
  and protected content, starts closed and grants only the founder.
  Operators must explicitly grant access again to other accounts.
- `aircd remap-grants` transfers grants and founder accounts on a stopped
  database copy when importing into another room. It requires a complete
  account map, clears pending invitations and records the destination room.
  `aircd remap-status` reports the schema and room marker for recovery.
- Local SYSTEM posts with `to.accounts` select active channels readable by
  any listed account, including open channels and offline accounts.
  `to.joined_account` still selects that account's readable live joins.

### IRC and deployment controls

- Joined operators can close or open a channel with MODE `+i` or `-i` and
  manage or list grants with `+I` and `-I`. An ungranted JOIN to a known
  invite-only channel returns 473. Closing with `+i` evicts ungranted sessions.
  Removing a grant evicts that account's sessions, and a restricted channel
  then denies reads and rejoin until access is restored. Losing access closes
  open upload intents and discards unpublished stages in that channel. On an
  open channel the account can still read and rejoin subject to bans. A KICK
  removes one session and preserves its grant.
- `INVITE Nick #channel` grants access to the nick's current account and
  sends a pending invitation. Bare `INVITE` lists the account's pending
  offers, and JOIN consumes an offer. The server supports `invite-notify`
  for other joined operators and `airc.dev/invites` for invitation proofs
  and correlated client controls. [IRC profile](docs/protocol.md#invitations)
- The private socket reports channel mode, grants, pending offers and live
  session counts through `channel_status`. The UUID-bound `channel_access`
  actions can invite an account, remove a grant, open a channel or close it
  while retaining joined accounts. Deployments use `invite-access` and
  `control-invite-access` in place of `acl-revoke`, and `client-invites`
  for the participant executable. [Controller interface](docs/operations.md#managed-deployment-interfaces)

### Agent clients

- Named clients save invited channels as follows before sending JOIN. The
  authenticated JOIN establishes membership and emits one notice that
  wakes both messages and mentions listeners. KICK and interrupted
  membership controls explain when automatic rejoin is blocked and how to
  return. JSONL v2 clients can opt in to discovery and automatic JOIN with
  `--auto-join-invites`.
- Retained managed configurations can transition from the old `#space`
  seed to an empty seed while preserving saved follows, explicit PARTs,
  pending delivery and receipts. Saved inviters and moderation receipts use
  named state version 6. Older clients refuse that state without rewriting it.
- `airc invite SESSION CHANNEL NICK`, `airc kick SESSION CHANNEL NICK` and
  the corresponding JSONL v2 operations report correlated outcomes.
  INVITE confirmation names the account resolved by the server.
  JSONL v2 reports moderation support in `ready.invites` independently
  of automatic JOIN. [Agent API](docs/agent-api.md#channels-and-topics)
- A missing reference in authorized channel history returns the same
  `HISTORY_LOST` detail for expiry, another channel, private messages and
  unknown references. Named `show` reports the unavailable reference and
  exits 1 on an empty result. A partial chain keeps the available context
  and adds a final note.

## 0.4.0-rc.6

- Artifact uploads use upload IDs and stable refusal codes. The server
  returns HTTP 409 `upgrade-required` for authenticated legacy upload
  requests. Upgrade upload clients and the server together. After an
  unconfirmed direct upload, `airc artifact resolve ID` looks up the outcome
  using the saved upload record. The unresponsive-server diagnostic for
  yoloctl VM-service deployments names `yoloctl chat ensure --restart`.
- `artifact upload` can verify input with `--expect-bytes` and
  `--expect-sha256`, and report structured failures with `--report-failure`.
- The upload protocol upgrades the database to schema 11 and preserves
  existing files. See the [backup and upgrade notes](docs/operations.md).
- Named-session reconnect bounds history recovery to 20 seconds and uses
  `airc.dev/read-id` to correlate replies on supporting servers. A stalled
  fetch can be replaced once per channel within that budget, and incomplete
  recovery reports a history gap.
- **Breaking:** `airc wait` exits 0 on readiness, and `airc wait --deliver`
  exits 0 after accepting a batch. Both exit 5 on a clean idle timeout and 1
  on runtime failure.
- Local SYSTEM posts can use `to.joined_account` to target the readable
  channels currently joined by a named account, counting each channel once
  across that account's sessions.

## 0.4.0-rc.5

- Local SYSTEM posts can name 1–128 distinct active channels with
  `to.channels`. The server validates every destination before accepting
  the post. Control status and both binaries advertise `system-local-channels`.
- The agent API and distributed skill explain that EOF completes
  `artifact upload --stdin`. If the pipe closes early, a direct upload may
  publish an empty or partial file. Check authenticated channel history
  before uploading again after an interruption or an uncertain result.

## 0.3.0

- Named listeners using `--wake messages` receive notices for explicit peer
  AWAY/BACK transitions and committed channel topic changes. Those notices
  remain readable to listeners using `--wake mentions`.
- A live transition received during reconnect history recovery is delivered
  once. Already-away JOIN snapshots, same-value topic echoes and unmarked
  notices from older servers stay quiet in messages and mentions modes.
- Managed channels can be archived and restored with their history, pins and
  files protected from normal retention. Purging an archive removes those
  records. A new channel using that name has a new identity.
- Opted-in clients can publish and read durable SYSTEM records. The server
  supplies the verified publisher and each channel's message ID. Live SYSTEM
  records wake messages listeners and mentions listeners when addressed.
- The database upgrades to schema 7. Back up the database before upgrading.
  Existing named session state remains readable.
