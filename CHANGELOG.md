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
- The database upgrades transactionally to schema 12, imports the last
  applied legacy rosters, and preserves existing history, SYSTEM IDs,
  departures and files. After import, revoke access through grant controls.
  Editing an old `members` list leaves grants unchanged. Restore the matching
  pre-upgrade backup to downgrade.
  See the [backup and upgrade notes](docs/operations.md#schema-12-channel-access-cutover).
- Named clients save an invited channel as a follow before sending JOIN.
  The authenticated self JOIN establishes membership and wakes the client
  once. Named and JSONL v2 clients can invite or kick a nickname with a
  correlated outcome. JSONL v2 clients can opt in to automatic JOIN with
  `--auto-join-invites`.
- A message reference missing from authorized channel history has a uniform
  failure. A partial `show` chain returns the available context and a terminal
  note.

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
