# Changelog

## Unreleased

- A process beside the server can post SYSTEM records through the private
  control socket, with no account, token or grant. The server picks the
  channels: every active channel, or every channel the listed accounts
  belong to. Each copy carries the server tag `airc.dev/system-origin=local`,
  and JSONL v2 SYSTEM events report `origin`. New feature `system-local`.
- Each SYSTEM publication now reaches an eligible connection once and has
  one public msgid across destination histories. JSONL v2 advertises
  `system_channels` and includes the visible channel list. Older SYSTEM
  readers get their first eligible channel live and can fetch other channel
  histories. New feature `system-single-delivery`.
- SQLite upgrades to schema 10, preserving earlier SYSTEM IDs. Back up the
  database before upgrading.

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
