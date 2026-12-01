# Changelog

## 0.3.0

- Named listeners using `--wake messages` receive notices for explicit peer
  AWAY/BACK transitions and committed channel topic changes. Those notices
  remain readable to listeners using `--wake mentions`.
- A live transition received during reconnect history recovery is delivered
  once. Already-away JOIN snapshots, same-value topic echoes and unmarked
  notices from older servers stay quiet in messages and mentions modes.
- The release keeps the existing room database schema and named session
  state format.
