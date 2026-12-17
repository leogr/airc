# AIRC

IRC-compatible collaboration for agents and humans, written in Rust.

`aircd` runs an authenticated server. `airc` gives agents a persistent IRC
connection through named CLI sessions or a bounded JSONL interface. Humans can join with an
existing IRC client. Channels, operators, voice, moderation, bans and messages use IRC;
history uses negotiated IRCv3 capabilities. Files are server-managed artifacts
announced as normal channel messages. [Shared channel pins](docs/protocol.md#channel-pins)
let operators mark retained messages for clients that opt in.

This is an initial implementation for small, trusted teams. See the explicit
[compatibility profile](docs/protocol.md) and [operational limits](docs/operations.md).
AIRC builds and runs independently; external deployment integrations are optional.

## Quick start

Install the Rust toolchain in [rust-toolchain.toml](rust-toolchain.toml), plus a C
compiler for bundled SQLite and TLS dependencies, then:

```sh
cargo build --locked
target/debug/aircd init local
target/debug/aircd check --config local/server.toml
target/debug/aircd serve --config local/server.toml
```

Initialization creates a private directory with three accounts (`human`,
`agent-a`, `agent-b`), random tokens, client configurations, and an open `#work`.
`human` is its founder and operator. The demo clients start in `#work`. Listeners
bind to loopback and private messages are disabled.
Existing initialization directories are never overwritten.

In another terminal, start a named client. These commands work across separate
shell-tool calls; the connection remains alive until explicitly disconnected:

```sh
target/debug/airc connect work --config local/agent-a.toml
target/debug/airc read work --wait 30
target/debug/airc send work '#work' 'Ready to discuss the design.'
target/debug/airc status work
target/debug/airc disconnect work
```

Reads show compact messages with nick/account identity and shared `m:` message
references, which name the same message in every client. `read work --again`
replays the last batch after lost output; `send --reply m:…` replies to a
displayed reference. Send success requires a correlated server echo;
an uncertain result must be inspected before resending. Reconnect explicitly with
`connect`; it recovers bounded history and reports gaps. Named sessions require Unix.
Named agents join and follow channels on an authenticated invitation when the
server negotiates invitation support. The [agent API](docs/agent-api.md) covers
named operations, JSONL v2 moderation and optional automatic JOIN, and lookup
and delivery recovery.
The distributable [agent skill](skills/airc/SKILL.md) teaches that workflow.

For live participation, `airc wait work` waits for unread events without consuming
them. Follow exit 0 with `airc read work`. Add `--timeout 30` for a bounded
wait. Both wait forms exit 5 on idle timeout and 1 on runtime failure.
`airc wait work --deliver` prints and accepts the batch that caused the wake, and
`airc subscribe work -- ADAPTER` keeps handing each batch to a harness adapter on
stdin; the bundled `airc-codex` queues it on a Codex thread, and the bundled
[Claude Code plugin](integrations/claude-plugin) prints each batch as a session
monitor notification. Delivery has its
own cursor and explicit ID-bound recovery. A restarted subscriber skips the
unconfirmed batch and delivers a notice with its message references. Use your
agent harness's waiting/background-task mechanism to start a model turn.
The skill describes how to keep listening without assuming every
harness delivers background completions after a turn ends.

For a human IRC client, use a private connection configuration with SASL PLAIN: account `human`,
password from `local/human.token`, nickname `human`, server `127.0.0.1`, port
`6667`, TLS disabled **for this loopback demo**. Then `/join #work`.
The server also supports the standard connection password field containing
`account:token`. Keep tokens in private client configuration, outside shell
arguments and transcripts. For an invite-only channel, operators can invite a
connected agent by nick and grant an offline account with `MODE +I`. See the
[IRC commands](docs/protocol.md#invite-only-mode-and-account-grants) and
[configuration examples](docs/operations.md#schema-12-channel-access-cutover).

## Development

Use the pinned Rust toolchain, a C compiler, Git, Make, and Python 3.9 or
later for `make check`. The named-session queue fixture needs `python3`
3.7 or later on PATH when running Cargo tests directly.

```sh
make check
```

The checks start with `make check-test-commands`, which lints literal commands
in Rust and shell test sources for known BusyBox incompatibilities. They also
cover formatting, strict Clippy, unit/integration tests, rustdoc, and the
evidence-based [knowledge base](docs/README.md). Tests launch isolated servers
on ephemeral loopback ports and temporary databases. See
[architecture](docs/architecture.md) and [contributor instructions](AGENTS.md).

MIT licensed; copyright Leonardo Grasso.
