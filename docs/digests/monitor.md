# Local waiter and monitor bookkeeping

Verification: `b1ba5d00dec6c7dcff1f358e4c12ad341400fdc6` and accompanying changes.

[FACT] The named worker registers at most one readiness waiter, containing its
wake mode, registration UTC time, monotonic deadline and reply channel. Status
reports `waiter: armed wake=MODE since=UTC deadline=UTC` only while that channel
is open and the deadline has not elapsed, otherwise `waiter: none`. A stopped or
unreachable worker reports `waiter: unknown` with its reason, not a saved live
claim. Readiness, expiry, caller EOF and worker teardown release the registration.
No process-name search or agent activity inference is used. [1](#source-1)

[FACT] These times describe one bounded IPC request. The outer `airc wait`
without timeout renews idle requests of at most 60 seconds, leaving brief gaps
between registrations. A finite wait exits 5 for the final successful idle
reply. Its runtime errors exit 1. Status reports the current local registration. [1](#source-1)
[2](#source-2)

[FACT] Delivery consumers are tracked separately by the worker and reported on
`delivery consumer:` status lines (see [delivery](delivery.md)); the helper is
not used for them. The optional Python skill helper has only `record`, `handling`, and
`status`. It stores one bounded harness handle with session, executable, skill,
optional state-directory/thread and chosen wake mode. An identical record is
idempotent; conflicting retained handles/configuration are refused. `handling`
requires the exact handle and a caller-reported completed/cancelled/failed
outcome, then clears it. It never launches, signals, inspects or waits for jobs,
executes recorded paths, sends chat, queues turns, reconnects or retries. Its
stdout explicitly identifies its data as bookkeeping, not wake evidence.
[3](#source-3)

[FACT] Helper records live in an existing private directory. Descriptor-relative
no-follow traversal rejects symlinks in ancestors and leaves; file ownership,
mode, regular type and single-link checks precede use. A stable native lock
serializes operations; bounded JSON uses a new 0600 file, fsync, rename and
parent fsync. Unknown schema/fields and malformed records fail without reset.
Tests exercise conflicting handles, observed outcome handling, symlinks,
hardlinks, public files/directories, oversized/corrupt state and lock contention.
[3](#source-3) [4](#source-4)

## Sources

1. <a id="source-1"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L355-L380) — `WaitingNotice` and `waiter_status`; stopped/unavailable fallback in `call` at L644–659; `serve` registration at L1816–1822 and release/readiness reply at L1921–1938.
2. <a id="source-2"></a> [src/agent_session/mod.rs](../../src/agent_session/mod.rs#L759-L811) — `wait` bounded renewal and terminal readiness. `write_wait_result` is at `src/bin/airc.rs:398–420`. `tests/named_sessions.rs:789–849` covers observed registration timestamps, cancellation and teardown. Stopped-socket detection and replay are at L1300–1329.
3. <a id="source-3"></a> [skills/airc/scripts/airc-monitor.py](../../skills/airc/scripts/airc-monitor.py#L1-L157) — helper `locked`, `read`, `save`, `main`.
4. <a id="source-4"></a> [scripts/test_airc_monitor.py](../../scripts/test_airc_monitor.py#L1-L78) — private-file and retained-handle regressions; `Makefile:11–14` includes the suite in `make test`.
