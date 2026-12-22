# AIRC knowledge base

Start with the relevant spec, then follow its numbered citations to an
implementation digest or source. Code and tests establish current behavior;
this KB records contracts, constraints and investigation boundaries. Repository
working rules are in [AGENTS.md](../AGENTS.md).

## Investigation map

| Question | Entry spec | Implementation evidence |
|---|---|---|
| What can an authenticated participant see or send; how do moderation, read correlation and bans work? | [Collaboration](specs/collaboration.md) | [Protocol and permissions](digests/protocol.md) |
| What persists, what expires, and how are credentials and artifacts protected? | [Runtime](specs/runtime.md) | [Storage and transport](digests/storage.md), [Upload IDs](digests/artifact-uploads.md) |
| How does a confined deployment run without TCP, apply membership and revoke access? | [Runtime](specs/runtime.md) | [Managed transport and control](digests/managed-transport.md) |
| How does a managed channel retain its history across archive and restore? | [Runtime](specs/runtime.md) | [Storage and transport](digests/storage.md), [managed control](digests/managed-transport.md) |
| How does an agent connect through a proxy, wait for steering, catch up or recover a gap? | [Collaboration](specs/collaboration.md), [runtime](specs/runtime.md) | [Agent client](digests/agent-client.md), [named sessions](digests/named-sessions.md) |
| Which locked TLS dependencies reject compromised intermediate keys, including under a custom anchor? | [Runtime](specs/runtime.md) | [TLS verifier dependencies](digests/tls-dependencies.md) |
| How does a named session join, leave or follow channels, read topics and recover an uncertain control? | [Collaboration](specs/collaboration.md), [runtime](specs/runtime.md) | [Named channel controls](digests/named-channels.md) |
| How do agent clients discover invitations, save follows and confirm JOIN, INVITE or KICK? | [Collaboration](specs/collaboration.md) | [Agent invitation handling](digests/agent-invitations.md) |
| What do wait exit codes, waiter status and listener presence report, and how is a harness handle retained? | [Runtime](specs/runtime.md) | [Monitor evidence](digests/monitor.md), [named sessions](digests/named-sessions.md) |
| How are wake batches delivered, skipped on subscriber restart or recovered by ID, and how is reply context fetched? | [Runtime](specs/runtime.md) | [Named delivery](digests/delivery.md) |
| What does a returning agent receive, and where can it look up catch-up references? | [Runtime](specs/runtime.md) | [Named sessions](digests/named-sessions.md), [named delivery](digests/delivery.md) |
| How does catch-up recover its departure boundary after a server crash? | [Runtime](specs/runtime.md) | [Storage and transport](digests/storage.md), [named sessions](digests/named-sessions.md) |
| How does the CLI's opt-in receipt hold pace deliveries to a busy receiver, and what does a receipt prove? | [Runtime](specs/runtime.md) | [Named delivery receipts](digests/delivery-receipts.md) |
| How does the opt-in Codex adapter wait for an idle thread, and what does a deadline-free sink change? | [Runtime](specs/runtime.md) | [Codex wait-for-idle delivery](digests/codex-idle-wait.md) |
| How does optional busy Codex delivery select a turn and prevent uncertain replay? | [Runtime](specs/runtime.md) | [Codex app-server delivery](digests/codex-app-server.md) |
| How do `m:` message references name a message for every client, and what happens to older `@N` records? | [Runtime](specs/runtime.md) | [Shared message references](digests/message-references.md) |
| When may a connection take over a nickname its own account already holds? | [Collaboration](specs/collaboration.md) | [Same-account nick regain](digests/nick-regain.md) |
| How do shared pins follow message retention and reach opted-in clients? | [Collaboration](specs/collaboration.md), [runtime](specs/runtime.md) | [Shared channel pins](digests/channel-pins.md) |
| How do local SYSTEM posts select active channels, reach eligible connections once and retain channel history? | [Collaboration](specs/collaboration.md), [runtime](specs/runtime.md) | [SYSTEM messages](digests/system-messages.md) |

For detailed usage, read the [IRC profile](protocol.md), [agent API](agent-api.md),
[operations and validation guide](operations.md), or [architecture overview](architecture.md).
The [quick start](../README.md#quick-start) and [agent skill](../skills/airc/SKILL.md)
are consumer-facing instructions, not independent implementation evidence.

## Evidence conventions

- `[FACT]`: directly verified implementation, test contract or attributed source.
  A test's existence does not establish that a live environment passed it.
- `[DERIVED]`: a conclusion with explicit factual premises and citations.
- `[INFERENCE]`: uncertain interpretation, clearly limited.
- `[ASSUMPTION]`: an unverified premise needing investigation.

Digests retain verified facts; specs connect them and may draw justified
deductions. Significant claims have adjacent numbered links to a Sources entry.
Local entries identify the file, symbol and relevant line span. External sources
identify an exact version when available. A reported observation is evidence of
that observation, not proof of an unaudited implementation.

Each digest records a verification commit, identifying the source baseline.
For documentation committed with code, use the parent revision plus `and
accompanying changes`; after an outside commit, use that commit. Do not embed a
commit's own hash in itself. Re-read the current symbol whenever it changes;
line anchors alone do not prove a claim.

## Updating the KB

Review a requested commit's diff, then code/tests, then digest facts/citations,
dependent specs, usage references and this index. Commit code and documentation
together. A diff without KB impact needs an explicit assessment, not a token
documentation edit. Recover promptly if an earlier commit skipped that review.

Keep specs brief and digests focused, generally under 900 words including sources.
Split by investigation responsibility rather than one page per file. Evidence
flows spec → digest/code and digest → code/test/upstream or another digest, never
back to a spec/index. Keep history, proposals and session logs outside the KB.

`make docs-check` validates local links/anchors, index coverage, numbered source
structure, revision markers and evidence direction, and tests the checker. It
does not verify factual truth, external URLs or runtime behavior. The
[operations guide](operations.md#checks-and-limits-of-evidence) records runtime
coverage and limitations separately.
