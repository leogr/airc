# Shared channel pins

Verification: `e7f9b0965bdd9f4e0f27138f7e13c366cd8839f2` and accompanying changes.

[FACT] The static `airc.dev/channel-pins` capability requires both `batch`
and `message-tags` in the resulting CAP set. LIST, STATE, ADD and REMOVE require
joined membership. ADD and REMOVE also check operator mode. The negotiated
`airc.dev/channel-pin-reads` adds READ. Each page requires a configured account,
an active channel that is open or grants that account access, and a separate
ban check. READ uses the LIST batch and has no
membership effects. Replies carry a
client-supplied label when valid. A changed pin is committed before ACK and
then broadcast to opted-in joined peers of that channel. Unchanged mutations
ACK at the current revision. [1](#source-1) [2](#source-2)

[FACT] Schema 5 adds per-channel pin order, time and authenticated actor alongside a
unique original message ID and channel. Foreign keys cascade deletes from
either parent. The original message holds the text and attachment metadata.
Upgrade and channel deletion are transactional. A temporary table records
one notification key per channel for cascades committed with message
publication or pruning. [3](#source-3) [4](#source-4)

[FACT] LIST and READ use a descending order key and a cursor tied to the channel
incarnation and the current revision. It reads at most one row beyond the
requested count and caps encoded output at the history page byte budget.
STATE checks each supplied ID within channel and age scope. LIST derives
a one-line snippet from the original, and history adds pin metadata to the
outgoing copy only when negotiated. The state actor orders reads and updates
with writes and advances revisions on mutation and prune invalidation.
[2](#source-2) [4](#source-4) [5](#source-5)

[FACT] JSONL v2 requests the capabilities when advertised with their dependencies
and reports the negotiated results at readiness. `pins_read` requires
`ready.channel_pin_reads`. Queue admission returns a
request label. The event ring exposes typed pin replies, updates and
invalidations, and adds a pin snapshot field to eligible history messages.
Pin batches bind rows to their channel and batch ID. Named sessions and
JSONL v1 keep their existing negotiation. [6](#source-6) [7](#source-7)

[FACT] Tests exercise client isolation, current operator and member checks,
pagination, restart, schema-4 upgrade, retention and JSONL correlation.
The READ cases check an unjoined channel, a denied channel with a bogus cursor,
a ban between pages, and another read on the same connection.
A managed reload test deletes a populated channel, rejects a pin mutation
from the former member, and recreates the same name with an empty listing.
[8](#source-8) [9](#source-9)

## Sources

1. <a id="source-1"></a> [src/server/core.rs](../../src/server/core.rs#L1231-L1321) — `cap`. `send_frames` filters tags at L840–873.
2. <a id="source-2"></a> [src/server/core/pins.rs](../../src/server/core/pins.rs#L44-L345) — `State::pins`, listing, state reads, mutation and invalidation. READ at L88–97 uses `may_read` in `src/server/core.rs:1458–1464` and `ChannelAccess::permits` in `src/store/channel_access.rs:77–80`.
3. <a id="source-3"></a> [src/store.rs](../../src/store.rs#L178-L265) — `open` and `change_channels`. `commit` is at L660–759 and `prune` at L988–1003.
4. <a id="source-4"></a> [src/store/pins.rs](../../src/store/pins.rs#L6-L216) — schema, notification keys, mutations, reads and `snippet`.
5. <a id="source-5"></a> [src/server/core.rs](../../src/server/core.rs#L2662-L2792) — `State::history` admission and pin snapshot.
6. <a id="source-6"></a> [src/client.rs](../../src/client.rs#L219-L661) — `connect_options` negotiation; `frontend_with_system` at L931, `Ring::message` at L1166 and `pin_request` at L2055.
7. <a id="source-7"></a> [src/pins.rs](../../src/pins.rs#L35-L143) — `Events` and `history_snapshot`.
8. <a id="source-8"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L4624-L5137) — pins wire, restart, v2 JSONL and schema-4 cases.
9. <a id="source-9"></a> [tests/managed.rs](../../tests/managed.rs#L1213-L1387) — managed channel deletion and recreation.
