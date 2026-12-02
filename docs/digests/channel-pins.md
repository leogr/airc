# Shared channel pins

Verification: `91b94c924aaeec53726626e8b6cb6d23c0932c92` and accompanying changes.

[FACT] The static `airc.dev/channel-pins` capability requires both `batch`
and `message-tags` in the resulting CAP set. Each request checks current
joined membership. ADD and REMOVE also check operator mode. Replies carry a
client-supplied label when valid. A changed pin is committed before ACK and
then broadcast to opted-in joined peers of that channel. Unchanged mutations
ACK at the current revision. [1](#source-1) [2](#source-2)

[FACT] Schema 5 adds per-channel pin order, time and authenticated actor alongside a
unique original message ID and channel. Foreign keys cascade deletes from
either parent. The original message holds the text and attachment metadata.
Upgrade and channel deletion are transactional. A temporary table records
one notification key per channel for cascades committed with message
publication or pruning. [3](#source-3) [4](#source-4)

[FACT] LIST uses a descending order key and a cursor tied to the channel
incarnation and the current revision. It reads at most one row beyond the
requested count and caps encoded output at the history page byte budget.
STATE checks each supplied ID within channel and age scope. LIST derives
a one-line snippet from the original, and history adds pin metadata to the
outgoing copy only when negotiated. The state actor orders reads and updates
with writes and advances revisions on mutation and prune invalidation.
[2](#source-2) [4](#source-4) [5](#source-5)

[FACT] JSONL v2 requests the capability when advertised with its dependencies
and reports the negotiated result at readiness. Queue admission returns a
request label. The event ring exposes typed pin replies, updates and
invalidations, and adds a pin snapshot field to eligible history messages.
Pin batches bind rows to their channel and batch ID. Named sessions and
JSONL v1 keep their existing negotiation. [6](#source-6) [7](#source-7)

[FACT] Tests exercise client isolation, current operator and member checks,
pagination, restart, schema-4 upgrade, retention and JSONL correlation.
A managed reload test deletes a populated channel, rejects a pin mutation
from the former member, and recreates the same name with an empty listing.
[8](#source-8) [9](#source-9)

## Sources

1. <a id="source-1"></a> [src/server/core.rs](../../src/server/core.rs#L958-L1041) — `cap`; tag filtering in `send_frames` at L642–670.
2. <a id="source-2"></a> [src/server/core/pins.rs](../../src/server/core/pins.rs#L44-L323) — `State::pins`, listing, state reads, mutation and invalidation.
3. <a id="source-3"></a> [src/store.rs](../../src/store.rs#L67-L149) — `open`, `change_channels`; `commit` at L239–294 and `prune` at L450–459.
4. <a id="source-4"></a> [src/store/pins.rs](../../src/store/pins.rs#L6-L216) — schema, notification keys, mutations, reads and `snippet`.
5. <a id="source-5"></a> [src/server/core.rs](../../src/server/core.rs#L2183-L2314) — `State::history` admission and snapshot.
6. <a id="source-6"></a> [src/client.rs](../../src/client.rs#L246-L329) — `open_connection` negotiation; `frontend_with` at L656–677, `Ring::message` at L742–768 and `pin_request` at L1233–1273.
7. <a id="source-7"></a> [src/pins.rs](../../src/pins.rs#L30-L138) — `Events` and `history_snapshot`.
8. <a id="source-8"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L2593-L2977) — pins wire, restart, v2 JSONL and schema-4 cases.
9. <a id="source-9"></a> [tests/managed.rs](../../tests/managed.rs#L1052-L1214) — managed channel deletion and recreation.
