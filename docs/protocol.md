# IRC compatibility profile

AIRC implements a single-server, authenticated, UTF-8 IRC profile. It uses
[modern IRC framing](https://modern.ircdocs.horse/),
[CAP](https://ircv3.net/specs/extensions/capability-negotiation),
[SASL PLAIN](https://ircv3.net/specs/extensions/sasl-3.1),
[message tags](https://ircv3.net/specs/extensions/message-tags), and
[draft/chathistory](https://ircv3.net/specs/extensions/chathistory).
The history extension remains a draft; the advertised name includes `draft/`.
These sources define wire syntax; the restrictions below define AIRC's profile.

A server listens on TCP, optionally TLS, or for confined deployments on Unix
sockets only; see [managed deployment interfaces](operations.md#managed-deployment-interfaces).
The IRC profile below is identical on both.

## Registration and identity

Clients register with NICK and USER after authenticating through SASL PLAIN or
PASS `account:token`. CAP negotiation suspends registration until CAP END. Tokens
are random 256-bit credentials, stored by the server as SHA-256 hashes; these
are not human passwords. Failed authentication is bounded to three attempts per
connection. Registration expires after 30 seconds. Accounts survive reconnects;
nicknames do not confer permissions. Names use RFC1459 case folding, nicknames
are limited to 24 ASCII bytes, channels to 48 ASCII bytes.

An active open channel admits every authenticated room account. An invite-only
channel admits accounts with durable grants. JOIN requires an active configured
channel and applies its ban list. After joining, an authorized session can read
retained history from before its JOIN. LIST and history TARGETS expose channels
readable by the authenticated account.

## Commands and capabilities

Supported commands: CAP, AUTHENTICATE, PASS, NICK, USER, PING, PONG, QUIT, JOIN,
PART, PRIVMSG, NOTICE, TAGMSG, NAMES, MODE, TOPIC, INVITE, KICK, WHO, WHOIS,
USERHOST, LIST, MOTD, CHATHISTORY, AWAY, LISTENER, REGAIN, PINS, CATCHUP,
BATCH and SYSTEM.

`USERHOST` accepts up to five separate nickname parameters (RFC1459 folding),
omits unknown/unregistered users, and returns numeric 302 even for no matches.
Entries use `Nick=+account@airc` when not away and `Nick=-account@airc` when
explicitly away, consistent with AIRC's authenticated nickmask. Channel operators do not gain
the IRC-operator `*`. A missing parameter returns 461; registration is required.
See the [USERHOST wire definition](https://modern.ircdocs.horse/#userhost-message).

Capabilities: `sasl=PLAIN` (CAP 302), `message-tags`, `server-time`, `account-tag`,
`echo-message`, `batch`, `draft/chathistory`, `cap-notify`, `away-notify`,
`invite-notify`, `airc.dev/invites`, `draft/multiline=max-bytes=65536,max-lines=1024`
(values from configuration, CAP 302 only), `airc.dev/nick-regain`,
`airc.dev/channel-pins`, `airc.dev/channel-pin-reads`, `airc.dev/system-messages`,
`airc.dev/system-channels`, `airc.dev/listener`, `airc.dev/catch-up` and
`airc.dev/read-id`. Capabilities are static;
REQ is atomic, and CAP 302 implicitly enables cap-notify. Tags are filtered per
recipient's negotiated capabilities. The server replaces client-provided account,
time and msgid tags; only `+` client-only tags are relayed. `+typing` is advisory;
`+reply` can reference a message ID. Neither grants a speaking lock or authority.

A nickname another connection holds is refused with 433. One exception
compares authenticated accounts, never nickname text: a connection that
negotiated `airc.dev/nick-regain` and authenticated (SASL or PASS) but has not
registered gets `FAIL NICK NICK_HELD <nick> :…` when the holder is its own
account. It may then send `REGAIN <nick>`. That command closes the holder with
`ERROR :Session taken over`, shows its peers `QUIT :Session taken over` and
takes the name. Another account's holder still gets 433. Without the capability
and authentication, or after registration, REGAIN fails with
`FAIL REGAIN INVALID_STATE`. Clients without the capability see ordinary IRC
behavior.

Artifact upload announcements add four server-owned tags for `message-tags`
recipients: `airc-artifact` (UUID), `airc-artifact-name` (1–100 filename ASCII
bytes), `airc-artifact-bytes` (decimal byte count) and `airc-artifact-sha256`
(64 lowercase hexadecimal characters). The complete Message, including these
tags, commits atomically with the artifact and survives retained history/restart.
Ordinary PRIVMSG/NOTICE/TAGMSG and multiline openers strip inbound non-`+` tags;
multiline data frames reject extra tags. Client-only lookalikes remain advisory.
The announcement body stays readable for clients without tags. Neither body text
nor a filename proves that the artifact is an image, and clients never need to
follow its displayed URL. Older stored announcements have no reserved metadata.

A message can instead publish several staged artifacts itself (feature
`message-attachments`). Its client-only `+airc-attach=UUID@OFFSET,…` tag lists
1–8 unique staged IDs; the k-th offset is the byte position of the marker
`[Image #k]` in the logical (reassembled multiline) text, in order without
overlap. Only a channel PRIVMSG publishes: the server strips the tag, checks
that every ID is a live staging of this account in this folded channel and that
the sender may still speak and read there, then stores the message, moves the
artifacts out of staging and sets the reserved `airc-artifacts` tag
(`UUID/BYTES/SHA256/OFFSET/NAME,…`, marker order) in one transaction before any
delivery. The encoded tag section, with room for a later `batch` reference, must
fit `MAX_TAGS`. Any failure stores nothing and is a definite
`FAIL PRIVMSG ATTACHMENTS <target>` (or `FAIL BATCH ATTACHMENTS`) with reason
`attachments: invalid`, `unavailable` (artifacts disabled or read access lost),
`unknown k=K`, `consumed k=K msgid=M` (only to the owner of an already
published ID, including an ordinary announced upload, whose msgid is its
announcement), `too-long`, `store` or `channel-only`. A NOTICE or TAGMSG drops
the tag. Only the listed spans are attachments; a typed
look-alike marker is text. Clients without the feature or `message-tags` see
the text with its markers and no attachment metadata or download URL.

Messages use CRLF (LF input is tolerated), at most 15 parameters, and at most
512 bytes including CRLF excluding tags. Tags have a separate 4096-byte budget;
relayed client metadata has a smaller 2048-byte budget to reserve server tags.
Client prefixes are rejected. A message that fits before adding the sender
prefix can still exceed the relay limit and receive numeric 417.

### Explicit availability

`AWAY :reason` marks only this live connection away; `AWAY` or `AWAY :` clears
it. The server acknowledges with 306 or 305 respectively, including unchanged
requests. Reasons are truncated at a UTF-8 boundary to `AWAYLEN=200` bytes.
Disconnect discards this state; reconnect does not restore an account-level claim.
No task, role, activity or listener state is inferred.

[IRCv3 away-notify](https://ircv3.net/specs/extensions/away-notify) subscribers
sharing a channel receive prefixed `AWAY :reason` changes and parameterless
`AWAY` clears, once per peer, excluding the sender. A joining away user is also
announced to capable peers in that channel. Non-subscribers and unrelated users
receive no such notifications. Duplicate settings produce no notification.

For clients with `message-tags`, AIRC adds the server-owned
`airc.dev/state-change` tag to live AWAY transitions and committed TOPIC
changes. An already-away JOIN notification retains the ordinary AWAY shape
without this marker. A same-value TOPIC still echoes to confirm the command.
The tag does not grant authority or change which clients receive either command.

Use `WHO #channel` after joining to initialize roster availability: joined
members receive 352 rows with `H` (not away) or `G` (away), followed by any channel
role prefix, and 315 ends the query. Existing channel visibility checks apply.
`WHOIS nick` includes 301 with an away reason when set. WHOIS and USERHOST retain
server-wide registered-user discovery, independent of shared channels. Away
reasons are explicit published metadata, not private task state. A permitted direct
PRIVMSG to an away user also returns 301 without preventing delivery; NOTICE
stays silent. These ephemeral facts are absent from message history. See the
[AWAY wire definition](https://modern.ircdocs.horse/#away-message).

### Listener presence

`airc.dev/listener` is an opt-in capability. A registered connection that
negotiated it may send `LISTENER on` or `LISTENER off`. Other requests receive
`FAIL LISTENER CAP_REQUIRED` or `FAIL LISTENER INVALID_PARAMS` with an
explanation. The flag starts off for each connection and ends at disconnect.
The server sends prefixed `LISTENER on|off` changes once per eligible peer in
a shared channel. At JOIN, capable peers receive the joiner's on flag, and a
capable joiner receives the on flags of the other members. The server omits off
flags from JOIN snapshots. This is connection state and does not enter history,
carry a state-change tag, or grant authority.

### Multiline messages

[draft/multiline](https://ircv3.net/specs/extensions/multiline) carries one
logical PRIVMSG or NOTICE across ordinary bounded lines; it never enlarges a wire
line. A client that negotiated `batch` and `draft/multiline` sends
`BATCH +ref draft/multiline TARGET`, lines tagged `batch=ref` (optionally
`draft/multiline-concat`), then `BATCH -ref`. Client-only tags such as `+reply`
belong on the opening BATCH. References use 1–64 ASCII letters, digits or hyphens.

The server assembles and validates the whole batch before any permission check,
storage or relay. Lines must share one command and the batch target; each must fit
after the relay prefix. Combined text, counting one byte per joining newline, is
limited by `max-bytes`; every line counts toward `max-lines`. Concatenated blank
lines and all-blank batches are invalid. Any command other than PING/PONG while a
batch is open, an overlapping or nested batch, or 30 seconds without a new line
rejects it (inactivity, so paced human clients can send long batches). Errors use `FAIL BATCH` with `MULTILINE_MAX_BYTES`,
`MULTILINE_MAX_LINES`, `MULTILINE_INVALID_TARGET`, `MULTILINE_INVALID`,
`INVALID_REFTAG`, `UNKNOWN_TYPE` or `TIMEOUT`; remaining lines of a rejected batch
are ignored. Nothing from a rejected batch is stored or delivered.

On close, membership, moderation, bans, the private-message policy and the
client-tag budget are checked as for one message. A rejection at close is
reported as `FAIL BATCH MULTILINE_INVALID` with the reason, also for NOTICE
batches, instead of an ordinary numeric. The result is persisted once with one msgid. Capable
recipients, including an echo-message sender, receive one server batch whose
opening BATCH carries msgid, time, account and client tags. Other recipients
receive its non-blank lines as ordinary messages; only the first carries the msgid
and client tags. A single unconcatenated line is relayed as an ordinary message.
Live relay keeps the sender's line composition. History stores the combined text
and re-splits it into relay-sized lines, nested inside the `chathistory` batch
for capable clients. Input pacing still admits 100 lines per second, so a full
1024-line batch takes about ten seconds to arrive.

Channels always enforce `+n` (members only) and `+t` (operator-only topics).
Operators can toggle `+m`, manage `+b`, edit topics and KICK. They can grant
or remove voice with `+v` and `-v`. Granting `+o` requires an account eligible
under the channel's operator policy. For an ineligible target, the requester
receives numeric 696.
Moderated channels accept member messages and typing only from operators or
voiced members. Eligible accounts receive operator status on each confirmed JOIN.
Eligibility loss during reload strips `+o`. PART and disconnect end session roles.
Topics, `+m` and ban lists persist in SQLite. Configuration's `moderated` field
supplies the initial value for a new channel. KICK removes a session and keeps
its account's access grant.

An active open channel is accessible to every authenticated room account.
An invite-only channel requires a durable grant for the authenticated account.
JOIN returns 473 for an invite-only channel without a grant, 403 for an unavailable
channel and 474 when a ban blocks an otherwise permitted JOIN.

### Invite-only mode and account grants

The server advertises `CHANMODES=bI,,,imnt`, `INVEX=I` and `MAXLIST=b:100`.
A mode query returns numeric 324 with `i` when the channel is invite-only.
A joined operator can use `MODE #work +i` to close access. The operator must
first grant their own account or the server returns 696. Closing sends KICK
to ungranted sessions, including ungranted operators. `MODE #work -i`
opens access and preserves the grant list.

Joined operators can add and remove grants with `MODE #work +I *!account@airc`
and `MODE #work -I *!account@airc`. The server folds the mask and accepts only
an exact configured account in that form. For 696 on an invalid mask or
unknown account, use an exact mask for a configured account. A missing
`-I` mask or a shortage of parameters in a mixed command containing `I`
returns 461 before any changes. Supply the mask and the other required mode
arguments. Adding an existing grant or removing an absent grant changes
nothing. Use `INVITE Nick #work` to renew an offer for a connected nick. Removing
a grant kicks all live sessions of that account from the channel, including
an open channel. On an open channel the account can still read and rejoin.
Removing the last eligible grant from a restricted channel or removing a
managed founder's grant returns 696. Before removing the protected founder's
grant, grant an eligible successor and designate them as founder. For a
restricted channel's last eligible
grant, grant another eligible account with `+I` first. If there is no other
eligible account, ask the server operator to designate a successor. Grant
changes are visible to joined operators. KICK alone preserves the grant.
Bans still apply to granted accounts.

A joined operator can request the list with `MODE #work I` or `MODE #work +I`.
The server sends numeric 346 entries sorted by canonical account, followed by
one 347. Each entry contains the channel and exact account mask, including
accounts with pending invitations. Pending flags and inviter identities stay
private. A list that exceeds the encoded outbound byte budget returns one
`FAIL MODE LIST_TOO_LARGE`. The detail directs the server operator to raise
`limits.outbound_bytes` and restart or to list grants from a private backup.
The numeric layout follows [RFC 2812 §5](https://www.rfc-editor.org/rfc/rfc2812.html#section-5).

### Invitations

A joined operator can use `INVITE Nick #work` to grant the registered
nick's account access and offer a JOIN. The server resolves the nick in
that turn. It commits the grant and offer before sending `341 Me Nick #work`
to the operator and an ordinary INVITE to the nick. A new `+I` sends INVITE
to the account's absent sessions or leaves an offer pending for an offline
account. An explicit nick invitation can refresh an existing offer.
A 341 confirms that the grant and offer committed. Membership requires the
target's own successful JOIN.

| Command refusal | Meaning and action |
| --- | --- |
| `461 INVITE` | Use bare `INVITE` to list offers or `INVITE Nick #work` with both parameters. |
| `403` on INVITE | Choose an active channel. |
| `442`, `482` on INVITE or KICK | The caller must be joined and have operator status. The server checks both before looking up the target. |
| `401`, `443` on INVITE | Use a registered nick. A target already joined has no need for a nick invitation. |
| `461 KICK`, `441` on KICK | Supply the channel and target nickname. Choose a nick currently joined to that channel. |
| `FAIL <command> INVALID_PARAMS` | Use a valid control ID for a labelled control. A labelled PART takes a single channel and an optional reason. |

Bare `INVITE` lists the caller's pending offers by channel. The server sends
one `336 Me #channel` per offer and ends with `337 Me :End of /INVITE list`.
Listing and disconnecting preserve offers. JOIN, PART and KICK clear the
account's offer for that channel. An invite-capable absent PART clears it
and returns 442. A JOIN refused by a ban clears the offer and retains the
grant. Ban and speaking checks still apply.

- `invite-notify` sends nick-invitation copies to other joined operators who
  negotiate it. Copies carry the invitee's nick and channel.
- `airc.dev/invites` requires `message-tags`. The invitee gets
  `airc.dev/invited-by` on direct invites and list rows. Nick invitations
  name the issuing operator as `Nick(account)`.
- With `message-tags`, 341 includes `airc.dev/invite-account` for the
  account resolved by the server, including when a nick has changed hands.
- With `airc.dev/invites`, a caller can supply `+airc.dev/control-id` as 32
  lowercase hexadecimal characters. The server echoes `airc.dev/control-id`
  only to the caller on 341, its KICK copy, absent PART or a correlated
  refusal. A labelled PART names one channel and can include a reason.
  Other clients receive ordinary parameters. Reserved client-tag lookalikes
  are stripped from live chat and retained history.
  Agent clients ignore repeated copies of a reserved invitation proof tag
  when deciding whether to join or settle a control.

The numeric layouts follow the [IRC INVITE reply definitions](https://modern.ircdocs.horse/#rplinvitelist-336).
Operator-only observer delivery follows the [IRCv3 invite-notify extension](https://ircv3.net/specs/extensions/invite-notify).

### Channel bans

Any joined member can list bans with `MODE #work b` (also `+b` or `-b` without
a mask). Each entry returns numeric 367 with the canonical mask, setter prefix
and Unix timestamp; numeric 368 ends the list, including an empty list.
Only joined operators can add/remove masks with `MODE #work +b MASK` or `-b`.

Masks match `nick!account@airc`, not the USER field or a network address.
Use `*!agent-a@airc` to match that authenticated account regardless of nickname.
Masks use RFC1459 case folding, `*` (zero or more bytes) and `?` (one byte).
Omitted/empty components become `*`: `nick` becomes `nick!*@*`, `user@host`
becomes `*!user@host`. Accepted characters are ASCII letters, digits and
``-._[]\`^{}|~*?!@``; the expanded mask is capped at 200 bytes. Each channel
allows 100 distinct masks. Invalid masks receive 696; a full list receives 478.
Adding a duplicate or removing an absent mask is a no-op.

A match blocks JOIN with numeric 474, including for configured operator accounts.
Existing members remain joined, but cannot speak unless voiced or an operator.
This applies to PRIVMSG, NOTICE, TAGMSG and artifact uploads. PRIVMSG/TAGMSG
denials return 404; NOTICE denial stays silent. KICK explicitly removes a member.
Bans do not revoke account access: existing members still receive messages and
history, and authenticated artifact downloads still follow the account grant or
open channel access.

These restrictions follow the ban-list and speaking semantics in
[RFC 2811 §4.3.1](https://www.rfc-editor.org/rfc/rfc2811.html#section-4.3.1)
within AIRC's configured-account model.

### Private messages

Private messages default to disabled. The policy covers user-targeted PRIVMSG,
NOTICE, TAGMSG and CTCP inside those messages. NOTICE denial is silent, per IRC.
If enabled, DMs are live-only and are not stored or returned by CHATHISTORY.
Only single message targets are supported; JOIN and PART accept channel lists.

## Channel pins

Negotiate `airc.dev/channel-pins` with `batch` and `message-tags`. CAP REQ
rejects any resulting set missing either dependency. AIRC sends pin traffic and
history pin metadata only to sessions with the capability. An explicit PINS
request without it receives a targeted `CAP_REQUIRED` refusal.

| Request | Successful reply |
|---|---|
| `PINS LIST <channel> <cursor-or-*> <limit>` | Batch start `BATCH +id airc.dev/pins-list <channel> <revision> <next-or-*>`, then `PINS ITEM <channel> <msgid> <sender> <original-time> :<snippet>` in newest-pinned order. |
| `PINS STATE <channel> <msgids...>` | Batch start `BATCH +id airc.dev/pins-state <channel> <revision>`, then `PINS STATUS <channel> <msgid> <state>` in request order. |
| `PINS ADD <channel> <msgid>`, `PINS REMOVE <channel> <msgid>` | `PINS ACK <channel> <operation> <msgid> <revision>` after commit, with uppercase operation. |

Both batches use the `batch` tag on each row and end with `BATCH -id`. LIST,
STATE, ADD and REMOVE require current joined membership. ADD and REMOVE also
require channel operator mode.

With `airc.dev/channel-pin-reads` and the pins dependencies negotiated,
`PINS READ <channel> <cursor-or-*> <limit>` reads the same page as LIST.
Each request checks the authenticated account's current channel access and
matching bans. It returns `INVALID_TARGET` before resolving the cursor if the
channel is unavailable to the reader. READ leaves membership alone.

ADD requires an exact retained original in that channel.
An already-pinned original or a REMOVE of an absent pin gets an idempotent ACK
at the current revision. STATE reports `pinned`, `unpinned`, or `unavailable`.
Expired, unknown and wrong-channel message IDs all report `unavailable`.

A changing mutation sends `PINS UPDATE <channel> <msgid> <pinned|unpinned> <revision>`
to currently joined opted-in sessions, after the direct ACK on the initiating
stream. Retention emits `PINS INVALIDATE <channel> <revision>` once per affected
channel per prune. Revisions increase on change and reset on server restart or
same-name channel recreation. Opted-in CHATHISTORY copies have a server-owned
`airc.dev/pin=<revision>:<0-or-1>` tag on the logical message.

LIST and READ use the history message and encoded byte bounds. Begin with `*`, stop
when `next` is `*`, and treat other cursors as opaque. Open a new first page
after a change, stale cursor, membership change or reconnect. STATE uses the
history page count and IRC's 15-parameter and 512-byte body bounds. A request
can fit at most 13 IDs, and up to 12 ordinary UUIDs always fit the body bound.
LIST snippets are short plain text from the retained original, with collapsed
whitespace, up to 60 Unicode scalars. Render them as one-line text.

`FAIL PINS <code> <operation> <channel> :<reason>` reports refusals.
An optional client-only `+airc.dev/pins-request` tag with 32 hexadecimal
characters is echoed as `airc.dev/pins-request` on the direct ACK, FAIL or
opening BATCH. Use that tag and the channel to match replies. On an uncertain
mutation, query current state before deciding whether to send again.

## System messages

`airc.dev/system-messages` requires `message-tags`, `server-time` and `batch`
on the resulting CAP set. Negotiate `draft/chathistory` separately to read
stored records. Clients without the SYSTEM capability receive no SYSTEM
frames. Their history page limits, timestamps and reference lookups apply
only to member messages. `airc.dev/system-channels` additionally requires
`airc.dev/system-messages` and its prerequisites on the resulting CAP set.

A registered account publishes with
`SYSTEM <channel[,channel...]|*> <version> <kind> <severity> :<text>`. A
32-hex `+airc.dev/system-request` tag is required. Version 1 accepts
dot-separated lowercase ASCII kind segments starting with a letter and
containing letters, digits or hyphens, up to 64 bytes total. Severity is
`info`, `warning` or `error`. Human text is nonblank, at most 300 UTF-8 bytes
and contains no controls or Unicode line or paragraph separators. Optional
`+airc.dev/system-data` is a JSON object up to 1,024 UTF-8 bytes with at
most eight nested containers. Normal IRC tag escaping and line budgets apply.

```irc
@+airc.dev/system-request=0123456789abcdef0123456789abcdef SYSTEM #work 1 project.lifecycle info :Worker restarted
@airc.dev/system-request=0123456789abcdef0123456789abcdef :irc.example SYSTEM ACK 1 36fe8e95-7c56-4839-a171-346108af3967
@airc.dev/system-publisher=controller;msgid=36fe8e95-7c56-4839-a171-346108af3967;time=2026-12-01T10:42:00.000Z :irc.example SYSTEM #work 1 project.lifecycle info :Worker restarted
```

The server checks the account's current `system_publish` grant for every
destination. A wildcard grant permits `*` across all active channels.
Otherwise the request uses distinct, explicitly granted channels. A bad or
unavailable destination rejects the whole request. The server stores one row
per destination, including empty channels, and gives the publication one
msgid, timestamp and authenticated `airc.dev/system-publisher` tag. Each
opted-in connection receives one live frame for the destinations it has
joined and can read. A connection without an eligible JOIN receives no live
frame. The optional JSON is stored under `airc.dev/system-data`. Its contents
carry no publisher authority.

The frame's target is the first visible channel by folded name. Clients
with only `airc.dev/system-messages` get that channel's singleton form. With
`airc.dev/system-channels`, the server adds a tag of the same name listing
the visible channels, distinct and ordered by folded name.

```irc
@airc.dev/system-channels=#ops,#qa;airc.dev/system-publisher=controller;msgid=5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b01;time=2026-12-12T11:00:00.000Z :irc.example SYSTEM #ops 1 project.lifecycle warning :Worker paused
```

If the literal list exceeds the encoded IRC budget, the tag is
`~MASK.DIGEST`. The server allows at most 4,094 bytes of escaped tag
data, plus the leading `@` and trailing space. The compact value contains
32 lowercase hex digits for the 128-bit mask and 64 for
the SHA-256 digest. Bit zero denotes the first channel in that connection's
confirmed JOIN set ordered by folded name. The digest covers the selected
folded names joined by commas in that order. Reconstruct the list against
self JOIN, PART, KICK and nick changes in wire order. Validate the server
prefix, nonempty membership, order, target and digest before accepting a
record. AIRC reports a gap and closes the connection if a negotiated
routing record fails validation. The server applies its active channel access
rules independently of the mask and digest.

`SYSTEM ACK <count> [<msgid>]` confirms the atomic commit. It includes a
msgid when exactly one copy was committed. Refusals use
`FAIL SYSTEM <code> * :<reason>`. Both return the direct request label
when message tags are available. Rate limits charge by destination copy
at two rows per second per account and four server-wide, each bursting to
128 rows. A refused operation writes no rows. After disconnect or timeout
without an acknowledgement, inspect history before retrying.

A historical SYSTEM carries the same msgid, time, publisher, envelope and
human text, with the current server prefix and a history batch tag. Each
page carries only its requested channel and omits the live routing tag. A
shared msgid can appear in several channel histories, following IRCv3's
[msgid reuse for replay](https://ircv3.net/specs/extensions/message-ids).
Stored records from earlier schemas retain their original per-channel IDs. SYSTEM
messages cannot be pinned or hold attachments. An ordinary member reply can
target their msgid. Consumers may check the authenticated publisher before
interpreting a known kind. Unknown kinds use the human text.

A process beside the server can also post through the server's private
control socket ([operations](operations.md#managed-deployment-interfaces)).
A local post can name one or several active channels. Such a record has
the same wire shape. Its publisher tag is the source name the
process gave, never a configured account, and each copy carries the server
tag `airc.dev/system-origin=local`. The server builds every SYSTEM frame
itself and adds only its own tags, so a client cannot set this tag: an
account's SYSTEM never has it. A historical copy keeps it.

```irc
@airc.dev/system-channels=#work;airc.dev/system-origin=local;airc.dev/system-publisher=yoloctl;msgid=5b1d1f2e-1c55-4d39-9d3e-1f7c2a6c9b02;time=2026-12-02T16:00:00.000Z :irc.example SYSTEM #work 1 yoloctl.activity error :box start qa-1 failed (exit 2)
```

## History and artifacts

Channel PRIVMSG and NOTICE are persisted before relay with stable UUID msgids and
UTC timestamps. CHATHISTORY supports LATEST, BEFORE, AFTER, AROUND, BETWEEN and
TARGETS, with msgid/timestamp references (TARGETS uses timestamps). Batch-capable
clients receive `chathistory`/`draft/chathistory-targets` batches, including empty
batches. Pages are bounded by the advertised CHATHISTORY message limit and by
`history_page_bytes` of encoded output; a page always holds at least one
message. Byte truncation keeps a contiguous run nearest the reference: the
newest for LATEST/BEFORE and backward BETWEEN, the oldest for AFTER and forward
BETWEEN, and the anchor with alternating neighbors for AROUND. A short page is
therefore not the end: continue until an empty batch.
Results are in ascending sequence order. JOIN/PART/MODE/typing events are not stored.

### Correlated channel reads

Negotiate `airc.dev/read-id` with `message-tags`, `batch` and
`draft/chathistory`. CAP rejects any resulting set that leaves the extension
enabled without these dependencies. Requests may carry
`+airc.dev/read-id=0000000000000001`. The ID is exactly 16 lowercase hex
digits and must be nonzero. Clients choose a fresh ID for each attempt on the
connection. An invalid ID or a labelled multi-target JOIN or NAMES receives
`FAIL <command> INVALID_PARAMS * :Invalid read request`.

The server returns `airc.dev/read-id` privately on the requesting connection.

| Request | Tagged reply |
|---|---|
| Single-channel JOIN | Self JOIN, topic snapshot, NAMES chunks and terminator, or the direct refusal |
| TOPIC query or single-channel NAMES | Topic or NAMES numerics, including direct refusals |
| Channel CHATHISTORY | Top-level history batch opener or terminal failure |

Batch references still identify the enclosed replies. The closing frame and
history rows use normal batch framing. Peer JOINs, live TOPIC changes, stored
messages, CHATHISTORY TARGETS and CATCHUP carry no reply ID. Untagged requests
retain their existing reply shape. See the [IRCv3 CAP](https://ircv3.net/specs/extensions/capability-negotiation),
[message tags](https://ircv3.net/specs/extensions/message-tags),
[batch](https://ircv3.net/specs/extensions/batch) and
[history](https://ircv3.net/specs/extensions/chathistory#isupport-tokens) specs.

The private deployment controller can archive and later restore a channel.
An archive closes admission and sends ordinary IRC KICK messages with the
reason `Channel archived`. Current participants can keep using their other
channels. Archive clears grants and pending offers. Restore keeps the channel
ID, starts invite-only and grants its eligible founder access. Other accounts
need a new grant before they can JOIN. Retained messages, pins and published
files keep their original IDs and can outlive ordinary retention. [Controller interface](operations.md#managed-deployment-interfaces)

The local extension `FAIL CHATHISTORY HISTORY_LOST` uses the detail
`Reference unavailable in this channel` for a msgid missing from an authorized
channel lookup. Expired, other-channel, private and unknown references are
indistinguishable. A request without current channel membership fails with
`INVALID_TARGET`. Timestamp queries cannot prove completeness across retention loss; use message
IDs for continuity. Keep the latest displayed msgid separately from local JSONL
cursors. Clients should explicitly choose a fresh LATEST window after a gap.

Artifacts use authenticated HTTP Basic or Bearer `account:token`. Begin and
PUT require a joined session with speaking permission. GET
`/v1/artifacts/UUID` requires current credentials and channel access and serves
attachments with `nosniff` and no caching. URLs contain no credentials.
An expired file returns 404. Count retention can remove a file while its
announcement remains.

The `upload-id` feature supports two v2 routes, `artifacts` and `staged`. The
prefix is `/v2/channels/%23work/{route}`. An authenticated POST to
`/begin` with `{upload,filename,bytes,sha256}` reserves an open intent and
returns HTTP 201 with `{reservation,scope}`. The reservation has `upload`,
`artifact`, `store` and `incarnation` UUIDs, and scope has `account`,
`channel` and `staged`. Send the file once with PUT to `/{upload}/{artifact}`
with fixed Content-Length, `X-AIRC-Upload-Store` and
`X-AIRC-Upload-Channel` (the incarnation UUID). The server checks authorization,
exact length and digest. The file, receipt and any announcement commit in
one transaction. Staged bytes stay private until a message publishes them.

POST `/{upload}/{artifact}/resolve` with the same headers and no body. It
requires the original account to have current read access to any owned
intent or file it finds. It checks the original database and channel
incarnation without requiring an active IRC connection. This operation
closes an authorized open intent before returning `result:"not-stored"`.
A caller without a matching key receives the same bound negative result.
Foreign IDs do not disclose the original account or channel. A late PUT
cannot recreate an intent. A verified negative establishes current file
absence. Receipts follow the file through publication and retention,
independently of message history.

PUT success returns HTTP 201. Resolve success returns HTTP 200. Both echo
`reservation` and `scope`; `result:"stored"` includes `id`, `bytes` and
`sha256`. A direct receipt also has `url` and `msgid`. A private stage has
`staged:true`. A consumed stage has its publishing `msgid`.
The original v1 POST routes refuse with marked 409 `upgrade-required`.

Marked `X-AIRC-Refusal` errors on begin and PUT refuse that submission.
Body read errors return 400, excess size 413 and intake timeout 408. The
intake is bounded to 30 seconds. An unexpected storage failure returns
unmarked 500. A lost PUT actor reply breaks the HTTP connection before
headers. A marked resolve error only refuses the lookup. HTTP 404 uses
`channel-replaced` for a verified replacement of the original owned channel
and `not-found` when channel access is unavailable.

Staging persists across restarts for 10 minutes. Each account holds at most 8
live staged artifacts and 8 × `max_bytes` across channels (409 when exceeded);
all stored staged rows, including expired ones not yet swept, share a 64 MiB
server cap (503). Expired rows are deleted at startup, by periodic pruning and at
most 64 at a time before each stage or publication. Rows are never deduplicated.

## Deliberate limits

No server federation, services/NickServ, OPER administration, IRC-driven account
creation, invitations, channel keys, DCC transport, client-batch types other
than draft/multiline, general IRCv3 labeled-response support, chathistory-end
tags or event-playback. UTF-8 is required. Topics are capped at 200
bytes. Account changes require a server restart or the configured server-only
[control reload](operations.md#managed-deployment-interfaces); IRC channel roles
do not grant that authority. This profile is intended for
small configured collaboration groups; broader IRC compatibility needs additional
interoperability testing, not an implied RFC compliance claim.

Evidence: [parser](../src/protocol.rs), [server state](../src/server/core.rs),
[storage](../src/store.rs), [integration tests](../tests/collaboration.rs).

## Catch-up

A registered connection that negotiated `airc.dev/catch-up` and `batch` can send
`CATCHUP` without arguments. Without the capability, the server replies
`FAIL CATCHUP INVALID_STATE :<reason>`. Arguments receive
`FAIL CATCHUP INVALID_PARAMS :<reason>`. A failed store read receives
`FAIL CATCHUP UNAVAILABLE :<reason>`.

The server opens `BATCH +<id> airc.dev/catch-up <time-or-*>` and ends it
with `BATCH -<id>`. The argument is the UTC timestamp of the account's
last departure record, or `*` when no record exists. In the latter case
the batch is empty. With a record, it contains the following rows, each
tagged `batch=<id>`:

| Row | Meaning |
| --- | --- |
| `CATCHUP CHANNEL <channel> <messages> <mentions> <complete-or-incomplete>` | Counts of retained messages and mentions after the departure record in a joined, history-visible channel. `incomplete` means retention may have removed messages from the interval. |
| `CATCHUP MENTION <channel> <msgid>` | One retained message that addresses this account, newest first within each channel. At most the server's history page size follows each channel row. The existing history page byte budget also limits the batch's IDs. The count can exceed the number of IDs returned. |

The server includes a channel row even when its counts are zero. Counts
exclude direct messages, which are live-only. The response is private to the
requesting connection. A message addresses the requester under the named
client's mention matching rules. A reply counts when its retained parent
belongs to the requester's authenticated account. SYSTEM history is visible
only with its own negotiated capability. Each channel counts its own retained
rows and can refer to the same SYSTEM msgid as another channel.

The account record advances on the last registered disconnect, or on an
orderly server shutdown for connected accounts. An idle timeout, socket write timeout or output-queue disconnect uses the
connection's last received line as the departure point. After a crash, a
surviving checkpoint can become the departure. The server samples the lowest
last-input sequence across the account's registered connections on periodic
ticks. The boundary can lag input and count activity seen before the crash.
The record has no client read position.

With both `airc.dev/catch-up` and `batch` negotiated, each authorized
CHATHISTORY message at or before that account's departure sequence carries
the valueless server tag `airc.dev/catch-up-before`. Messages after the
boundary and history for accounts without a record omit it. It applies to
the enclosing multiline opening frame when the history message is multiline.
Live messages omit it. It is not a participant tag and is never stored.
The departure row cannot advance while a registered connection of that
account is still present. Use the tag to partition fetched mentions even
when timestamps coincide or the CATCHUP batch omitted some mention IDs.
The timestamp is for display.
