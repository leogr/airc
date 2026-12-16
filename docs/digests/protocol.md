# Protocol and permissions

Verification: `19a835c8c2ecde8242a781a27bc849912cbaba3d`.

[FACT] The parser accepts UTF-8, bounds the non-tag IRC message to 512 bytes,
limits parameters to 15, decodes tag escapes, and rejects embedded CR/LF/NUL.
The bounded reader refuses oversized or truncated frames. RFC1459 folding
governs names; nick/channel validation defines the supported ASCII profile.
[1](#source-1)

[FACT] Registration requires NICK, USER and account authentication. CAP pauses
registration until END; REQ validates the whole list before changing capability
state. SASL PLAIN decodes bounded chunks, and PASS supports account/token login.
Authoritative identity is stored separately from nickname. [2](#source-2)

[FACT] JOIN requires a configured account and an active channel that is open
or grants that account access. Bans are a separate check. Eligible operator
accounts gain operator status on successful JOIN. NAMES reports operator and
voice prefixes. MODE changes moderation, bans and session roles. Setting
TOPIC requires operator authority. KICK preserves the account grant.
[3](#source-3)

[FACT] Joined members query `b` without a mask using 367 entries and a 368 terminator;
operators add/remove masks. Canonical RFC1459 masks match `nick!account@airc`
with `*`/`?`; omitted components become wildcards. Masks are at most 200 ASCII
bytes and lists at most 100 entries, advertised as `MAXLIST=b:100`. Metadata
stores the setter prefix and Unix timestamp. Matching JOINs receive 474; existing
members remain joined but need voice/operator status to speak. Bans do not revoke
the durable account grant. [3](#source-3) [9](#source-9) [10](#source-10)

[FACT] The actor permits a configured account to read an active channel when
it is open or that account has a stored grant. JOIN returns 473 for a known
invite-only channel without a grant. A joined operator can give `+o` to an
eligible account. Eligibility loss strips the live operator role. Explicit
KICK removes the target session and keeps its grant. Joined operators can
set `±i` and change account grants with `±I`. An ungranted operator gets
696 on `+i`. Closing evicts ungranted accounts and reopening preserves the
list. Revoking the last eligible grant on a restricted channel returns 696
with guidance to grant an eligible successor first when one is configured.
[28](#source-28) Grant MODE events go only to joined operators. The sorted 346/347
list is sent as one group or returns a single `LIST_TOO_LARGE` refusal.
[3](#source-3) [26](#source-26) [27](#source-27)

[FACT] A joined operator's nick INVITE resolves the registered target and
commits an account grant and pending offer before 341 and direct delivery.
Bare INVITE lists the caller's offers through a single 336/337 group.
Observer copies require both joined operator status and invite-notify.
Capability filters keep inviter tags on recipient frames and control IDs on
issuer responses. The 341 account tag reflects the resolved account.
[29](#source-29) [30](#source-30) [5](#source-5)

[FACT] Chat checks membership/moderation/bans and the private-message switch before
relaying. Ordinary NOTICE denial is silent; TAGMSG requires negotiated tags. Client-only
tags are bounded and authoritative account/time metadata is replaced. Persisted
messages receive server msgids. Recipient capabilities filter outgoing tags.
[4](#source-4) [5](#source-5)

[FACT] CHATHISTORY supports all six documented subcommands, membership and access
checks, bounded limits, msgid/timestamp selection and batch replies. Missing msgids in
an authorized channel return `HISTORY_LOST` with one detail, `Reference
unavailable in this channel`. Missing membership yields `INVALID_TARGET`.
TARGETS filters current channel access. Live-only direct messages and ephemeral state
events are not persisted. [6](#source-6) [4](#source-4)

[FACT] Integration tests cover account/tag spoofing, private-message and NOTICE
policy, moderation, unauthorized history, capability atomicity, retention gaps
and history continuity across restart. Ban tests cover queries, operator-only writes,
bounds, nickname changes, voice/operator exemptions, uploads and restart persistence.
Tests define these oracles; their presence alone does not establish a live run.
[7](#source-7) [8](#source-8) [10](#source-10)

[FACT] Registered users can query up to five USERHOST nicknames using RFC1459
folding. Numeric 302 returns `nick=+account@airc`, omitting unknown/unregistered
users; no matches still yield an empty reply. Missing parameters return 461.
The `+` means not away and `-` means explicitly away; channel roles never imply
IRC operator status. Tests cover these boundaries and case folding.
[11](#source-11) [12](#source-12) [13](#source-13)

[FACT] CAP 302 advertises `draft/multiline` with configured max-bytes and
max-lines. A BATCH or batch-tagged line from a registered client enters a
per-client assembler; other commands except PING/PONG abort an open batch.
Openers require negotiated batch+multiline, a 1–64 byte reference, the
draft/multiline type and one valid target; client `+` tags are kept. Lines must
match the command and folded target, carry only batch/concat tags, fit after the
relay prefix and stay within line/byte limits. Failures send one `FAIL BATCH`
and remember up to four discarded references whose later lines are ignored.
Echoed client parameters are replaced by `*` unless they are safe middle
parameters. Close rejects all-blank or expired batches, else relays through the
shared permission/storage path in batch context: any rejection there (tag budget,
target, membership, moderation, ban, DM policy) sends `FAIL BATCH
MULTILINE_INVALID` with the reason, including for NOTICE. One unconcatenated line
becomes an ordinary message. Ticks expire batches with no accepted line for 30 seconds.
[14](#source-14) [15](#source-15) [16](#source-16)

[FACT] Delivery frames depend on each recipient: batch+multiline clients get an
opening BATCH carrying all message tags, lines tagged with the batch and concat
flag, and a closing BATCH; others get non-blank lines with msgid/client tags on
the first and account/time on all. The concat tag is kept only for multiline
clients. History re-splits stored multiline text into relay-sized parts, prefers
breaks after spaces, nests batches under the chathistory batch, and trims to a
contiguous encoded-byte window grown from the end nearest the reference, or from
the AROUND anchor outward (`page_window`). Selection reads a seq/id/time index and
decodes only selected rows. Tests cover delivery, echo,
fallback, nested history, restart, malformed/overlapping/interrupted/unauthorized
batches, permission at close, byte-bounded paging and Tick timeout.
[16](#source-16) [17](#source-17) [18](#source-18) [19](#source-19)

[FACT] AWAY stores a per-connection reason, truncated at a UTF-8 boundary to
200 bytes, acknowledged by 306/305 and discarded on disconnect. Negotiated
away-notify reaches shared-channel peers once, excluding self; away joiners
are announced. WHO uses H/G plus roles, WHOIS adds 301, and permitted direct
PRIVMSG adds 301 without blocking delivery; NOTICE remains silent. WHOIS/USERHOST
retain server-wide registered-user discovery; away reasons are published metadata.
These ephemeral facts imply no task/listener state or authority. Tests cover visibility,
legacy peers, UTF-8 bounds, duplicate settings, clear and reconnect.
[20](#source-20) [21](#source-21) [22](#source-22) [23](#source-23)

[FACT] The read-ID capability depends on message tags, batch and draft history.
The actor validates the client label and returns it privately with JOIN
evidence, topic and NAMES numerics, or a history opener or failure. Rows retain
normal batch tags. Existing permission checks precede reply selection.
[24](#source-24) [25](#source-25)

## Sources

1. <a id="source-1"></a> [src/protocol.rs](../../src/protocol.rs#L38-L283) — `Message`, `fold`, name validation and `read_line`.
2. <a id="source-2"></a> [src/server/core.rs](../../src/server/core.rs#L971-L1383) — `command`, `register`, `cap` and `sasl` for registration and capabilities.
3. <a id="source-3"></a> [src/server/core.rs](../../src/server/core.rs#L1395-L1529) — `join`, read and operator admission; `names` at L1556–1583. The open-or-granted rule is in `src/store/channel_access.rs:77–80`. `reload` is at L327–528. `mode`, `topic` and `kick` are at L2168–2473.
4. <a id="source-4"></a> [src/server/core.rs](../../src/server/core.rs#L1585-L1733) — `chat` dispatch and shared `relay`.
5. <a id="source-5"></a> [src/server/core.rs](../../src/server/core.rs#L829-L884) — `send_frames` capability filtering and queue failure.
6. <a id="source-6"></a> [src/server/core.rs](../../src/server/core.rs#L2651-L2867) — `history`, page rendering and `history_targets`. Indexed selection is in `src/store/history.rs`.
7. <a id="source-7"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L687-L835) — moderation/DM/ACL and restart/history integration oracles.
8. <a id="source-8"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L1521-L1563) — authentication failures, CAP atomicity and malformed-frame handling.
9. <a id="source-9"></a> [src/server/ban.rs](../../src/server/ban.rs#L1-L96) — bounded mask normalization, wildcard matching and boundary tests.
10. <a id="source-10"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L1882-L2062) — ban listing, authorization, enforcement, exemptions, artifact access and persistence.

11. <a id="source-11"></a> [src/server/core.rs](../../src/server/core.rs#L2614-L2636) — `userhost` response.
12. <a id="source-12"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L656-L684) — USERHOST identity, limits, unknown users and registration.
13. <a id="source-13"></a> [Modern IRC client protocol](https://modern.ircdocs.horse/#userhost-message) — USERHOST and numeric 302 wire semantics; checked 2026-10-13.
14. <a id="source-14"></a> [src/server/core.rs](../../src/server/core.rs#L982-L1020) — `command` dispatch and batch interruption. `cap` is at L1231–1321 and `CAPS` is at L46–67.
15. <a id="source-15"></a> [src/server/core.rs](../../src/server/core.rs#L1889-L2166) — Batch failures, discard, timeout, dispatch, lines and close.
16. <a id="source-16"></a> [src/server/core.rs](../../src/server/core.rs#L1589-L1881) — `relay`, `deny` and `chat_frames`. `split_lines` starts at L2901.
17. <a id="source-17"></a> [src/server/core.rs](../../src/server/core.rs#L2651-L2806) — History page rendering and trimming. `page_window` follows `split_lines`.
18. <a id="source-18"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L2146-L2528) — multiline delivery, fallback, history, restart, rejection and paging tests.
19. <a id="source-19"></a> [IRCv3 multiline draft](https://github.com/ircv3/ircv3-specifications/blob/0efc8474e5997a00d452e227c3db0423c9081b20/extensions/multiline.md) — batch, fallback and FAIL semantics; client-batch framing in `extensions/client-batch.md` at the same revision.

20. <a id="source-20"></a> [src/server/core.rs](../../src/server/core.rs#L2470-L2660) — Explicit away state, peer notice and roster. JOIN calls `notify_away` and `relay` sends permitted-DM 301.
21. <a id="source-21"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L2531-L2713) — away, roster, visibility, reset, registration and denied DM/NOTICE.
22. <a id="source-22"></a> [IRCv3 away-notify](https://ircv3.net/specs/extensions/away-notify) — checked 2026-10-19.
23. <a id="source-23"></a> [AWAY profile](https://modern.ircdocs.horse/#away-message) — checked 2026-10-19.
24. <a id="source-24"></a> [src/server/core.rs](../../src/server/core.rs#L793-L1104) — `input`, direct reply helpers, `requested_read_id`, capability filtering and command dispatch.
25. <a id="source-25"></a> [src/server/core.rs](../../src/server/core.rs#L2651-L2816) — `history`, errors and `begin_read_batch`. The regression at `tests/collaboration.rs:312–386` checks reply scope and CAP atomicity.
26. <a id="source-26"></a> [Channel modes](../../src/server/core/channel_modes.rs#L8-L252) — Account mask parsing, committed mode changes, scoped eviction, operator broadcast and invite-list size checks.
27. <a id="source-27"></a> [Invite mode wire tests](../../tests/collaboration/channel_modes.rs#L33-L377) — Numeric parameters, operator permission, persistence, simultaneous sessions and exact list budgets.
28. <a id="source-28"></a> [Channel access refusals](../../src/store/channel_access.rs#L42-L70) — The protected-grant diagnostic selects an IRC or administrator action.
29. <a id="source-29"></a> [IRC invitations](../../src/server/core/invites.rs#L27-L221) — Authorization, nick binding, recipient and observer frames, pending lists and control IDs.
30. <a id="source-30"></a> [Invitation socket oracles](../../tests/collaboration/invites.rs#L38-L387) — CAP bounds, authorization order, confirmed account, private tags, persisted offers, consumption and rollback. `src/server/core.rs:3116–3164` exercises retained invitation-tag lookalikes.
