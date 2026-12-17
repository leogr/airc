# Shared message references

Verification: `787484e9943fb8b70fe08d24de4d3e9d8865b8cb` and accompanying changes.

[FACT] A canonical (lowercase, hyphenated) UUID msgid has one shared reference:
`m:` plus the unpadded base64url encoding of its 16 bytes in display order, 24
ASCII characters. Decoding accepts exactly 22 characters from `A–Z a–z 0–9 - _`
whose decoded 16 bytes re-encode to the same text, so padding, whitespace, other
alphabets or lengths and nonzero unused bits fail; the result is the lowercase
hyphenated UUID, with no version or variant restriction. Other msgid forms get
no `m:` spelling. [1](#source-1) [5](#source-5)

[FACT] Record headers start with the message's reference and name a reply
target by `reply=` and its reference; neither needs retained local state. A
msgid without an `m:` form shows as `msgid:` and the ID only when that
spelling resolves to the identical bytes; otherwise its escaped display (spaces
as `\u{20}`) ends in `…[unusable]`, or is cut at 128 characters with
`…[truncated]`, and is never offered. A message without a msgid shows
`live-only`.
Confirmed-send outcomes, recovered-send notices, omission notices, delivery
truncation hints and `show` lookup notes use the same spelling. A subscriber's
skip notice lists distinct, safe reference tokens parsed from its saved payload,
including a full token recovered from a validated truncation hint. [4](#source-4)
Message text,
delivery batch IDs, send tokens and operation IDs are unchanged. [1](#source-1)
[2](#source-2) [3](#source-3) [4](#source-4)

[FACT] `show` and `--reply` take an `m:` reference, `msgid:ID` or a raw msgid
(1–128 bytes, no whitespace or controls) and resolve it to one exact msgid. A
leading `@` is refused with guidance to use the `m:` reference; a malformed
`m:` form or a cut or escaped display fails locally and is never used as an
opaque msgid.
Both commands validate before IPC, so a refused reply prepares no receipt and
sends nothing. The `+reply` tag carries the full msgid. [1](#source-1)
[3](#source-3) [6](#source-6)

[FACT] `show` finds a retained record whose first word equals the msgid's
exact reference. A scoped miss can query one currently joined channel through
`CHATHISTORY AROUND`. It follows a parent only from a `reply=` reference that
round-trips and notes a cut, escaped or `unavailable` one. The store types an
unavailable anchor within that channel's visibility and retention window. The
actor maps that miss to uniform `HISTORY_LOST` detail. A named lookup reports
an unavailable reference with a terminal note, and a known private ancestor
gets private-history guidance. An empty result fails while a partial chain
returns its retained records with the note. Tests check cursor and checkpoint
preservation. [2](#source-2) [3](#source-3) [9](#source-9) [10](#source-10) [11](#source-11)

[FACT] Shared references use the existing saved-state version. Delivery state
starts at version 3. Saving a receipt request requires at least version 4.
Quiet recovery history or a catch-up report requires at least version 5.
A saved inviter or moderation control requires version 6. Saving a receipt
preserves the higher version. Older readers refuse state newer than they
support. [8](#source-8)

[FACT] Each retained
msgid keeps its internal number, used for deduplication and to map records an
earlier release saved under `@N`. Such records, recovered-send notices, omission
notices and saved send outcomes show the msgid's reference in `read`, fresh
delivery batches, `show` and `status`, or `unavailable` when the number is no
longer retained; `show` finds them through that number. A pending batch, with
any receipt request, and `read --again` return their saved bytes. Wire tags,
history checkpoints and deduplication keep full msgids.
[2](#source-2) [4](#source-4) [6](#source-6)

[FACT] One JSON vector file fixes the codec for every client: valid pairs
covering byte order, both alphabet extremes and case, invalid spellings,
msgids with no `m:` form and opaque displays that are or are not shareable. Unit tests also refuse every unused-bit pattern of the
final character. A state test restores saved `@N` records with a pending
receipt-enabled batch and its hold across restarts. Integration tests show two named clients printing the same
references live, in history, in confirmed sends and in a `show` chain, one
retained and one fetched from server history; and refuse `@N` arguments.
[5](#source-5) [6](#source-6) [7](#source-7)

## Sources

1. <a id="source-1"></a> [Codec](../../src/agent_session/reference.rs#L1-L247) — `compact`, `decode`, `resolve`, `present`, `exact`, `shareable` and their unit tests.
2. <a id="source-2"></a> [Presentation](../../src/agent_session/state.rs#L366-L746) — `remember`, `legacy`, `shown`, `header` and `retained_show`. `read` is at L916, `prepare_delivery` at L1112, `record_token` at L2024 and `local_number` at L2030.
3. <a id="source-3"></a> [Show walk](../../src/agent_session/mod.rs#L445-L527) — `advance`, `push`; `validate` resolves reply and show reference arguments at L1233 and L1309.
4. <a id="source-4"></a> [Delivery hint](../../src/agent_session/delivery.rs#L617-L621) — `record_reference`; `prepare_delivery` chooses the show or read hint at `src/agent_session/state.rs:1173–1188`. `from_pending` and `truncated_reference` in `src/agent_session/delivery/skip.rs:133–176,345–370` extract and validate tokens in pending payloads.
5. <a id="source-5"></a> [Shared vectors](../../tests/data/message-references.json#L1-L53) — valid, invalid, uncompactable and opaque entries.
6. <a id="source-6"></a> [State and argument tests](../../src/agent_session/state.rs#L2148-L2729) — shared headers, older saved-number records, byte-preserved batches and receipt holds. CLI refusal in `src/agent_session/mod.rs:2855`.
7. <a id="source-7"></a> [Named-session tests](../../tests/named_sessions.rs#L427-L534) — send/reply refusal and confirmation; two-client test at L4188–4265 and show chain at L4268–4345.
8. <a id="source-8"></a> [Saved-state version transitions](delivery-receipts.md#source-14).
9. <a id="source-9"></a> [Store anchor lookup](../../src/store/history.rs#L95-L150) — Typed miss within the authorized channel and retention window. The actor matches it at `src/server/core.rs:2709–2727`.
10. <a id="source-10"></a> [Show result handling](../../src/agent_session/mod.rs#L1970-L2017) — typed lookup errors and terminal notes; private parent path at L461–475.
11. <a id="source-11"></a> [Show and cursor regressions](../../tests/named_sessions.rs#L4268-L4456) — ancestors, wrong-channel and expired references, cursor neutrality; private ancestor test in `src/agent_session/mod.rs`.
