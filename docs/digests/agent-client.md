# Agent client and file operations

Verification: `b1ba5d00dec6c7dcff1f358e4c12ad341400fdc6` and accompanying changes.

[FACT] Client config is strict, resolves credential/CA paths relative to its file,
and requires TLS for remote connections unless plaintext is explicit. Tokens are
read from a file. Connection startup negotiates available capabilities,
and authenticates with SASL. JSONL completes configured JOIN/NAMES before
returning. Named sessions prove membership first on the queued socket reader
and let the worker finish bounded setup during recovery and service.
Startup events remain available in a bounded buffer. [1](#source-1)

[FACT] Optional `proxy` is a credential-free HTTP origin. IRC uses CONNECT with
bounded headers and no destination DNS lookup or direct fallback. The transport
deadline is ten seconds inside twenty-second registration; TLS verifies the
destination after tunneling. The same explicit proxy configures artifact HTTP.
IRC and uploads use explicit proxy configuration. Downloads retain reqwest
environment proxy behavior without an explicit proxy. Tests cover refusal, framing, injection, tunneled TLS trust/hostname checks and
proxied SASL/artifact round trips. [8](#source-8) [9](#source-9) [4](#source-4)

[FACT] The JSONL frontend emits versioned ready metadata and reads bounded JSONL
requests in order. A 512-event ring uses local cursors and an epoch; read responses
include next/latest and a gap flag. Waits and page sizes are bounded. IRC results
and errors arrive through the event stream. Queuing a send does not establish
delivery. A pending upload defers later JSONL requests, including quit, while
the frontend observes IRC input and confirmation deadlines. If the IRC
connection fails, the frontend reports the active HTTP result before exiting.
It never replays mutations. [2](#source-2) [12](#source-12) [20](#source-20)

[FACT] `connect_with` requests draft/multiline only when asked and the
advertised limits fit 256 KiB and 4096 lines; then a bounded assembler (eight
open batches) turns server batches, including nested history ones, into one
message carrying the opener's tags. Invalid or oversized batches degrade to
fallback lines, never partial text as one message. Outbound items are frame
groups written contiguously. JSONL `--jsonl 2` uses it: assembled events add
`lines`, `send` returns a pending receipt, one send may be pending, and a ring
receipt follows the correlated echo (tag, account, nick, target, text digest)
or rejection; unrelated events never resolve it. Timeout or disconnect writes a
closed event listing the uncertain receipt. Version 1 is unchanged. Requests are
2 MiB, the ring 512 events/8 MiB, pages 1 MiB with at least one event.
[11](#source-11) [12](#source-12) [13](#source-13)

[FACT] The binary's shutdown timeout handles Tokio stdin's uncancellable blocking
read after quit. Connection drop cancels its transport task. The process-lifecycle
test keeps stdin open and requires quit to terminate. [3](#source-3) [1](#source-1)
[7](#source-7)

[FACT] HTTP operations use the configured origin, disable redirects and use
account/token authentication. Upload bounds the file read to 16 MiB; download
accepts a UUID, caps received bytes and creates the destination exclusively.
Paths supplied to operations use the process working directory. The client
reports bytes, SHA-256 and the bounded server filename without embedding credentials in URLs.
[4](#source-4)

[FACT] Standalone artifact commands dispatch before named-session storage and
open HTTP only. Upload and resolve use bound receipts and keep the existing
upload success JSON. CLI errors use stderr and can opt into a bounded JSON
failure report. Named reads render validated reserved metadata in their
headers, including replay and history. Fake body text and client-only tags
cannot populate those fields. [15](#source-15) [16](#source-16) [20](#source-20)

[FACT] Integration tests exercise SASL, the JSONL frontend, injection rejection,
artifact upload/download and refusal to overwrite. The CLI tests check
exclusive creation, explicit unavailable results, and rejected redirects
and malformed replies. A cursor test checks lost events, page continuation
and unknown-field rejection. [5](#source-5) [6](#source-6)
[17](#source-17) [18](#source-18) [19](#source-19)

[FACT] Named CLI sessions add private local persistence, compact reads and
correlated send confirmation on the same connection implementation. Their
separate lifecycle and limits are documented in the implementation digest.
[10](#source-10)

[FACT] Available away-notify is negotiated. JSONL away/back queue standard AWAY
and expose server acknowledgments as events; they do not claim confirmation.
The shared builder refuses empty, over-200-byte or CR/LF/NUL reasons. JSONL who
queues WHO for a valid channel; raw 352 H/G/role rows and 315 supply roster data
under existing server visibility checks. [14](#source-14)

## Sources

1. <a id="source-1"></a> [src/client.rs](../../src/client.rs#L31-L672) — `ClientConfig`, token reading, `connect_with` and named self JOIN evidence.
2. <a id="source-2"></a> [src/client.rs](../../src/client.rs#L1853-L1976) — version 1 `run_frontend`, bounded events, request ordering and upload reporting.
3. <a id="source-3"></a> [src/bin/airc.rs](../../src/bin/airc.rs#L329-L359) — `main` runtime shutdown after frontend termination.
4. <a id="source-4"></a> [src/client.rs](../../src/client.rs#L2243-L2376) — `artifact_origin`, `http_client`, download response bounds and exclusive download. `src/client/uploads/http.rs:115–135,270–307` configures upload proxy policy.
5. <a id="source-5"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L1352-L1487) — `frontend_scenario`, SASL/JSONL and artifact round trip.
6. <a id="source-6"></a> [src/client.rs](../../src/client.rs#L2632-L2715) — `cursor_pages_report_gaps_and_resume_without_skipping`.
7. <a id="source-7"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L1799-L1846) — `client_quit_exits_with_stdin_still_open`.
8. <a id="source-8"></a> [src/transport.rs](../../src/transport.rs#L26-L176) — `connect`, `proxy_url` and bounded CONNECT. Transport tests at L178–291 include rejected tunnels and no direct fallback at L256–291.
9. <a id="source-9"></a> [tests/collaboration.rs](../../tests/collaboration.rs#L20-L72) — `Proxy` and `proxy_ports`; `proxy_sasl_and_artifact_round_trip` at L1344–1346 and `proxy_tls_requires_trust_and_checks_hostname` at L1750–1752.
10. <a id="source-10"></a> [Named session evidence](named-sessions.md) — lifecycle, confirmation and bounded recovery.
11. <a id="source-11"></a> [src/client.rs](../../src/client.rs#L207-L672) — `connect_with`, multiline negotiation, assembly and frame-group writer and shared multiline assembly.
12. <a id="source-12"></a> [src/client.rs](../../src/client.rs#L931-L1851) — `frontend_with_system`, ring, rejection and echo matching, ordered dispatch in `run_frontend_v2` and reporting a pending upload after IRC failure.
13. <a id="source-13"></a> [tests/managed.rs](../../tests/managed.rs#L705-L800) — JSONL v2 receipts and version 1 fallback.
14. <a id="source-14"></a> [src/client.rs](../../src/client.rs#L1996-L2238) — `away_message` and `to_message`. `explicit_presence_and_roster_operations_validate_before_queueing` starts at L2795.
15. <a id="source-15"></a> [src/bin/airc.rs](../../src/bin/airc.rs#L213-L327) — `ArtifactCommand`, `upload_failure` and early HTTP dispatch. `tests/managed.rs:129–257` exercises Unix artifact commands.
16. <a id="source-16"></a> [src/agent_session/state.rs](../../src/agent_session/state.rs#L688-L715) — header rendering; `artifact_metadata` at L2082–2112 and replay regression at L2292–2334.
17. <a id="source-17"></a> [Exclusive download test](../../tests/collaboration.rs#L2955-L3063) — HTTP-only CLI, private exclusive destination and upload size limits.
18. <a id="source-18"></a> [Unavailable download test](../../tests/collaboration.rs#L3162-L3237) — Default and opt-in 404, authentication/service failures and successful empty download.
19. <a id="source-19"></a> [Malformed response test](../../tests/collaboration.rs#L3239-L3345) — HTTP error, redirect, malformed and oversized responses.
20. <a id="source-20"></a> [Artifact upload evidence](artifact-uploads.md).
