# Maintained transport patches

Base release 1.13.1, rebuilt from the 1.13.0 patch set. Release 1.13.0
appends required HTTP/1 Connection tokens to existing values. The exact-wire
regressions remain in the suite.

- Retain the buffered-flush fix.
- Boundless business HTTP listeners enable half-close in
  `src/execution/native/transport.rs`. Upstream 1.13.1 skips mid-message
  reads in this mode. With an empty read buffer we read to detect a reset
  and release a pending offer. FIN still allows a delayed answer. See
  `disconnect_before_take_releases_the_offer_capacity` and
  `business_http_half_close_keeps_a_delayed_response_deliverable` in Boundless.
  Because FIN can now close reading before output drains, HTTP/1 server
  dispatch waits for a successful flush before granting an upgrade.
  This preserves upstream write failure propagation and lets Boundless
  use successful handoff as proof of a completed CONNECT response.
  The two half-close tests in `tests/h1_shutdown_while_buffered.rs` cover
  drain and write failure for CONNECT and 101. Cancellation and timeouts
  still drop the pending connection through the caller's existing waits.
- `ext::RequestGuard` carries a caller-owned, per-request authorization check.
  The HTTP/1 and HTTP/2 client dispatchers run it after connection/readiness
  waits and before handing request headers to the protocol encoder. Rejection
  reports the original error through its source without sending the request.
  It does not authorize retry, inspect responses, or govern existing tunnels.
- Regression evidence: `tests/request_guard.rs` covers revocation after enqueue,
  absence of an HTTP/1 request on the wire, and HTTP/2 rejection without a peer
  operation or loss of the connection's next independently authorized request.

## Cancel a request body when its response body is dropped (2026-10-08)

hyper #4042 resets an HTTP/2 stream when the caller drops the response future
before the headers arrive. Once they have arrived, a request body still
waiting for flow-control capacity kept its stream open: the body pipe polls
neither the body nor any local signal while a chunk waits for capacity, so a
peer that never reads (a gRPC client-streaming call the caller cancelled)
never learned of the cancellation and the stream held its capacity until the
connection closed. The response body now takes over #4042's cancel sender
and, dropped before its end, tells the pipe to reset the stream with CANCEL.
`Incoming` grows by one word, so `test_size_of` allows six.
Regression evidence: `tests/client.rs`
`h2_pipe_task_cancelled_on_response_body_drop` fails without the change and
passes with it; `cargo test --features full` passes on macOS arm64.

### A response never returned to its caller (2026-10-31, Boundless W4a-1)

The body-drop cancel fired only for a response dropped before its end. A
complete (END_STREAM) response whose caller left before it was returned was
dropped at its end, so its cancel sender dropped without cancelling and the
pipe kept waiting for capacity: `SendWhen::poll` (`src/client/dispatch.rs`)
takes a ready response before it checks callback cancellation and
`Callback::send` discards an undeliverable one, and a response already in
the oneshot drops with its receiver. h2 keeps the send half alive while the
pipe holds its reference (`RecvStream::drop`, `is_canceled_interest`), so
the abandoned upload held its stream and buffered chunk until the
connection closed. `Incoming` now records whether the conn-level response
future (`SendRequest::{send_request, try_send_request}`) returned it; one
never returned resets its stream on drop even at its end. A returned
complete response keeps its upload going, as upstream does: HTTP/2 lets a
server finish its response while the request is still being sent (RFC 9113
section 8.1).

Upstream at c954d80c has the same response-first `SendWhen`
(`src/client/dispatch.rs:354-383`) and no post-head handover of the cancel
sender (`src/proto/h2/client.rs:650-654`), so upstream continues the upload
of every response, returned or not, until the peer resets the stream or the
connection closes.

Regression evidence (macOS arm64, h2 override
f93da54639b7bcac6857fd83fb4246662192ad45): `tests/client.rs`
`h2_pipe_task_cancelled_when_response_is_never_returned` holds the send and
pipe tasks in a test executor until the response has been read, then drops
the waiter before (closed callback) and after (oneshot) the send task
delivers it; the peer sees RST_STREAM(CANCEL) on that stream and a sibling
then answers on the same connection. Without the change it fails (exit 101,
no reset); with it `cargo test --features full --test client` (71 passed)
and `--lib` (117 passed, 6 ignored) exit 0. That run's `cargo fmt --all
--check` also reported the new test's assertions in `tests/client.rs`, which
were then formatted; on the final tree it exits 1, reporting only
the unchanged baseline `src/ext/mod.rs:57-65` noted below.

## A request handed to h2 takes its own stream's result (Boundless #354, driver plan v23 Rule 8)

At e158e802, as on upstream master c954d80c, the HTTP/2 client dispatcher
checks `SendRequest::poll_ready` again right after `send_request` has created
a request's stream (`src/proto/h2/client.rs:768-786`). On an error it answers
the request with that connection error, `message: None`, and drops the
stream. A request kept while its stream is pending open is dropped unpiped
when the loop's top readiness check returns (`:682-700`), so it ends
`DispatchGone`. h2 reports the connection's error first (`streams.rs:1075`
at h2 7b547e04), and a graceful GOAWAY sets that error for every stream
although it fails only the streams above its last stream id
(`streams.rs:800-816`). A stream the GOAWAY counts, whose HEADERS may have
been sent and processed, thus took a remote NO_ERROR GOAWAY, the fact that
marks a request as unprocessed and lets a caller resend it, or lost its
result. grpc-node attributes in the same way as this patch: a created
stream's status comes from its own close (`subchannel-call.ts:240-300`),
never from the session's `goaway` (`transport.ts:205-227`).

The dispatcher now checks readiness only at its loop's top. A request handed
to h2 is kept in `fut_ctx` until that check is ready or failed, and is then
piped whatever the result, so it takes its own stream's result: a counted
stream its response, a stream above the last stream id h2's GOAWAY error.
`FutCtx` is created only into `fut_ctx`, which is taken only there.

Regression evidence: the `proto::h2::client::tests` unit tests
`counted_stream_keeps_its_result_when_goaway_precedes_the_readiness_check`
and `counted_stream_keeps_its_result_when_goaway_arrives_while_it_waits_to_open`.
An h2 server sends a graceful GOAWAY that counts the stream and acknowledges
when the client has read it. The first holds the dispatcher, on its own
thread, between `send_request` and the readiness check until then, through a
`#[cfg(test)]` thread-local hook: nothing else runs in that window. The
second polls the dispatcher itself, with `initial_max_send_streams(1)`.
Without the change they fail (exit 101) with `GoAway(NO_ERROR, Remote)` and
`DispatchGone`; with it they pass (exit 0).

Release 1.13.0 (#4275, `dea9acb5`) answers a request still parked in
`fut_ctx` when readiness fails: canceled for a graceful GOAWAY, otherwise the
h2 reason or canceled. This patch keeps piping that request, so it takes its
own stream's result instead. Its release regression
`conn::h2_pending_open_fails_with_connection_error_on_close` keeps the
assertion that the parked request is not a user (`DispatchGone`) error. The
peer drops the connection without GOAWAY, so the stream's own result is the
socket's receive EOF, `io::ErrorKind::UnexpectedEof` from h2; the test
asserts that kind in place of the release's canceled answer.

## Successful-drain GOAWAY capture (Boundless W5d / #287)

A received GOAWAY can finish the native connection successfully and never enter
an error conversion. The HTTP/2 builder forwards an immutable h2 GoAwayCapture
before handshake through proto::h2::client::new_builder. The public builder
asserts configuration once; only h2's accepted receive entry fills the capture.
No response extension, retry policy or change to the Ok drive result is added.

macOS arm64 regression evidence, code tip
2f5d27ae5916ff419b79e6c8c62cfd4d2c85f0cb, features `full`:
all Cargo commands below use both overrides:
`--config 'patch.crates-io.h2.git="https://github.com/XiiTang/h2"'`
and `--config 'patch.crates-io.h2.rev="ba6b4e6e89849c480c7b1c5312aff539d0f1b658"'`.

- `cargo <overrides> update -p h2 --precise ba6b4e6e89849c480c7b1c5312aff539d0f1b658`: exit 0.
- `cargo <overrides> metadata --features full --format-version 1 --locked`: exit 0.
  Metadata and Cargo.lock each contain one h2 package, version 0.4.19, git SHA
  ba6b4e6e89849c480c7b1c5312aff539d0f1b658. The manifest retains h2 ^0.4.14.
- `cargo <overrides> test --features full --test client http2_graceful_goaway_capture_survives_ok`: exit 0, 1 passed.
- `cargo <overrides> test --features full --test client`: exit 0, 69 passed.
- `cargo <overrides> test --features full --lib`: exit 0, 117 passed, 6 ignored.
- `cargo <overrides> fmt --all --check`: exit 1, baseline src/ext/mod.rs re-export ordering (see correction below).

The landing owner approved a mechanical departure from design revision 7:
`--precise 0.4.19` failed with exit 101 because Cargo interpreted it as a git
revision for the patched dependency. The corrected update uses the same full
h2 SHA for the rev override and --precise, then checks package version separately.
No registry-only or path-override run counts as evidence. The isolated test
Cargo.lock is not committed. Existing ignored tests remain the five
client::conn::http2 executor send/sync compile checks and
proto::h1::io::tests::iobuf_write_empty_slice.

Pinned-tree formatting correction: a later clean-tree audit found that the
previous fmt pass included an unstaged formatter-only change to src/ext/mod.rs.
That unrelated change has been restored to the pinned source. On code tip
31c22edacb4895e400bf8e45f23617f5f1576a52, the required fmt --all --check with both
h2 overrides exits 1: the current rustfmt reorders informational re-exports at
lines 57-65. The same lines are unchanged from base 60bb53e5, so this is a
baseline formatting mismatch, not W5d behavior. The earlier fmt pass is not a
pass for the pinned tree. No out-of-scope formatting repair is included.
The earlier GOAWAY/client/lib results remain historical code evidence. The
final rerun below uses the final h2 work tip. This evidence correction changes
no Rust.

Final h2 tip verification on macOS arm64, hyper source tip
fa17d21963fd744c640535d1f2229c3f33d0cb61 (no Rust changes): all six commands
listed above were rerun with h2 ba6b4e6e89849c480c7b1c5312aff539d0f1b658.
Update, metadata, successful-drain test (1 passed), client tests (69 passed),
and library tests (117 passed, six ignored) exited 0. Formatting exited 1 at
unchanged src/ext/mod.rs:57-65. Metadata and lock independently confirm exactly
one h2 package, version 0.4.19, at that full SHA.
`build-slot cargo clippy <overrides> --features full --lib --tests --locked -- -D warnings`
(with both config arguments after the external clippy subcommand) exited 101.
The exact baseline diagnostic files are inventoried below. The landing owner excludes these unchanged baseline
Clippy and formatting failures from W5d gates. No unrelated fixes, lint waiver
or issue is included. Every Cargo command used both h2 overrides and build-slot.

Baseline diagnostic file inventory: `src/body/incoming.rs`, `src/client/conn/http2.rs`, `src/client/dispatch.rs`, `src/common/date.rs`, `src/common/io/compat.rs`, `src/error.rs`, `src/ext/h1_reason_phrase.rs`, `src/ext/mod.rs`, `src/headers.rs`, `src/lib.rs`, `src/proto/h1/conn.rs`, `src/proto/h1/decode.rs`, `src/proto/h1/dispatch.rs`, `src/proto/h1/encode.rs`, `src/proto/h1/io.rs`, `src/proto/h1/role.rs`, `src/proto/h2/client.rs`, `src/upgrade.rs`.

Final audited h2 tip after its evidence-only commit: all seven commands above
(update, metadata, drain test, client tests, library tests, fmt and strict Clippy)
were rerun on macOS arm64 at hyper source tip
fa17d21963fd744c640535d1f2229c3f33d0cb61, with both h2 overrides set to
ba6b4e6e89849c480c7b1c5312aff539d0f1b658. Update/metadata/drain/client/lib exit 0;
drain 1 passed, client 69 passed, library 117 passed and six ignored. Formatting
exits 1 in unchanged src/ext/mod.rs; strict Clippy exits 101 in the baseline
files inventoried above. The owner excludes these unchanged-code failures from
the W5d gate; no repair or issue is included. Independent metadata and lock
inspection exits 0 and confirms exactly one h2 package, version 0.4.19, at that
full SHA. The approved mechanical departure uses this same full SHA for
`--precise` and `patch.crates-io.h2.rev`; Cargo interprets a git-patched
`--precise` as a revision, so `--precise 0.4.19` is not runnable. No h2 commit
followed this verification.


## Historical W5d fix8 readiness attempt — before approved h2 Error Clone

The native readiness error must be retained before dispatcher destruction, at
ClientTask::poll's existing h2 readiness Err branch after the ping-timeout guard.
The reviewed CloseReason latch has one private first writer and the public
SendRequest closed-readiness path is its sole reader; cloned senders share the
fixed association. No request scheduling, counted-stream result handling,
HTTP/1 path, timeout precedence or public signatures change.

Source committed as da4b62d0 (descendant of 93775f0), macOS arm64. Exact fix8
representation Arc<Mutex<Option<h2::Error>>> requires cloning h2::Error in both
remember and error. Pinned h2 ba6b4e6e89849c480c7b1c5312aff539d0f1b658 does not
implement Clone (its private Kind includes io::Error). The required new native
regression http2_poll_ready_retains_received_goaway therefore does not run:
`build-slot cargo --config 'patch.crates-io.h2.git="https://github.com/XiiTang/h2"' --config 'patch.crates-io.h2.rev="ba6b4e6e89849c480c7b1c5312aff539d0f1b658"' test --features full --test client http2_poll_ready_retains_received_goaway --locked`
exits 101 with E0599 at src/proto/h2/client.rs:43 (Option<h2::Error>: Clone
unsatisfied) and E0308 at :49 (expected h2::Error, found &h2::Error).
The real stream1/accepted-frame fixture includes nonzero and NO_ERROR GOAWAY,
cloned-sender readiness and no-received-frame local-drop controls; its assertions
are unverified until this compile blocker is resolved. No drive-error substitute,
error reconstruction, h2 patch or alternative representation has been invented.
This WIP tip must not replace the last buildable Boundless pin before review.

The same two h2 overrides were used for `build-slot cargo ... fmt --all`, exit 0.
Its unrelated src/ext/mod.rs baseline formatting change was restored. Existing
baseline fmt/Clippy exclusions and previous native regression results above remain
historical evidence, not a passing gate for this WIP. Required counted-stream,
capture-survives-Ok, client/lib and strict checks remain blocked by compilation.
No h2, lapin, fork boundless branch or Boundless dependency pin changed in fix8.

Follow-up source audit at 1eb6ee97, macOS arm64: `build-slot cargo --config 'patch.crates-io.h2.git="https://github.com/XiiTang/h2"' --config 'patch.crates-io.h2.rev="ba6b4e6e89849c480c7b1c5312aff539d0f1b658"' fmt --all --check`
exits 1 only for unchanged src/ext/mod.rs:57-65. With the same two overrides,
`metadata --features full --format-version 1 --locked` exits 0. Independent
metadata and lock inspection exits 0: one h2 0.4.19 at that full SHA. These
checks do not resolve the h2::Error Clone compile blocker or count as native
readiness regression passes. Boundless remains on its last buildable hyper pin.


## Readiness retention with approved h2 Error Clone (W5d T9)

The approved h2 Clone patch resolves the historical compilation blocker above.
Every command in this round selects full h2 SHA
`6fb69bafce0d270323bef733147739167863f6c2` via both overrides:
`--config 'patch.crates-io.h2.git="https://github.com/XiiTang/h2"'`
and `--config 'patch.crates-io.h2.rev="6fb69bafce0d270323bef733147739167863f6c2"'`.
The same full SHA is passed to `update -p h2 --precise`; no version substitution.
The latch remains Arc<Mutex<Option<h2::Error>>>: one private first writer in
ClientTask::poll, after ping-timeout priority and before dispatcher destruction;
public SendRequest::poll_ready's closed branch is the sole reader. Cloned
senders share this fixed association. Poisoned-lock panic behavior is retained
with descriptive expect calls, matching the crate's existing Clippy policy.

Evidence on macOS arm64, Rust1.98.1, source based on24a7d63b with the final
fixture slice comparison and lock-message adjustments committed here:

- `build-slot cargo <overrides> update -p h2 --precise 6fb69bafce0d270323bef733147739167863f6c2`:
  exit0. `metadata --features full --format-version 1 --locked`: exit0;
  metadata and lock contain one h2 package, version0.4.19 at that full SHA.
- `build-slot cargo <overrides> test --features full --test client --locked -- http2_poll_ready_retains_received_goaway http2_graceful_goaway_capture_survives_ok`:
  exit0, two passed. Nonzero/NO_ERROR received frames and local dispatcher drop
  all run; readiness facts come from its actual returned Error/source chain.
- `build-slot cargo <overrides> test --features full --test client --locked`:
  exit0,70 passed.
- `build-slot cargo <overrides> test --features full --lib --locked`:
  exit0,117 passed/six existing ignored, including both counted-stream tests.
- `build-slot cargo <overrides> build --features full --lib --locked`: exit0.
- `build-slot cargo clippy <overrides> --features full --lib --tests --locked -- -D warnings`:
  exit101, unchanged baseline two library/214 library-test diagnostics in the
  previously inventoried files. The two latch unwrap findings introduced in
  this WIP were corrected to expect; no remaining latch diagnostic, unrelated
  repair or lint waiver.
- `build-slot cargo <overrides> fmt --all --check`: exit1 only in unchanged
  src/ext/mod.rs:57-65. The owner-excluded baseline remains unmodified.

Command/fixture failures retained as historical evidence: the first newly
compilable native test compared Bytes to a byte array (E0277,exit101); comparing
its same contents as slices fixes that fixture typing without changing its
assertion. The first strict command placed --config before external clippy;
those options were not forwarded to cargo-clippy, which attempted registry
h2 0.4.20 and failed the locked check (exit101). An offline generation diagnostic
then selected registry h2 and failed with missing fork APIs (exit101). The
previous Cargo-generated isolated lock was restored intact, the approved
full-SHA update rerun (exit0), and clippy's two overrides placed after `clippy`,
where its parser forwards them. Locked Clippy then reaches the actual git h2
and baseline diagnostics above. Final metadata exits0 and confirms the sole
patched h2; the temporary registry resolution is not a regression pass or a
production pin. The first update against that registry diagnostic lock exited101
because --precise was interpreted as a registry version; the restored generated
lock fixes that mechanical setup without hand editing it.

No h2 commit follows this verification. Boundless must use this same h2 SHA
and the resulting full hyper work tip. No request lifecycle, IO result,
counted-stream scheduling or retry policy was changed.

## Client dispatch callback classification

Upstream v1.12.0 and the pinned v1.11.1-based tree distinguish a dropped
unresolved callback (private `User::DispatchGone`, no request) from cancellation
of a queued envelope (returned request). Readiness closure has its own kind.
Expose only the callback's discriminator via `Error::is_dispatch_gone`. Preserve
the error, its cause and the existing replay message. Boundless calls this at
the gRPC H2 `try_send_request` response edge in `src/protocols/grpc/transport.rs`
to observe the owning Link instead of reporting a Stream failure. The
dispatch regression exercises both actual native drops and readiness closure.

## HTTP/1 server parser and flush observations

Boundless must time a stalled upload while its consumer has an outstanding
read. It also needs the exact framing boundary for close-only input disposal
and a way to end an upload read while leaving a final response writable.
The public `Incoming` body gives payload frames after decoding. It cannot
report progress through chunk framing, incomplete framing after a receiver
refusal, or when an interim `100 Continue` actually finishes flushing.

Upstream uses `Incoming` receiver readiness to gate `100 Continue` before its
first poll, and permits read-ahead after that poll. On a parser or transport
error it closes the read state and returns that error through the Body channel.
If the receiver declines the Body, it tries one cheap drain and otherwise
closes the read side. The opt-in observer reports the parsed head and body
boundary, positive decoder input, blocked decoding and output flush. It uses
the same initial receiver gate even without `Expect`. Subsequent readiness
remains channel capacity. A supplied read refusal takes the existing decoder
error path and leaves the response writable. A pending interim flush does not
count as a decoder wait. A cheap discard retains Hyper's existing behavior and
still reports a confirmed framing boundary. Configurations without the observer
retain the original read and flush behavior. The observer implements no timer
or response policy.

Release 1.13.1 (`84e063d6`) queues an automatic `100 Continue` behind a
response body that is still buffered, instead of writing it into the headers
buffer ahead of that body. The observer marks the interim head pending in both
places it can be queued, and the mark clears only at the flush that writes it.
`observed_continue_behind_a_queued_body_waits_for_its_flush` queues the
interim head behind a response body and checks that the waiting upload is a
pause before that flush and a decoder wait after it. Upstream's
`conn_writes_continue_after_queued_response_body` and
`conn_buffers_continue_in_headers_when_queue_is_empty` keep the write order.

The v1.13.1 upstream source has no equivalent parser or flush observer. The
Boundless integration consumes these observations in its native HTTP listener.
The Linux focused witness
`proto::h1::conn::tests::observed_upload_stop_leaves_the_response_writable`
checks the received prefix, refusal and that a final head can still be written.
It passed on the patch against `d4d96689` with Boundless's h2 pin. The Boundless
peer tests cover independently withdrawing demand between frames.

## Direct HTTP/2 informational response selection

The direct HTTP/2 builder forwards `discard_informational_responses` to
h2. Boundless selects it for gRPC Links, whose response API exposes the
final head. Hyper's existing dispatcher passes h2 the request extensions.
A caller's private submission slot therefore stays with a queued envelope
and later follows the native h2 stream. Dropping the caller's future
does not dispose of the envelope. Upstream uses the same dispatcher
ownership and leaves interim heads to h2.

Pool run `rt-d9ef9599ce9f411ea1c9e0e147ed9733` tested `e5051189` on
macOS against h2 `e6f06709549c7ea844d851bda1563d318e502a6e`. All 191
selected library and client tests passed, including cancellation of an
empty queued envelope before dispatcher disposal. Strict Clippy reported
seven diagnostics in unchanged source under Rust 1.97.

## Bounded HTTP/2 submissions for the pooled outbound client

Upstream sends eagerly through the cloneable unbounded dispatcher. h2's peer
stream setting applies after this queue. The optional physical connection cap
keeps the request in its sender future until it owns a slot and passes that
slot to h2 when the request is opened. Its upload and response tasks retain
the same slot through disposal. Default senders still enqueue eagerly.

Upstream cancellation drops the response callback and resets an opened stream.
Canceling a new capacity waiter instead drops its unsent request. A native
GOAWAY wakes the dispatcher to collect h2's actual error before closing the
slot semaphore. The waiter receives the unsent request and that error even
while an accepted stream still uses the connection. An ordinary connection
drop also closes the semaphore.

Windows pool rt-2eb444fbb6604330ae6f57694dcbf820 passed 193 Hyper tests with
the selected h2 pin. The tests hold a native response across canceled and
waiting sends and check that GOAWAY wakes an unsent waiter while the accepted
body remains readable.

Both send entries use the same optional slot admission. The public
`send_request` uses upstream's non-retrying callback. A dispatch shutdown
disposes its unsent Body when the queue closes, even if the response future
stays unpolled. `try_send_request` keeps upstream's recoverable callback and
returns an unsent request in its error. The regression
`closing_h2_dispatch_disposes_the_unsent_body_without_polling_its_answer`
checks the two callbacks with and without the cap.

On Windows, pool run `rt-d783f80aa82c4a24957b152131b8f2f0` passed all 194
selected Hyper library and client tests at `db6296bb`, including the disposal
regression, with the selected h2 pin.

## Eager HTTP/2 admission and intact return

Boundless `src/protocols/grpc/endpoints.rs` and `grpc/transport.rs` need
immediate refusal and undelivered upload custody even with a parked response.
Upstream returns a future for both admission outcomes. `into_eager` requires
unlimited submission. Immediate failure gives the original request back
synchronously without running the hook. If an accepted envelope is drained or
dropped intact, its optional hook runs before the existing retry callback,
including after response cancellation. Dequeue disarms the hook. Existing
HTTP/1 and HTTP/2 submission, cancellation, returned-body accounting, retry
classification, timeouts and connection shutdown behavior are preserved.

The `eager_` tests in `src/client/dispatch.rs` and `tests/client.rs` cover
limited-mode exclusion, immediate refusal, parked and dropped responses,
closure before dequeue and dispatch loss after dequeue.

## Listener response trailers discovered during streaming

Boundless src/execution/native/exchange.rs sets LateTrailers for HTTP/1
responses whose trailer names can first become known after the head.
Upstream requires a declaration. The opt-in lets the chunk encoder emit
valid undeclared fields and repeated values. Field validity and the
client's trailer capability still apply. See the wire tests in
src/execution/native/state_validation.rs, especially
state_validation_http_late_trailers_survive_real_http1_encoding,
state_validation_http_trailers_survive_real_http1_encoding,
state_validation_http_trailers_require_client_capability and
state_validation_http_wire_trailers_honor_output_redaction.

## Final response transfer coding

Boundless Fetch and relay use Client::decoder for response framing.
On 1.13.1 an empty last member hid the last coding. RFC 9110 section
5.6.1.2 requires empty-member tolerance. Scan the accepted lines in
reverse, preserving the outgoing and server decisions. The normal chunk
decoder owns the end, trailers and extension limit. test_decoder_response
covers selection. In tests/client.rs, response_extension_limit_after_empty_list_members
checks the accepted head and the exact extension-limit cause on Incoming.
Its control receives the payload and both trailer values before peer close.
Reassess at the next Hyper release or
when a disclosable upstream resolution is available.

## Relayed trailer offers

Boundless src/host/runtime.rs composes TE trailers on forwarding. Its
reqwest request passes RelayTrailers only for that offer. Client::encode
adds the HTTP/1.1 Connection option required by RFC 9112 section 7.4.
Adding it before negotiation would cause HTTP/2 to strip TE as well.
relay_trailers_preserve_other_connection_options exercises the marked
wire output. The ordinary client trailer cases retain their supplied fields.

## HTTP/1 field spellings on forwarded responses

Hyper 1.13.1 records HTTP/1 names with preserve_header_case and already
encodes them per occurrence. Its private extension cannot be detached from
the read buffer or rebuilt after a proxy filters fields. Expose the opaque
HeaderCaseMap, ordered lookup, removal of a replaced group and checked
append. Derive the key from the validated spelling. Keep parsing, framing,
fallback, trailers and HTTP/2 unchanged.

Boundless reads the map in its Fetch transport and constructs a fresh one
for surviving response fields in the Listener. Ordinary COS clients read
specific spellings from case-sensitive dictionaries. The encoder test
selected_spellings_follow_values_and_leave_framing_to_the_encoder checks
validation, repeated fields, removal, fallback and generated length.
Recheck [#2695](https://github.com/hyperium/hyper/issues/2695) on upgrades.
The public API is still under design ([#3971](https://github.com/hyperium/hyper/pull/3971),
[#4203](https://github.com/hyperium/hyper/pull/4203)). Drop this patch when
a release supports detached reading and validated reconstruction.

## Keep-alive that counts received bytes (Boundless #3631)

Upstream 1.13.1 starts the keep-alive interval when a user takes a frame, and
closes the connection when a PING is not acknowledged within the timeout. On a
slow link the acknowledgement waits behind data the peer has already written,
so a connection whose data keeps arriving is closed, with every call on it.
Boundless gRPC's 2 MiB stream windows let more data wait ahead of it.

`client::conn::http2::Builder::keep_alive_reads` takes the transport's count of
received plaintext bytes. Boundless src/protocols/grpc/endpoints.rs sets it.
Selected, it changes these paths:

- The interval runs from the last received byte. Taking DATA, a head or
  trailers no longer restarts it, so reading buffered data cannot hide a silent
  peer.
- The timeout runs from the later of the PING and the last received byte.
  Upstream's fixed wait for the acknowledgement is dropped for this reason. A
  peer that keeps sending but no longer answers stays connected, and a break
  after a late byte is found later than upstream finds it. Callers bound that
  with their own deadlines.
- The connection reads before it checks the timer, so a byte already readable
  at the deadline counts. An ended connection reports its own end first.

One PING stays outstanding until it is acknowledged, as h2 requires. Without
the option, and on servers, every path is upstream's, including the order of
the timer and the read. The timeout error, connection close, `while_idle`,
GOAWAY, EOF and the adaptive window's own PINGs are unchanged in both cases.

This is a local choice of meaning, not an upstream defect. grpc-go and grpc-java
also treat received data as life, while upstream documents the acknowledgement.
Retire it if hyper offers an equivalent. tests/h2_keep_alive_reads.rs covers
trickled bytes with and without the option, a silent peer behind buffered data,
a late acknowledgement and a byte readable at the deadline. The upstream
keep-alive tests in tests/client.rs and tests/server.rs run unchanged.
