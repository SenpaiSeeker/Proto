# Patches in this fork

This repository is a fork of [`sanyok12345/teleproto`](https://github.com/sanyok12345/teleproto)
prepared for a deployment that runs **500 userbot clients + 1 parent bot in a
single Node.js process**. The fork is based on upstream **v1.234.0** (layer
234) and re-applies the non-blocking/scale fixes that still matter after
upstream's transport, media, update-manager and platform-domain refactor.

Everything else is upstream code.

## 1. Non-blocking GZIP decompression

`teleproto/tl/core/GZIPPacked.ts`, `teleproto/tl/core/RPCResult.ts`,
`teleproto/network/mtproto/MessageRouter.ts`, `teleproto/network/session/Session.ts`

Upstream 1.234 decompresses `gzip_packed` payloads with the synchronous
`cifrante` decompressor while routing incoming messages. Telegram gzips large update containers and RPC
results, so a single message could block the event loop for the duration of
the decompression.

The fork uses callback-based `zlib.unzip` behind `GZIPPacked.ungzip()`.
`GZIPPacked.fromReader()` now keeps the compressed bytes, `RPCResult` carries
the packed payload, and `MessageRouter.route()` awaits decompression before
parsing the inner object. `Session.receive()` awaits the router. No
synchronous `unzip` remains on the incoming-message path.

## 2. Non-blocking session persistence

`teleproto/sessions/FileStore.ts` (new) and `teleproto/sessions/StoreSession.ts`

Upstream `StoreSession` persists through `node-localstorage`, which writes
with `write-file-atomic.sync` — a temp file + `fsync` + rename **per key**,
synchronously. Loading/booting hundreds of file-backed sessions produced a
single 465 ms event-loop stall in the 1.230.1 deployment.

`FileStore` keeps the exact on-disk format (one file per key, the same
`encodeURIComponent`-based file names, the same JSON serialization) but:

- reads stay synchronous (`readFileSync`), because the session API is
  synchronous; reads are cheap and never fsync,
- writes are coalesced per key and flushed asynchronously with
  temp-file + async `fsync` + rename, so they never block the event loop,
- `StoreSession.flush()` is a durability barrier for callers that need to
  wait (shutdown, session export, file swap).

The on-disk key index is loaded lazily: opening a session only does a single
`statSync` to validate the path, and the directory scan happens on first use
of `length`/`key()`/`has()`. Sessions that read and write known keys — the
normal case — never scan at all. Keys written before the scan are merged into
the index when it loads, and the session directory is created asynchronously
on the first flush.

Sessions written by either implementation load correctly in the other; this
was verified in both directions with `setDC`, auth keys, per-DC auth keys and
`testServers`. Delete a session with `StoreSession.delete()` followed by
`await flush()` when the directory must be removed immediately.

`node-localstorage` (and its `@types`) is no longer a dependency. The
`platform/storage` node implementation now opens a `FileStore` too, so the
storage domain keeps the same on-disk format without pulling in the
synchronous writer.

## 3. Entity lookups served from memory

`teleproto/sessions/StoreSession.ts`

`StoreSession` used to answer every `getEntityRowsById` with a synchronous
`readFileSync` + `JSON.parse` off the entity file, and
`getEntityRowsByPhone/Username/Name` scanned every stored key on disk. With
hundreds of sessions resolving peers from updates and message bursts, those
sync reads ran on the event loop on the hot path.

`StoreSession` keeps entity rows in the same in-memory map `MemorySession`
uses: `processEntities` populates it while writing through to disk, lookups
hit the map first, and a single lazy disk scan backfills it the first time a
row is missing (which also loads rows persisted by previous runs). The row
shapes returned to callers are unchanged.

## 4. Backpressure on download writes

`teleproto/client/files/sinks.ts` and `teleproto/client/methods/downloads.ts`

Upstream 1.232 writes downloaded parts into the output sink and awaits the
sink. For a user-provided `WriteStream`, however, `write()` returns a boolean
and `await false` resolves immediately, so the download loop could keep
pulling parts as fast as the network delivered them and queue the whole file
in the stream buffer.

`WriterTarget` now uses `writeWithBackpressure()`: when a stream reports a
full buffer it waits for `drain` (or rejects on `error`) before the ordered
sink advances. Peak queued bytes stay bounded by the stream high-water mark
and the configured in-flight part count instead of growing with the file
size. `FileTarget` already awaits `FileHandle.write()`; `BufferTarget` writes
directly into its destination buffer.

`getProperFilename` (called for directory outputs) used `existsSync` plus
`lstatSync` per download; it is now an `async` function using the platform
`fs.isDirectoryAsync()`. Downloads no longer issue synchronous stats.

## 5. Backpressure on the socket write path

`teleproto/network/transport/socket/NetSocket.ts`,
`teleproto/network/transport/socket/WebSocketSocket.ts`,
`teleproto/network/connection/Connection.ts`,
`teleproto/network/connection/Obfuscation.ts`,
`teleproto/network/transport/MTProxyTransport.ts`

Upstream 1.232's `NetSocket.write()` called `net.Socket.write()` and returned
nothing, and `Connection.send()` did not await the write. A slow or congested
peer therefore let the send loop push every batched request into the socket's
userland buffer — with media parts of up to 1 MB per batch, a stalled
connection could accumulate megabytes per client.

`NetSocket.write()` is now async and waits for `drain` when the kernel buffer
is full. `WebSocketSocket.write()` applies the same idea using
`bufferedAmount` with a 1 MB high-water mark. `Connection`, the obfuscated
connection, fake-TLS MTProxy and the WebSocket transport await the write all
the way down, so one slow client pauses its own sender instead of growing an
unbounded buffer.

## 6. Media pipeline after upstream 1.232

Upstream 1.232 (kept in 1.233) replaced the old `MediaScheduler`/`OrderedWriter` pipeline with
`FileDownloader`, `FileUploader`, `ResourceManager` and per-DC session pools.
The old fork's 8x8 window and 4096 requests/s pacing constants no longer
exist upstream; the new pipeline bounds in-flight bytes through
`ResourceManager`, limits concurrent operations per DC, and awaits the output
sink.

The fork keeps the new upstream pipeline and adds the download-writer and
socket backpressure described above. The previous 1 GB/s media benchmark was
written against the removed 1.230.1 pipeline, so it is not a valid measurement
for 1.233.0. Re-baseline media throughput before making a new gigabit claim.

## 7. Stale channel update tracking

`teleproto/client/updates/ChannelUpdates.ts` and
`teleproto/client/methods/users.ts`

A channel tracker could outlive access to its channel. The old resolver
swallowed the failure and returned `undefined`; `fetchDifferenceOnce` only
logged a warning and left the PTS timer alive, so every retry repeated
`channels.GetChannels` and printed an error stack. In the observed deployment
this happened once per second for channel `2214771215` and later
`1457191159`.

Channel resolution is now classified:

- `CHANNEL_INVALID` and `CHANNEL_PRIVATE` drop the tracker immediately.
- other resolution failures retry with the existing backoff, then drop after
  three attempts.

`getInputEntity` logs those two expected errors at DEBUG and keeps the
original RPC error as the generic error's `cause`. This removes the runaway
timer/RPC loop and the repeated stack trace while leaving valid channel
difference processing unchanged. `sim/staleChannel.ts` covers invalid,
transient and valid resolution paths against the new `ChannelUpdates` class.

## 8. Long channel differences recover missed messages

`teleproto/client/updates/ChannelUpdates.ts`,
`teleproto/client/updates/UpdateManager.ts`, and
`teleproto/sessions/Abstract.ts`

Upstream answers `updates.getChannelDifference` with
`updates.channelDifferenceTooLong` when Telegram cannot fit the missed updates
into the 100-message user limit. Upstream only delivered messages newer than
an in-memory `lastMessageId`, then jumped to `dialog.pts`. On a fresh tracker
`lastMessageId` was `undefined`, so nothing was delivered at all and the
warning read `delivering 0 recent messages`.

The fork first retries `updates.getChannelDifference` with a larger limit
(`10000`, allowed by the API up to `100000`). Busy channels then return a full
`updates.channelDifference` with all missed messages and updates, so the PTS
moves to the server's value without skipping anything and without a warning.

The fork also keeps the per-channel last delivered message ID in the saved
update state. The new `channelLastMessageIds` field is optional, so sessions
written by older builds still load. Only when the larger limit is still too
long does the bounded history recovery run:

- messages already returned in `diff.messages` are delivered even when the
  tracker has no baseline (marked `missed: true`),
- older messages are fetched with `messages.getHistory` using
  `minId = lastMessageId` and `maxId = oldest message in diff.messages`,
  paged from newest to oldest,
- paging is bounded to 10 requests of 100 messages (and to a single page when
  there is no baseline). This keeps recovery predictable with 100 clients in
  one process instead of replaying an entire channel history,
- PTS still moves to `dialog.pts`, so the client ends up at the server's state.

The former `WARNING` line is now `DEBUG` and reports how many messages were
actually delivered, because reaching the fallback is expected on very busy
channels rather than an error.

`sim/channelTooLong.ts` covers the large-limit retry, history recovery with and
without a baseline, and the session round-trip for the new field.

## 9. Upload pacing and flood recovery

`teleproto/client/files/FileTransfers.ts`,
`teleproto/client/files/FileUploader.ts`, and
`teleproto/client/methods/uploads.ts`

Uploads moved small parts in parallel: `uploadFile` chose 64 KiB parts for
files up to roughly 64 MiB, and the default 16 MiB upload resource window let
up to 256 `upload.SaveBigFilePart` requests run at once. Telegram answers
non-Premium accounts with `FLOOD_PREMIUM_WAIT_15` (and regular
`FLOOD_WAIT_15`) under that burst. Each part had its own 60-second retry
budget, and every part retried independently while the other parts kept
firing, so parts exhausted the budget and aborted the whole upload.

Uploads are now coordinated through `FileTransfers.run`:

- `uploadFile` uses 512 KiB parts (still capped by the configured maximum),
  reducing the number of part requests by up to eight times.
- Upload RPCs pass through a shared concurrency gate. Non-Premium user
  accounts run one part at a time, bots run up to four, and Premium accounts
  run up to eight.
- A flood wait pauses every upload slot until the requested delay passes.
  Confirmed parts are not restarted. A single pause halves the concurrency
  once, and 32 consecutive successful parts raise it by one until the cap.
- Upload flood waits have a per-part 10-minute budget instead of the 60-second
  general retry budget. Floods longer than that fail immediately without
  stalling unrelated uploads. Abort signals still cancel both the RPC and a
  pending flood sleep with `MediaAbortError`.
- `FileUploader` aborts its own internal signal when any part fails, so queued
  parts release their upload slots and do not keep running after the upload
  promise has already rejected.

## Regression coverage

`sim/staleChannel.ts` runs against the 1.233 update manager:

```bash
/root/TgUserBot/node_modules/.bin/tsx sim/staleChannel.ts
# stale channel regression: OK
```

`sim/channelTooLong.ts` covers long-difference recovery:

```bash
/root/TgUserBot/node_modules/.bin/tsx sim/channelTooLong.ts
# channel too long recovery: OK
```

`sim/scale500.ts` was updated for the 1.233 network stack. It builds 500
clients over an in-process connection, runs a ping storm, exercises async
GZIP, writes and loads 500 file-backed sessions, performs 200k entity lookups,
and drives 500 slow download sinks plus a slow TCP peer. It reports no
blocking I/O on this host:

```bash
npx tsx sim/scale500.ts --clients=500 --seconds=5 --sessions=500
# VERDICT: no blocking I/O detected
```

`sim/entityCacheMemory.ts` still measures the entity-cache memory bound. The
old 1.230.1 media throughput harness is archived under `sim/legacy/` because
it imports the removed `MediaScheduler`/`OrderedWriter` APIs. A new 1.233
media baseline is still needed before making a gigabit-per-second claim.

## Related fix outside this repository

The same investigation found that the dominant boot stall did **not** come
from teleproto's network stack. It was `crypto.pbkdf2Sync` run once per SQLite
connection (~57 s of synchronous CPU for 501 connections). That fix — a
process-wide cipher cache and a shared, reference-counted DB connection —
lives in the application repository, not here.

## 10. Retry refused upload parts

`teleproto/client/files/FileTransfers.ts`

Telegram can answer `upload.SaveBigFilePart` / `upload.SaveFilePart` with
`Bool(false)` instead of an RPC error. `FileUploader` treated that as a fatal
`Telegram refused upload part N`, aborting an entire upload after hundreds of
parts had already succeeded.

`FileTransfers.run` now converts a non-`true` upload result into an internal
`UPLOAD_PART_REFUSED` failure and retries the same part through the existing
exponential backoff and 60-second retry budget. This gives up to six attempts
over 31 seconds while still respecting upload concurrency, flood pauses, and
abort cancellation. After the budget is exhausted the same part-numbered
message is surfaced. Non-upload transfers are unchanged.


## 11. Health-aware upload sessions and part timeout

`teleproto/client/files/FileTransfers.ts` and `FileTransfers.d.ts`

Non-Premium uploads run one part at a time, but `FileTransfers.slot` picked
randomly among equal-load upload session slots. Each 512 KiB part could land
on a different degraded TCP connection and stall for tens of seconds even
when healthy upload slots were idle.

Upload requests now choose slots by health:

- The last slot that completed a part quickly stays preferred, keeping an
  upload on one stable healthy TCP connection instead of hopping between
  connections on every part.
- A part that takes longer than 8 seconds still succeeds, but that slot is
  cooled down and the next part moves to another healthy slot.
- Failed parts cool the slot down with exponential backoff up to five minutes
  and clear the preferred slot. Penalized slots are skipped while any healthy
  slot is free; if all slots are cooling down, the one expiring soonest is
  used. Slot load still takes priority, so concurrent Premium and bot uploads
  stay spread across slots.
- Each upload part RPC has a 30-second response timeout. On timeout the
  pending request is cancelled with `RpcDropAnswer` (when it was already
  assigned a message id) and retried on a healthy slot through the existing
  exponential backoff, bounded by a two-minute stall budget per part. Abort
  signals still cancel both the pending request and the timeout timer.
  Non-upload transfers are unchanged.

`FileTransferOptions` adds optional `uploadPartTimeoutMs` and
`uploadSlowPartMs` overrides for tests; production defaults stay at 30 seconds
and 8 seconds.


## 12. Retry lifecycle logging for transient Telegram internal errors

`teleproto/client/rpc/invoke.ts`

`invoke` already retries retryable Telegram server failures up to
`requestRetries` (five attempts with two-second pauses). However,
`telegramInternalErrors` logged a `WARNING` for every failed attempt before the
retry loop ran, so a single transient `PersistentTimestampOutdatedError` from
`updates.GetChannelDifference` produced an alarming warning even when the next
attempt succeeded two seconds later. A live audit captured 885
channel-difference invocations succeeding with no outer difference failures;
the two captured warnings were first-attempt failures that recovered on the
next attempt. The error is a transient Telegram server-side internal
replication issue and upstream clients also retry it.

The retry policy now distinguishes attempt-level retries from terminal
failure:

- Each retried internal error is logged at `INFO` with the error class,
  request class, and failed-attempt count (`failed attempt N/M`) before the
  existing two-second pause. The event stays visible in normal `INFO` logs; it
  is not muted or hidden.
- If all retries are exhausted, `invoke` logs one `WARNING` with the error
  class, request class, and total attempts, then rethrows the original error
  unchanged.
- Retry counts, the two-second delay, error classification, options, and
  thrown errors are unchanged.

`scripts/verifyInvokeRetries.ts` covers recovery on retry, terminal exhaustion
after the configured attempts, non-internal errors passing through without
retry logging, and preservation of the original thrown error object.
