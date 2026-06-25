# JetStream Re-port — Design

**Date:** 2026-06-25
**Branch:** `feature/jetstream` (reset onto `upstream/main` @ `3227d86`)
**Status:** Approved (pending spec review)

## Background

The `feature/jetstream` branch was rebased onto `upstream/main`. Of its 9 commits, 8 are
already upstream in refactored form (JWT/NKey auth, nonce field, parser hyphen/underscore
support) and were abandoned with no behavioral regression (verified: upstream's
`decodeSeed`/`signNonceWithSeed` is a strict superset, including CRC16 + prefix validation
and base64url signatures). The only genuinely-new work is **JetStream**, which never landed
upstream.

The old JetStream code (preserved on `backup/jetstream-pre-rebase` at
`client/JetStream.hs` and `client/JetStream/Types.hs`) was written against an API surface
that no longer exists. Upstream restructured into `internal/Plumbing` (transport/protocol)
and `internal/Policy` (auth/routing/pub-sub policy), adopted an attoparsec parser backend,
and — critically — **removed the synchronous `requestSync`** the old JetStream depended on.
The new public `Client` (`client/API.hs`) offers only asynchronous, callback-based
request/reply (`publish` + `withReplyCallback`, or `request`), with no blocking/timeout
variant.

This is therefore a **re-port**, not a replay: the types move over verbatim, but the
request machinery must be rebuilt on the new public API.

## Goals

- Restore the JetStream feature at 1:1 parity with the old surface.
- Improve `jsFetch` to use a proper batch `FetchRequest` (was a one-message-at-a-time loop).
- Keep changes to upstream core code minimal and additive, to reduce future merge conflict.

## Non-goals

- No KV / Object Store / ordered-consumer / push-consumer features (not in the old surface).
- No changes to upstream auth, parser, or pipeline code.

## Architecture

JetStream is a **client-level feature** layered entirely on the public `Client` API. It does
not reach into `internal/`.

```
client/JetStream/Types.hs   -- pure aeson types (ported verbatim from backup)
client/JetStream.hs         -- context, errors, operations; uses public Client + local jsRequestSync
client/API.hs               -- (core, additive) new withReplyTo publish option
internal/Policy/Publish/Config.hs -- (core, additive) replyTo field on PublishConfig
client/Client.hs            -- (core, additive) publishClient honors explicit replyTo
```

### Component: `JetStream/Types.hs` (ported verbatim)

Pure `aeson` `ToJSON`/`FromJSON` types, no internal dependencies, copied unchanged from the
backup branch:

- `ApiError`, `ApiResponse a`
- `PubAck`
- `RetentionPolicy`, `StorageType`, `DiscardPolicy`, `AckPolicy`, `DeliverPolicy`, `ReplayPolicy`
- `StreamConfig`, `StreamState`, `StreamInfo`
- `ConsumerConfig`, `ConsumerInfo`
- `DeleteResponse`
- `FetchRequest` (`batch`, `expires`, `no_wait`)
- `JsMsg` (`jmSubject`, `jmPayload`, `jmHeaders`, `jmReplyTo`)

### Component: core `withReplyTo` (additive)

The new public API can only attach an *auto-generated* reply inbox that unsubscribes after
one message (`publishClient` in `client/Client.hs`). A batch `FetchRequest` returns N
messages to a single inbox, so JetStream needs to publish with an **explicit** reply subject
it is already subscribed to.

Change (additive, defaults preserve current behavior):

- `internal/Policy/Publish/Config.hs`: extend `PublishConfig` with an explicit `replyTo ::
  Maybe Subject` (defaulting to `Nothing`).
- `client/API.hs`: export `withReplyTo :: Subject -> PublishOption`.
- `client/Client.hs` `publishClient`: when an explicit `replyTo` is set, use it directly (no
  auto-inbox, no auto-subscribe/unsub). When unset, behavior is unchanged. Explicit
  `replyTo` and `withReplyCallback` are mutually exclusive by convention; if both are given,
  the explicit `replyTo` wins and no auto-subscription is created.

### Component: `jsRequestSync` (local to JetStream)

Blocking request/reply built purely on the public API:

```
jsRequestSync client subj mPayload mHeaders timeout = do
  box   <- newEmptyTMVarIO
  publish client subj
    ([withReplyCallback (atomically . tryPutTMVar box)]
      ++ maybe [] (pure . withPayload) mPayload
      ++ maybe [] (pure . withHeaders) mHeaders)
  timer <- registerDelay (toMicros timeout)
  atomically $ (Just <$> takeTMVar box)
               `orElse` (readTVar timer >>= \e -> if e then pure Nothing else retry)
```

Returns `Maybe MsgView` (`Nothing` = timeout). The auto-inbox + unsub-after-1 from
`withReplyCallback` is exactly request/reply semantics for single-reply API calls.

### Component: `JetStream.hs` operations

- `jetStream :: Client -> JetStreamContext` — prefix `$JS.API`, default timeout 5s.
- `jsRequest` — `jsRequestSync` to `$JS.API.<subject>`, decode `ApiResponse a`, map
  `error`/`data` to `Either JetStreamError a`.
- `createStream` / `deleteStream` / `streamInfo` — `STREAM.CREATE.<name>` /
  `STREAM.DELETE.<name>` / `STREAM.INFO.<name>`.
- `createConsumer` / `deleteConsumer` / `consumerInfo` — `CONSUMER.CREATE.*` /
  `CONSUMER.DURABLE.CREATE.*` (subject chosen by name/durable/filter), `CONSUMER.DELETE.*`,
  `CONSUMER.INFO.*`.
- `jsPublish` — publish to the stream subject with `JsPubOpt` expect-headers
  (`Nats-Msg-Id`, `Nats-Expected-*`), wait for `PubAck` via `jsRequestSync`.
- `jsFetch` — **true batch**: subscribe to a fresh inbox, publish a JSON `FetchRequest`
  (`batch`, `expires`, `no_wait`) to `CONSUMER.MSG.NEXT.<stream>.<consumer>` with
  `withReplyTo inbox`, collect up to `batch` messages into a `TVar` until count reached or
  the fetch deadline elapses, then unsubscribe. Returns `[JsMsg]`.
- `jsAck` / `jsNak` / `jsTerm` / `jsInProgress` — `publish` to `jmReplyTo` with
  `+ACK` / `-NAK` / `+TERM` / `+WPI`.

## Data flow

```
JS op → encode JSON body → jsRequestSync / publish over $JS.API.* (or stream subject)
      → reply inbox → decode JSON → typed Either JetStreamError result
```

`jsFetch` differs: one request → many replies to an explicit inbox, gathered by a temporary
subscription bounded by `batch` and `expires`.

## Error handling

```
data JetStreamError = JsApiError ApiError      -- server returned an API error object
                    | JsTimeout                -- registerDelay elapsed with no reply
                    | JsDecodeError String      -- response body failed to decode
                    | JsNoPayload               -- reply had no body (e.g. no-responder)
```

Default connection has `no_responders = Just True`; a no-responder reply is an empty
message → surfaced as `JsNoPayload`.

## Testing strategy (TDD — failing tests first)

- **Unit** `test/Unit/JetStream/TypesSpec.hs` (ported): JSON encode/decode round-trips and
  decode of representative server responses (`PubAck`, `StreamInfo`, `ConsumerInfo`,
  `ApiResponse` with error). Runs in the pure `unit-test` suite.
- **Unit** for `withReplyTo`: assert the enqueued `Pub` carries the explicit `replyTo` and
  that no auto reply-subscription is registered when `withReplyTo` is used.
- **System** `test/System/JetStreamSpec.hs`: against a JetStream-enabled NATS container
  (`-js`), wired into the restructured `test/System` harness. End-to-end: create stream →
  `jsPublish` → `createConsumer` → `jsFetch` → `jsAck`. Requires `-fimpure`.

## Risks / open points

- `publishClient` change must preserve existing behavior exactly when `replyTo`/callback are
  unset — covered by existing pub/sub tests plus the new `withReplyTo` unit test.
- The `test/System` harness was restructured upstream; wiring the JetStream system spec in
  (and enabling `-js` on the test container) is the least-certain mechanical step and is
  called out as its own plan task.
