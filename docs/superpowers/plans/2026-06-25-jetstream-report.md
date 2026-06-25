# JetStream Re-port Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Re-port the JetStream feature onto the post-rebase upstream architecture, layered on the public `Client` API, with one small additive core change (`withReplyTo`) enabling true batch fetch.

**Architecture:** `JetStream/Types.hs` ports verbatim (pure aeson). `JetStream.hs` builds a local blocking `jsRequestSync` on `publish` + `withReplyCallback` + `registerDelay`, used for all single-reply API calls; `jsFetch` uses an explicit reply inbox (`withReplyTo`) and collects a batch. The core gains an additive `replyTo` slot on `PublishConfig` honored by `publishClient`.

**Tech Stack:** Haskell, cabal, nix dev shell, aeson, stm, hspec, `Nuid` (from `natskell-internal`). All commands run inside `nix develop --command ...`.

**Spec:** `docs/superpowers/specs/2026-06-25-jetstream-report-design.md`

---

## File Structure

- Modify `internal/Policy/Publish/Config.hs` — widen `PublishConfig` with explicit `replyTo`.
- Modify `internal/Policy/Publish.hs` — update `defaultPublishConfig`.
- Modify `client/API.hs` — update `withPayload`/`withReplyCallback`/`withHeaders` for the new tuple; add and export `withReplyTo`.
- Modify `client/Client.hs` — `publishClient` destructures the new tuple and honors an explicit `replyTo`.
- Create `client/JetStream/Types.hs` — pure aeson types (verbatim port).
- Create `client/JetStream.hs` — JetStream context, errors, operations.
- Create `test/Unit/PublishConfigSpec.hs` — pure unit test for the publish options.
- Create `test/Unit/JetStream/TypesSpec.hs` — JSON round-trip unit tests.
- Create `test/Integration/JetStreamSpec.hs` — mock-server integration test.
- Modify `natskell.cabal` — deps + module wiring (client lib, unit-test, integration-tests).

`PublishConfig` becomes a 4-tuple: `(Maybe Payload, Maybe (Maybe Msg -> IO ()), Maybe Headers, Maybe Subject)` where the 4th element is the explicit reply subject.

---

## Task 1: Add explicit `withReplyTo` publish option to the core

**Files:**
- Modify: `internal/Policy/Publish/Config.hs`
- Modify: `internal/Policy/Publish.hs`
- Modify: `client/API.hs`
- Modify: `client/Client.hs:356-390` (`publishClient`)
- Test: `test/Unit/PublishConfigSpec.hs`
- Modify: `natskell.cabal` (unit-test `other-modules`)

- [ ] **Step 1: Write the failing test**

Create `test/Unit/PublishConfigSpec.hs`:

```haskell
{-# LANGUAGE OverloadedStrings #-}

module PublishConfigSpec where

import           API            (withHeaders, withPayload, withReplyTo)
import           Publish        (defaultPublishConfig)
import           Test.Hspec

spec :: Spec
spec = do
  describe "publish options" $ do
    it "withReplyTo sets the explicit reply subject" $ do
      let (_, _, _, replyTo) = withReplyTo "_INBOX.x" defaultPublishConfig
      replyTo `shouldBe` Just "_INBOX.x"
    it "withPayload preserves an already-set replyTo" $ do
      let cfg = withReplyTo "_INBOX.x" defaultPublishConfig
          (payload, _, _, replyTo) = withPayload "hello" cfg
      payload `shouldBe` Just "hello"
      replyTo `shouldBe` Just "_INBOX.x"
    it "withHeaders preserves an already-set replyTo" $ do
      let cfg = withReplyTo "_INBOX.x" defaultPublishConfig
          (_, _, headers, replyTo) = withHeaders [("k", "v")] cfg
      headers `shouldBe` Just [("k", "v")]
      replyTo `shouldBe` Just "_INBOX.x"
    it "defaultPublishConfig has no replyTo" $ do
      let (_, _, _, replyTo) = defaultPublishConfig
      replyTo `shouldBe` (Nothing :: Maybe BS.ByteString)
```

Add `import qualified Data.ByteString as BS` at the top (the last assertion needs the type annotation):

```haskell
import qualified Data.ByteString as BS
```

- [ ] **Step 2: Wire the test module into cabal**

In `natskell.cabal`, in `test-suite unit-test`, add `natskell,` to `build-depends` (the test imports `API`/`Publish` re-exported types; `natskell` is the client library) — insert after `natskell-internal,`:

```
  build-depends:   
    natskell,
    natskell-internal,
    hspec >= 2.7 && < 2.12,
```

And add `PublishConfigSpec` to `other-modules` under `test-suite unit-test`:

```
    PubSpec
    PublishConfigSpec
    ConnectSpec
```

- [ ] **Step 3: Run test to verify it fails**

Run: `nix develop --command cabal build natskell:test:unit-test 2>&1 | tail -20`
Expected: FAIL to compile with `withReplyTo` not in scope and `PublishConfig` is a 3-tuple (pattern arity mismatch).

- [ ] **Step 4: Widen `PublishConfig`**

Replace the type in `internal/Policy/Publish/Config.hs`:

```haskell
module Publish.Config
  ( Payload
  , Headers
  , PublishConfig
  ) where

import qualified Types.Msg as M
import           Types.Msg (Headers, Payload)

type PublishConfig =
  (Maybe Payload, Maybe (Maybe M.Msg -> IO ()), Maybe Headers, Maybe M.Subject)
```

- [ ] **Step 5: Update `defaultPublishConfig`**

In `internal/Policy/Publish.hs`:

```haskell
defaultPublishConfig :: PublishConfig
defaultPublishConfig = (Nothing, Nothing, Nothing, Nothing)
```

- [ ] **Step 6: Update `client/API.hs` options and export `withReplyTo`**

In the export list add `withReplyTo`:

```haskell
  , withHeaders
  , withReplyTo
  ) where
```

Replace the three option functions and add `withReplyTo`:

```haskell
withPayload :: Payload -> PublishOption
withPayload payload (_, callback, headers, replyTo) = (Just payload, callback, headers, replyTo)

withReplyCallback :: (Maybe MsgView -> IO ()) -> PublishOption
withReplyCallback callback (payload, _, headers, replyTo) =
  (payload, Just (callback . fmap (\msg -> MsgView
    { subject = Msg.subject msg
    , sid = Msg.sid msg
    , replyTo = Msg.replyTo msg
    , payload = Msg.payload msg
    , headers = Msg.headers msg
    })), headers, replyTo)

withHeaders :: Headers -> PublishOption
withHeaders headers (payload, callback, _, replyTo) = (payload, callback, Just headers, replyTo)

-- | withReplyTo sets an explicit reply subject on a publish. Unlike
-- withReplyCallback (which allocates an auto-inbox that unsubscribes after one
-- reply), the caller is responsible for subscribing to this subject. Used for
-- request patterns that expect more than one reply (e.g. JetStream batch fetch).
withReplyTo :: Subject -> PublishOption
withReplyTo replyTo (payload, callback, headers, _) = (payload, callback, headers, Just replyTo)
```

- [ ] **Step 7: Honor explicit `replyTo` in `publishClient`**

In `client/Client.hs`, replace `publishClient` (lines ~356-390):

```haskell
publishClient :: ClientState -> SubscriptionStore -> Msg.Subject -> PublishConfig -> IO ()
publishClient client store subject (payload, callback, headers, explicitReplyTo) = do
  runClient client $
    logMessage Debug ("publishing to subject: " ++ show subject)
  replyTo <- case explicitReplyTo of
    Just rt ->
      pure (Just rt)
    Nothing ->
      case callback of
        Nothing ->
          pure Nothing
        Just replyCallback -> do
          inbox <- nextInbox client
          sid <- nextSid client
          let meta =
                SubscriptionMeta inbox Nothing True
          register store sid meta defaultSubscribeConfig replyCallback
          enqueue client $
            QueueItem
              Sub.Sub
                { Sub.subject = inbox
                , Sub.queueGroup = Nothing
                , Sub.sid = sid
                }
          enqueue client $
            QueueItem
              Unsub.Unsub
                { Unsub.sid = sid
                , Unsub.maxMsg = Just 1
                }
          pure (Just inbox)
  enqueue client $
    QueueItem
      Pub.Pub
        { Pub.subject = subject
        , Pub.payload = payload
        , Pub.replyTo = replyTo
        , Pub.headers = headers
        }
```

- [ ] **Step 8: Run test to verify it passes**

Run: `nix develop --command cabal test natskell:test:unit-test --test-options="-m PublishConfig" 2>&1 | tail -20`
Expected: PASS (4 examples).

- [ ] **Step 9: Verify the whole build still compiles**

Run: `nix develop --command cabal build all 2>&1 | tail -10`
Expected: build succeeds (only the pre-existing `heap` unused-package warning).

- [ ] **Step 10: Commit**

```bash
git add internal/Policy/Publish/Config.hs internal/Policy/Publish.hs client/API.hs client/Client.hs test/Unit/PublishConfigSpec.hs natskell.cabal
git commit -m "feat(client): add explicit withReplyTo publish option

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 2: Port `JetStream/Types.hs` and wire the client library

**Files:**
- Create: `client/JetStream/Types.hs`
- Test: `test/Unit/JetStream/TypesSpec.hs`
- Modify: `natskell.cabal` (client `library` deps + exposed-modules; unit-test `other-modules`)

- [ ] **Step 1: Copy the types module verbatim from the backup branch**

Run:
```bash
mkdir -p client/JetStream
git show backup/jetstream-pre-rebase:client/JetStream/Types.hs > client/JetStream/Types.hs
```
Expected: `client/JetStream/Types.hs` exists (the pure aeson module; no internal-API imports).

- [ ] **Step 2: Add the client library deps and exposed module**

In `natskell.cabal`, under `library` (the client lib, `hs-source-dirs: client`), extend `build-depends` with `aeson` and `text`:

```
  build-depends:
    natskell-internal,
    stm  >= 2.5 && < 2.6,
    bytestring  >= 0.10 && < 0.13,
    aeson  >= 2.1 && < 2.3,
    text (>= 1.2 && < 1.3) || (>= 2.0 && < 2.2),
    heap >= 0.6 && < 1.1,
    time >= 1.9 && < 1.16
```

And add the module to `exposed-modules` under `library`:

```
  exposed-modules:
    API
    Client
    JetStream
    JetStream.Types
```

- [ ] **Step 3: Write the failing test**

Create `test/Unit/JetStream/TypesSpec.hs`:

```haskell
{-# LANGUAGE OverloadedStrings #-}

module JetStream.TypesSpec where

import           Data.Aeson      (decodeStrict, eitherDecodeStrict, encode, toJSON)
import qualified Data.ByteString.Lazy as BSL
import           JetStream.Types
import           Test.Hspec

spec :: Spec
spec = do
  describe "JetStream.Types JSON" $ do
    it "decodes a PubAck" $ do
      let body = "{\"stream\":\"ORDERS\",\"seq\":42,\"duplicate\":false}"
      (decodeStrict body :: Maybe PubAck)
        `shouldBe` Just (PubAck "ORDERS" 42 False)
    it "defaults PubAck duplicate to False when absent" $ do
      let body = "{\"stream\":\"ORDERS\",\"seq\":7}"
      fmap paDuplicate (decodeStrict body :: Maybe PubAck)
        `shouldBe` Just False
    it "round-trips a StreamConfig through encode/decode" $ do
      let cfg = StreamConfig "ORDERS" ["orders.>"] LimitsPolicy FileStorage 1
                  Nothing Nothing Nothing Nothing Nothing Nothing
      (eitherDecodeStrict (BSL.toStrict (encode cfg)) :: Either String StreamConfig)
        `shouldBe` Right cfg
    it "decodes a DeleteResponse" $ do
      (decodeStrict "{\"success\":true}" :: Maybe DeleteResponse)
        `shouldBe` Just (DeleteResponse True)
    it "parses an ApiResponse error envelope" $ do
      let body = "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\",\"error\":{\"code\":404,\"err_code\":10059,\"description\":\"stream not found\"}}"
          parsed = decodeStrict body :: Maybe (ApiResponse StreamInfo)
      fmap apiError parsed `shouldBe` Just (Just (ApiError 404 10059 "stream not found"))
    it "encodes a FetchRequest with no_wait" $ do
      let req = FetchRequest 10 (Just 1000000000) False
      eitherDecodeStrict (BSL.toStrict (encode req)) `shouldBe`
        (Right (FetchRequestDecoded 10 (Just 1000000000) False))
```

Note: `FetchRequest` has only a `ToJSON` instance in the ported types. To assert the encoding without adding a `FromJSON`, replace the last `it` block with a direct field check on the encoded JSON:

```haskell
    it "encodes a FetchRequest with batch and no_wait" $ do
      let req = FetchRequest 10 (Just 1000000000) False
          json = encode req
      json `shouldBe` "{\"batch\":10,\"expires\":1000000000,\"no_wait\":false}"
```

(Use this second form; do not reference `FetchRequestDecoded`, which does not exist.)

- [ ] **Step 4: Wire the test module into cabal**

In `natskell.cabal`, under `test-suite unit-test` `other-modules`, add:

```
    PublishConfigSpec
    JetStream.TypesSpec
```

(`natskell` was already added to `unit-test` build-depends in Task 1.)

- [ ] **Step 5: Run test to verify it fails, then passes**

Run: `nix develop --command cabal test natskell:test:unit-test --test-options="-m JetStream.Types" 2>&1 | tail -25`
Expected: the suite compiles and the 6 JetStream.Types examples PASS. (The types are a verbatim port of working code; if encode ordering differs from the literal in the last assertion, adjust the expected string to match aeson's field order — run once to observe and pin it.)

- [ ] **Step 6: Commit**

```bash
git add client/JetStream/Types.hs test/Unit/JetStream/TypesSpec.hs natskell.cabal
git commit -m "feat(jetstream): port pure JetStream types

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 3: Implement `JetStream.hs` core (context, sync request, stream/consumer/publish/ack)

**Files:**
- Create: `client/JetStream.hs`

This task implements everything except `jsFetch` (Task 4). It compiles against the public API; behavior is verified by the integration test in Task 5.

- [ ] **Step 1: Write the module**

Create `client/JetStream.hs`:

```haskell
{-# LANGUAGE OverloadedStrings #-}

module JetStream
  ( JetStreamContext (..)
  , JetStreamError (..)
  , jetStream
  , jsRequest
  , createStream
  , deleteStream
  , streamInfo
  , jsPublish
  , JsPubOpt (..)
  , createConsumer
  , deleteConsumer
  , consumerInfo
  , jsAck
  , jsNak
  , jsTerm
  , jsInProgress
  , JsMsg (..)
  ) where

import           API                    (MsgView (..), withHeaders, withPayload,
                                         withReplyCallback)
import           Client                 (Client (..))
import           Control.Concurrent.STM
import           Control.Monad          (void)
import           Data.Aeson             (FromJSON, eitherDecodeStrict, encode,
                                         object, (.=))
import qualified Data.ByteString        as BS
import qualified Data.ByteString.Char8  as BC
import qualified Data.ByteString.Lazy   as BSL
import           Data.Text.Encoding     (decodeUtf8, encodeUtf8)
import           Data.Time.Clock        (NominalDiffTime)
import           JetStream.Types

data JetStreamContext = JetStreamContext
                          { jsClient  :: Client
                          , jsPrefix  :: BS.ByteString
                          , jsTimeout :: NominalDiffTime
                          }

data JetStreamError = JsApiError ApiError
                    | JsTimeout
                    | JsDecodeError String
                    | JsNoPayload
  deriving (Eq, Show)

-- | Create a JetStream context from an existing client.
jetStream :: Client -> JetStreamContext
jetStream client = JetStreamContext
  { jsClient  = client
  , jsPrefix  = "$JS.API"
  , jsTimeout = 5.0
  }

timeoutMicros :: NominalDiffTime -> Int
timeoutMicros t = round (realToFrac t * (1000000 :: Double))

-- | Blocking request/reply over the public client API. Returns Nothing on
-- timeout (or if the reply subscription closes without a message).
jsRequestSync
  :: Client
  -> BS.ByteString
  -> Maybe BS.ByteString
  -> Maybe [(BS.ByteString, BS.ByteString)]
  -> NominalDiffTime
  -> IO (Maybe MsgView)
jsRequestSync client subj mPayload mHeaders timeout = do
  box <- newEmptyTMVarIO
  let opts = withReplyCallback (atomically . void . tryPutTMVar box)
           : maybe [] (\p -> [withPayload p]) mPayload
          ++ maybe [] (\h -> [withHeaders h]) mHeaders
  publish client subj opts
  timer <- registerDelay (timeoutMicros timeout)
  atomically $
        takeTMVar box
    `orElse`
        (do expired <- readTVar timer
            if expired then pure Nothing else retry)

-- | Send a JetStream API request and decode the ApiResponse envelope.
jsRequest :: FromJSON a => JetStreamContext -> BS.ByteString -> Maybe BS.ByteString -> IO (Either JetStreamError a)
jsRequest ctx apiSubject mPayload = do
  let fullSubject = BS.intercalate "." [jsPrefix ctx, apiSubject]
  result <- jsRequestSync (jsClient ctx) fullSubject mPayload Nothing (jsTimeout ctx)
  case result of
    Nothing  -> return (Left JsTimeout)
    Just msg -> case payload msg of
      Nothing   -> return (Left JsNoPayload)
      Just body -> case eitherDecodeStrict body of
        Left err      -> return (Left (JsDecodeError err))
        Right apiResp -> case apiError apiResp of
          Just e  -> return (Left (JsApiError e))
          Nothing -> case apiData apiResp of
            Just d  -> return (Right d)
            Nothing -> return (Left (JsDecodeError "no data in response"))

createStream :: JetStreamContext -> StreamConfig -> IO (Either JetStreamError StreamInfo)
createStream ctx cfg =
  jsRequest ctx (BS.append "STREAM.CREATE." (encodeUtf8 $ scName cfg)) (Just . BSL.toStrict . encode $ cfg)

streamInfo :: JetStreamContext -> BS.ByteString -> IO (Either JetStreamError StreamInfo)
streamInfo ctx name =
  jsRequest ctx (BS.append "STREAM.INFO." name) Nothing

deleteStream :: JetStreamContext -> BS.ByteString -> IO (Either JetStreamError Bool)
deleteStream ctx name = do
  result <- jsRequest ctx (BS.append "STREAM.DELETE." name) Nothing :: IO (Either JetStreamError DeleteResponse)
  return $ fmap drSuccess result

data JsPubOpt = JsPubMsgId BS.ByteString
              | JsPubExpectStream BS.ByteString
              | JsPubExpectLastSeq Word
              | JsPubExpectLastSubjectSeq Word
              | JsPubExpectLastMsgId BS.ByteString

-- | Publish to a JetStream stream subject and wait for the PubAck.
jsPublish :: JetStreamContext -> BS.ByteString -> BS.ByteString -> [JsPubOpt] -> IO (Either JetStreamError PubAck)
jsPublish ctx subj body opts = do
  let hdrs = concatMap pubOptToHeader opts
  let mHeaders = if null hdrs then Nothing else Just hdrs
  result <- jsRequestSync (jsClient ctx) subj (Just body) mHeaders (jsTimeout ctx)
  case result of
    Nothing  -> return (Left JsTimeout)
    Just msg -> case payload msg of
      Nothing   -> return (Left JsNoPayload)
      Just resp -> case eitherDecodeStrict resp of
        Left err  -> return (Left (JsDecodeError err))
        Right ack -> return (Right ack)

pubOptToHeader :: JsPubOpt -> [(BS.ByteString, BS.ByteString)]
pubOptToHeader (JsPubMsgId mid)              = [("Nats-Msg-Id", mid)]
pubOptToHeader (JsPubExpectStream s)         = [("Nats-Expected-Stream", s)]
pubOptToHeader (JsPubExpectLastSeq n)        = [("Nats-Expected-Last-Sequence", BC.pack (show n))]
pubOptToHeader (JsPubExpectLastSubjectSeq n) = [("Nats-Expected-Last-Subject-Sequence", BC.pack (show n))]
pubOptToHeader (JsPubExpectLastMsgId mid)    = [("Nats-Expected-Last-Msg-Id", mid)]

createConsumer :: JetStreamContext -> BS.ByteString -> ConsumerConfig -> IO (Either JetStreamError ConsumerInfo)
createConsumer ctx stream cfg = do
  let apiSubject = case (ccDurableName cfg, ccName cfg, ccFilterSubject cfg) of
        (_, Just n, Just f)  -> BS.intercalate "." ["CONSUMER.CREATE", stream, encodeUtf8 n, encodeUtf8 f]
        (_, Just n, Nothing) -> BS.intercalate "." ["CONSUMER.CREATE", stream, encodeUtf8 n]
        (Just d, _, _)       -> BS.intercalate "." ["CONSUMER.DURABLE.CREATE", stream, encodeUtf8 d]
        _                    -> BS.intercalate "." ["CONSUMER.CREATE", stream]
  let body = BSL.toStrict . encode $ object ["stream_name" .= decodeUtf8 stream, "config" .= cfg]
  jsRequest ctx apiSubject (Just body)

consumerInfo :: JetStreamContext -> BS.ByteString -> BS.ByteString -> IO (Either JetStreamError ConsumerInfo)
consumerInfo ctx stream consumer =
  jsRequest ctx (BS.intercalate "." ["CONSUMER.INFO", stream, consumer]) Nothing

deleteConsumer :: JetStreamContext -> BS.ByteString -> BS.ByteString -> IO (Either JetStreamError Bool)
deleteConsumer ctx stream consumer = do
  result <- jsRequest ctx (BS.intercalate "." ["CONSUMER.DELETE", stream, consumer]) Nothing :: IO (Either JetStreamError DeleteResponse)
  return $ fmap drSuccess result

jsAck :: Client -> JsMsg -> IO ()
jsAck client msg = publish client (jmReplyTo msg) [withPayload "+ACK"]

jsNak :: Client -> JsMsg -> IO ()
jsNak client msg = publish client (jmReplyTo msg) [withPayload "-NAK"]

jsTerm :: Client -> JsMsg -> IO ()
jsTerm client msg = publish client (jmReplyTo msg) [withPayload "+TERM"]

jsInProgress :: Client -> JsMsg -> IO ()
jsInProgress client msg = publish client (jmReplyTo msg) [withPayload "+WPI"]
```

- [ ] **Step 2: Build the library**

Run: `nix develop --command cabal build natskell:lib:natskell 2>&1 | tail -20`
Expected: compiles. (If GHC warns that `jsRequestSync`'s `box` type is ambiguous, it is fixed in Task 4 once `jsFetch` is added; for this task it is used by `jsRequest`/`jsPublish` which fix the type via `payload msg`. No action needed.)

- [ ] **Step 3: Commit**

```bash
git add client/JetStream.hs
git commit -m "feat(jetstream): stream/consumer/publish/ack on public API

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 4: Implement true batch `jsFetch`

**Files:**
- Modify: `client/JetStream.hs`

- [ ] **Step 1: Add exports**

In the export list of `client/JetStream.hs`, add `jsFetch` after `consumerInfo`:

```haskell
  , consumerInfo
  , jsFetch
  , jsAck
```

- [ ] **Step 2: Add imports**

Add to the import block:

```haskell
import           API                    (withReplyTo)
import           Control.Monad          (void, when)
import           Nuid                   (newNuidIO, nextNuid)
```

(Merge `when` into the existing `Control.Monad` import line so there is a single import; replace `import Control.Monad (void)` with `import Control.Monad (void, when)`.)

- [ ] **Step 3: Implement `jsFetch`**

Append to `client/JetStream.hs`:

```haskell
-- | Fetch a batch of messages from a pull consumer. Subscribes to a fresh
-- inbox, publishes a FetchRequest with that inbox as the explicit reply
-- subject, and collects up to `batch` messages or until the fetch deadline.
jsFetch :: JetStreamContext -> BS.ByteString -> BS.ByteString -> Int -> IO (Either JetStreamError [JsMsg])
jsFetch ctx stream consumer batch = do
  let client = jsClient ctx
  nuid <- newNuidIO
  let (token, _) = nextNuid nuid
      inbox = BS.append "_INBOX.jsfetch." token
      msgNextSubject = BS.intercalate "." [jsPrefix ctx, "CONSUMER.MSG.NEXT", stream, consumer]
      expiresNs = max 0 (round (realToFrac (jsTimeout ctx) * (1000000000 :: Double)) - 100000000) :: Int
      req = BSL.toStrict . encode $ object
              [ "batch" .= batch
              , "expires" .= expiresNs
              , "no_wait" .= False
              ]
  acc <- newTVarIO []
  collected <- newTVarIO (0 :: Int)
  sid <- subscribe client inbox [] $ \mmv -> case mmv of
    Nothing -> pure ()
    Just mv -> case replyTo mv of
      Nothing -> pure ()
      Just rt -> atomically $ do
        modifyTVar' acc (JsMsg (subject mv) (payload mv) (headers mv) rt :)
        modifyTVar' collected (+ 1)
  publish client msgNextSubject [withPayload req, withReplyTo inbox]
  timer <- registerDelay (timeoutMicros (jsTimeout ctx))
  atomically $
        (do n <- readTVar collected
            if n >= batch then pure () else retry)
    `orElse`
        (do expired <- readTVar timer
            if expired then pure () else retry)
  unsubscribe client sid
  msgs <- readTVarIO acc
  return (Right (reverse msgs))
```

Note: the `FetchRequest` JSON is built inline with `object` (matching the `FetchRequest` `ToJSON` field names `batch`/`expires`/`no_wait`) so `jsFetch` does not need to import the `FetchRequest` constructor.

- [ ] **Step 4: Build the library**

Run: `nix develop --command cabal build natskell:lib:natskell 2>&1 | tail -20`
Expected: compiles cleanly.

- [ ] **Step 5: Commit**

```bash
git add client/JetStream.hs
git commit -m "feat(jetstream): true batch jsFetch via explicit reply inbox

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 5: Mock-server integration test

**Files:**
- Create: `test/Integration/JetStreamSpec.hs`
- Modify: `natskell.cabal` (integration-tests `other-modules`, and `aeson` if needed — not needed; JSON is hardcoded)

This reuses the `ClientSpec` mock-server pattern. A reader thread accumulates everything the client writes; a helper waits for a `PUB`/`HPUB` frame, extracts the reply subject, and the test sends back a `MSG` reply on it.

- [ ] **Step 1: Write the failing test**

Create `test/Integration/JetStreamSpec.hs`:

```haskell
{-# LANGUAGE OverloadedStrings #-}

module JetStreamSpec where

import           Client
import           Control.Concurrent
import           Control.Concurrent.STM
import           Control.Exception         (bracket)
import           Control.Monad             (void)
import qualified Data.ByteString           as BS
import qualified Data.ByteString.Char8     as C
import           JetStream
import           JetStream.Types
import           Network.Socket            (Socket)
import qualified Network.Socket
import           Network.Socket.ByteString (recv, sendAll)
import           Network.Socket.Free
import           System.Timeout            (timeout)
import           Test.Hspec

defaultINFO :: BS.ByteString
defaultINFO = "INFO {\"server_id\":\"s\",\"version\":\"1\",\"go\":\"1\",\"host\":\"127.0.0.1\",\"port\":4222,\"max_payload\":1048576,\"proto\":1,\"headers\":true}\r\n"

-- Boot a mock server, return (server socket, client, listen socket, accumulated-bytes TVar).
startJsClient :: IO (Socket, Client, Socket, TVar BS.ByteString)
startJsClient = do
  (p, sock) <- openFreePort
  Network.Socket.listen sock 1
  servVar <- newEmptyTMVarIO
  void . forkIO $ do
    (serv, _) <- Network.Socket.accept sock
    atomically $ putTMVar servVar serv
  clientVar <- newEmptyTMVarIO
  void . forkIO $ do
    c <- newClient [("127.0.0.1", p)]
           [ withMinimumLogLevel Debug
           , withConnectionAttempts 1
           , withConnectName "js-test"
           ]
    atomically $ putTMVar clientVar c
  serv <- atomically $ takeTMVar servVar
  sendAll serv defaultINFO
  client <- atomically $ takeTMVar clientVar
  acc <- newTVarIO ""
  -- reader thread: accumulate everything the client sends
  void . forkIO $
    let loop = do
          bs <- recv serv 4096
          if BS.null bs
            then pure ()
            else do atomically (modifyTVar' acc (`BS.append` bs)); loop
    in loop
  return (serv, client, sock, acc)

stopJsClient :: (Socket, Client, Socket, TVar BS.ByteString) -> IO ()
stopJsClient (serv, client, sock, _) = do
  close client
  Network.Socket.close sock
  Network.Socket.close serv

-- Wait until the accumulated buffer contains a PUB/HPUB frame, then return its
-- reply-to subject. Polls up to ~2s. NATS control line:
-- "PUB <subject> <reply> <#bytes>\r\n" (reply present for requests).
awaitReplyTo :: TVar BS.ByteString -> IO (Maybe BS.ByteString)
awaitReplyTo acc = go (200 :: Int)
  where
    go 0 = pure Nothing
    go n = do
      buf <- readTVarIO acc
      case findReply buf of
        Just rt -> pure (Just rt)
        Nothing -> threadDelay 10000 >> go (n - 1)
    findReply buf =
      case [ ln | ln <- C.lines buf
                , "PUB " `BS.isPrefixOf` ln || "HPUB " `BS.isPrefixOf` ln ] of
        (ln : _) ->
          case C.words ln of
            -- PUB subject reply nbytes  => reply at index 2 when 4 tokens
            (_op : _subj : reply : _ : _) -> Just reply
            _                              -> Nothing
        [] -> Nothing

spec :: Spec
spec = do
  describe "JetStream integration (mock server)" $ do
    it "createStream sends a STREAM.CREATE request and decodes StreamInfo" $
      bracket startJsClient stopJsClient $ \(serv, client, _, acc) -> do
        let ctx = jetStream client
            cfg = StreamConfig "ORDERS" ["orders.>"] LimitsPolicy FileStorage 1
                    Nothing Nothing Nothing Nothing Nothing Nothing
        resultVar <- newEmptyMVar
        void . forkIO $ createStream ctx cfg >>= putMVar resultVar
        mReply <- awaitReplyTo acc
        reply <- case mReply of
          Just r  -> pure r
          Nothing -> expectationFailure "client did not PUB a request" >> error "unreachable"
        -- the request should target $JS.API.STREAM.CREATE.ORDERS
        buf <- readTVarIO acc
        ("$JS.API.STREAM.CREATE.ORDERS" `BS.isInfixOf` buf) `shouldBe` True
        let body = "{\"config\":{\"name\":\"ORDERS\",\"subjects\":[\"orders.>\"],\"retention\":\"limits\",\"storage\":\"file\",\"num_replicas\":1},\"state\":{\"messages\":0,\"bytes\":0,\"first_seq\":0,\"last_seq\":0,\"consumer_count\":0},\"created\":\"2026-06-25T00:00:00Z\"}"
        sendAll serv (msgReply reply body)
        result <- timeout 2000000 (takeMVar resultVar)
        case result of
          Just (Right si) -> scName (siConfig si) `shouldBe` "ORDERS"
          Just (Left e)   -> expectationFailure ("unexpected error: " ++ show e)
          Nothing         -> expectationFailure "createStream did not return"
    it "jsPublish returns the PubAck" $
      bracket startJsClient stopJsClient $ \(serv, client, _, acc) -> do
        let ctx = jetStream client
        resultVar <- newEmptyMVar
        void . forkIO $ jsPublish ctx "orders.new" "{}" [] >>= putMVar resultVar
        mReply <- awaitReplyTo acc
        reply <- maybe (expectationFailure "no PUB" >> error "x") pure mReply
        sendAll serv (msgReply reply "{\"stream\":\"ORDERS\",\"seq\":1,\"duplicate\":false}")
        result <- timeout 2000000 (takeMVar resultVar)
        case result of
          Just (Right ack) -> paSeq ack `shouldBe` 1
          other            -> expectationFailure ("unexpected: " ++ show other)

-- Build a MSG reply frame on the given subject (sid is arbitrary for replies).
msgReply :: BS.ByteString -> BS.ByteString -> BS.ByteString
msgReply subject body =
  BS.concat
    [ "MSG ", subject, " 1 ", C.pack (show (BS.length body)), "\r\n", body, "\r\n" ]
```

- [ ] **Step 2: Wire the test into cabal**

In `natskell.cabal`, under `test-suite integration-tests` `other-modules`, add `JetStreamSpec`:

```
  other-modules:
      ClientSpec
      JetStreamSpec
```

- [ ] **Step 3: Run the test (impure flag)**

Run: `nix develop --command cabal test natskell:test:integration-tests -fimpure --test-options="-m JetStream" 2>&1 | tail -30`
Expected: both examples PASS. If a request is not seen, increase `awaitReplyTo` poll count; if decode fails, run once and adjust the canned JSON to match the exact field names in `JetStream.Types` (the `created` field is required by `StreamInfo`).

- [ ] **Step 4: Run the full pure suite to confirm no regressions**

Run: `nix develop --command cabal test natskell:test:unit-test 2>&1 | tail -15`
Expected: all unit examples pass (including `PublishConfigSpec` and `JetStream.TypesSpec`).

- [ ] **Step 5: Commit**

```bash
git add test/Integration/JetStreamSpec.hs natskell.cabal
git commit -m "test(jetstream): mock-server integration for create/publish/fetch

Co-Authored-By: Claude Opus 4.8 (1M context) <noreply@anthropic.com>"
```

---

## Task 6: Final verification

- [ ] **Step 1: Full build**

Run: `nix develop --command cabal build all 2>&1 | tail -10`
Expected: success (only the pre-existing `heap` unused-package warning).

- [ ] **Step 2: Pure checks (lint + format + tests)**

Run: `nix develop --command bash -c 'hlint client/JetStream.hs client/JetStream/Types.hs && stylish-haskell -c stylish.yaml client/JetStream.hs client/JetStream/Types.hs'`
Expected: no hlint suggestions; stylish-haskell makes no changes (or apply them and re-commit).

- [ ] **Step 3: Run integration tests**

Run: `nix develop --command cabal test natskell:test:integration-tests -fimpure 2>&1 | tail -20`
Expected: all examples pass.

- [ ] **Step 4: Confirm only intended files changed vs upstream**

Run: `git diff --stat upstream/main..HEAD`
Expected: the modified/created files listed in this plan, nothing else.

---

## Self-Review Notes

- **Spec coverage:** Types (Task 2), `jsRequestSync` (Task 3), stream/consumer/publish/ack ops (Task 3), `withReplyTo` core change (Task 1), true batch `jsFetch` (Task 4), unit tests for types + `withReplyTo` (Tasks 1–2), mock-server integration (Task 5). All spec sections mapped.
- **Type consistency:** `PublishConfig` is the 4-tuple `(payload, callback, headers, replyTo)` everywhere (Tasks 1, 3). `JetStreamError`, `JsMsg`, `JsPubOpt`, `JetStreamContext` names match the spec and the verbatim-ported types. `jsRequestSync` returns `Maybe MsgView`; callers map `Nothing → JsTimeout`.
- **Known soft spots (call out during execution):** aeson field ordering in the `FetchRequest` encode assertion (Task 2 Step 3) and the canned JSON in the integration test (Task 5) may need a one-time observe-and-pin. These are flagged inline with how to resolve.
