{-# LANGUAGE LambdaCase        #-}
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
  , jsFetch
  , jsAck
  , jsNak
  , jsTerm
  , jsInProgress
  , JsMsg (..)
  ) where

import           API
    ( Client (..)
    , MsgView (..)
    , withHeaders
    , withPayload
    , withReplyCallback
    , withReplyTo
    )
import           Control.Concurrent.STM
import           Control.Exception      (bracket)
import           Control.Monad          (unless, void)
import           Data.Aeson
    ( FromJSON
    , eitherDecodeStrict
    , encode
    , object
    , (.=)
    )
import qualified Data.ByteString        as BS
import qualified Data.ByteString.Char8  as BC
import qualified Data.ByteString.Lazy   as BSL
import           Data.Text.Encoding     (decodeUtf8, encodeUtf8)
import           Data.Time.Clock        (NominalDiffTime)
import           JetStream.Types
import           Nuid                   (newNuidIO, nextNuid)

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
--
-- Note: this blocking path uses 'registerDelay', so every operation built on it
-- (all 'jsRequest'-based API calls and 'jsFetch') requires the executable to be
-- built with the threaded RTS (@-threaded@) for timeouts to fire.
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

-- | Fetch a batch of messages from a pull consumer. Subscribes to a fresh
-- inbox, publishes a FetchRequest with that inbox as the explicit reply
-- subject, and collects up to `batch` messages or until the fetch deadline.
--
-- A fetch that reaches its deadline without a full batch returns the messages
-- collected so far (an empty fetch yields @Right []@, NOT @Left JsTimeout@ — a
-- timed-out empty pull is a normal result, not an error).
--
-- NOTE: only messages carrying a reply (ack) subject are collected; JetStream
-- terminal status frames (e.g. "no messages"/timeout) are skipped. Idle
-- heartbeats and other status frames are not yet specifically handled — verify
-- behaviour against a live JetStream server before relying on this under load.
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
  bracket
    (subscribe client inbox [] $ \case
        Nothing -> pure ()
        Just mv -> case replyTo mv of
          Nothing -> pure ()
          Just rt -> atomically $ do
            modifyTVar' acc (JsMsg (subject mv) (payload mv) (headers mv) rt :)
            modifyTVar' collected (+ 1))
    (unsubscribe client)
    (\_ -> do
        publish client msgNextSubject [withPayload req, withReplyTo inbox]
        timer <- registerDelay (timeoutMicros (jsTimeout ctx))
        atomically $
              (do n <- readTVar collected
                  unless (n >= batch) retry)
          `orElse`
              (do expired <- readTVar timer
                  unless expired retry)
        msgs <- readTVarIO acc
        return (Right (reverse msgs)))
