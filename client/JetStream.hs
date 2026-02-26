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

import           Client
    ( Client
    , MsgView (..)
    , RequestError (..)
    , publish
    , requestSync
    , withPayload
    )
import           Data.Aeson
    ( FromJSON
    , eitherDecodeStrict
    , encode
    , object
    , (.=)
    )
import qualified Data.ByteString       as BS
import qualified Data.ByteString.Char8 as BC
import qualified Data.ByteString.Lazy  as BSL
import           Data.Text.Encoding    (decodeUtf8, encodeUtf8)
import           Data.Time.Clock       (NominalDiffTime)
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

-- | Create a JetStream context from an existing client
jetStream :: Client -> JetStreamContext
jetStream client = JetStreamContext
  { jsClient  = client
  , jsPrefix  = "$JS.API"
  , jsTimeout = 5.0
  }

-- | Internal: send a JetStream API request and decode the response
jsRequest :: FromJSON a => JetStreamContext -> BS.ByteString -> Maybe BS.ByteString -> IO (Either JetStreamError a)
jsRequest ctx apiSubject mPayload = do
  let fullSubject = BS.intercalate "." [jsPrefix ctx, apiSubject]
  result <- requestSync (jsClient ctx) fullSubject mPayload Nothing (jsTimeout ctx)
  case result of
    Left RequestTimeout -> return (Left JsTimeout)
    Right msg -> case payload msg of
      Nothing -> return (Left JsNoPayload)
      Just body -> case eitherDecodeStrict body of
        Left err -> return (Left (JsDecodeError err))
        Right apiResp -> case apiError apiResp of
          Just e  -> return (Left (JsApiError e))
          Nothing -> case apiData apiResp of
            Just d  -> return (Right d)
            Nothing -> return (Left (JsDecodeError "no data in response"))

-- | Create a stream
createStream :: JetStreamContext -> StreamConfig -> IO (Either JetStreamError StreamInfo)
createStream ctx cfg =
  jsRequest ctx (BS.append "STREAM.CREATE." (encodeUtf8 $ scName cfg)) (Just . BSL.toStrict . encode $ cfg)

-- | Get stream info
streamInfo :: JetStreamContext -> BS.ByteString -> IO (Either JetStreamError StreamInfo)
streamInfo ctx name =
  jsRequest ctx (BS.append "STREAM.INFO." name) Nothing

-- | Delete a stream. Returns True on success.
deleteStream :: JetStreamContext -> BS.ByteString -> IO (Either JetStreamError Bool)
deleteStream ctx name = do
  result <- jsRequest ctx (BS.append "STREAM.DELETE." name) Nothing :: IO (Either JetStreamError DeleteResponse)
  return $ fmap drSuccess result

data JsPubOpt = JsPubMsgId BS.ByteString
              | JsPubExpectStream BS.ByteString
              | JsPubExpectLastSeq Word
              | JsPubExpectLastSubjectSeq Word
              | JsPubExpectLastMsgId BS.ByteString

-- | Publish a message to a JetStream stream and wait for acknowledgment
jsPublish :: JetStreamContext -> BS.ByteString -> BS.ByteString -> [JsPubOpt] -> IO (Either JetStreamError PubAck)
jsPublish ctx subj body opts = do
  let hdrs = concatMap pubOptToHeader opts
  let mHeaders = if null hdrs then Nothing else Just hdrs
  result <- requestSync (jsClient ctx) subj (Just body) mHeaders (jsTimeout ctx)
  case result of
    Left RequestTimeout -> return (Left JsTimeout)
    Right msg -> case payload msg of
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

-- | Create a consumer on a stream
createConsumer :: JetStreamContext -> BS.ByteString -> ConsumerConfig -> IO (Either JetStreamError ConsumerInfo)
createConsumer ctx stream cfg = do
  let apiSubject = case (ccDurableName cfg, ccName cfg, ccFilterSubject cfg) of
        (_, Just n, Just f)  -> BS.intercalate "." ["CONSUMER.CREATE", stream, encodeUtf8 n, encodeUtf8 f]
        (_, Just n, Nothing) -> BS.intercalate "." ["CONSUMER.CREATE", stream, encodeUtf8 n]
        (Just d, _, _)       -> BS.intercalate "." ["CONSUMER.DURABLE.CREATE", stream, encodeUtf8 d]
        _                    -> BS.intercalate "." ["CONSUMER.CREATE", stream]
  let body = BSL.toStrict . encode $ object ["stream_name" .= decodeUtf8 stream, "config" .= cfg]
  jsRequest ctx apiSubject (Just body)

-- | Get consumer info
consumerInfo :: JetStreamContext -> BS.ByteString -> BS.ByteString -> IO (Either JetStreamError ConsumerInfo)
consumerInfo ctx stream consumer =
  jsRequest ctx (BS.intercalate "." ["CONSUMER.INFO", stream, consumer]) Nothing

-- | Delete a consumer
deleteConsumer :: JetStreamContext -> BS.ByteString -> BS.ByteString -> IO (Either JetStreamError Bool)
deleteConsumer ctx stream consumer = do
  result <- jsRequest ctx (BS.intercalate "." ["CONSUMER.DELETE", stream, consumer]) Nothing :: IO (Either JetStreamError DeleteResponse)
  return $ fmap drSuccess result

-- | Fetch messages from a pull consumer (sequential single-message fetch).
jsFetch :: JetStreamContext -> BS.ByteString -> BS.ByteString -> Int -> IO (Either JetStreamError [JsMsg])
jsFetch ctx stream consumer batch = do
  msgs <- fetchLoop ctx stream consumer batch []
  return (Right msgs)

fetchLoop :: JetStreamContext -> BS.ByteString -> BS.ByteString -> Int -> [JsMsg] -> IO [JsMsg]
fetchLoop _ _ _ 0 acc = return (reverse acc)
fetchLoop ctx stream consumer remaining acc = do
  let fetchSubject = BS.intercalate "." [jsPrefix ctx, "CONSUMER.MSG.NEXT", stream, consumer]
  result <- requestSync (jsClient ctx) fetchSubject (Just "1") Nothing (jsTimeout ctx)
  case result of
    Left RequestTimeout -> return (reverse acc)
    Right msg -> case replyTo msg of
      Nothing -> return (reverse acc)
      Just rt -> do
        let jsMsg = JsMsg
              { jmSubject = subject msg
              , jmPayload = payload msg
              , jmHeaders = headers msg
              , jmReplyTo = rt
              }
        fetchLoop ctx stream consumer (remaining - 1) (jsMsg : acc)

-- | Acknowledge a message (successful processing)
jsAck :: Client -> JsMsg -> IO ()
jsAck client msg = publish client (jmReplyTo msg) [withPayload "+ACK"]

-- | Negative-acknowledge a message (request redelivery)
jsNak :: Client -> JsMsg -> IO ()
jsNak client msg = publish client (jmReplyTo msg) [withPayload "-NAK"]

-- | Terminate a message (stop redelivery)
jsTerm :: Client -> JsMsg -> IO ()
jsTerm client msg = publish client (jmReplyTo msg) [withPayload "+TERM"]

-- | Signal work in progress (extend ack deadline)
jsInProgress :: Client -> JsMsg -> IO ()
jsInProgress client msg = publish client (jmReplyTo msg) [withPayload "+WPI"]
