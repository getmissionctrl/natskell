{-# LANGUAGE OverloadedStrings #-}

module JetStreamSpec where

import           API                       (Client (..))
import           Client
import           Control.Concurrent
import           Control.Concurrent.STM
import           Control.Exception         (SomeException, bracket, try)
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
  void . forkIO $
    let loop = do
          r <- try (recv serv 4096) :: IO (Either SomeException BS.ByteString)
          case r of
            Left _   -> pure ()                     -- socket closed during teardown
            Right bs ->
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

-- Wait until the accumulated buffer contains a PUB/HPUB frame, return its reply subject.
-- Control line: "PUB <subject> <reply> <#bytes>\r\n" (4 tokens when a reply is present).
--
-- Determinism invariant: it is safe for the mock to send the MSG reply as soon as the
-- PUB is observed here. 'publishClient' registers the auto-inbox reply subscription
-- BEFORE it enqueues the PUB, and the SUB frame is written to the socket before the PUB
-- on the same ordered queue. So by the time the mock observes the PUB, the client's reply
-- subscription is already registered and the MSG reply will be routed correctly.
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
            (_op : _subj : reply : _ : _) -> Just reply
            _                             -> Nothing
        [] -> Nothing

msgReply :: BS.ByteString -> BS.ByteString -> BS.ByteString
msgReply subject body =
  BS.concat
    [ "MSG ", subject, " 1 ", C.pack (show (BS.length body)), "\r\n", body, "\r\n" ]

-- NATS MSG-with-reply form: "MSG <subject> <sid> <reply-to> <#bytes>\r\n<payload>\r\n".
-- jsFetch only collects delivered messages that carry a reply (ack) subject.
msgReplyWith :: BS.ByteString -> BS.ByteString -> BS.ByteString -> BS.ByteString
msgReplyWith subject replyToSubj body =
  BS.concat
    [ "MSG ", subject, " 1 ", replyToSubj, " "
    , C.pack (show (BS.length body)), "\r\n", body, "\r\n" ]

spec :: Spec
spec = do
  describe "JetStream integration (mock server)" $ do
    it "createStream sends a STREAM.CREATE request and decodes StreamInfo" . bracket startJsClient stopJsClient $ \(serv, client, _, acc) -> do
        let ctx = jetStream client
            cfg = StreamConfig "ORDERS" ["orders.>"] LimitsPolicy FileStorage 1
                    Nothing Nothing Nothing Nothing Nothing Nothing
        resultVar <- newEmptyMVar
        void . forkIO $ createStream ctx cfg >>= putMVar resultVar
        mReply <- awaitReplyTo acc
        reply <- case mReply of
          Just r  -> pure r
          Nothing -> expectationFailure "client did not PUB a request" >> error "unreachable"
        buf <- readTVarIO acc
        ("$JS.API.STREAM.CREATE.ORDERS" `BS.isInfixOf` buf) `shouldBe` True
        let body = "{\"config\":{\"name\":\"ORDERS\",\"subjects\":[\"orders.>\"],\"retention\":\"limits\",\"storage\":\"file\",\"num_replicas\":1},\"state\":{\"messages\":0,\"bytes\":0,\"first_seq\":0,\"last_seq\":0,\"consumer_count\":0},\"created\":\"2026-06-25T00:00:00Z\"}"
        -- Safe to reply now: the client's auto-inbox reply SUB is registered and written
        -- before the PUB (see awaitReplyTo), so this MSG will be routed to the waiter.
        sendAll serv (msgReply reply body)
        result <- timeout 2000000 (takeMVar resultVar)
        case result of
          Just (Right si) -> scName (siConfig si) `shouldBe` "ORDERS"
          Just (Left e)   -> expectationFailure ("unexpected error: " ++ show e)
          Nothing         -> expectationFailure "createStream did not return"
    it "jsPublish returns the PubAck" . bracket startJsClient stopJsClient $ \(serv, client, _, acc) -> do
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
    it "jsFetch collects a full batch of delivered messages" . bracket startJsClient stopJsClient $ \(serv, client, _, acc) -> do
        let ctx = jetStream client
        resultVar <- newEmptyMVar
        void . forkIO $ jsFetch ctx "ORDERS" "worker" 2 >>= putMVar resultVar
        mReply <- awaitReplyTo acc
        inbox <- maybe (expectationFailure "no fetch PUB" >> error "x") pure mReply
        sendAll serv (msgReplyWith inbox "$JS.ACK.ORDERS.worker.1.1.1.0.0" "msg-1")
        sendAll serv (msgReplyWith inbox "$JS.ACK.ORDERS.worker.1.1.2.0.0" "msg-2")
        result <- timeout 2000000 (takeMVar resultVar)
        case result of
          Just (Right msgs) -> do
            length msgs `shouldBe` 2
            map jmPayload msgs `shouldBe` [Just "msg-1", Just "msg-2"]
            map jmReplyTo msgs `shouldBe`
              [ "$JS.ACK.ORDERS.worker.1.1.1.0.0"
              , "$JS.ACK.ORDERS.worker.1.1.2.0.0" ]
          other -> expectationFailure ("unexpected: " ++ show other)
    it "createStream surfaces an API error as JsApiError" . bracket startJsClient stopJsClient $ \(serv, client, _, acc) -> do
        let ctx = jetStream client
            cfg = StreamConfig "ORDERS" ["orders.>"] LimitsPolicy FileStorage 1
                    Nothing Nothing Nothing Nothing Nothing Nothing
        resultVar <- newEmptyMVar
        void . forkIO $ createStream ctx cfg >>= putMVar resultVar
        mReply <- awaitReplyTo acc
        reply <- maybe (expectationFailure "no PUB" >> error "x") pure mReply
        sendAll serv (msgReply reply "{\"type\":\"io.nats.jetstream.api.v1.stream_create_response\",\"error\":{\"code\":400,\"err_code\":10058,\"description\":\"stream name already in use\"}}")
        result <- timeout 2000000 (takeMVar resultVar)
        case result of
          Just (Left (JsApiError e)) -> do
            aeCode e `shouldBe` 400
            aeDescription e `shouldBe` "stream name already in use"
          other -> expectationFailure ("expected JsApiError, got: " ++ show other)
    it "returns JsTimeout when the server never replies" . bracket startJsClient stopJsClient $ \(_, client, _, _) -> do
        let ctx = (jetStream client) { jsTimeout = 0.3 }
        result <- timeout 2000000 (streamInfo ctx "ORDERS")
        result `shouldBe` Just (Left JsTimeout)
