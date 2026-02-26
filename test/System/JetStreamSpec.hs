{-# LANGUAGE OverloadedStrings #-}

module JetStreamSpec (spec) where

import           Client
import           Control.Concurrent.STM
import           JetStream
import           JetStream.Types
import           Test.Hspec
import qualified TestContainers.Hspec   as TC

data Endpoints = Endpoints
                   { natsHost :: String
                   , natsPort :: Int
                   }

testLoggerConfig :: IO LoggerConfig
testLoggerConfig = do
  lock <- newTMVarIO ()
  pure $ LoggerConfig Debug (\_ s -> putStrLn s) lock

-- | NATS container with JetStream enabled
jsContainer :: TC.TestContainer Endpoints
jsContainer = do
  c <- TC.run (TC.containerRequest
    (TC.fromTag "nats:latest")
    TC.& TC.setExpose [4222]
    TC.& TC.setWaitingFor (TC.waitUntilMappedPortReachable 4222)
    TC.& TC.setCmd ["-js"]
    )
  pure $ Endpoints "0.0.0.0" (TC.containerPort c 4222)

memoryStreamConfig :: StreamConfig
memoryStreamConfig = StreamConfig
  { scName = ""
  , scSubjects = []
  , scRetention = LimitsPolicy
  , scStorage = MemoryStorage
  , scNumReplicas = 1
  , scMaxMsgs = Nothing
  , scMaxBytes = Nothing
  , scMaxAge = Nothing
  , scMaxMsgSize = Nothing
  , scDiscard = Nothing
  , scDuplicates = Nothing
  }

spec :: Spec
spec = do
  describe "JetStream stream operations" $ do
    logger <- runIO testLoggerConfig
    around (TC.withContainers jsContainer) $ do
      it "creates a stream" $ \(Endpoints host port) -> do
        client <- newClient [(host, port)] [withLoggerConfig logger]
        let js = jetStream client
        let cfg = memoryStreamConfig { scName = "TEST", scSubjects = ["test.>"] }
        result <- createStream js cfg
        case result of
          Right info -> scName (siConfig info) `shouldBe` "TEST"
          Left err   -> expectationFailure $ "createStream failed: " ++ show err
        close client

      it "gets stream info" $ \(Endpoints host port) -> do
        client <- newClient [(host, port)] [withLoggerConfig logger]
        let js = jetStream client
        let cfg = memoryStreamConfig { scName = "INFO-TEST", scSubjects = ["info.>"] }
        _ <- createStream js cfg
        result <- streamInfo js "INFO-TEST"
        case result of
          Right info -> ssMessages (siState info) `shouldBe` 0
          Left err   -> expectationFailure $ "streamInfo failed: " ++ show err
        close client

      it "deletes a stream" $ \(Endpoints host port) -> do
        client <- newClient [(host, port)] [withLoggerConfig logger]
        let js = jetStream client
        let cfg = memoryStreamConfig { scName = "DEL-TEST", scSubjects = ["del.>"] }
        _ <- createStream js cfg
        result <- deleteStream js "DEL-TEST"
        result `shouldBe` Right True
        infoResult <- streamInfo js "DEL-TEST"
        case infoResult of
          Left (JsApiError e) -> aeCode e `shouldBe` 404
          _                   -> expectationFailure "expected 404 for deleted stream"
        close client

  describe "JetStream publish" $ do
    logger <- runIO testLoggerConfig
    around (TC.withContainers jsContainer) $ do
      it "publishes and receives ack" $ \(Endpoints host port) -> do
        client <- newClient [(host, port)] [withLoggerConfig logger]
        let js = jetStream client
        _ <- createStream js (memoryStreamConfig { scName = "PUB-TEST", scSubjects = ["pub.>"] })
        result <- jsPublish js "pub.test" "hello jetstream" []
        case result of
          Right ack -> do
            paStream ack `shouldBe` "PUB-TEST"
            paSeq ack `shouldBe` 1
            paDuplicate ack `shouldBe` False
          Left err -> expectationFailure $ "jsPublish failed: " ++ show err
        close client

      it "deduplicates by message ID" $ \(Endpoints host port) -> do
        client <- newClient [(host, port)] [withLoggerConfig logger]
        let js = jetStream client
        _ <- createStream js (memoryStreamConfig { scName = "DEDUP-TEST", scSubjects = ["dedup.>"] })
        _ <- jsPublish js "dedup.test" "first" [JsPubMsgId "msg-1"]
        result <- jsPublish js "dedup.test" "first again" [JsPubMsgId "msg-1"]
        case result of
          Right ack -> paDuplicate ack `shouldBe` True
          Left err  -> expectationFailure $ "jsPublish failed: " ++ show err
        close client

  describe "JetStream consumer operations" $ do
    logger <- runIO testLoggerConfig
    around (TC.withContainers jsContainer) $ do
      it "creates a pull consumer" $ \(Endpoints host port) -> do
        client <- newClient [(host, port)] [withLoggerConfig logger]
        let js = jetStream client
        _ <- createStream js (memoryStreamConfig { scName = "CONS-TEST", scSubjects = ["cons.>"] })
        let consumerCfg = ConsumerConfig
              { ccDurableName = Just "my-consumer"
              , ccName = Nothing
              , ccAckPolicy = AckExplicit
              , ccDeliverPolicy = DeliverAll
              , ccAckWait = Nothing
              , ccMaxDeliver = Nothing
              , ccFilterSubject = Nothing
              , ccReplayPolicy = Nothing
              , ccMaxAckPending = Nothing
              , ccOptStartSeq = Nothing
              , ccOptStartTime = Nothing
              }
        result <- createConsumer js "CONS-TEST" consumerCfg
        case result of
          Right info -> ciName info `shouldBe` "my-consumer"
          Left err   -> expectationFailure $ "createConsumer failed: " ++ show err
        close client

  describe "JetStream fetch and ack" $ do
    logger <- runIO testLoggerConfig
    around (TC.withContainers jsContainer) $ do
      it "publishes, fetches, and acks messages" $ \(Endpoints host port) -> do
        client <- newClient [(host, port)] [withLoggerConfig logger]
        let js = jetStream client
        _ <- createStream js (memoryStreamConfig { scName = "FETCH-TEST", scSubjects = ["fetch.>"] })
        let consumerCfg = ConsumerConfig
              { ccDurableName = Just "fetcher"
              , ccName = Nothing
              , ccAckPolicy = AckExplicit
              , ccDeliverPolicy = DeliverAll
              , ccAckWait = Nothing
              , ccMaxDeliver = Nothing
              , ccFilterSubject = Nothing
              , ccReplayPolicy = Nothing
              , ccMaxAckPending = Nothing
              , ccOptStartSeq = Nothing
              , ccOptStartTime = Nothing
              }
        _ <- createConsumer js "FETCH-TEST" consumerCfg
        _ <- jsPublish js "fetch.a" "message-1" []
        _ <- jsPublish js "fetch.b" "message-2" []
        _ <- jsPublish js "fetch.c" "message-3" []
        result <- jsFetch js "FETCH-TEST" "fetcher" 3
        case result of
          Right msgs -> do
            length msgs `shouldBe` 3
            jmPayload (msgs !! 0) `shouldBe` Just "message-1"
            mapM_ (jsAck client) msgs
          Left err -> expectationFailure $ "jsFetch failed: " ++ show err
        result2 <- jsFetch js "FETCH-TEST" "fetcher" 1
        case result2 of
          Right msgs -> length msgs `shouldBe` 0
          Left _     -> return ()
        close client
