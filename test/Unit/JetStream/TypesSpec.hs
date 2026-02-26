{-# LANGUAGE OverloadedStrings #-}

module JetStream.TypesSpec (spec) where

import qualified Data.Aeson      as Aeson
import           JetStream.Types
import           Test.Hspec

spec :: Spec
spec = do
  describe "ApiError" $ do
    it "decodes a JetStream error" $ do
      let json = "{\"code\":404,\"err_code\":10059,\"description\":\"stream not found\"}"
      Aeson.eitherDecode json `shouldBe` Right (ApiError 404 10059 "stream not found")

  describe "ApiResponse" $ do
    it "decodes an error response" $ do
      let json = "{\"type\":\"io.nats.jetstream.api.v1.stream_create_response\",\"error\":{\"code\":400,\"err_code\":10058,\"description\":\"stream name already in use\"}}"
      let result = Aeson.eitherDecode json :: Either String (ApiResponse Aeson.Value)
      case result of
        Right resp -> apiError resp `shouldBe` Just (ApiError 400 10058 "stream name already in use")
        Left e     -> expectationFailure e

    it "decodes a success response (no error field)" $ do
      let json = "{\"type\":\"io.nats.jetstream.api.v1.account_info_response\",\"memory\":0,\"storage\":1024}"
      let result = Aeson.eitherDecode json :: Either String (ApiResponse Aeson.Value)
      case result of
        Right resp -> apiError resp `shouldBe` Nothing
        Left e     -> expectationFailure e

  describe "PubAck" $ do
    it "decodes a publish acknowledgment" $ do
      let json = "{\"stream\":\"ORDERS\",\"seq\":1,\"duplicate\":false}"
      Aeson.eitherDecode json `shouldBe` Right (PubAck "ORDERS" 1 False)

    it "decodes a duplicate publish ack" $ do
      let json = "{\"stream\":\"ORDERS\",\"seq\":1,\"duplicate\":true}"
      Aeson.eitherDecode json `shouldBe` Right (PubAck "ORDERS" 1 True)

  describe "StreamConfig" $ do
    it "decodes minimal stream config" $ do
      let json = "{\"name\":\"ORDERS\",\"subjects\":[\"orders.>\"],\"retention\":\"limits\",\"storage\":\"file\",\"num_replicas\":1}"
      let result = Aeson.eitherDecode json :: Either String StreamConfig
      case result of
        Right cfg -> do
          scName cfg `shouldBe` "ORDERS"
          scSubjects cfg `shouldBe` ["orders.>"]
          scRetention cfg `shouldBe` LimitsPolicy
          scStorage cfg `shouldBe` FileStorage
        Left e -> expectationFailure e

  describe "StreamInfo" $ do
    it "decodes stream info response" $ do
      let json = "{\"config\":{\"name\":\"TEST\",\"subjects\":[\"test.>\"],\"retention\":\"limits\",\"storage\":\"file\",\"num_replicas\":1},\"state\":{\"messages\":42,\"bytes\":1024,\"first_seq\":1,\"last_seq\":42,\"consumer_count\":2},\"created\":\"2024-01-01T00:00:00Z\"}"
      let result = Aeson.eitherDecode json :: Either String StreamInfo
      case result of
        Right info -> do
          scName (siConfig info) `shouldBe` "TEST"
          ssMessages (siState info) `shouldBe` 42
        Left e -> expectationFailure e

  describe "ConsumerConfig" $ do
    it "decodes pull consumer config" $ do
      let json = "{\"durable_name\":\"my-consumer\",\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"}"
      let result = Aeson.eitherDecode json :: Either String ConsumerConfig
      case result of
        Right cfg -> do
          ccDurableName cfg `shouldBe` Just "my-consumer"
          ccAckPolicy cfg `shouldBe` AckExplicit
        Left e -> expectationFailure e

  describe "ConsumerInfo" $ do
    it "decodes consumer info" $ do
      let json = "{\"name\":\"my-consumer\",\"stream_name\":\"ORDERS\",\"config\":{\"durable_name\":\"my-consumer\",\"ack_policy\":\"explicit\",\"deliver_policy\":\"all\"},\"num_pending\":10,\"num_ack_pending\":2,\"created\":\"2024-01-01T00:00:00Z\"}"
      let result = Aeson.eitherDecode json :: Either String ConsumerInfo
      case result of
        Right info -> do
          ciName info `shouldBe` "my-consumer"
          ciStreamName info `shouldBe` "ORDERS"
          ciNumPending info `shouldBe` 10
        Left e -> expectationFailure e
