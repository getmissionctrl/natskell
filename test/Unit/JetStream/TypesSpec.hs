{-# LANGUAGE OverloadedStrings #-}

module JetStream.TypesSpec where

import           Data.Aeson           (decodeStrict, eitherDecodeStrict, encode)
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
    it "round-trips a ConsumerConfig through encode/decode" $ do
      let cfg = ConsumerConfig (Just "worker") Nothing AckExplicit DeliverAll
                  Nothing Nothing Nothing Nothing Nothing Nothing Nothing
      (eitherDecodeStrict (BSL.toStrict (encode cfg)) :: Either String ConsumerConfig)
        `shouldBe` Right cfg
    it "decodes a successful stream_info ApiResponse" $ do
      let body = "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\",\"config\":{\"name\":\"ORDERS\",\"subjects\":[\"orders.>\"],\"retention\":\"limits\",\"storage\":\"file\",\"num_replicas\":1},\"state\":{\"messages\":0,\"bytes\":0,\"first_seq\":0,\"last_seq\":0,\"consumer_count\":0},\"created\":\"2026-06-25T00:00:00Z\"}"
          parsed = decodeStrict body :: Maybe (ApiResponse StreamInfo)
      fmap apiError parsed `shouldBe` Just Nothing
      fmap (fmap (scName . siConfig) . apiData) parsed `shouldBe` Just (Just "ORDERS")
    it "decodes a DeleteResponse" $ do
      (decodeStrict "{\"success\":true}" :: Maybe DeleteResponse)
        `shouldBe` Just (DeleteResponse True)
    it "parses an ApiResponse error envelope" $ do
      let body = "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\",\"error\":{\"code\":404,\"err_code\":10059,\"description\":\"stream not found\"}}"
          parsed = decodeStrict body :: Maybe (ApiResponse StreamInfo)
      fmap apiError parsed `shouldBe` Just (Just (ApiError 404 10059 "stream not found"))
    it "encodes a FetchRequest with batch and no_wait" $ do
      let req = FetchRequest 10 (Just 1000000000) False
          json = encode req
      json `shouldBe` "{\"batch\":10,\"expires\":1000000000,\"no_wait\":false}"
