{-# LANGUAGE OverloadedStrings #-}

module PublishConfigSpec where

import           API             (withHeaders, withPayload, withReplyTo)
import qualified Data.ByteString as BS
import           Publish         (defaultPublishConfig)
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
