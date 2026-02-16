{-# LANGUAGE OverloadedStrings #-}

module MsgSpec (spec) where

import           Control.Monad
import qualified Data.ByteString    as BS
import           Data.Maybe
import qualified Data.Text          as T
import           Data.Text.Encoding (encodeUtf8)
import           Fixtures
import           Parsers.Parsers
import           Test.Hspec
import           Text.Printf
import           Types.Msg
import           Types.Ping

spec :: Spec
spec = do
  cases

explicitCases :: [(BS.ByteString, Msg)]
explicitCases = [
  ("MSG FOO 13 BAR 17\r\nsome payload bits\r\n", Msg "FOO" "13" (Just "BAR") (Just "some payload bits") Nothing),
  ("MSG FOO 13 BAR 0\r\n", Msg "FOO" "13" (Just "BAR") Nothing Nothing),
  ("MSG FOO 13 17\r\nsome payload bits\r\n", Msg "FOO" "13" Nothing (Just"some payload bits") Nothing),
  ("MSG FOO 13 0\r\n", Msg "FOO" "13" Nothing Nothing Nothing),
  ("MSG FOO 13 20\r\nmulti\r\nline\r\npayload\r\n", Msg "FOO" "13" Nothing (Just "multi\r\nline\r\npayload") Nothing),
  ("MSG FOO.BAR.BAZ 13 IN.*.BOX.> 0\r\n", Msg "FOO.BAR.BAZ" "13" (Just "IN.*.BOX.>") Nothing Nothing),
  ("HMSG FOO 13 BAR 24 41\r\nNATS/1.0\r\nKEY: VALUE\r\n\r\nsome payload bits\r\n", Msg "FOO" "13" (Just "BAR") (Just "some payload bits") (Just [("KEY", "VALUE")])),
  ("HMSG FOO 13 24 44\r\nNATS/1.0\r\nKEY: VALUE\r\n\r\nmulti\r\nline\r\npayload\r\n", Msg "FOO" "13" Nothing (Just "multi\r\nline\r\npayload") (Just [("KEY", "VALUE")]))
  ]

generatedCases :: [(BS.ByteString, Msg)]
generatedCases = zip (map buildProtoInput msgs) msgs
  where
    msgs = (Msg
            <$> subjectCases
            <*> sidCases
            <*> maybeify subjectCases)
            <*> payloadCases
            <*> maybeify headerCases

cases = parallel $ do
  describe "generic parser" $ do
    forM_ explicitCases $ \(input, want) -> do
      it (printf "correctly parses explicit case %s" (show input)) $ do
        let output = genericParse input
        output `shouldBe` Right (ParsedMsg want, "")
    forM_ generatedCases $ \(input, want) -> do
      it (printf "correctly parses generated case %s" (show input)) $ do
        let output = genericParse input
        output `shouldBe` Right (ParsedMsg want, "")

  describe "consecutive MSG frames" $ do
    it "parses two consecutive MSG frames from the same buffer" $ do
      let msg1 = "MSG foo 1 5\r\nhello\r\n"
          msg2 = "MSG bar 2 5\r\nworld\r\n"
          input = msg1 <> msg2
      case genericParse input of
        Left err -> expectationFailure $ "first parse failed: " ++ show err
        Right (parsed1, rest) -> do
          parsed1 `shouldBe` ParsedMsg (Msg "foo" "1" Nothing (Just "hello") Nothing)
          case genericParse rest of
            Left err -> expectationFailure $ "second parse failed: " ++ show err
            Right (parsed2, rest2) -> do
              parsed2 `shouldBe` ParsedMsg (Msg "bar" "2" Nothing (Just "world") Nothing)
              rest2 `shouldBe` ""

    it "parses MSG followed by PING" $ do
      let input = "MSG foo 1 5\r\nhello\r\nPING\r\n"
      case genericParse input of
        Left err -> expectationFailure $ "MSG parse failed: " ++ show err
        Right (parsed1, rest) -> do
          parsed1 `shouldBe` ParsedMsg (Msg "foo" "1" Nothing (Just "hello") Nothing)
          case genericParse rest of
            Left err -> expectationFailure $ "PING parse failed: " ++ show err
            Right (parsed2, rest2) -> do
              parsed2 `shouldBe` ParsedPing Ping
              rest2 `shouldBe` ""

    it "parses MSG with JSON payload followed by another MSG" $ do
      let jsonPayload = "{\"contents\":{\"commandId\":\"abc\",\"exitCode\":0},\"tag\":\"ObsComplete\"}"
          payloadLen = BS.length jsonPayload
          msg1 = "MSG scape.obs.complete 1 " <> packStr' (show payloadLen) <> "\r\n" <> jsonPayload <> "\r\n"
          msg2 = "MSG scape.obs.ready 2 5\r\nhello\r\n"
          input = msg1 <> msg2
      case genericParse input of
        Left err -> expectationFailure $ "first parse failed: " ++ show err
        Right (parsed1, rest) -> do
          parsed1 `shouldBe` ParsedMsg (Msg "scape.obs.complete" "1" Nothing (Just jsonPayload) Nothing)
          case genericParse rest of
            Left err -> expectationFailure $ "second parse failed: " ++ show err
            Right (parsed2, rest2) -> do
              parsed2 `shouldBe` ParsedMsg (Msg "scape.obs.ready" "2" Nothing (Just "hello") Nothing)
              rest2 `shouldBe` ""

    it "parses MSG with large payload (>4096 bytes)" $ do
      let bigPayload = BS.replicate 10000 0x41  -- 10KB of 'A'
          msg = "MSG foo 1 10000\r\n" <> bigPayload <> "\r\n"
      case genericParse msg of
        Left err -> expectationFailure $ "parse failed: " ++ show err
        Right (parsed, rest) -> do
          parsed `shouldBe` ParsedMsg (Msg "foo" "1" Nothing (Just bigPayload) Nothing)
          rest `shouldBe` ""

    it "parses small MSG after large MSG" $ do
      let bigPayload = BS.replicate 10000 0x41  -- 10KB of 'A'
          msg1 = "MSG foo 1 10000\r\n" <> bigPayload <> "\r\n"
          msg2 = "MSG bar 2 5\r\nhello\r\n"
          input = msg1 <> msg2
      case genericParse input of
        Left err -> expectationFailure $ "first parse failed: " ++ show err
        Right (parsed1, rest) -> do
          parsed1 `shouldBe` ParsedMsg (Msg "foo" "1" Nothing (Just bigPayload) Nothing)
          case genericParse rest of
            Left err -> expectationFailure $ "second parse failed: " ++ show err
            Right (parsed2, rest2) -> do
              parsed2 `shouldBe` ParsedMsg (Msg "bar" "2" Nothing (Just "hello") Nothing)
              rest2 `shouldBe` ""

buildProtoInput :: Msg -> BS.ByteString
buildProtoInput m = do
  let headerProto = buildHeaderInput . headers $ m
  foldr BS.append "" [
    if isNothing . headers $ m then "" else "H",
    "MSG",
    " ",
    subject m,
    " ",
    sid m,
    " ",
    collapseNothing (replyTo m) " ",
    if isNothing . headers $ m then "" else packStr' (printf "%v" (BS.length headerProto)),
    if isNothing . headers $ m then "" else " ",
    packStr' (printf "%v" (BS.length headerProto + (payloadLength . payload $ m ))),
    if isNothing . headers $ m then "" else "\r\n",
    headerProto,
    if isJust . headers $ m then "" else "\r\n",
    collapseNothing (payload m) "\r\n"
    ]

buildHeaderInput :: Maybe [(BS.ByteString, BS.ByteString)] -> BS.ByteString
buildHeaderInput Nothing   = ""
buildHeaderInput (Just xs) = foldr BS.append "" ["NATS/1.0\r\n", headerPairProto xs, "\r\n"]

headerPairProto :: [(BS.ByteString, BS.ByteString)] -> BS.ByteString
headerPairProto []          = ""
headerPairProto ((k, v):xs) = BS.append (foldr BS.append "" [k, ": ", v, "\r\n"]) (headerPairProto xs)

collapseNothing :: Maybe BS.ByteString -> BS.ByteString -> BS.ByteString
collapseNothing mbs suffix = case mbs of
  Just a  -> BS.append a suffix
  Nothing -> ""

payloadLength :: Maybe BS.ByteString -> Int
payloadLength Nothing   = 0
payloadLength (Just xs) = BS.length xs

packStr' :: String -> BS.ByteString
packStr' = encodeUtf8 . T.pack

