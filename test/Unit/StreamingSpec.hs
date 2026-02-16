{-# LANGUAGE FlexibleInstances     #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedStrings     #-}

module StreamingSpec where

import           Control.Concurrent
import           Control.Concurrent.STM
import           Control.Exception
import qualified Control.Monad
import           Data.ByteString
    ( ByteString
    , append
    , empty
    , hGetSome
    , hPut
    , head
    , isPrefixOf
    , length
    , pack
    , replicate
    , tail
    )
import           Data.Char              (chr)
import qualified Data.Text              as T
import           Data.Text.Encoding     (encodeUtf8)
import           Data.Word8             (isUpper)
import           GHC.IO.Handle
    ( BufferMode (NoBuffering)
    , Handle
    , hClose
    , hSetBuffering
    )
import           GHC.IO.IOMode
import           Lib.Logger
import           Lib.Parser
import           Network.API
import           Network.Socket         hiding (Debug)
import           Parsers.Parsers
import           Pipeline.Streaming.API
import qualified Prelude                as P
import           Prelude                hiding
    ( head
    , last
    , length
    , null
    , replicate
    , tail
    , take
    )
import           Test.Hspec
import           Types.Msg

defaultLogger' :: IO LoggerConfig
defaultLogger' = do
  lock <- newTMVarIO ()
  pure $ LoggerConfig Debug (\lvl msg -> putStrLn $ "[" ++ [firstChar lvl] ++ "] " ++ msg) lock

instance ConnectionReader Handle where
  readData h n = do
    result <- try (hGetSome h n) :: IO (Either SomeException ByteString)
    case result of
      Left err    -> return $ Left (show err)
      Right bytes -> return $ Right bytes

  closeReader = hClose

spec :: Spec
spec = do
  describe "Streaming" $ do
      it "reads from source and writes to sink" $ do
        (server, client) <- makeSocketPair
        result <- newTVarIO "" :: IO (TVar ByteString)
        let parser bs = Right (pack [head bs], tail bs) :: Either ParserErr (ByteString, ByteString)
        let sink curr = atomically $ modifyTVar' result (`append` curr)
        dl <- defaultLogger'
        (forkIO . runWithLogger dl) (run client parser sink :: AppM ())
        hPut server "Hello, World"
        atomically $ assertTVarWithRetry result "Hello, World"
        hClose server
        hClose client
      it "continues reading from the handle after reaching end" $ do
        (server, client) <- makeSocketPair
        result <- newTVarIO "" :: IO (TVar ByteString)
        let parser bs = Right (pack [head bs], tail bs) :: Either ParserErr (ByteString, ByteString)
        let sink curr = atomically $ modifyTVar' result (`append` curr)
        dl <- defaultLogger'
        (forkIO . runWithLogger dl) (run client parser sink :: AppM ())
        hPut server "Hello, World"
        atomically $ assertTVarWithRetry result "Hello, World"
        hPut server "Hello, again"
        atomically $ assertTVarWithRetry result "Hello, WorldHello, again"
        hClose server
        hClose client
      it "applies the parser healing" $ do
        (server, client) <- makeSocketPair
        result <- newTVarIO "" :: IO (TVar ByteString)
        let sink curr = atomically $ modifyTVar' result (`append` curr)
        dl <- defaultLogger'
        (forkIO . runWithLogger dl) (run client testParserExcludingUpper sink :: AppM ())
        hPut server "HELLO WORLD hello, world"
        atomically $ assertTVarWithRetry result "  hello, world"
        hClose server
        hClose client
      it "waits for more data" $ do
        (server, client) <- makeSocketPair
        result <- newTVarIO "" :: IO (TVar ByteString)
        let sink curr = atomically $ modifyTVar' result (`append` curr)
        dl <- defaultLogger'
        (forkIO . runWithLogger dl) (run client testParserForExplicitWord sink :: AppM ())
        hPut server "part1"
        threadDelay 100000
        atomically $ ensureTVarIsEmpty result
        hPut server "part2"
        atomically $ assertTVarWithRetry result "part1part2"
        hClose server
        hClose client

  describe "Streaming with NATS MSG parser" $ do
      it "parses MSG with payload larger than TCP read buffer" $ do
        (server, client) <- makeSocketPair
        results <- newTVarIO [] :: IO (TVar [ParsedMessage])
        let sink' msg = atomically $ modifyTVar' results (++ [msg])
        dl <- defaultLogger'
        (forkIO . runWithLogger dl) (run client genericParse sink' :: AppM ())
        -- Send a MSG with 10KB payload (well over the 4096-byte source read buffer)
        let bigPayload = replicate 10000 0x41  -- 10KB of 'A'
            msg = "MSG foo 1 10000\r\n" <> bigPayload <> "\r\n"
        hPut server msg
        threadDelay 500000  -- wait for processing
        msgs <- readTVarIO results
        P.length msgs `shouldBe` 1
        let ParsedMsg m = P.head msgs
        subject m `shouldBe` "foo"
        payload m `shouldBe` Just bigPayload
        hClose server
        hClose client

      it "parses small MSG after large MSG" $ do
        (server, client) <- makeSocketPair
        results <- newTVarIO [] :: IO (TVar [ParsedMessage])
        let sink' msg = atomically $ modifyTVar' results (++ [msg])
        dl <- defaultLogger'
        (forkIO . runWithLogger dl) (run client genericParse sink' :: AppM ())
        -- Send large message followed by small message
        let bigPayload = replicate 10000 0x41  -- 10KB of 'A'
            msg1 = "MSG foo 1 10000\r\n" <> bigPayload <> "\r\n"
            msg2 = "MSG bar 2 5\r\nhello\r\n"
        hPut server (msg1 <> msg2)
        atomically $ assertTVarLengthWithRetry results 2
        msgs <- readTVarIO results
        let (ParsedMsg m1) : (ParsedMsg m2) : _ = msgs
        subject m1 `shouldBe` "foo"
        payload m1 `shouldBe` Just bigPayload
        subject m2 `shouldBe` "bar"
        payload m2 `shouldBe` Just "hello"
        hClose server
        hClose client

      it "parses small JSON MSG after large JSON MSG (production failure pattern)" $ do
        (server, client) <- makeSocketPair
        results <- newTVarIO [] :: IO (TVar [ParsedMessage])
        let sink' msg = atomically $ modifyTVar' results (++ [msg])
        dl <- defaultLogger'
        (forkIO . runWithLogger dl) (run client genericParse sink' :: AppM ())
        -- Simulate the production pattern: large ObsOutput followed by small ObsComplete
        let largeContent = replicate 8000 0x41  -- base64-like content
            largeJson = "{\"contents\":{\"channel\":\"Stdout\",\"content\":\"" <> largeContent <> "\"},\"tag\":\"ObsOutput\"}"
            smallJson = "{\"contents\":{\"commandId\":\"abc\",\"exitCode\":0},\"tag\":\"ObsComplete\"}"
            msg1 = "MSG scape.obs.output 1 " <> packStr' (show (length largeJson)) <> "\r\n" <> largeJson <> "\r\n"
            msg2 = "MSG scape.obs.complete 2 " <> packStr' (show (length smallJson)) <> "\r\n" <> smallJson <> "\r\n"
        hPut server (msg1 <> msg2)
        atomically $ assertTVarLengthWithRetry results 2
        msgs <- readTVarIO results
        let (ParsedMsg m1) : (ParsedMsg m2) : _ = msgs
        subject m1 `shouldBe` "scape.obs.output"
        payload m1 `shouldBe` Just largeJson
        subject m2 `shouldBe` "scape.obs.complete"
        payload m2 `shouldBe` Just smallJson
        hClose server
        hClose client

ensureTVarIsEmpty :: TVar ByteString -> STM ()
ensureTVarIsEmpty tvar = do
  content <- readTVar tvar
  Control.Monad.when (content /= empty) retry

assertTVarWithRetry :: Eq a => TVar a -> a -> STM ()
assertTVarWithRetry tvar expected = do
  actual <- readTVar tvar
  Control.Monad.unless (actual == expected) retry

testParserExcludingUpper :: ByteString -> Either ParserErr (ByteString, ByteString)
testParserExcludingUpper bs = case isUpper . head $ bs of
                                False -> Right (pack [head bs], tail bs) ;
                                True -> Left (UnexpectedChar [chr .fromIntegral . head $ bs] (length bs))

testParserForExplicitWord :: ByteString -> Either ParserErr (ByteString, ByteString)
testParserForExplicitWord bs
  | bs == "part1part2" = Right (bs, empty)
  | bs `isPrefixOf` "part1part2" = Left (UnexpectedEndOfInput "test" (length bs))
  | otherwise          = Left (UnexpectedChar [chr .fromIntegral . head $ bs] 1)

assertTVarLengthWithRetry :: TVar [a] -> Int -> STM ()
assertTVarLengthWithRetry tvar expected = do
  actual <- readTVar tvar
  Control.Monad.unless (P.length actual >= expected) retry

packStr' :: String -> ByteString
packStr' = encodeUtf8 . T.pack

makeSocketPair :: IO (Handle, Handle)
makeSocketPair = do
  serverSock <- socket AF_INET Stream defaultProtocol
  setSocketOption serverSock ReuseAddr 1
  bind serverSock (SockAddrInet 0 (tupleToHostAddress (127,0,0,1)))
  listen serverSock 1
  SockAddrInet port _ <- getSocketName serverSock

  -- initiate client connection
  clientSock <- socket AF_INET Stream defaultProtocol
  connect clientSock (SockAddrInet port (tupleToHostAddress (127,0,0,1)))

  -- accept connection from server side
  (serverConn, _) <- accept serverSock

  -- convert both sides to handles
  serverHandle <- socketToHandle serverConn ReadWriteMode
  clientHandle <- socketToHandle clientSock ReadWriteMode
  hSetBuffering serverHandle NoBuffering
  hSetBuffering clientHandle NoBuffering

  return (serverHandle, clientHandle)
