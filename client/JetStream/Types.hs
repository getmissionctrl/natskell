{-# LANGUAGE DeriveGeneric     #-}
{-# LANGUAGE LambdaCase        #-}
{-# LANGUAGE OverloadedStrings #-}

module JetStream.Types where

import           Data.Aeson
import qualified Data.ByteString as BS
import qualified Data.Text       as T
import           GHC.Generics

-- | Common error in JetStream API responses
data ApiError = ApiError
                  { aeCode        :: Int
                  , aeErrCode     :: Int
                  , aeDescription :: T.Text
                  }
  deriving (Eq, Generic, Show)

instance FromJSON ApiError where
  parseJSON = withObject "ApiError" $ \v -> ApiError
    <$> v .: "code"
    <*> v .: "err_code"
    <*> v .: "description"

instance ToJSON ApiError where
  toJSON e = object
    [ "code" .= aeCode e
    , "err_code" .= aeErrCode e
    , "description" .= aeDescription e
    ]

-- | Wrapper for all JetStream API responses
data ApiResponse a = ApiResponse
                       { apiType  :: Maybe T.Text
                       , apiError :: Maybe ApiError
                       , apiData  :: Maybe a
                       }
  deriving (Eq, Show)

instance FromJSON a => FromJSON (ApiResponse a) where
  parseJSON = withObject "ApiResponse" $ \v -> do
    typ <- v .:? "type"
    err <- v .:? "error"
    let dat = case fromJSON (Object v) of
                Success a -> Just a
                _         -> Nothing
    return $ ApiResponse typ err dat

-- | Publish acknowledgment from JetStream
data PubAck = PubAck
                { paStream    :: T.Text
                , paSeq       :: Word
                , paDuplicate :: Bool
                }
  deriving (Eq, Generic, Show)

instance FromJSON PubAck where
  parseJSON = withObject "PubAck" $ \v -> PubAck
    <$> v .: "stream"
    <*> v .: "seq"
    <*> v .:? "duplicate" .!= False

-- Retention policies
data RetentionPolicy = LimitsPolicy | InterestPolicy | WorkQueuePolicy
  deriving (Eq, Show)

instance FromJSON RetentionPolicy where
  parseJSON = withText "RetentionPolicy" $ \case
    "limits"     -> pure LimitsPolicy
    "interest"   -> pure InterestPolicy
    "workqueue"  -> pure WorkQueuePolicy
    other        -> fail $ "Unknown retention policy: " ++ T.unpack other

instance ToJSON RetentionPolicy where
  toJSON LimitsPolicy    = String "limits"
  toJSON InterestPolicy  = String "interest"
  toJSON WorkQueuePolicy = String "workqueue"

-- Storage type
data StorageType = FileStorage | MemoryStorage
  deriving (Eq, Show)

instance FromJSON StorageType where
  parseJSON = withText "StorageType" $ \case
    "file"   -> pure FileStorage
    "memory" -> pure MemoryStorage
    other    -> fail $ "Unknown storage type: " ++ T.unpack other

instance ToJSON StorageType where
  toJSON FileStorage   = String "file"
  toJSON MemoryStorage = String "memory"

-- Discard policy
data DiscardPolicy = DiscardOld | DiscardNew
  deriving (Eq, Show)

instance FromJSON DiscardPolicy where
  parseJSON = withText "DiscardPolicy" $ \case
    "old" -> pure DiscardOld
    "new" -> pure DiscardNew
    other -> fail $ "Unknown discard policy: " ++ T.unpack other

instance ToJSON DiscardPolicy where
  toJSON DiscardOld = String "old"
  toJSON DiscardNew = String "new"

-- | Stream configuration
data StreamConfig = StreamConfig
                      { scName        :: T.Text
                      , scSubjects    :: [T.Text]
                      , scRetention   :: RetentionPolicy
                      , scStorage     :: StorageType
                      , scNumReplicas :: Int
                      , scMaxMsgs     :: Maybe Int
                      , scMaxBytes    :: Maybe Int
                      , scMaxAge      :: Maybe Int
                        -- nanoseconds
                      , scMaxMsgSize  :: Maybe Int
                      , scDiscard     :: Maybe DiscardPolicy
                      , scDuplicates  :: Maybe Int
                      -- nanoseconds (dedup window)
                      }
  deriving (Eq, Show)

instance FromJSON StreamConfig where
  parseJSON = withObject "StreamConfig" $ \v -> StreamConfig
    <$> v .: "name"
    <*> v .:? "subjects" .!= []
    <*> v .:? "retention" .!= LimitsPolicy
    <*> v .:? "storage" .!= FileStorage
    <*> v .:? "num_replicas" .!= 1
    <*> v .:? "max_msgs"
    <*> v .:? "max_bytes"
    <*> v .:? "max_age"
    <*> v .:? "max_msg_size"
    <*> v .:? "discard"
    <*> v .:? "duplicate_window"

instance ToJSON StreamConfig where
  toJSON c = object $ filter ((/= Null) . snd)
    [ "name" .= scName c
    , "subjects" .= scSubjects c
    , "retention" .= scRetention c
    , "storage" .= scStorage c
    , "num_replicas" .= scNumReplicas c
    , "max_msgs" .= scMaxMsgs c
    , "max_bytes" .= scMaxBytes c
    , "max_age" .= scMaxAge c
    , "max_msg_size" .= scMaxMsgSize c
    , "discard" .= scDiscard c
    , "duplicate_window" .= scDuplicates c
    ]

-- | Stream state from the server
data StreamState = StreamState
                     { ssMessages      :: Word
                     , ssBytes         :: Word
                     , ssFirstSeq      :: Word
                     , ssLastSeq       :: Word
                     , ssConsumerCount :: Int
                     }
  deriving (Eq, Show)

instance FromJSON StreamState where
  parseJSON = withObject "StreamState" $ \v -> StreamState
    <$> v .: "messages"
    <*> v .: "bytes"
    <*> v .: "first_seq"
    <*> v .: "last_seq"
    <*> v .: "consumer_count"

-- | Full stream info returned by server
data StreamInfo = StreamInfo
                    { siConfig  :: StreamConfig
                    , siState   :: StreamState
                    , siCreated :: T.Text
                    }
  deriving (Eq, Show)

instance FromJSON StreamInfo where
  parseJSON = withObject "StreamInfo" $ \v -> StreamInfo
    <$> v .: "config"
    <*> v .: "state"
    <*> v .: "created"

-- Ack policies
data AckPolicy = AckNone | AckAll | AckExplicit
  deriving (Eq, Show)

instance FromJSON AckPolicy where
  parseJSON = withText "AckPolicy" $ \case
    "none"     -> pure AckNone
    "all"      -> pure AckAll
    "explicit" -> pure AckExplicit
    other      -> fail $ "Unknown ack policy: " ++ T.unpack other

instance ToJSON AckPolicy where
  toJSON AckNone     = String "none"
  toJSON AckAll      = String "all"
  toJSON AckExplicit = String "explicit"

-- Deliver policies
data DeliverPolicy = DeliverAll | DeliverLast | DeliverNew | DeliverByStartSeq | DeliverByStartTime
  deriving (Eq, Show)

instance FromJSON DeliverPolicy where
  parseJSON = withText "DeliverPolicy" $ \case
    "all"               -> pure DeliverAll
    "last"              -> pure DeliverLast
    "new"               -> pure DeliverNew
    "by_start_sequence" -> pure DeliverByStartSeq
    "by_start_time"     -> pure DeliverByStartTime
    other               -> fail $ "Unknown deliver policy: " ++ T.unpack other

instance ToJSON DeliverPolicy where
  toJSON DeliverAll         = String "all"
  toJSON DeliverLast        = String "last"
  toJSON DeliverNew         = String "new"
  toJSON DeliverByStartSeq  = String "by_start_sequence"
  toJSON DeliverByStartTime = String "by_start_time"

-- Replay policy
data ReplayPolicy = ReplayInstant | ReplayOriginal
  deriving (Eq, Show)

instance FromJSON ReplayPolicy where
  parseJSON = withText "ReplayPolicy" $ \case
    "instant"  -> pure ReplayInstant
    "original" -> pure ReplayOriginal
    other      -> fail $ "Unknown replay policy: " ++ T.unpack other

instance ToJSON ReplayPolicy where
  toJSON ReplayInstant  = String "instant"
  toJSON ReplayOriginal = String "original"

-- | Consumer configuration
data ConsumerConfig = ConsumerConfig
                        { ccDurableName   :: Maybe T.Text
                        , ccName          :: Maybe T.Text
                        , ccAckPolicy     :: AckPolicy
                        , ccDeliverPolicy :: DeliverPolicy
                        , ccAckWait       :: Maybe Int
                          -- nanoseconds
                        , ccMaxDeliver    :: Maybe Int
                        , ccFilterSubject :: Maybe T.Text
                        , ccReplayPolicy  :: Maybe ReplayPolicy
                        , ccMaxAckPending :: Maybe Int
                        , ccOptStartSeq   :: Maybe Word
                        , ccOptStartTime  :: Maybe T.Text
                        }
  deriving (Eq, Show)

instance FromJSON ConsumerConfig where
  parseJSON = withObject "ConsumerConfig" $ \v -> ConsumerConfig
    <$> v .:? "durable_name"
    <*> v .:? "name"
    <*> v .:? "ack_policy" .!= AckExplicit
    <*> v .:? "deliver_policy" .!= DeliverAll
    <*> v .:? "ack_wait"
    <*> v .:? "max_deliver"
    <*> v .:? "filter_subject"
    <*> v .:? "replay_policy"
    <*> v .:? "max_ack_pending"
    <*> v .:? "opt_start_seq"
    <*> v .:? "opt_start_time"

instance ToJSON ConsumerConfig where
  toJSON c = object $ filter ((/= Null) . snd)
    [ "durable_name" .= ccDurableName c
    , "name" .= ccName c
    , "ack_policy" .= ccAckPolicy c
    , "deliver_policy" .= ccDeliverPolicy c
    , "ack_wait" .= ccAckWait c
    , "max_deliver" .= ccMaxDeliver c
    , "filter_subject" .= ccFilterSubject c
    , "replay_policy" .= ccReplayPolicy c
    , "max_ack_pending" .= ccMaxAckPending c
    , "opt_start_seq" .= ccOptStartSeq c
    , "opt_start_time" .= ccOptStartTime c
    ]

-- | Consumer info returned by server
data ConsumerInfo = ConsumerInfo
                      { ciName          :: T.Text
                      , ciStreamName    :: T.Text
                      , ciConfig        :: ConsumerConfig
                      , ciNumPending    :: Word
                      , ciNumAckPending :: Int
                      , ciCreated       :: T.Text
                      }
  deriving (Eq, Show)

instance FromJSON ConsumerInfo where
  parseJSON = withObject "ConsumerInfo" $ \v -> ConsumerInfo
    <$> v .: "name"
    <*> v .: "stream_name"
    <*> v .: "config"
    <*> v .: "num_pending"
    <*> v .:? "num_ack_pending" .!= 0
    <*> v .: "created"

-- | Delete response from JetStream API
newtype DeleteResponse = DeleteResponse { drSuccess :: Bool }
  deriving (Eq, Show)

instance FromJSON DeleteResponse where
  parseJSON = withObject "DeleteResponse" $ \v -> DeleteResponse <$> v .: "success"

-- | Fetch request for pull consumers
data FetchRequest = FetchRequest
                      { frBatch   :: Int
                      , frExpires :: Maybe Int
                        -- nanoseconds
                      , frNoWait  :: Bool
                      }
  deriving (Eq, Show)

instance ToJSON FetchRequest where
  toJSON r = object $ filter ((/= Null) . snd)
    [ "batch" .= frBatch r
    , "expires" .= frExpires r
    , "no_wait" .= frNoWait r
    ]

-- | A JetStream message with metadata for acking
data JsMsg = JsMsg
               { jmSubject :: BS.ByteString
               , jmPayload :: Maybe BS.ByteString
               , jmHeaders :: Maybe [(BS.ByteString, BS.ByteString)]
               , jmReplyTo :: BS.ByteString
               -- the $JS.ACK.* subject used for ack/nak/term
               }
  deriving (Eq, Show)
