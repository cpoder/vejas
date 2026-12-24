use crate::{
    backoff::{Backoff, BackoffConfig, ErrorOrThrottle},
    client::error::{Error, RequestContext, Result},
    connection::{
        BrokerCache, BrokerCacheGeneration, BrokerConnection, BrokerConnector, MessengerTransport,
        MetadataLookupMode,
    },
    messenger::RequestError,
    protocol::{
        error::Error as ProtocolError,
        messages::{
            DeleteRecordsRequest, DeleteRecordsResponse, DeleteRequestPartition,
            DeleteRequestTopic, DeleteResponsePartition, FetchRequest, FetchRequestPartition,
            FetchRequestTopic, FetchResponse, FetchResponseAbortedTransaction,
            FetchResponsePartition, IsolationLevel, ListOffsetsRequest,
            ListOffsetsRequestPartition, ListOffsetsRequestTopic, ListOffsetsResponse,
            ListOffsetsResponsePartition, MetadataResponse, NORMAL_CONSUMER, ProduceRequest,
            ProduceRequestPartitionData, ProduceRequestTopicData, ProduceResponse,
        },
        primitives::*,
        record::{Record as ProtocolRecord, *},
    },
    record::{Record, RecordAndOffset},
    throttle::maybe_throttle,
    validation::ExactlyOne,
};
use chrono::{DateTime, LocalResult, TimeZone, Utc};
use std::{
    collections::HashSet,
    ops::{ControlFlow, Deref, Range},
    sync::Arc,
};
use tokio::sync::Mutex;
use tracing::{debug, error, info};

use super::{
    error::{BatchRefusal, ServerErrorResponse},
    metadata_cache::MetadataCacheGeneration,
};

/// How strongly a [`PartitionClient`] is bound to a partition.
///
/// Under some circumstances and broker implementations, you might face a [`ProtocolError::UnknownTopicOrPartition`]
/// for nearly all operations directly after topic/partition creation. Since the Kafka protocol offers no (at least
/// to our knowledge) way to differentiate between "a topic/partition actually does not exist" and "our multiverse
/// split brain is not synced up yet", we can only offer you a manual way to wait for topic existence.
///
/// We offer the following ways to deal with this:
///
/// - Use a [`Error`](Self::Error). All other methods (including the creation of a [`PartitionClient`]) may produce
///   sporadic [`ProtocolError::UnknownTopicOrPartition`] errors.
/// - Use a [`Retry`](Self::Error) which assumes a partition exists and retries [`ProtocolError::UnknownTopicOrPartition`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnknownTopicHandling {
    /// When a [`ProtocolError::UnknownTopicOrPartition`] is returned by Kafka,
    /// it is passed up to the user to handle.
    ///
    /// These errors may occur spuriously.
    Error,

    /// Always retry operations that return a
    /// [`ProtocolError::UnknownTopicOrPartition`], until the operation succeeds
    /// or a different error is returned.
    ///
    /// This may unpredictably increase operation latency.
    Retry,
}

/// Compression of records.
///
/// This is only relevant for [produce requests](PartitionClient::produce). There the client compresses the records.
///
/// For [fetch requests](PartitionClient::fetch_records) we have to accept a message as it exists, i.e. how it was
/// originally compressed. The broker will NOT change the data compression based on our request.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    #[default]
    NoCompression,
    #[cfg(feature = "compression-gzip")]
    Gzip,
    #[cfg(feature = "compression-lz4")]
    Lz4,
    #[cfg(feature = "compression-snappy")]
    Snappy,
    #[cfg(feature = "compression-zstd")]
    Zstd,
}

/// Which type of offset should be requested by [`PartitionClient::get_offset`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OffsetAt {
    /// Earliest existing record.
    ///
    /// This is NOT the earliest produced record but the earliest record that is still kept, i.e. the offset might
    /// change if records are pruned by Kafka (retention policy) or if the are deleted.
    Earliest,

    /// The latest existing record.
    Latest,

    /// Timestamp
    ///
    /// The Kafka API supports querying an offset based on a timestamp, but the behavior seems to be
    /// semi-defined, unintuitive (even within Apache Kafka) and inconsistent between Apache Kafka and Redpanda. Mostly it
    /// offers timestamp based querying with millisecond precision.
    Timestamp(DateTime<Utc>),
}

#[derive(Debug)]
struct CurrentBroker {
    broker: Option<BrokerConnection>,
    gen_broker: BrokerCacheGeneration,
    gen_leader_from_arbitrary: Option<MetadataCacheGeneration>,
    gen_leader_from_self: Option<MetadataCacheGeneration>,
}

/// Many operations must be performed on the leader for a partition
///
/// Additionally a partition is the unit of concurrency within Kafka
///
/// As such a [`PartitionClient`] is a dedicated connection to the broker that
/// is the leader for a given partition.
///
/// In the event of a leadership change, [`PartitionClient`] will transparently
/// handle migrating to the new broker
///
pub struct PartitionClient {
    topic: String,
    partition: i32,
    brokers: Arc<BrokerConnector>,

    backoff_config: Arc<BackoffConfig>,

    /// Current broker connection if any
    current_broker: Mutex<CurrentBroker>,

    unknown_topic_handling: UnknownTopicHandling,

    /// Vejas patch (ADR-0044): what the records of one fetch may take once
    /// decoded.
    max_decoded_bytes: usize,
}

/// Vejas patch (ADR-0044): what one fetch got.
#[derive(Debug)]
pub struct FetchedRecords {
    /// The records from the offset fetched on. The records of aborted
    /// transactions are left out, and so are the transaction markers.
    pub records: Vec<RecordAndOffset>,

    /// Where the next fetch starts: past every batch this one read, the
    /// records it left out included. A fetch that gets only transaction
    /// markers, or aborted records, hands out no record and still moves on.
    pub next_offset: i64,

    /// The partition's high watermark.
    pub high_watermark: i64,
}

/// Vejas patch (ADR-0044): what one fetch got, its records not read yet
/// ([`PartitionClient::fetch_raw`]). [`decode`](Self::decode) reads them.
/// Its `Debug` gives sizes, not the records.
pub struct RawFetch {
    topic: String,
    partition: i32,
    offset: i64,
    fetched: FetchResponsePartition,
    max_decoded_bytes: usize,
}

impl RawFetch {
    /// What a fetch of `topic`'s `partition` from `offset` would have got:
    /// `records`, a record set as a broker sends it, and the partition's
    /// high watermark. For tests and tools that decode record sets a fetch
    /// did not get, kafka-in's among them.
    pub fn from_record_set(
        topic: impl Into<String>,
        partition: i32,
        offset: i64,
        high_watermark: i64,
        records: Vec<u8>,
        max_decoded_bytes: usize,
    ) -> Self {
        Self {
            topic: topic.into(),
            partition,
            offset,
            fetched: FetchResponsePartition {
                partition_index: Int32(partition),
                error_code: None,
                high_watermark: Int64(high_watermark),
                last_stable_offset: None,
                aborted_transactions: vec![],
                records,
            },
            max_decoded_bytes,
        }
    }

    /// The offset fetched from.
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// The partition's high watermark.
    pub fn high_watermark(&self) -> i64 {
        self.fetched.high_watermark.0
    }

    /// The bytes of record batches the broker sent, which
    /// [`decode`](Self::decode) reads.
    pub fn len(&self) -> usize {
        self.fetched.records.len()
    }

    /// Whether the broker sent no batch: the fetch waited, and nothing came.
    pub fn is_empty(&self) -> bool {
        self.fetched.records.is_empty()
    }

    /// Reads the batches, within
    /// [`ClientBuilder::max_decoded_bytes`](crate::client::ClientBuilder::max_decoded_bytes).
    /// A whole batch that cannot be read, or that goes past the limit alone,
    /// or whose offsets the log does not have, is handed out as
    /// [`Fetched::Refused`] at its place, and the reading goes on past it
    /// ([`read_record_set`]). It takes the CPU and the memory of the fetch,
    /// and no runtime: a consumer may run it on a thread of its own, and
    /// bound how many fetches decode at once.
    pub fn decode(self) -> Result<DecodedFetch> {
        decode_fetched(
            &self.topic,
            self.partition,
            self.fetched,
            self.offset,
            self.max_decoded_bytes,
        )
    }
}

/// Vejas patch (ADR-0044): the records of one fetch, handed out one at a time
/// from the batches they were read into ([`RawFetch::decode`]).
///
/// Upstream moved every record into one list, which doubled as it grew,
/// while the batches they came from were still held. Each record leaves its
/// batch as it is handed out now, and a batch's list goes once its last
/// record is out. The records of aborted transactions and the transaction
/// markers are left out, as [`PartitionClient::fetch`] leaves them out. Its
/// `Debug` gives counts, not the records.
pub struct DecodedFetch {
    topic: String,
    partition: i32,
    batches: std::vec::IntoIter<RecordBatch>,
    /// How many of `batches` were taken.
    taken: usize,
    /// The batches that cannot be read, each at its place among `batches`.
    refused: std::iter::Peekable<std::vec::IntoIter<Refused>>,
    open: Option<OpenBatch>,
    request_offset: i64,
    aborted: std::iter::Peekable<std::vec::IntoIter<(i64, i64)>>,
    aborting: HashSet<i64>,
    /// The records still in the batches, those to be left out among them.
    left: usize,
    next_offset: i64,
    high_watermark: i64,
}

/// A batch whose records are being handed out.
struct OpenBatch {
    base_offset: i64,
    first_timestamp: i64,
    /// The broker's time, in a batch it timed (LogAppendTime).
    log_append_time: Option<i64>,
    records: std::vec::IntoIter<ProtocolRecord>,
}

/// Vejas patch (ADR-0044): a record as [`DecodedFetch`] hands it out, with
/// its time in milliseconds as the protocol gives it, where [`Record`] takes
/// a date.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchedRecord {
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    /// `None` for a null value: a tombstone, on a compacted topic.
    pub value: Option<Vec<u8>>,
    /// In the producer's order, a name sent twice kept twice (patch 3).
    pub headers: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// Milliseconds since 1970-01-01 UTC: the broker's time in a batch it
    /// timed (LogAppendTime, patch 2), or else the batch's first time plus
    /// the record's delta, `None` when that sum overflows. Upstream failed
    /// the whole fetch on such a time, and on a time past what a date holds,
    /// so a consumer never got past the record; [`PartitionClient::fetch`]
    /// still fails there.
    pub timestamp_millis: Option<i64>,
}

/// Vejas patch (ADR-0044): what a [`DecodedFetch`] hands out, in the order of
/// the record set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fetched {
    /// A batch read whole: its offsets, before its records. A transaction
    /// marker, and a batch of an aborted transaction, are batches whose
    /// records are not handed out; a batch before the offset fetched is
    /// handed out too, without its records.
    Batch { first_offset: i64, last_offset: i64 },
    /// A record, from the offset fetched on.
    Record(FetchedRecord),
    /// A whole batch that cannot be read, at its place.
    Refused(RefusedBatch),
}

/// Vejas patch (ADR-0044): a whole batch of a fetch that cannot be read. It
/// stays in the partition, and a fetch from an offset inside it meets it
/// first; a broker that finds a batch by the last offset its header gives
/// (Kafka 3.x) sends it first for an offset after it too, while that header
/// claims more than the batch holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedBatch {
    /// Its first offset, from its header, which its CRC does not cover.
    pub first_offset: i64,
    /// Its last offset, from its header, when its CRC, which covers it,
    /// holds and the log has its offsets.
    pub last_offset: Option<i64>,
    /// Its last offset as its header gives it, when its CRC fails: a hint,
    /// that nothing checks, given only when it is above `first_offset`. A
    /// last offset delta of `i32::MAX` points 2^31 offsets ahead.
    pub unverified_last_offset: Option<i64>,
    /// What follows it in the response. A batch whose CRC holds bounds it.
    pub after: After,
    /// Its size on the wire, in bytes: its length field and the 12 bytes
    /// before it. The record set was split by it, CRC or not. For a first
    /// batch whose length field goes past the response
    /// ([`BatchRefusal::LengthPastEnd`]), the bytes the response has of it.
    pub size: usize,
    /// Whether its CRC holds.
    pub crc_holds: bool,
    pub reason: BatchRefusal,
}

pub use crate::protocol::record::After;

impl RefusedBatch {
    fn new(refused: Refused) -> Self {
        let Refused { batch, after, .. } = refused;
        let reason = if let Some(e) = DecodeLimitExceeded::find(&batch.error) {
            BatchRefusal::DecodeLimit { limit: e.limit }
        } else if let Some(e) = OffsetsOutsideLog::find(&batch.error) {
            BatchRefusal::OffsetsOutsideLog(e)
        } else if let Some(e) = LengthPastEnd::find(&batch.error) {
            BatchRefusal::LengthPastEnd(e)
        } else {
            BatchRefusal::Malformed(batch.error.to_string())
        };
        Self {
            first_offset: batch.base_offset,
            last_offset: batch.last_offset,
            unverified_last_offset: batch.unverified_last_offset,
            after,
            size: batch.size,
            crc_holds: batch.crc_holds,
            reason,
        }
    }

    /// Whether it is a batch the log took while the broker read the fetch,
    /// after the broker read the high watermark it sent: it starts at `at`,
    /// where the fetch goes on, and `at` is that high watermark. The next
    /// fetch reads it.
    pub fn appended_while_read(&self, at: i64, high_watermark: i64) -> bool {
        matches!(
            self.reason,
            BatchRefusal::OffsetsOutsideLog(OffsetsOutsideLog {
                previous_last_offset: None,
                ..
            })
        ) && self.first_offset == at
            && at == high_watermark
    }

    /// The error [`PartitionClient::fetch`] fails with when it meets the
    /// batch first.
    fn into_error(self, topic: &str, partition: i32, high_watermark: i64) -> Error {
        Error::BatchRefused {
            topic: topic.to_owned(),
            partition,
            first_offset: self.first_offset,
            last_offset: self.last_offset,
            unverified_last_offset: self.unverified_last_offset,
            high_watermark,
            batch_size: self.size,
            reason: self.reason,
        }
    }
}

impl std::fmt::Debug for RawFetch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawFetch")
            .field("topic", &self.topic)
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .field("high_watermark", &self.high_watermark())
            .field("bytes", &self.len())
            .finish()
    }
}

impl std::fmt::Debug for DecodedFetch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodedFetch")
            .field("records_left_at_most", &self.left)
            .field("next_offset", &self.next_offset)
            .field("high_watermark", &self.high_watermark)
            .finish()
    }
}

impl std::fmt::Debug for PartitionClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PartitionClient({}:{})", self.topic, self.partition)
    }
}

impl PartitionClient {
    pub(super) async fn new(
        topic: String,
        partition: i32,
        brokers: Arc<BrokerConnector>,
        unknown_topic_handling: UnknownTopicHandling,
        backoff_config: Arc<BackoffConfig>,
        max_decoded_bytes: usize,
    ) -> Result<Self> {
        let p = Self {
            topic,
            partition,
            brokers: Arc::clone(&brokers),
            backoff_config,
            current_broker: Mutex::new(CurrentBroker {
                broker: None,
                gen_broker: BrokerCacheGeneration::START,
                gen_leader_from_arbitrary: None,
                gen_leader_from_self: None,
            }),
            unknown_topic_handling,
            max_decoded_bytes,
        };

        // Force discover and establish a cached connection to the leader
        let scope = &p;
        maybe_retry(
            &p.backoff_config,
            p.unknown_topic_handling,
            &*brokers,
            "leader_detection",
            || async move {
                scope
                    .get()
                    .await
                    .map_err(|e| ErrorOrThrottle::Error((e, None)))?;
                Ok(())
            },
        )
        .await?;

        Ok(p)
    }

    /// Topic
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Partition
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Produce a batch of records to the partition
    pub async fn produce(
        &self,
        records: Vec<Record>,
        compression: Compression,
    ) -> Result<Vec<i64>> {
        // skip request entirely if `records` is empty
        if records.is_empty() {
            return Ok(vec![]);
        }

        let n = records.len() as i64;
        let request = &build_produce_request(self.partition, &self.topic, records, compression);

        maybe_retry(
            &self.backoff_config,
            self.unknown_topic_handling,
            self,
            "produce",
            || async move {
                let (broker, r#gen) = self
                    .get()
                    .await
                    .map_err(|e| ErrorOrThrottle::Error((e, None)))?;
                let response = broker
                    .request(&request)
                    .await
                    .map_err(|e| ErrorOrThrottle::Error((e.into(), Some(r#gen))))?;
                // Vejas patch (ADR-0044): a broker throttles a produce once
                // its records are in the log, so a throttled answer still
                // says what was written. Upstream sent the request again
                // after the throttle, which wrote the records a second time,
                // and again for as long as the broker throttled. The answer
                // is read, then the client waits out the throttle.
                let throttle = response.throttle_time_ms.map_or(0, |t| t.0.max(0));
                let result = process_produce_response(self.partition, &self.topic, n, response)
                    .map_err(|e| ErrorOrThrottle::Error((e, Some(r#gen))));
                if throttle > 0 {
                    info!(throttle_ms = throttle, "produce answered, broker asked us to throttle");
                    tokio::time::sleep(std::time::Duration::from_millis(throttle as u64)).await;
                }
                result
            },
        )
        .await
    }

    /// Fetch `bytes` bytes of record data starting at sequence number `offset`
    ///
    /// Returns the records, and the current high watermark.
    ///
    /// Vejas patch (ADR-0044): a consumer that fetches next from the offset
    /// after the last record it got stays in place when a fetch gets only
    /// transaction markers, or aborted records. [`fetch`](Self::fetch) says
    /// where to fetch next.
    ///
    ///
    /// # Error Handling
    /// Fetching records outside the range known the to broker (marked by low and high watermark) will lead to a
    /// [`ServerError`](Error::ServerError) with [`OffsetOutOfRange`](ProtocolError::OffsetOutOfRange). You may use
    /// [`get_offset`](Self::get_offset) to determine the offset range.
    pub async fn fetch_records(
        &self,
        offset: i64,
        bytes: Range<i32>,
        max_wait_ms: i32,
    ) -> Result<(Vec<RecordAndOffset>, i64)> {
        let fetched = self.fetch(offset, bytes, max_wait_ms).await?;
        Ok((fetched.records, fetched.high_watermark))
    }

    /// Vejas patch (ADR-0044): [`fetch_records`](Self::fetch_records), and
    /// where the next fetch starts.
    ///
    /// The fetch reads committed records only: the records of aborted
    /// transactions are left out, as the Java consumer leaves them out, and
    /// the transaction markers too. The records of one fetch take at most
    /// [`ClientBuilder::max_decoded_bytes`](crate::client::ClientBuilder::max_decoded_bytes)
    /// once decoded: the fetch stops before the batch that would go past it,
    /// or before a batch that cannot be read, and hands out the records before
    /// it. A first batch that cannot be read, or that goes past the limit
    /// alone, or whose offsets the log does not have, is an
    /// [`Error::BatchRefused`] that gives its offsets. [`RawFetch::decode`]
    /// reads past such a batch instead, and says what follows it.
    pub async fn fetch(
        &self,
        offset: i64,
        bytes: Range<i32>,
        max_wait_ms: i32,
    ) -> Result<FetchedRecords> {
        self.fetch_raw(offset, bytes, max_wait_ms)
            .await?
            .decode()?
            .into_fetched_records()
    }

    /// Vejas patch (ADR-0044): the request of [`fetch`](Self::fetch) alone.
    /// It gives what the broker sent, its records not read yet, and fails as
    /// [`fetch`](Self::fetch) fails, but for the errors of the records,
    /// which [`RawFetch::decode`] gives. The request waits on the network,
    /// the decode takes the CPU and the memory: a consumer runs each where it
    /// suits.
    pub async fn fetch_raw(
        &self,
        offset: i64,
        bytes: Range<i32>,
        max_wait_ms: i32,
    ) -> Result<RawFetch> {
        let request = &build_fetch_request(offset, bytes, max_wait_ms, self.partition, &self.topic);

        let partition = maybe_retry(
            &self.backoff_config,
            self.unknown_topic_handling,
            self,
            "fetch_records",
            || async move {
                let (broker, r#gen) = self
                    .get()
                    .await
                    .map_err(|e| ErrorOrThrottle::Error((e, None)))?;
                let response = broker
                    .request(&request)
                    .await
                    .map_err(|e| ErrorOrThrottle::Error((e.into(), Some(r#gen))))?;
                maybe_throttle(response.throttle_time_ms)?;
                process_fetch_response(self.partition, &self.topic, response, offset)
                    .map_err(|e| ErrorOrThrottle::Error((e, Some(r#gen))))
            },
        )
        .await?;

        Ok(RawFetch {
            topic: self.topic.clone(),
            partition: self.partition,
            offset,
            fetched: partition,
            max_decoded_bytes: self.max_decoded_bytes,
        })
    }

    /// Get offset for this partition.
    ///
    /// Note that the value returned by this method should be considered stale data, since:
    ///
    /// - **[`OffsetAt::Earliest`]:** Might be change at any time due to the Kafka retention policy or by
    ///   [deleting records](Self::delete_records).
    /// - **[`OffsetAt::Latest`]:** Might be change at any time by [producing records](Self::produce).
    pub async fn get_offset(&self, at: OffsetAt) -> Result<i64> {
        let request = &build_list_offsets_request(self.partition, &self.topic, at);

        let partition = maybe_retry(
            &self.backoff_config,
            self.unknown_topic_handling,
            self,
            "get_offset",
            || async move {
                let (broker, r#gen) = self
                    .get()
                    .await
                    .map_err(|e| ErrorOrThrottle::Error((e, None)))?;
                let response = broker
                    .request(&request)
                    .await
                    .map_err(|e| ErrorOrThrottle::Error((e.into(), Some(r#gen))))?;
                maybe_throttle(response.throttle_time_ms)?;
                process_list_offsets_response(self.partition, &self.topic, response)
                    .map_err(|e| ErrorOrThrottle::Error((e, Some(r#gen))))
            },
        )
        .await?;

        extract_offset(partition)
    }

    /// Delete records whose offset is smaller than the given offset.
    ///
    /// # Supported Brokers
    /// Currently this is only supported by Apache Kafka but NOT by Redpanda, see
    /// <https://github.com/redpanda-data/redpanda/issues/1016>.
    pub async fn delete_records(&self, offset: i64, timeout_ms: i32) -> Result<()> {
        let request =
            &build_delete_records_request(offset, timeout_ms, &self.topic, self.partition);

        maybe_retry(
            &self.backoff_config,
            self.unknown_topic_handling,
            self,
            "delete_records",
            || async move {
                let (broker, r#gen) = self
                    .get()
                    .await
                    .map_err(|e| ErrorOrThrottle::Error((e, None)))?;
                let response = broker
                    .request(&request)
                    .await
                    .map_err(|e| ErrorOrThrottle::Error((e.into(), Some(r#gen))))?;
                maybe_throttle(Some(response.throttle_time_ms))?;
                process_delete_records_response(&self.topic, self.partition, response)
                    .map_err(|e| ErrorOrThrottle::Error((e, Some(r#gen))))
            },
        )
        .await?;

        Ok(())
    }

    /// Retrieve the broker ID of the partition leader
    async fn get_leader(
        &self,
        metadata_mode: MetadataLookupMode,
    ) -> Result<(i32, Option<MetadataCacheGeneration>)> {
        let (metadata, r#gen) = self
            .brokers
            .request_metadata(&metadata_mode, Some(vec![self.topic.clone()]))
            .await?;

        // Vejas patch (ADR-0044): the cache holds the topics as the client
        // saw them when it was built, and only a request for every topic
        // fills it again. A partition added to the topic since is missing
        // from it, and the error below came back from the cache on every
        // try. Such an entry is invalidated, and the topic asked of a broker.
        let (metadata, r#gen) = match r#gen {
            Some(cached) if !holds_partition(&metadata, &self.topic, self.partition) => {
                self.brokers.invalidate_metadata_cache(
                    "partition client: a partition the cached metadata does not have",
                    cached,
                );
                self.brokers
                    .request_metadata(
                        &MetadataLookupMode::ArbitraryBroker,
                        Some(vec![self.topic.clone()]),
                    )
                    .await?
            }
            _ => (metadata, r#gen),
        };

        // Vejas patch (ADR-0044): a cached entry that names no leader for the
        // partition is dropped, so that the next try asks a broker
        // (upstream's #303).
        let leader = match self.leader_from_metadata(metadata) {
            Ok(leader) => leader,
            Err(e) => {
                if let Some(r#gen) = r#gen {
                    self.brokers.invalidate_metadata_cache(
                        "partition client: cached metadata has no leader for this partition",
                        r#gen,
                    );
                }
                return Err(e);
            }
        };

        info!(
            topic=%self.topic,
            partition=%self.partition,
            leader,
            %metadata_mode,
            "Detected leader",
        );
        Ok((leader, r#gen))
    }

    /// The leader of this partition, as a metadata response names it.
    fn leader_from_metadata(&self, metadata: MetadataResponse) -> Result<i32> {
        let topic = metadata
            .topics
            .exactly_one()
            .map_err(Error::exactly_one_topic)?;

        if topic.name.0 != self.topic {
            return Err(Error::InvalidResponse(format!(
                "Expected metadata for topic \"{}\" got \"{}\"",
                self.topic, topic.name.0
            )));
        }

        if let Some(e) = topic.error {
            // TODO: Add retry logic
            return Err(Error::ServerError {
                protocol_error: e,
                error_message: None,
                request: RequestContext::Topic(self.topic.clone()),
                response: None,
                is_virtual: false,
            });
        }

        let partition = topic
            .partitions
            .iter()
            .find(|p| p.partition_index.0 == self.partition)
            .ok_or_else(|| {
                Error::InvalidResponse(format!(
                    "Could not find metadata for partition {} in topic \"{}\"",
                    self.partition, self.topic
                ))
            })?;

        if let Some(e) = partition.error {
            // TODO: Add retry logic
            return Err(Error::ServerError {
                protocol_error: e,
                error_message: None,
                request: RequestContext::Partition(self.topic.clone(), self.partition),
                response: None,
                is_virtual: false,
            });
        }

        if partition.leader_id.0 == -1 {
            return Err(Error::ServerError {
                protocol_error: ProtocolError::LeaderNotAvailable,
                error_message: None,
                request: RequestContext::Partition(self.topic.clone(), self.partition),
                response: None,
                is_virtual: true,
            });
        }

        Ok(partition.leader_id.0)
    }
}

/// Caches the partition leader broker.
impl BrokerCache for &PartitionClient {
    type R = MessengerTransport;
    type E = Error;

    async fn get(&self) -> Result<(Arc<Self::R>, BrokerCacheGeneration)> {
        let mut current_broker = self.current_broker.lock().await;
        if let Some(broker) = &current_broker.broker {
            return Ok((Arc::clone(broker), current_broker.gen_broker));
        }

        info!(
            topic=%self.topic,
            partition=%self.partition,
            "Creating new partition-specific broker connection",
        );

        // Perform a request to fetch the topic metadata to determine the
        // current leader.
        //
        // Accept a cached metadata entry as a response because:
        //   * If the leader is offline, the connection call below fails and the cache is invalidated - the next call
        //     will cause the cache to be re-populate with a fresh entry.
        //   * A subsequent query is performed against the leader that does not use the cached entry - this validates
        //     the correctness of the cached entry.
        //
        let (leader, gen_leader_from_arbitrary) =
            self.get_leader(MetadataLookupMode::CachedArbitrary).await?;
        let broker = match self.brokers.connect(leader).await {
            Ok(Some(c)) => Ok(c),
            Ok(None) => {
                if let Some(r#gen) = gen_leader_from_arbitrary {
                    self.brokers.invalidate_metadata_cache(
                        "partition client: broker that is leader is unknown",
                        r#gen,
                    );
                }
                Err(Error::InvalidResponse(format!(
                    "Partition leader {} not found in metadata response",
                    leader
                )))
            }
            Err(e) => {
                if let Some(r#gen) = gen_leader_from_arbitrary {
                    self.brokers.invalidate_metadata_cache(
                        "partition client: error connecting to partition leader",
                        r#gen,
                    );
                }
                Err(e.into())
            }
        }?;

        // Check if the chosen leader also thinks it is the leader.
        //
        // For Kafka (+ Zookeeper) this seems to be required if we don't want to blindly retry `UnknownTopicOrPartition`
        // that happen after we connect to a leader (as advised by another broker) which doesn't know about its assigned
        // partition yet. The metadata query below seems to result in an LeaderNotAvailable in this case and is retried
        // by the layer above.
        //
        // This does not seem to be required for redpanda.
        //
        // Because this check requires the most up-to-date metadata from a specific broker, do not accept a cached
        // metadata response.
        let (leader_self, gen_leader_from_self) = self
            .get_leader(MetadataLookupMode::SpecificBroker(Arc::clone(&broker)))
            .await?;
        if leader != leader_self {
            // Vejas patch (ADR-0044): the generation dropped is the one the
            // cache gave. The request above never takes the cache, so it gives
            // none (the part of upstream's #282 that #303 completes).
            if let Some(r#gen) = gen_leader_from_arbitrary {
                // The cached metadata identified an incorrect leader - it is stale and should be refreshed.
                self.brokers.invalidate_metadata_cache(
                    "partition client: broker that should be leader does treat itself as a leader",
                    r#gen,
                );
            }

            // this might happen if the leader changed after we got the hint from a arbitrary broker and this specific
            // metadata call.
            return Err(Error::ServerError {
                protocol_error: ProtocolError::NotLeaderOrFollower,
                error_message: None,
                request: RequestContext::Partition(self.topic.clone(), self.partition),
                response: Some(ServerErrorResponse::LeaderForward {
                    broker: leader,
                    new_leader: leader_self,
                }),
                is_virtual: true,
            });
        }

        *current_broker = CurrentBroker {
            broker: Some(Arc::clone(&broker)),
            gen_broker: current_broker.gen_broker.bump(),
            gen_leader_from_arbitrary,
            gen_leader_from_self,
        };

        info!(
            topic=%self.topic,
            partition=%self.partition,
            leader,
            "Created new partition-specific broker connection",
        );
        Ok((broker, current_broker.gen_broker))
    }

    async fn invalidate(&self, reason: &'static str, r#gen: BrokerCacheGeneration) {
        let mut current_broker = self.current_broker.lock().await;

        if current_broker.gen_broker != r#gen {
            // stale request
            debug!(
                reason,
                current_gen = current_broker.gen_broker.get(),
                request_gen = r#gen.get(),
                "stale invalidation request for arbitrary broker cache",
            );
            return;
        }

        info!(
            topic = self.topic.deref(),
            partition = self.partition,
            reason,
            "Invaliding cached leader",
        );

        if let Some(r#gen) = current_broker.gen_leader_from_arbitrary {
            self.brokers.invalidate_metadata_cache(reason, r#gen);
        }
        if let Some(r#gen) = current_broker.gen_leader_from_self {
            self.brokers.invalidate_metadata_cache(reason, r#gen);
        }

        current_broker.broker = None
    }
}

/// Takes a `request_name` and a function yielding a fallible future
/// and handles certain classes of error
async fn maybe_retry<B, R, F, T>(
    backoff_config: &BackoffConfig,
    unknown_topic_handling: UnknownTopicHandling,
    broker_cache: B,
    request_name: &str,
    f: R,
) -> Result<T>
where
    B: BrokerCache,
    R: (Fn() -> F) + Send + Sync,
    F: std::future::Future<
            Output = Result<T, ErrorOrThrottle<(Error, Option<BrokerCacheGeneration>)>>,
        > + Send,
{
    let mut backoff = Backoff::new(backoff_config);

    backoff
        .retry_with_backoff(request_name, || async {
            let (error, cache_gen) = match f().await {
                Ok(v) => {
                    return ControlFlow::Break(Ok(v));
                }
                Err(ErrorOrThrottle::Throttle(throttle)) => {
                    return ControlFlow::Continue(ErrorOrThrottle::Throttle(throttle));
                }
                Err(ErrorOrThrottle::Error(e)) => e,
            };

            let retry = match error {
                // Vejas patch (ADR-0044): a refused login is not retried
                Error::Connection(ref e) if e.is_login_refused() => false,
                Error::Request(RequestError::Poisoned(_) | RequestError::IO(_))
                | Error::Connection(_) => {
                    if let Some(cache_gen) = cache_gen {
                        broker_cache
                            .invalidate("partition client: connection broken", cache_gen)
                            .await;
                    }
                    true
                }
                Error::ServerError {
                    protocol_error:
                        ProtocolError::InvalidReplicationFactor
                        | ProtocolError::LeaderNotAvailable
                        | ProtocolError::OffsetNotAvailable,
                    ..
                } => true,
                Error::ServerError {
                    protocol_error: ProtocolError::NotLeaderOrFollower,
                    ..
                } => {
                    if let Some(cache_gen) = cache_gen {
                        broker_cache
                            .invalidate(
                                "partition client: server error: not leader or follower",
                                cache_gen,
                            )
                            .await;
                    }
                    true
                }
                Error::ServerError {
                    protocol_error: ProtocolError::UnknownTopicOrPartition,
                    ..
                } => {
                    if let Some(cache_gen) = cache_gen {
                        broker_cache
                            .invalidate(
                                "partition client: server error: unknown topic or partition",
                                cache_gen,
                            )
                            .await;
                    }
                    unknown_topic_handling == UnknownTopicHandling::Retry
                }
                _ => false,
            };

            if retry {
                ControlFlow::Continue(ErrorOrThrottle::Error(error))
            } else {
                error!(
                    e=%error,
                    request_name,
                    "request encountered fatal error",
                );
                ControlFlow::Break(Err(error))
            }
        })
        .await
        .map_err(Error::RetryFailed)?
}

fn build_produce_request(
    partition: i32,
    topic: &str,
    records: Vec<Record>,
    compression: Compression,
) -> ProduceRequest {
    let n = records.len() as i32;

    // TODO: Retry on failure

    let first_timestamp = records.first().unwrap().timestamp;
    let mut max_timestamp = first_timestamp;

    let records = records
        .into_iter()
        .enumerate()
        .map(|(offset_delta, record)| {
            max_timestamp = max_timestamp.max(record.timestamp);

            ProtocolRecord {
                key: record.key,
                value: record.value,
                timestamp_delta: (record.timestamp - first_timestamp).num_milliseconds(),
                offset_delta: offset_delta as i32,
                headers: record
                    .headers
                    .into_iter()
                    .map(|(key, value)| RecordHeader { key, value })
                    .collect(),
            }
        })
        .collect();

    let record_batch = ProduceRequestPartitionData {
        index: Int32(partition),
        records: Records(vec![RecordBatch {
            base_offset: 0,
            partition_leader_epoch: 0,
            last_offset_delta: n - 1,
            is_transactional: false,
            base_sequence: -1,
            compression: match compression {
                Compression::NoCompression => RecordBatchCompression::NoCompression,
                #[cfg(feature = "compression-gzip")]
                Compression::Gzip => RecordBatchCompression::Gzip,
                #[cfg(feature = "compression-lz4")]
                Compression::Lz4 => RecordBatchCompression::Lz4,
                #[cfg(feature = "compression-snappy")]
                Compression::Snappy => RecordBatchCompression::Snappy,
                #[cfg(feature = "compression-zstd")]
                Compression::Zstd => RecordBatchCompression::Zstd,
            },
            timestamp_type: RecordBatchTimestampType::CreateTime,
            producer_id: -1,
            producer_epoch: -1,
            first_timestamp: first_timestamp.timestamp_millis(),
            max_timestamp: max_timestamp.timestamp_millis(),
            records: ControlBatchOrRecords::Records(records),
        }]),
    };

    ProduceRequest {
        transactional_id: crate::protocol::primitives::NullableString(None),
        acks: Int16(-1),
        timeout_ms: Int32(30_000),
        topic_data: vec![ProduceRequestTopicData {
            name: String_(topic.to_string()),
            partition_data: vec![record_batch],
        }],
    }
}

fn process_produce_response(
    partition: i32,
    topic: &str,
    num_records: i64,
    response: ProduceResponse,
) -> Result<Vec<i64>> {
    let response = response
        .responses
        .exactly_one()
        .map_err(Error::exactly_one_topic)?;

    if response.name.0 != topic {
        return Err(Error::InvalidResponse(format!(
            "Expected write for topic \"{}\" got \"{}\"",
            topic, response.name.0,
        )));
    }

    let response = response
        .partition_responses
        .exactly_one()
        .map_err(Error::exactly_one_partition)?;

    if response.index.0 != partition {
        return Err(Error::InvalidResponse(format!(
            "Expected partition {} for topic \"{}\" got {}",
            partition, topic, response.index.0,
        )));
    }

    match response.error {
        Some(e) => Err(Error::ServerError {
            protocol_error: e,
            error_message: None,
            request: RequestContext::Partition(topic.to_owned(), partition),
            response: None,
            is_virtual: false,
        }),
        None => Ok((0..num_records)
            .map(|x| x + response.base_offset.0)
            .collect()),
    }
}

fn build_fetch_request(
    offset: i64,
    bytes: Range<i32>,
    max_wait_ms: i32,
    partition: i32,
    topic: &str,
) -> FetchRequest {
    FetchRequest {
        replica_id: NORMAL_CONSUMER,
        max_wait_ms: Int32(max_wait_ms),
        min_bytes: Int32(bytes.start),
        max_bytes: Some(Int32(bytes.end.saturating_sub(1))),
        isolation_level: Some(IsolationLevel::ReadCommitted),
        topics: vec![FetchRequestTopic {
            topic: String_(topic.to_string()),
            partitions: vec![FetchRequestPartition {
                partition: Int32(partition),
                fetch_offset: Int64(offset),
                partition_max_bytes: Int32(bytes.end.saturating_sub(1)),
            }],
        }],
    }
}

fn process_fetch_response(
    partition: i32,
    topic: &str,
    response: FetchResponse,
    request_offset: i64,
) -> Result<FetchResponsePartition> {
    let response_topic = response
        .responses
        .exactly_one()
        .map_err(Error::exactly_one_topic)?;

    if response_topic.topic.0 != topic {
        return Err(Error::InvalidResponse(format!(
            "Expected data for topic '{}' but got data for topic '{}'",
            topic, response_topic.topic.0
        )));
    }

    let response_partition = response_topic
        .partitions
        .exactly_one()
        .map_err(Error::exactly_one_partition)?;

    if response_partition.partition_index.0 != partition {
        return Err(Error::InvalidResponse(format!(
            "Expected data for partition {} but got data for partition {}",
            partition, response_partition.partition_index.0
        )));
    }

    if let Some(err) = response_partition.error_code {
        return Err(Error::ServerError {
            protocol_error: err,
            error_message: None,
            request: RequestContext::Fetch {
                topic_name: topic.to_owned(),
                partition_id: partition,
                offset: request_offset,
            },
            response: Some(ServerErrorResponse::PartitionFetchState {
                high_watermark: response_partition.high_watermark.0,
                last_stable_offset: response_partition.last_stable_offset.map(|x| x.0),
            }),
            is_virtual: false,
        });
    }

    Ok(response_partition)
}

/// Vejas patch (ADR-0044): reads the batches of a fetched partition within
/// `max_decoded_bytes`, to hand out their records one at a time.
fn decode_fetched(
    topic: &str,
    partition: i32,
    fetched: FetchResponsePartition,
    offset: i64,
    max_decoded_bytes: usize,
) -> Result<DecodedFetch> {
    let budget = DecodeBudget::new(max_decoded_bytes);
    let high_watermark = fetched.high_watermark.0;
    let set = read_record_set(&fetched.records, &budget, Some(high_watermark)).map_err(|e| {
        Error::InvalidResponse(format!(
            "Fetch at offset {offset} of {topic}/{partition}: {e}"
        ))
    })?;
    // the response's bytes go before a record is handed out: the batches
    // hold what was read from them
    let FetchResponsePartition {
        records,
        aborted_transactions,
        ..
    } = fetched;
    drop(records);
    // a batch whose budget stopped the reading is not handed out: the next
    // fetch starts at it
    let mut decoded = DecodedFetch::new(set.batches, offset, &aborted_transactions, high_watermark);
    decoded.topic = topic.to_owned();
    decoded.partition = partition;
    decoded.refused = set.refused.into_iter().peekable();
    Ok(decoded)
}

/// Vejas patch (ADR-0044): the records of a fetched partition, read within
/// `max_decoded_bytes`, in one list.
#[cfg(test)]
fn read_fetched(
    topic: &str,
    partition: i32,
    fetched: FetchResponsePartition,
    offset: i64,
    max_decoded_bytes: usize,
) -> Result<FetchedRecords> {
    decode_fetched(topic, partition, fetched, offset, max_decoded_bytes)?.into_fetched_records()
}

/// Vejas patch (ADR-0044): whether a metadata response describes `partition`
/// of `topic`.
fn holds_partition(metadata: &MetadataResponse, topic: &str, partition: i32) -> bool {
    metadata
        .topics
        .iter()
        .filter(|t| t.name.0 == topic)
        .any(|t| t.partitions.iter().any(|p| p.partition_index.0 == partition))
}

/// Vejas patch (ADR-0044): the offset after the last batch read, or the offset
/// fetched when no batch was.
fn next_offset(batches: &[RecordBatch], request_offset: i64) -> i64 {
    batches
        .last()
        .map(|batch| {
            batch
                .base_offset
                .saturating_add(i64::from(batch.last_offset_delta))
                .saturating_add(1)
        })
        .map_or(request_offset, |next| next.max(request_offset))
}

/// The records of `batches` from `request_offset` on, in one list.
#[cfg(test)]
fn extract_records(
    batches: Vec<RecordBatch>,
    request_offset: i64,
    aborted_transactions: &[FetchResponseAbortedTransaction],
) -> Result<Vec<RecordAndOffset>> {
    Ok(
        DecodedFetch::new(batches, request_offset, aborted_transactions, 0)
            .into_fetched_records()?
            .records,
    )
}

impl DecodedFetch {
    fn new(
        batches: Vec<RecordBatch>,
        request_offset: i64,
        aborted_transactions: &[FetchResponseAbortedTransaction],
        high_watermark: i64,
    ) -> Self {
        let next_offset = next_offset(&batches, request_offset);
        let left = batches
            .iter()
            .map(|batch| match &batch.records {
                ControlBatchOrRecords::Records(records) => records.len(),
                ControlBatchOrRecords::ControlBatch(_) => 0,
            })
            .sum();
        // Vejas patch (ADR-0044): the fetch asks for committed records only
        // (read_committed), and the broker lists the transactions aborted in
        // the range it sent, each by its producer and its first offset. As
        // the Java consumer does (CompletedFetch): a producer joins the
        // aborting set once a batch of it reaches the first offset of one of
        // its aborted transactions; its transactional batches are left out
        // from there, up to its ABORT marker, which takes it out of the set
        // again.
        let mut aborted: Vec<(i64, i64)> = aborted_transactions
            .iter()
            .map(|t| (t.first_offset.0, t.producer_id.0))
            .collect();
        aborted.sort_unstable();
        Self {
            topic: String::new(),
            partition: 0,
            batches: batches.into_iter(),
            taken: 0,
            refused: Vec::new().into_iter().peekable(),
            open: None,
            request_offset,
            aborted: aborted.into_iter().peekable(),
            aborting: HashSet::new(),
            left,
            next_offset,
            high_watermark,
        }
    }

    /// Past every batch this one read, the records it leaves out included:
    /// a fetch that got only transaction markers, or aborted records, hands
    /// out no record and still moves on. A batch that cannot be read, among
    /// them or after them, is the consumer's to settle ([`Fetched::Refused`]):
    /// where the next fetch starts is then the consumer's to say.
    pub fn next_offset(&self) -> i64 {
        self.next_offset
    }

    /// The partition's high watermark, as the fetch saw it.
    pub fn high_watermark(&self) -> i64 {
        self.high_watermark
    }

    /// The batch's records to hand out: none for a transaction marker, or
    /// for a batch of an aborted transaction.
    fn admit(&mut self, batch: RecordBatch) -> Option<OpenBatch> {
        // a batch with a producer id: idempotent, or transactional
        if batch.producer_id != -1 {
            let last_offset = batch
                .base_offset
                .saturating_add(i64::from(batch.last_offset_delta));
            while let Some((_, producer_id)) =
                self.aborted.next_if(|(first, _)| *first <= last_offset)
            {
                self.aborting.insert(producer_id);
            }
            if matches!(
                batch.records,
                ControlBatchOrRecords::ControlBatch(ControlBatchRecord::Abort)
            ) {
                self.aborting.remove(&batch.producer_id);
            } else if batch.is_transactional && self.aborting.contains(&batch.producer_id) {
                debug!(
                    producer_id = batch.producer_id,
                    base_offset = batch.base_offset,
                    last_offset,
                    "Leaving out a batch of an aborted transaction",
                );
                if let ControlBatchOrRecords::Records(records) = &batch.records {
                    self.left -= records.len();
                }
                return None;
            }
        }

        match batch.records {
            // a transaction marker, never handed out
            ControlBatchOrRecords::ControlBatch(_) => None,
            ControlBatchOrRecords::Records(records) => Some(OpenBatch {
                base_offset: batch.base_offset,
                first_timestamp: batch.first_timestamp,
                // Vejas patch (ADR-0044): in a batch whose broker sets the
                // time (LogAppendTime), the batch's max timestamp is the
                // broker's time, and the records' deltas are still the
                // producer's. Every record of it takes the broker's time.
                log_append_time: (batch.timestamp_type == RecordBatchTimestampType::LogAppendTime)
                    .then_some(batch.max_timestamp),
                records: records.into_iter(),
            }),
        }
    }

    /// Every record in one list, its time a date, as upstream's fetch hands
    /// them out. The list is allocated once, for the most the batches hold:
    /// it does not double as it grows.
    ///
    /// It stops at a batch that cannot be read, and the next fetch starts
    /// there; when it is the first, the fetch fails with
    /// [`Error::BatchRefused`]. A batch at the high watermark that starts
    /// where the fetch goes on is one the log took while the broker read it,
    /// after it read the high watermark: it stops there too, with no error,
    /// for the next fetch to read.
    fn into_fetched_records(mut self) -> Result<FetchedRecords> {
        let (mut next_offset, high_watermark) = (self.next_offset, self.high_watermark);
        let mut records = Vec::with_capacity(self.left);
        // past the last batch read: where the next fetch starts, when a batch
        // that cannot be read comes next
        let mut read_to = None;
        while let Some(fetched) = self.next() {
            match fetched {
                Fetched::Batch { last_offset, .. } => {
                    read_to = Some(last_offset.saturating_add(1).max(self.request_offset));
                }
                Fetched::Record(record) => records.push(record.into_record_and_offset()?),
                Fetched::Refused(refused) => {
                    let at = read_to.unwrap_or(self.request_offset);
                    if read_to.is_none() && !refused.appended_while_read(at, high_watermark) {
                        return Err(refused.into_error(&self.topic, self.partition, high_watermark));
                    }
                    next_offset = at;
                    break;
                }
            }
        }
        Ok(FetchedRecords {
            records,
            next_offset,
            high_watermark,
        })
    }
}

impl Iterator for DecodedFetch {
    type Item = Fetched;

    fn next(&mut self) -> Option<Fetched> {
        if let Some(open) = &mut self.open {
            for record in open.records.by_ref() {
                self.left -= 1;
                let offset = open
                    .base_offset
                    .saturating_add(i64::from(record.offset_delta));
                if offset < self.request_offset {
                    // Kafka does not split record batches on the server side, so we need to do this filtering on
                    // the client side
                    continue;
                }
                return Some(Fetched::Record(open.hand_out(record, offset)));
            }
            // the batch's list goes with it
            self.open = None;
        }
        let taken = self.taken;
        if let Some(refused) = self.refused.next_if(|r| r.at == taken) {
            return Some(Fetched::Refused(RefusedBatch::new(refused)));
        }
        let batch = self.batches.next()?;
        self.taken += 1;
        let first_offset = batch.base_offset;
        let last_offset = first_offset.saturating_add(i64::from(batch.last_offset_delta));
        self.open = self.admit(batch);
        Some(Fetched::Batch {
            first_offset,
            last_offset,
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(self.left))
    }
}

impl OpenBatch {
    fn hand_out(&self, record: ProtocolRecord, offset: i64) -> FetchedRecord {
        FetchedRecord {
            offset,
            key: record.key,
            value: record.value,
            // in place: a header and the pair take the same memory
            headers: record
                .headers
                .into_iter()
                .map(|header| (header.key, header.value))
                .collect(),
            timestamp_millis: match self.log_append_time {
                Some(broker) => Some(broker),
                None => self.first_timestamp.checked_add(record.timestamp_delta),
            },
        }
    }
}

impl FetchedRecord {
    /// The record as upstream's fetch hands it out, its time a date: a time
    /// no date holds fails, as upstream failed the fetch there.
    fn into_record_and_offset(self) -> Result<RecordAndOffset> {
        let Some(timestamp_millis) = self.timestamp_millis else {
            return Err(Error::InvalidResponse(format!(
                "Timestamp overflow at offset {}",
                self.offset
            )));
        };
        let timestamp = match Utc.timestamp_millis_opt(timestamp_millis) {
            LocalResult::None => {
                return Err(Error::InvalidResponse(format!(
                    "Not a valid timestamp ({timestamp_millis})"
                )));
            }
            LocalResult::Single(ts) => ts,
            LocalResult::Ambiguous(a, b) => {
                return Err(Error::InvalidResponse(format!(
                    "Ambiguous timestamp ({timestamp_millis}): {a} or {b}"
                )));
            }
        };
        Ok(RecordAndOffset {
            record: Record {
                key: self.key,
                value: self.value,
                headers: self.headers,
                timestamp,
            },
            offset: self.offset,
        })
    }
}

fn build_list_offsets_request(partition: i32, topic: &str, at: OffsetAt) -> ListOffsetsRequest {
    let timestamp = match at {
        OffsetAt::Earliest => -2,
        OffsetAt::Latest => -1,
        OffsetAt::Timestamp(ts) => ts.timestamp_millis(),
    };

    ListOffsetsRequest {
        replica_id: NORMAL_CONSUMER,
        isolation_level: Some(IsolationLevel::ReadCommitted),
        topics: vec![ListOffsetsRequestTopic {
            name: String_(topic.to_owned()),
            partitions: vec![ListOffsetsRequestPartition {
                partition_index: Int32(partition),
                timestamp: Int64(timestamp),
                max_num_offsets: Some(Int32(1)),
            }],
        }],
    }
}

fn process_list_offsets_response(
    partition: i32,
    topic: &str,
    response: ListOffsetsResponse,
) -> Result<ListOffsetsResponsePartition> {
    let response_topic = response
        .topics
        .exactly_one()
        .map_err(Error::exactly_one_topic)?;

    if response_topic.name.0 != topic {
        return Err(Error::InvalidResponse(format!(
            "Expected data for topic '{}' but got data for topic '{}'",
            topic, response_topic.name.0
        )));
    }

    let response_partition = response_topic
        .partitions
        .exactly_one()
        .map_err(Error::exactly_one_partition)?;

    if response_partition.partition_index.0 != partition {
        return Err(Error::InvalidResponse(format!(
            "Expected data for partition {} but got data for partition {}",
            partition, response_partition.partition_index.0
        )));
    }

    match response_partition.error_code {
        Some(err) => Err(Error::ServerError {
            protocol_error: err,
            error_message: None,
            request: RequestContext::Partition(topic.to_owned(), partition),
            response: None,
            is_virtual: false,
        }),
        None => Ok(response_partition),
    }
}

fn extract_offset(partition: ListOffsetsResponsePartition) -> Result<i64> {
    match (
        partition.old_style_offsets.as_ref(),
        partition.offset.as_ref(),
    ) {
        // old style
        (Some(offsets), None) => match offsets.0.as_ref() {
            Some(offsets) => match offsets.len() {
                1 => Ok(offsets[0].0),
                n => Err(Error::InvalidResponse(format!(
                    "Expected 1 offset to be returned but got {}",
                    n
                ))),
            },
            None => Err(Error::InvalidResponse(
                "Got NULL as offset array".to_owned(),
            )),
        },
        // new style
        (None, Some(offset)) => Ok(offset.0),
        _ => unreachable!(),
    }
}

fn build_delete_records_request(
    offset: i64,
    timeout_ms: i32,
    topic: &str,
    partition: i32,
) -> DeleteRecordsRequest {
    DeleteRecordsRequest {
        topics: vec![DeleteRequestTopic {
            name: String_(topic.to_string()),
            partitions: vec![DeleteRequestPartition {
                partition_index: Int32(partition),
                offset: Int64(offset),
                tagged_fields: None,
            }],
            tagged_fields: None,
        }],
        timeout_ms: Int32(timeout_ms),
        tagged_fields: None,
    }
}

fn process_delete_records_response(
    topic: &str,
    partition: i32,
    response: DeleteRecordsResponse,
) -> Result<DeleteResponsePartition> {
    let response_topic = response
        .topics
        .exactly_one()
        .map_err(Error::exactly_one_topic)?;

    if response_topic.name.0 != topic {
        return Err(Error::InvalidResponse(format!(
            "Expected data for topic '{}' but got data for topic '{}'",
            topic, response_topic.name.0
        )));
    }

    let response_partition = response_topic
        .partitions
        .exactly_one()
        .map_err(Error::exactly_one_partition)?;

    if response_partition.partition_index.0 != partition {
        return Err(Error::InvalidResponse(format!(
            "Expected data for partition {} but got data for partition {}",
            partition, response_partition.partition_index.0
        )));
    }

    match response_partition.error {
        Some(err) => Err(Error::ServerError {
            protocol_error: err,
            error_message: None,
            request: RequestContext::Partition(topic.to_owned(), partition),
            response: None,
            is_virtual: false,
        }),
        None => Ok(response_partition),
    }
}

/// Vejas patch (ADR-0044): the time and the headers each record of a fetched
/// batch gets.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::messages::{MetadataResponsePartition, MetadataResponseTopic};

    // A partition added to a topic after the client cached its metadata is
    // not in the cached entry: the partition client then asks a broker.
    #[test]
    fn a_partition_missing_from_metadata_is_seen_missing() {
        let topic = |name: &str, parts: i32| MetadataResponseTopic {
            topic_id: None,
            name: String_(name.to_string()),
            error: None,
            is_internal: None,
            partitions: (0..parts)
                .map(|p| MetadataResponsePartition {
                    error: None,
                    partition_index: Int32(p),
                    leader_id: Int32(1),
                    replica_nodes: Array(Some(vec![Int32(1)])),
                    isr_nodes: Array(Some(vec![Int32(1)])),
                })
                .collect(),
        };
        let metadata = MetadataResponse {
            throttle_time_ms: None,
            brokers: vec![],
            cluster_id: None,
            controller_id: None,
            topics: vec![topic("orders", 1), topic("audit", 4)],
        };
        assert!(holds_partition(&metadata, "orders", 0));
        assert!(!holds_partition(&metadata, "orders", 1));
        assert!(holds_partition(&metadata, "audit", 3));
        assert!(!holds_partition(&metadata, "audit", 4));
        assert!(!holds_partition(&metadata, "billing", 0));
    }

    fn batch(timestamp_type: RecordBatchTimestampType) -> RecordBatch {
        let header = |key: &str, value: &[u8]| RecordHeader {
            key: key.as_bytes().to_vec(),
            value: Some(value.to_vec()),
        };
        RecordBatch {
            base_offset: 10,
            partition_leader_epoch: 0,
            last_offset_delta: 1,
            first_timestamp: 1_000,
            max_timestamp: 9_000,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records: ControlBatchOrRecords::Records(vec![
                ProtocolRecord {
                    timestamp_delta: 5,
                    offset_delta: 0,
                    key: Some(b"k".to_vec()),
                    value: Some(b"v0".to_vec()),
                    headers: vec![
                        header("eventType", b"login"),
                        header("x-correlation-id", b"c1"),
                        header("eventType", b"audit"),
                    ],
                },
                ProtocolRecord {
                    timestamp_delta: 7,
                    offset_delta: 1,
                    key: None,
                    value: Some(b"v1".to_vec()),
                    headers: vec![],
                },
            ]),
            compression: RecordBatchCompression::NoCompression,
            is_transactional: false,
            timestamp_type,
        }
    }

    fn millis(records: &[RecordAndOffset]) -> Vec<i64> {
        records
            .iter()
            .map(|r| r.record.timestamp.timestamp_millis())
            .collect()
    }

    #[test]
    fn a_create_time_batch_gives_each_record_its_producers_time() {
        let records =
            extract_records(vec![batch(RecordBatchTimestampType::CreateTime)], 0, &[]).unwrap();
        assert_eq!(millis(&records), vec![1_005, 1_007]);
    }

    #[test]
    fn a_log_append_time_batch_gives_every_record_the_brokers_time() {
        let records =
            extract_records(vec![batch(RecordBatchTimestampType::LogAppendTime)], 0, &[]).unwrap();
        assert_eq!(millis(&records), vec![9_000, 9_000]);
    }

    #[test]
    fn a_header_name_sent_twice_keeps_both_values_in_order() {
        let records =
            extract_records(vec![batch(RecordBatchTimestampType::CreateTime)], 0, &[]).unwrap();
        let headers: Vec<(&[u8], Option<&[u8]>)> = records[0]
            .record
            .headers
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_deref()))
            .collect();
        assert_eq!(
            headers,
            vec![
                (&b"eventType"[..], Some(&b"login"[..])),
                (&b"x-correlation-id"[..], Some(&b"c1"[..])),
                (&b"eventType"[..], Some(&b"audit"[..])),
            ]
        );
        assert_eq!(
            records.iter().map(|r| r.offset).collect::<Vec<_>>(),
            vec![10, 11]
        );
        // the records before the offset asked for are left out
        let records =
            extract_records(vec![batch(RecordBatchTimestampType::CreateTime)], 11, &[]).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].offset, 11);
    }

    /// Vejas patch (ADR-0044): two fetch responses (v4, read_committed) that
    /// Apache Kafka 3.7.2 sent, as they came off the wire after the
    /// correlation id. Two transactional producers of librdkafka 2.13.0, t1
    /// (producer id 5) and t2 (6), wrote LZ4 batches, and an idempotent one
    /// (12) plain batches, to partition 0 of topic txn4, in this order:
    ///
    /// | offsets | batch                                    |
    /// |---------|------------------------------------------|
    /// | 0-1     | a0 a1, t1's first transaction            |
    /// | 2       | b0, t2's first transaction               |
    /// | 3       | c0, the idempotent producer              |
    /// | 4       | a2, t1                                   |
    /// | 5-6     | b1 b2, t2                                |
    /// | 7, 8    | t2's ABORT marker, then t1's COMMIT      |
    /// | 9       | b3, t2's second transaction              |
    /// | 10      | a3, t1's second transaction              |
    /// | 11, 12  | t2's COMMIT marker, then t1's ABORT      |
    /// | 13      | c1, the idempotent producer              |
    ///
    /// The broker lists two aborted transactions: t2's from offset 2 and t1's
    /// from offset 10. The first response answers a fetch from offset 0, the
    /// second a fetch from offset 5.
    const TXN_FROM_0: &str = "\
        0000000000000001000474786e3400000001000000000000000000000000000e\
        000000000000000e000000020000000000000006000000000000000200000000\
        00000005000000000000000a0000042c00000000000000000000006300000000\
        02f96e5ccb001300000001000001a235d691f0000001a235d691f00000000000\
        0000050003000000000000000204224d1860408223000000cf8c010000000261\
        7e61303a7801002810004800100248001f314800265078787878000000000000\
        00000000000002000000560000000002648fe0c5001300000000000001a235d6\
        91fb000001a235d691fb00000000000000060003000000000000000104224d18\
        60408216000000cf8c0100000002627e62303a78010024507878787800000000\
        0000000000000000030000003b0000000002e5f7971d000000000000000001a2\
        35d69202000001a235d69202000000000000000c000000000000000000011200\
        000002630463300000000000000000040000005600000000026b3d982d001300\
        000000000001a235d69207000001a235d6920700000000000000050003000000\
        020000000104224d1860408216000000cf8c0100000002617e61323a78010024\
        5078787878000000000000000000000000050000006300000000025f92c7d800\
        1300000001000001a235d6920a000001a235d6920a0000000000000006000300\
        0000010000000204224d1860408223000000cf8c0100000002627e62313a7801\
        002810004800100248001f324800265078787878000000000000000000000000\
        07000000420000000002a7026f29003000000000000001a235d69210000001a2\
        35d6921000000000000000060003ffffffff000000012000000008000000000c\
        00000000000000000000000000000800000042000000000217d56dca00300000\
        0000000001a235d69212000001a235d6921200000000000000050003ffffffff\
        000000012000000008000000010c000000000000000000000000000009000000\
        56000000000281181e86001300000000000001a235d69211000001a235d69211\
        00000000000000060003000000030000000104224d1860408216000000cf8c01\
        00000002627e62333a7801002450787878780000000000000000000000000a00\
        00005600000000022a0f1b4e001300000000000001a235d69218000001a235d6\
        921800000000000000050003000000030000000104224d1860408216000000cf\
        8c0100000002617e61333a780100245078787878000000000000000000000000\
        0b0000004200000000022fb0466e003000000000000001a235d69220000001a2\
        35d6922000000000000000060003ffffffff000000012000000008000000010c\
        00000000000000000000000000000c000000420000000002ccfadb0e00300000\
        0000000001a235d69223000001a235d6922300000000000000050003ffffffff\
        000000012000000008000000000c00000000000000000000000000000d000000\
        3b00000000028b5e6efd000000000000000001a235d69223000001a235d69223\
        000000000000000c0000000000010000000112000000026304633100\
    ";

    const TXN_FROM_5: &str = "\
        0000000000000001000474786e3400000001000000000000000000000000000e\
        000000000000000e000000020000000000000006000000000000000200000000\
        00000005000000000000000a000002b200000000000000050000006300000000\
        025f92c7d8001300000001000001a235d6920a000001a235d6920a0000000000\
        0000060003000000010000000204224d1860408223000000cf8c010000000262\
        7e62313a7801002810004800100248001f324800265078787878000000000000\
        00000000000007000000420000000002a7026f29003000000000000001a235d6\
        9210000001a235d6921000000000000000060003ffffffff0000000120000000\
        08000000000c00000000000000000000000000000800000042000000000217d5\
        6dca003000000000000001a235d69212000001a235d692120000000000000005\
        0003ffffffff000000012000000008000000010c000000000000000000000000\
        00000900000056000000000281181e86001300000000000001a235d692110000\
        01a235d6921100000000000000060003000000030000000104224d1860408216\
        000000cf8c0100000002627e62333a7801002450787878780000000000000000\
        000000000a0000005600000000022a0f1b4e001300000000000001a235d69218\
        000001a235d6921800000000000000050003000000030000000104224d186040\
        8216000000cf8c0100000002617e61333a780100245078787878000000000000\
        0000000000000b0000004200000000022fb0466e003000000000000001a235d6\
        9220000001a235d6922000000000000000060003ffffffff0000000120000000\
        08000000010c00000000000000000000000000000c000000420000000002ccfa\
        db0e003000000000000001a235d69223000001a235d692230000000000000005\
        0003ffffffff000000012000000008000000000c000000000000000000000000\
        00000d0000003b00000000028b5e6efd000000000000000001a235d692230000\
        01a235d69223000000000000000c000000000001000000011200000002630463\
        3100\
    ";

    fn from_hex(s: &str) -> Vec<u8> {
        let s: String = s.split_whitespace().collect();
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    fn fetched_partition(hex: &str) -> FetchResponsePartition {
        use crate::protocol::{api_version::ApiVersion, messages::ReadVersionedType};

        let response = FetchResponse::read_versioned(
            &mut std::io::Cursor::new(from_hex(hex)),
            ApiVersion(Int16(4)),
        )
        .unwrap();
        process_fetch_response(0, "txn4", response, 0).unwrap()
    }

    /// The values the records hold, up to the padding of the transactional
    /// ones, and their offsets.
    fn values(records: &[RecordAndOffset]) -> Vec<(i64, String)> {
        records
            .iter()
            .map(|r| {
                let value = String::from_utf8(r.record.value.clone().unwrap()).unwrap();
                let value = value.split(':').next().unwrap().to_string();
                (r.offset, value)
            })
            .collect()
    }

    /// Vejas patch (ADR-0044): the transaction markers a broker writes read as
    /// control batches. Upstream read the control record where the record
    /// starts, and a fetch that met a marker failed whole.
    #[test]
    fn the_transaction_markers_a_broker_writes_are_read() {
        let partition = fetched_partition(TXN_FROM_0);
        let set = read_record_set(
            &partition.records,
            &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES),
            None,
        )
        .unwrap();
        assert!(set.refused.is_empty() && set.stopped.is_none(), "{set:?}");
        let markers: Vec<(i64, i64, ControlBatchRecord)> = set
            .batches
            .iter()
            .filter_map(|b| match b.records {
                ControlBatchOrRecords::ControlBatch(marker) => {
                    Some((b.base_offset, b.producer_id, marker))
                }
                ControlBatchOrRecords::Records(_) => None,
            })
            .collect();
        assert_eq!(
            markers,
            vec![
                (7, 6, ControlBatchRecord::Abort),
                (8, 5, ControlBatchRecord::Commit),
                (11, 6, ControlBatchRecord::Commit),
                (12, 5, ControlBatchRecord::Abort),
            ]
        );
        assert_eq!(set.batches.len(), 12);
    }

    /// Vejas patch (ADR-0044): a fetch hands out the committed records only,
    /// as the Java consumer does with read_committed, and moves on past the
    /// markers and the aborted records.
    #[test]
    fn the_records_of_aborted_transactions_are_left_out() {
        let committed = |hex: &str, offset: i64| {
            let partition = fetched_partition(hex);
            let set = read_record_set(
                &partition.records,
                &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES),
                None,
            )
            .unwrap();
            let next = next_offset(&set.batches, offset);
            let records =
                extract_records(set.batches, offset, &partition.aborted_transactions).unwrap();
            (values(&records), next)
        };
        let all = |pairs: &[(i64, &str)]| {
            pairs
                .iter()
                .map(|(o, v)| (*o, v.to_string()))
                .collect::<Vec<_>>()
        };

        assert_eq!(
            committed(TXN_FROM_0, 0),
            (
                all(&[
                    (0, "a0"),
                    (1, "a1"),
                    (3, "c0"),
                    (4, "a2"),
                    (9, "b3"),
                    (13, "c1")
                ]),
                14
            )
        );
        // t2's aborted transaction began before offset 5: the broker still
        // lists it, and t2's ABORT marker ends it before its next one
        assert_eq!(
            committed(TXN_FROM_5, 5),
            (all(&[(9, "b3"), (13, "c1")]), 14)
        );

        // without the broker's list, the aborted records would be handed out
        let partition = fetched_partition(TXN_FROM_0);
        let set = read_record_set(
            &partition.records,
            &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES),
            None,
        )
        .unwrap();
        assert_eq!(
            values(&extract_records(set.batches, 0, &[]).unwrap()).len(),
            10
        );
    }

    /// Vejas patch (ADR-0044): a fetch whose batches hold only markers, or
    /// aborted records, hands out no record and still says where to go on.
    #[test]
    fn a_fetch_of_markers_only_moves_on() {
        let partition = fetched_partition(TXN_FROM_0);
        let set = read_record_set(
            &partition.records,
            &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES),
            None,
        )
        .unwrap();
        // offsets 10 to 12: an aborted batch, then two markers
        let tail: Vec<RecordBatch> = set
            .batches
            .into_iter()
            .filter(|b| (10..=12).contains(&b.base_offset))
            .collect();
        assert_eq!(next_offset(&tail, 10), 13);
        let records = extract_records(tail, 10, &partition.aborted_transactions).unwrap();
        assert!(records.is_empty(), "{:?}", values(&records));
    }

    /// Vejas patch (ADR-0044): markers as a broker newer than the client may
    /// write them, read as the Java consumer reads them. An ABORT or a COMMIT
    /// whose key has a newer version keeps its meaning, and a marker of a type
    /// the client does not know is skipped. Upstream refused both, and the
    /// fetch stopped there.
    #[test]
    fn markers_of_a_newer_broker_are_read_as_the_java_consumer_reads_them() {
        use crate::protocol::traits::WriteType;

        let batch = |offset: i64, producer_id: i64, value: Option<&str>, key: Option<&[u8]>| {
            let record = ProtocolRecord {
                timestamp_delta: 0,
                offset_delta: 0,
                key: key.map(<[u8]>::to_vec),
                // a marker's value: its version, then the coordinator's epoch
                value: Some(value.map_or(vec![0; 6], |v| v.as_bytes().to_vec())),
                headers: vec![],
            };
            let mut bytes = vec![];
            RecordBatch {
                base_offset: offset,
                partition_leader_epoch: 0,
                last_offset_delta: 0,
                first_timestamp: 1_000,
                max_timestamp: 1_000,
                producer_id,
                producer_epoch: 0,
                base_sequence: 0,
                records: ControlBatchOrRecords::Records(vec![record]),
                compression: RecordBatchCompression::NoCompression,
                is_transactional: true,
                timestamp_type: RecordBatchTimestampType::CreateTime,
            }
            .write(&mut bytes)
            .unwrap();
            if key.is_some() {
                // a marker: the control flag in the attributes, and the CRC
                // computed again
                bytes[22] |= 0x20;
                let crc = crc32c::crc32c(&bytes[21..]);
                bytes[17..21].copy_from_slice(&crc.to_be_bytes());
            }
            bytes
        };
        let records = [
            // producer 5's first transaction, aborted
            batch(0, 5, Some("a0"), None),
            // its ABORT, the key at version 1
            batch(1, 5, None, Some(&[0, 1, 0, 0])),
            // a marker of type 7, which the client does not know
            batch(2, 5, None, Some(&[0, 0, 0, 7])),
            // producer 5's next transaction, committed: its COMMIT's key is at
            // version 2, with a field more
            batch(3, 5, Some("c0"), None),
            batch(4, 5, None, Some(&[0, 2, 0, 1, 0, 9])),
            // version 5 and type 7, from another producer
            batch(5, 9, None, Some(&[0, 5, 0, 7])),
        ]
        .concat();
        let partition = FetchResponsePartition {
            partition_index: Int32(0),
            error_code: None,
            high_watermark: Int64(6),
            last_stable_offset: Some(Int64(6)),
            aborted_transactions: vec![FetchResponseAbortedTransaction {
                producer_id: Int64(5),
                first_offset: Int64(0),
            }],
            records,
        };

        let fetched = read_fetched("t", 0, partition, 0, DEFAULT_MAX_DECODED_BYTES).unwrap();
        assert_eq!(values(&fetched.records), vec![(3, "c0".to_string())]);
        assert_eq!(fetched.next_offset, 6);
    }

    /// Vejas patch (ADR-0044): a control batch with no record, as the log
    /// cleaner leaves one, is skipped as the Java consumer skips it: it is no
    /// ABORT, so a producer whose transaction is aborting stays so, and its
    /// offset moves the next fetch on.
    #[test]
    fn an_empty_control_batch_is_skipped_as_the_java_consumer_skips_it() {
        use crate::protocol::traits::WriteType;

        let batch = |offset: i64, producer_id: i64, records: ControlBatchOrRecords| {
            let is_transactional = producer_id == 7;
            let mut bytes = vec![];
            RecordBatch {
                base_offset: offset,
                partition_leader_epoch: 0,
                last_offset_delta: 0,
                first_timestamp: 1_000,
                max_timestamp: 1_000,
                producer_id,
                producer_epoch: 0,
                base_sequence: 0,
                records,
                compression: RecordBatchCompression::NoCompression,
                is_transactional,
                timestamp_type: RecordBatchTimestampType::CreateTime,
            }
            .write(&mut bytes)
            .unwrap();
            bytes
        };
        let data = |offset: i64, producer_id: i64, value: &str| {
            let record = ProtocolRecord {
                timestamp_delta: 0,
                offset_delta: 0,
                key: None,
                value: Some(value.as_bytes().to_vec()),
                headers: vec![],
            };
            batch(
                offset,
                producer_id,
                ControlBatchOrRecords::Records(vec![record]),
            )
        };
        let marker = |offset: i64, producer_id: i64, marker: ControlBatchRecord| {
            batch(
                offset,
                producer_id,
                ControlBatchOrRecords::ControlBatch(marker),
            )
        };
        let records = [
            // producer 7's transaction, aborted, with an emptied marker in it
            data(0, 7, "a0"),
            marker(1, 7, ControlBatchRecord::Empty),
            data(2, 7, "a1"),
            marker(3, 7, ControlBatchRecord::Abort),
            // its next one, committed
            data(4, 7, "c0"),
            marker(5, 7, ControlBatchRecord::Commit),
            // an emptied marker of an idempotent producer, then its records
            marker(6, 9, ControlBatchRecord::Empty),
            data(7, 9, "d0"),
        ]
        .concat();
        let partition = FetchResponsePartition {
            partition_index: Int32(0),
            error_code: None,
            high_watermark: Int64(8),
            last_stable_offset: Some(Int64(8)),
            aborted_transactions: vec![FetchResponseAbortedTransaction {
                producer_id: Int64(7),
                first_offset: Int64(0),
            }],
            records,
        };

        let fetched = read_fetched("t", 0, partition, 0, DEFAULT_MAX_DECODED_BYTES).unwrap();
        assert_eq!(
            values(&fetched.records),
            vec![(4, "c0".to_string()), (7, "d0".to_string())]
        );
        assert_eq!(fetched.next_offset, 8);
    }

    /// Vejas patch (ADR-0044): the request and the decode of a fetch apart.
    /// What the broker sent is held as it came, and decodes on any thread,
    /// with no runtime, to the records the whole fetch hands out.
    #[test]
    fn a_raw_fetch_decodes_off_any_runtime_as_the_fetch_reads() {
        let raw = |offset| RawFetch {
            topic: "txn4".into(),
            partition: 0,
            offset,
            fetched: fetched_partition(TXN_FROM_0),
            max_decoded_bytes: DEFAULT_MAX_DECODED_BYTES,
        };
        let fetch = raw(0);
        assert_eq!((fetch.offset(), fetch.high_watermark()), (0, 14));
        assert_eq!(fetch.len(), fetched_partition(TXN_FROM_0).records.len());
        assert!(!fetch.is_empty());

        let decoded = std::thread::spawn(move || {
            let decoded = fetch.decode().unwrap();
            let (next, high) = (decoded.next_offset(), decoded.high_watermark());
            (records_of(decoded).collect::<Vec<FetchedRecord>>(), next, high)
        })
        .join()
        .unwrap();
        let listed = read_fetched(
            "txn4",
            0,
            fetched_partition(TXN_FROM_0),
            0,
            DEFAULT_MAX_DECODED_BYTES,
        )
        .unwrap();
        let (records, next, high) = decoded;
        assert_eq!((next, high), (listed.next_offset, listed.high_watermark));
        assert_eq!(records.len(), listed.records.len());
        for (one, other) in records.iter().zip(&listed.records) {
            assert_eq!(one.offset, other.offset);
            assert_eq!(one.key, other.record.key);
            assert_eq!(one.value, other.record.value);
            assert_eq!(one.headers, other.record.headers);
            assert_eq!(
                one.timestamp_millis,
                Some(other.record.timestamp.timestamp_millis())
            );
        }

        // nothing came: no record to read
        let nothing =
            RawFetch::from_record_set("txn4", 0, 14, 14, vec![], DEFAULT_MAX_DECODED_BYTES);
        assert!(nothing.is_empty());
        let decoded = nothing.decode().unwrap();
        assert_eq!(decoded.next_offset(), 14);
        assert_eq!(decoded.count(), 0);

        // a record set a fetch did not get reads as one it got, but for the
        // aborted transactions, which only a broker's answer lists
        let set = fetched_partition(TXN_FROM_0).records;
        let given = RawFetch::from_record_set("txn4", 0, 0, 14, set, DEFAULT_MAX_DECODED_BYTES)
            .decode()
            .unwrap();
        assert_eq!((given.next_offset(), given.high_watermark()), (14, 14));
        assert_eq!(records_of(given).count(), 10, "the aborted records with the others");
    }

    /// Vejas patch (ADR-0044): a time the batch's first time and the record's
    /// delta cannot sum to is handed out as none, and the records after it
    /// still are. The whole fetch still fails there, as upstream's did.
    #[test]
    fn a_time_that_overflows_is_handed_out_as_none() {
        use crate::protocol::traits::WriteType;

        let record = |offset_delta: i32, timestamp_delta: i64| ProtocolRecord {
            timestamp_delta,
            offset_delta,
            key: None,
            value: Some(vec![b'v']),
            headers: vec![],
        };
        let mut records = vec![];
        RecordBatch {
            base_offset: 0,
            partition_leader_epoch: 0,
            last_offset_delta: 1,
            first_timestamp: i64::MAX - 10,
            max_timestamp: i64::MAX,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records: ControlBatchOrRecords::Records(vec![record(0, 100), record(1, -10)]),
            compression: RecordBatchCompression::NoCompression,
            is_transactional: false,
            timestamp_type: RecordBatchTimestampType::CreateTime,
        }
        .write(&mut records)
        .unwrap();
        let partition = || FetchResponsePartition {
            partition_index: Int32(0),
            error_code: None,
            high_watermark: Int64(2),
            last_stable_offset: Some(Int64(2)),
            aborted_transactions: vec![],
            records: records.clone(),
        };
        let times: Vec<Option<i64>> =
            records_of(decode_fetched("t", 0, partition(), 0, DEFAULT_MAX_DECODED_BYTES).unwrap())
                .map(|r| r.timestamp_millis)
                .collect();
        assert_eq!(times, vec![None, Some(i64::MAX - 20)]);
        assert!(matches!(
            read_fetched("t", 0, partition(), 0, DEFAULT_MAX_DECODED_BYTES),
            Err(Error::InvalidResponse(_))
        ));
    }

    /// Vejas patch (ADR-0044): a decoded fetch holds its batches and no list
    /// of its records beside them. Upstream moved each record into one list
    /// that doubled as it grew, the batches still held: 96 bytes more for
    /// each record, up to twice that while it doubled.
    #[test]
    fn a_decoded_fetch_hands_out_its_records_without_a_list() {
        use crate::protocol::{test_utils::heap, traits::WriteType};

        // 4,097 batches of 16 empty records: a list that doubles ends at
        // twice what it holds, and the batches' own list too
        let (batches, per_batch) = (4097, 16);
        let mut records = vec![];
        for b in 0..batches {
            RecordBatch {
                base_offset: b * per_batch,
                partition_leader_epoch: 0,
                last_offset_delta: per_batch as i32 - 1,
                first_timestamp: 0,
                max_timestamp: 0,
                producer_id: -1,
                producer_epoch: -1,
                base_sequence: -1,
                records: ControlBatchOrRecords::Records(
                    (0..per_batch as i32)
                        .map(|i| ProtocolRecord {
                            timestamp_delta: 0,
                            offset_delta: i,
                            key: None,
                            value: None,
                            headers: vec![],
                        })
                        .collect(),
                ),
                compression: RecordBatchCompression::NoCompression,
                is_transactional: false,
                timestamp_type: RecordBatchTimestampType::CreateTime,
            }
            .write(&mut records)
            .unwrap();
        }
        let n = (batches * per_batch) as usize;
        let partition = || FetchResponsePartition {
            partition_index: Int32(0),
            error_code: None,
            high_watermark: Int64(n as i64),
            last_stable_offset: Some(Int64(n as i64)),
            aborted_transactions: vec![],
            records: records.clone(),
        };
        let wire = records.len();

        // handed out one at a time, each dropped: the batches alone
        let given = partition();
        let (count, lazy) = heap::peak(move || {
            records_of(decode_fetched("t", 0, given, 0, DEFAULT_MAX_DECODED_BYTES).unwrap())
                .fold(0, |count, record| {
                    assert!(record.value.is_none());
                    count + 1
                })
        });
        assert_eq!(count, n);
        let batches_held = n * std::mem::size_of::<ProtocolRecord>()
            + batches as usize * std::mem::size_of::<RecordBatch>();
        assert!(
            lazy <= batches_held + 64 * 1024,
            "{lazy} bytes held, the batches take {batches_held}"
        );

        // in one list, allocated once, once the response's bytes are gone:
        // the batches, and the list beside them
        let given = partition();
        let (listed, in_list) = heap::peak(move || {
            read_fetched("t", 0, given, 0, DEFAULT_MAX_DECODED_BYTES)
                .unwrap()
                .records
                .len()
        });
        assert_eq!(listed, n);
        let list = n * std::mem::size_of::<RecordAndOffset>();
        assert!(
            in_list >= batches_held + list - wire,
            "{in_list} bytes held, the batches and the list take {}",
            batches_held + list
        );
        assert!(
            in_list <= batches_held + list - wire + 64 * 1024,
            "{in_list} bytes held: the list doubled, or the batches' list did"
        );
    }

    /// Vejas patch (ADR-0044): a first batch past the decode limit is refused
    /// with its offsets and the limit, for a consumer to set aside; a later
    /// one ends the fetch before it, and the next fetch starts at it.
    #[test]
    fn a_batch_past_the_decode_limit_is_refused_with_its_offsets() {
        let fetched = fetched_partition(TXN_FROM_0);
        let first_len =
            12 + i32::from_be_bytes(fetched.records[8..12].try_into().unwrap()) as usize;
        let high_watermark = fetched.high_watermark.0;
        let err = read_fetched("txn4", 0, fetched, 0, 100).unwrap_err();
        match err {
            Error::BatchRefused {
                topic,
                partition,
                first_offset,
                last_offset,
                unverified_last_offset,
                high_watermark: seen,
                batch_size,
                reason,
            } => {
                assert_eq!((topic.as_str(), partition), ("txn4", 0));
                assert_eq!((first_offset, last_offset), (0, Some(1)));
                assert_eq!(unverified_last_offset, None);
                // Vejas patch (ADR-0044): what a consumer needs to skip it,
                // and to say what it skipped
                assert_eq!((seen, batch_size), (high_watermark, first_len));
                assert_eq!(high_watermark, 14);
                assert_eq!(reason, BatchRefusal::DecodeLimit { limit: 100 });
            }
            e => panic!("{e}"),
        }

        // enough for the first batches, not for all of them
        let fetched = read_fetched("txn4", 0, fetched_partition(TXN_FROM_0), 0, 600).unwrap();
        let read = values(&fetched.records);
        assert!(!read.is_empty());
        assert!(fetched.next_offset < 14, "{}", fetched.next_offset);
        assert!(
            read.iter().all(|(o, _)| *o < fetched.next_offset),
            "{read:?}"
        );
    }

    /// Vejas patch (ADR-0044): a first batch that cannot be read is refused
    /// with its offsets, and the reason.
    #[test]
    fn a_malformed_first_batch_is_refused_with_its_offsets() {
        let mut partition = fetched_partition(TXN_FROM_0);
        // the first batch's record count, the last field of its header, one
        // more than it holds; and its CRC computed again
        partition.records[57..61].copy_from_slice(&3i32.to_be_bytes());
        let len = 12 + i32::from_be_bytes(partition.records[8..12].try_into().unwrap()) as usize;
        let crc = crc32c::crc32c(&partition.records[21..len]);
        partition.records[17..21].copy_from_slice(&crc.to_be_bytes());

        match read_fetched("txn4", 0, partition, 0, DEFAULT_MAX_DECODED_BYTES).unwrap_err() {
            Error::BatchRefused {
                first_offset,
                last_offset,
                reason: BatchRefusal::Malformed(reason),
                ..
            } => {
                assert_eq!((first_offset, last_offset), (0, Some(1)));
                assert!(!reason.is_empty());
            }
            e => panic!("{e}"),
        }
    }

    /// Vejas patch (ADR-0044): a first batch whose CRC fails is refused with
    /// no last offset, and its header's last offset as an unverified hint.
    #[test]
    fn a_first_batch_whose_crc_fails_is_refused_with_a_hint() {
        let mut partition = fetched_partition(TXN_FROM_0);
        // a bit flipped in the first batch's last record
        let len = 12 + i32::from_be_bytes(partition.records[8..12].try_into().unwrap()) as usize;
        partition.records[len - 1] ^= 0x01;

        match read_fetched("txn4", 0, partition, 0, DEFAULT_MAX_DECODED_BYTES).unwrap_err() {
            Error::BatchRefused {
                first_offset,
                last_offset,
                unverified_last_offset,
                high_watermark,
                batch_size,
                reason: BatchRefusal::Malformed(reason),
                ..
            } => {
                assert_eq!(
                    (first_offset, last_offset, unverified_last_offset),
                    (0, None, Some(1))
                );
                // the length field is outside the CRC, and split the set
                assert_eq!((high_watermark, batch_size), (14, len));
                assert!(reason.contains("CRC error"), "{reason}");
            }
            e => panic!("{e}"),
        }
    }

    /// Vejas patch (ADR-0044): a first batch whose length field goes past the
    /// response is refused with the sizes, where it was an `InvalidResponse`
    /// that no consumer could set aside; a decoded fetch hands it out first,
    /// and nothing after it.
    #[test]
    fn a_first_batch_whose_length_goes_past_the_response_is_refused() {
        let mut partition = fetched_partition(TXN_FROM_0);
        let received = partition.records.len();
        partition.records[8..12].copy_from_slice(&i32::MAX.to_be_bytes());
        let size = 12 + i32::MAX as usize;
        let decoded = RawFetch::from_record_set("txn4", 0, 0, 14, partition.records.clone(), DEFAULT_MAX_DECODED_BYTES)
            .decode()
            .unwrap();
        let handed_out: Vec<Fetched> = decoded.collect();
        match handed_out.as_slice() {
            [Fetched::Refused(refused)] => {
                assert_eq!((refused.first_offset, refused.last_offset, refused.after), (0, None, After::Nothing));
                assert_eq!((refused.size, refused.crc_holds), (received, false));
                assert_eq!(refused.reason, BatchRefusal::LengthPastEnd(LengthPastEnd { size, received }));
            }
            other => panic!("{other:?}"),
        }
        match read_fetched("txn4", 0, partition, 0, DEFAULT_MAX_DECODED_BYTES).unwrap_err() {
            Error::BatchRefused { first_offset, batch_size, reason: BatchRefusal::LengthPastEnd(past), .. } => {
                assert_eq!((first_offset, batch_size, past.received), (0, received, received));
            }
            e => panic!("{e}"),
        }
    }

    /// The records a decoded fetch hands out, the batches' offsets left out.
    fn records_of(decoded: DecodedFetch) -> impl Iterator<Item = FetchedRecord> {
        decoded.filter_map(|fetched| match fetched {
            Fetched::Record(record) => Some(record),
            _ => None,
        })
    }

    /// A batch of `count` records from `base`, as a broker sends it.
    fn written(base: i64, count: i32) -> Vec<u8> {
        use crate::protocol::traits::WriteType;
        let mut data = vec![];
        RecordBatch {
            base_offset: base,
            partition_leader_epoch: 0,
            last_offset_delta: count - 1,
            first_timestamp: 0,
            max_timestamp: 0,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records: ControlBatchOrRecords::Records(
                (0..count)
                    .map(|i| ProtocolRecord {
                        timestamp_delta: 0,
                        offset_delta: i,
                        key: None,
                        value: Some(format!("v{}", base + i64::from(i)).into_bytes()),
                        headers: vec![],
                    })
                    .collect(),
            ),
            compression: RecordBatchCompression::NoCompression,
            is_transactional: false,
            timestamp_type: RecordBatchTimestampType::CreateTime,
        }
        .write(&mut data)
        .unwrap();
        data
    }

    fn broken(mut batch: Vec<u8>) -> Vec<u8> {
        let at = batch.len() - 1;
        batch[at] ^= 0x01;
        batch
    }

    /// What a decoded fetch hands out, in short: `B` a batch, `R` a record,
    /// `X` a batch that cannot be read and what follows it.
    fn items(decoded: DecodedFetch) -> Vec<String> {
        decoded
            .map(|fetched| match fetched {
                Fetched::Batch { first_offset, last_offset } => format!("B{first_offset}-{last_offset}"),
                Fetched::Record(r) => format!("R{}", r.offset),
                Fetched::Refused(r) => format!("X{} {:?}", r.first_offset, r.after),
            })
            .collect()
    }

    /// Vejas patch (ADR-0044): a batch that cannot be read is handed out at
    /// its place, with what follows it, and the batches after it are read.
    /// Upstream stopped there, and a fetch from that offset met it first
    /// again: the readable batches after it were never handed out.
    #[test]
    fn a_decoded_fetch_reads_on_past_a_batch_it_cannot_read() {
        let set = [written(0, 2), broken(written(2, 1)), written(3, 2), broken(written(5, 1))].concat();
        let decoded = RawFetch::from_record_set("t", 0, 1, 6, set.clone(), DEFAULT_MAX_DECODED_BYTES)
            .decode()
            .unwrap();
        assert_eq!(
            items(decoded),
            ["B0-1", "R1", "X2 Batch(3)", "B3-4", "R3", "R4", "X5 Nothing"]
        );

        // the list of upstream's fetch stops at it, and the next fetch starts
        // there; met first, it is an error, as before
        let fetched = RawFetch::from_record_set("t", 0, 0, 6, set.clone(), DEFAULT_MAX_DECODED_BYTES)
            .decode()
            .unwrap()
            .into_fetched_records()
            .unwrap();
        assert_eq!((fetched.records.len(), fetched.next_offset), (2, 2));
        let first = [broken(written(2, 1)), written(3, 2)].concat();
        match RawFetch::from_record_set("t", 0, 2, 6, first, DEFAULT_MAX_DECODED_BYTES)
            .decode()
            .unwrap()
            .into_fetched_records()
        {
            Err(Error::BatchRefused { first_offset: 2, last_offset: None, .. }) => {}
            other => panic!("{other:?}"),
        }
    }

    /// Vejas patch (ADR-0044): a batch whose offsets reach the high watermark
    /// is not handed out. One that starts at it, where the fetch goes on, is
    /// one the log took while the broker read, after the broker read its high
    /// watermark: upstream's fetch stops there for the next fetch to read it,
    /// with no error. Any other is refused.
    #[test]
    fn a_batch_past_the_high_watermark_is_not_handed_out() {
        let list = |offset: i64, set: Vec<u8>| {
            RawFetch::from_record_set("t", 0, offset, 5, set, DEFAULT_MAX_DECODED_BYTES)
                .decode()
                .unwrap()
                .into_fetched_records()
        };
        // appended while the broker read: at the high watermark, where the
        // fetch goes on
        let fetched = list(3, [written(3, 2), written(5, 2)].concat()).unwrap();
        assert_eq!((fetched.records.len(), fetched.next_offset), (2, 5));
        let fetched = list(5, written(5, 2)).unwrap();
        assert_eq!((fetched.records.len(), fetched.next_offset), (0, 5));
        // made up: past the high watermark, past where the fetch goes on
        match list(3, written(1_000_000, 2)) {
            Err(Error::BatchRefused { reason: BatchRefusal::OffsetsOutsideLog(e), .. }) => {
                assert_eq!((e.first_offset, e.high_watermark), (1_000_000, 5));
            }
            other => panic!("{other:?}"),
        }
        let decoded = RawFetch::from_record_set("t", 0, 3, 5, written(1_000_000, 2), DEFAULT_MAX_DECODED_BYTES)
            .decode()
            .unwrap();
        assert_eq!(items(decoded), ["X1000000 Nothing"]);
    }

    /// Vejas patch (ADR-0044): a partition's request whose connection to the
    /// leader meets a refused login fails at once, where upstream retried it
    /// until the backoff deadline.
    #[tokio::test]
    async fn a_refused_login_to_the_leader_is_not_retried() {
        use crate::{connection::Error as ConnectionError, messenger::SaslError};
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct NoBroker;
        impl BrokerCache for &NoBroker {
            type R = ();
            type E = Error;
            async fn get(&self) -> Result<(Arc<()>, BrokerCacheGeneration)> {
                unreachable!()
            }
            async fn invalidate(&self, _reason: &'static str, _gen: BrokerCacheGeneration) {}
        }

        let attempts = AtomicUsize::new(0);
        let result: Result<()> = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            maybe_retry(
                &BackoffConfig::default(),
                UnknownTopicHandling::Retry,
                &NoBroker,
                "fetch_records",
                || async {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    Err(ErrorOrThrottle::Error((
                        Error::Connection(ConnectionError::SaslFailed(SaslError::Refused {
                            error: ProtocolError::SaslAuthenticationFailed,
                            message: None,
                        })),
                        None,
                    )))
                },
            ),
        )
        .await
        .expect("the refused login was retried");
        assert!(matches!(result, Err(Error::Connection(e)) if e.is_login_refused()));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    /// Vejas patch (ADR-0044): a broker of the tests, on a socket. It holds
    /// topic `t` of one partition, and is every broker of `ids` at once. Its
    /// first Metadata answer names `first` as the leader, each later one
    /// `later`.
    async fn broker_naming(ids: &'static [i32], first: i32, later: i32) -> String {
        use crate::protocol::{
            api_key::ApiKey,
            api_version::{ApiVersion, ApiVersionRange},
            messages::{ApiVersionsRequest, ApiVersionsResponse, ApiVersionsResponseApiKey,
                       RequestBody, ResponseHeader, WriteVersionedType},
            traits::WriteType,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let answered = Arc::new(AtomicUsize::new(0));
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let answered = Arc::clone(&answered);
                tokio::spawn(async move {
                    while let Ok(size) = socket.read_i32().await {
                        let mut request = vec![0; size as usize];
                        socket.read_exact(&mut request).await.unwrap();
                        let api_key = i16::from_be_bytes([request[0], request[1]]);
                        let mut body = vec![];
                        ResponseHeader {
                            correlation_id: Int32(i32::from_be_bytes(
                                request[4..8].try_into().unwrap(),
                            )),
                            tagged_fields: Default::default(),
                        }
                        .write_versioned(&mut body, ApiVersion(Int16(0)))
                        .unwrap();
                        if api_key == 18 {
                            // ApiVersions
                            let metadata = ApiVersionRange::new(
                                ApiVersion(Int16(4)),
                                ApiVersion(Int16(4)),
                            );
                            ApiVersionsResponse {
                                error_code: None,
                                api_keys: vec![ApiVersionsResponseApiKey {
                                    api_key: ApiKey::Metadata,
                                    min_version: metadata.min(),
                                    max_version: metadata.max(),
                                    tagged_fields: Default::default(),
                                }],
                                throttle_time_ms: None,
                                tagged_fields: None,
                            }
                            .write_versioned(
                                &mut body,
                                ApiVersionsRequest::API_VERSION_RANGE.max(),
                            )
                            .unwrap();
                        } else {
                            let leader = match answered.fetch_add(1, Ordering::SeqCst) {
                                0 => first,
                                _ => later,
                            };
                            let mut int = |v: i32| Int32(v).write(&mut body).unwrap();
                            int(0); // throttle
                            int(ids.len() as i32);
                            for id in ids {
                                Int32(*id).write(&mut body).unwrap();
                                String_(addr.ip().to_string()).write(&mut body).unwrap();
                                Int32(addr.port().into()).write(&mut body).unwrap();
                                Int16(-1).write(&mut body).unwrap(); // no rack
                            }
                            Int16(-1).write(&mut body).unwrap(); // no cluster id
                            Int32(ids[0]).write(&mut body).unwrap(); // controller
                            Int32(1).write(&mut body).unwrap(); // topics
                            Int16(0).write(&mut body).unwrap();
                            String_("t".to_string()).write(&mut body).unwrap();
                            body.push(0); // not internal
                            Int32(1).write(&mut body).unwrap(); // partitions
                            Int16(0).write(&mut body).unwrap();
                            Int32(0).write(&mut body).unwrap();
                            Int32(leader).write(&mut body).unwrap();
                            Int32(0).write(&mut body).unwrap(); // replicas
                            Int32(0).write(&mut body).unwrap(); // in sync
                        }
                        socket.write_i32(body.len() as i32).await.unwrap();
                        socket.write_all(&body).await.unwrap();
                    }
                });
            }
        });
        addr.to_string()
    }

    /// A partition client of `t`/0, made on a client that cached the first
    /// Metadata answer of `broker`.
    async fn client_of_a_cached_answer(broker: String) {
        let brokers = Arc::new(BrokerConnector::new(
            vec![broker],
            Arc::from("test"),
            Default::default(),
            None,
            None,
            1_000_000,
            Arc::new(BackoffConfig::default()),
            None,
        ));
        brokers.refresh_metadata().await.unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            PartitionClient::new(
                "t".to_string(),
                0,
                brokers,
                UnknownTopicHandling::Retry,
                Arc::new(BackoffConfig::default()),
                usize::MAX,
            ),
        )
        .await
        .expect("no leader found within 10 s")
        .unwrap();
    }

    /// Vejas patch (ADR-0044): a cached entry with no leader for the
    /// partition is dropped, and the next try asks a broker.
    #[tokio::test]
    async fn a_cached_answer_with_no_leader_is_dropped() {
        client_of_a_cached_answer(broker_naming(&[1], -1, 1).await).await;
    }

    /// Vejas patch (ADR-0044): a cached entry is dropped when the broker it
    /// names as the leader names another one.
    #[tokio::test]
    async fn a_cached_answer_with_another_leader_is_dropped() {
        client_of_a_cached_answer(broker_naming(&[1, 2], 1, 2).await).await;
    }
}
