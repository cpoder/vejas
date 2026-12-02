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
            ListOffsetsResponsePartition, NORMAL_CONSUMER, ProduceRequest,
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
                maybe_throttle(response.throttle_time_ms)?;
                process_produce_response(self.partition, &self.topic, n, response)
                    .map_err(|e| ErrorOrThrottle::Error((e, Some(r#gen))))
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
    /// alone, is an [`Error::BatchRefused`] that gives its offsets.
    pub async fn fetch(
        &self,
        offset: i64,
        bytes: Range<i32>,
        max_wait_ms: i32,
    ) -> Result<FetchedRecords> {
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

        read_fetched(
            &self.topic,
            self.partition,
            partition,
            offset,
            self.max_decoded_bytes,
        )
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

        info!(
            topic=%self.topic,
            partition=%self.partition,
            leader=partition.leader_id.0,
            %metadata_mode,
            "Detected leader",
        );
        Ok((partition.leader_id.0, r#gen))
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
            if let Some(r#gen) = gen_leader_from_self {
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

/// Vejas patch (ADR-0044): the records of a fetched partition, read within
/// `max_decoded_bytes`.
fn read_fetched(
    topic: &str,
    partition: i32,
    fetched: FetchResponsePartition,
    offset: i64,
    max_decoded_bytes: usize,
) -> Result<FetchedRecords> {
    let budget = DecodeBudget::new(max_decoded_bytes);
    let set = read_record_set(&fetched.records, &budget).map_err(|e| {
        Error::InvalidResponse(format!(
            "Fetch at offset {offset} of {topic}/{partition}: {e}"
        ))
    })?;
    if let (Some(unread), true) = (&set.unread, set.batches.is_empty()) {
        return Err(Error::BatchRefused {
            topic: topic.to_owned(),
            partition,
            first_offset: unread.base_offset,
            last_offset: unread.last_offset,
            unverified_last_offset: unread.unverified_last_offset,
            reason: match DecodeLimitExceeded::find(&unread.error) {
                Some(e) => BatchRefusal::DecodeLimit { limit: e.limit },
                None => BatchRefusal::Malformed(unread.error.to_string()),
            },
        });
    }
    // the batches before one that cannot be read are handed out, and the next
    // fetch starts at it, and meets it first
    let next_offset = next_offset(&set.batches, offset);
    let records = extract_records(set.batches, offset, &fetched.aborted_transactions)?;

    Ok(FetchedRecords {
        records,
        next_offset,
        high_watermark: fetched.high_watermark.0,
    })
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

fn extract_records(
    partition_records: Vec<RecordBatch>,
    request_offset: i64,
    aborted_transactions: &[FetchResponseAbortedTransaction],
) -> Result<Vec<RecordAndOffset>> {
    let mut records = vec![];

    // Vejas patch (ADR-0044): the fetch asks for committed records only
    // (read_committed), and the broker lists the transactions aborted in the
    // range it sent, each by its producer and its first offset. As the Java
    // consumer does (CompletedFetch): a producer joins the aborting set once a
    // batch of it reaches the first offset of one of its aborted
    // transactions; its transactional batches are left out from there, up to
    // its ABORT marker, which takes it out of the set again.
    let mut aborted: Vec<(i64, i64)> = aborted_transactions
        .iter()
        .map(|t| (t.first_offset.0, t.producer_id.0))
        .collect();
    aborted.sort_unstable();
    let mut aborted = aborted.into_iter().peekable();
    let mut aborting = HashSet::new();

    for batch in partition_records {
        // a batch with a producer id: idempotent, or transactional
        if batch.producer_id != -1 {
            let last_offset = batch
                .base_offset
                .saturating_add(i64::from(batch.last_offset_delta));
            while let Some((_, producer_id)) = aborted.next_if(|(first, _)| *first <= last_offset) {
                aborting.insert(producer_id);
            }
            if matches!(
                batch.records,
                ControlBatchOrRecords::ControlBatch(ControlBatchRecord::Abort)
            ) {
                aborting.remove(&batch.producer_id);
            } else if batch.is_transactional && aborting.contains(&batch.producer_id) {
                debug!(
                    producer_id = batch.producer_id,
                    base_offset = batch.base_offset,
                    last_offset,
                    "Leaving out a batch of an aborted transaction",
                );
                continue;
            }
        }

        match batch.records {
            ControlBatchOrRecords::ControlBatch(_) => {
                // a transaction marker, never handed out
            }
            ControlBatchOrRecords::Records(protocol_records) => {
                records.reserve(protocol_records.len());

                for record in protocol_records {
                    let offset = batch.base_offset + record.offset_delta as i64;
                    if offset < request_offset {
                        // Kafka does not split record batches on the server side, so we need to do this filtering on
                        // the client side
                        continue;
                    }

                    // Vejas patch (ADR-0044): in a batch whose broker sets the
                    // time (LogAppendTime), the batch's max timestamp is the
                    // broker's time, and the records' deltas are still the
                    // producer's. Every record of it takes the broker's time.
                    let timestamp_millis = match batch.timestamp_type {
                        RecordBatchTimestampType::LogAppendTime => Some(batch.max_timestamp),
                        RecordBatchTimestampType::CreateTime => {
                            batch.first_timestamp.checked_add(record.timestamp_delta)
                        }
                    };
                    let timestamp_millis = match timestamp_millis {
                        Some(ts) => ts,
                        None => {
                            return Err(Error::InvalidResponse(format!(
                                "Timestamp overflow (first_timestamp={}, delta={}",
                                batch.first_timestamp, record.timestamp_delta
                            )));
                        }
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

                    records.push(RecordAndOffset {
                        record: Record {
                            key: record.key,
                            value: record.value,
                            headers: record
                                .headers
                                .into_iter()
                                .map(|header| (header.key, header.value))
                                .collect(),
                            timestamp,
                        },
                        offset,
                    })
                }
            }
        }
    }

    Ok(records)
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

    fn batch(timestamp_type: RecordBatchTimestampType) -> RecordBatch {
        let header = |key: &str, value: &[u8]| RecordHeader {
            key: key.to_string(),
            value: value.to_vec(),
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
        let headers: Vec<(&str, &[u8])> = records[0]
            .record
            .headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();
        assert_eq!(
            headers,
            vec![
                ("eventType", &b"login"[..]),
                ("x-correlation-id", &b"c1"[..]),
                ("eventType", &b"audit"[..]),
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
        )
        .unwrap();
        assert!(set.unread.is_none(), "{:?}", set.unread);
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

    /// Vejas patch (ADR-0044): a first batch past the decode limit is refused
    /// with its offsets and the limit, for a consumer to set aside; a later
    /// one ends the fetch before it, and the next fetch starts at it.
    #[test]
    fn a_batch_past_the_decode_limit_is_refused_with_its_offsets() {
        let err = read_fetched("txn4", 0, fetched_partition(TXN_FROM_0), 0, 100).unwrap_err();
        match err {
            Error::BatchRefused {
                topic,
                partition,
                first_offset,
                last_offset,
                unverified_last_offset,
                reason,
            } => {
                assert_eq!((topic.as_str(), partition), ("txn4", 0));
                assert_eq!((first_offset, last_offset), (0, Some(1)));
                assert_eq!(unverified_last_offset, None);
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
                reason: BatchRefusal::Malformed(reason),
                ..
            } => {
                assert_eq!(
                    (first_offset, last_offset, unverified_last_offset),
                    (0, None, Some(1))
                );
                assert!(reason.contains("CRC error"), "{reason}");
            }
            e => panic!("{e}"),
        }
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
}
