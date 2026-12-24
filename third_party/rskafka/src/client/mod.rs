use std::sync::Arc;

use thiserror::Error;

use crate::{
    backoff::BackoffConfig,
    build_info::DEFAULT_CLIENT_ID,
    client::partition::PartitionClient,
    connection::{BrokerConnector, MetadataLookupMode, TlsConfig},
    protocol::{primitives::Boolean, record::DEFAULT_MAX_DECODED_BYTES},
    topic::Topic,
};

pub mod consumer;
pub mod controller;
pub mod error;
pub(crate) mod metadata_cache;
pub mod partition;
pub mod producer;

use error::{Error, RequestContext, Result};

use crate::protocol::error::Error as ProtocolError;

use self::{controller::ControllerClient, partition::UnknownTopicHandling};

pub use crate::connection::{Credentials, OauthBearerCredentials, OauthCallback, SaslConfig};

#[derive(Debug, Error)]
pub enum ProduceError {
    #[error("Broker error: {0}")]
    BrokerError(#[from] crate::connection::Error),

    #[error("Request error: {0}")]
    RequestError(#[from] crate::messenger::RequestError),

    #[error("Got duplicate results for topic '{topic}' and partition {partition}")]
    DuplicateResult { topic: String, partition: i32 },

    #[error("No result for record {index}")]
    NoResult { index: usize },
}

/// Builder for [`Client`].
pub struct ClientBuilder {
    bootstrap_brokers: Vec<String>,
    client_id: Option<Arc<str>>,
    max_message_size: usize,
    socks5_proxy: Option<String>,
    tls_config: TlsConfig,
    sasl_config: Option<SaslConfig>,
    backoff_config: Arc<BackoffConfig>,
    max_decoded_bytes: usize,
    connect_timeout: Option<std::time::Duration>,
}

impl ClientBuilder {
    /// Create a new [`ClientBuilder`] with the list of bootstrap brokers
    pub fn new(bootstrap_brokers: Vec<String>) -> Self {
        Self {
            bootstrap_brokers,
            client_id: None,
            max_message_size: 100 * 1024 * 1024, // 100MB
            socks5_proxy: None,
            tls_config: TlsConfig::default(),
            sasl_config: None,
            backoff_config: Default::default(),
            max_decoded_bytes: DEFAULT_MAX_DECODED_BYTES,
            connect_timeout: None,
        }
    }

    /// Sets client ID.
    pub fn client_id(mut self, client_id: impl Into<Arc<str>>) -> Self {
        self.client_id = Some(client_id.into());
        self
    }

    /// Set maximum size (in bytes) of message frames that can be received from a broker.
    ///
    /// Setting this to larger sizes allows you to specify larger size limits in [`PartitionClient::fetch_records`],
    /// however it increases maximum memory consumption per broker connection. Settings this too small will result in
    /// failures all over the place since metadata requests cannot be handled any longer.
    pub fn max_message_size(mut self, max_message_size: usize) -> Self {
        self.max_message_size = max_message_size;
        self
    }

    /// Vejas patch (ADR-0044): sets the most memory the records of one fetch
    /// may take once decoded, 64 MiB unless set. Each decompressed byte is
    /// counted as its decoder hands it out, and each record and header the
    /// memory it takes. A fetch is cut before the batch that would go past
    /// the limit, and a batch that goes past it alone is refused with
    /// [`Error::BatchRefused`].
    ///
    /// A fetch holds more than its records while it decodes: its compressed
    /// bytes, its batches' own structs, which the limit leaves out (75 MiB
    /// for 706,409 batches of one empty record), and the decoder at work.
    /// gzip holds 74 KiB, LZ4 the blocks of its frame, 12 MiB at most, and
    /// snappy a batch's whole output, at most what the limit had left, and
    /// two copies of the batch. zstd holds a ring buffer of `P` and 256 KiB,
    /// where `P` is the frame's window rounded up to a power of two. The
    /// buffer doubles as it fills, and holds the one before for a moment,
    /// before the frame hands out a byte. The client cuts the window down to
    /// what the limit had left, rounded up to a size a frame header can
    /// declare, an eighth more at most. So a fetch of zstd batches takes at
    /// most the limit, plus `P`, plus 4 MiB for the decoder's tables (512 KiB
    /// in every frame measured).
    ///
    /// When the limit is a power of two, `P` is at most the limit: a record
    /// of 60 MiB took 124.3 MiB at the default. Just above a power of two,
    /// `P` is twice the power below, and a fetch takes close to three times
    /// the limit: a record of 65 MiB took 193.3 MiB at a limit of 65 MiB.
    /// Choose a power of two.
    pub fn max_decoded_bytes(mut self, max_decoded_bytes: usize) -> Self {
        self.max_decoded_bytes = max_decoded_bytes;
        self
    }

    /// Set up backoff configuration
    pub fn backoff_config(mut self, backoff_config: BackoffConfig) -> Self {
        self.backoff_config = Arc::from(backoff_config);
        self
    }

    /// Use SOCKS5 proxy.
    #[cfg(feature = "transport-socks5")]
    pub fn socks5_proxy(mut self, proxy: String) -> Self {
        self.socks5_proxy = Some(proxy);
        self
    }

    /// Setup TLS.
    #[cfg(feature = "transport-tls")]
    pub fn tls_config(mut self, tls_config: Arc<rustls::ClientConfig>) -> Self {
        self.tls_config = Some(tls_config);
        self
    }

    /// Setup SASL username and password. Mechanism is assumed to be PLAIN.
    pub fn sasl_config(mut self, sasl_config: SaslConfig) -> Self {
        self.sasl_config = Some(sasl_config);
        self
    }

    /// Vejas patch (ADR-0044): the most a broker's connection, its handshake
    /// and its login may take. Past it, the broker is said not to answer,
    /// by its address, and the next one is tried. None by default, as
    /// upstream, where a broker that took the connection and never answered
    /// held the client for good.
    pub fn connect_timeout(mut self, bound: std::time::Duration) -> Self {
        self.connect_timeout = Some(bound);
        self
    }

    /// Build [`Client`].
    pub async fn build(self) -> Result<Client> {
        let brokers = Arc::new(BrokerConnector::new(
            self.bootstrap_brokers,
            self.client_id
                .unwrap_or_else(|| Arc::from(DEFAULT_CLIENT_ID)),
            self.tls_config,
            self.socks5_proxy,
            self.sasl_config,
            self.max_message_size,
            Arc::clone(&self.backoff_config),
            self.connect_timeout,
        ));
        brokers.refresh_metadata().await?;

        Ok(Client {
            brokers,
            backoff_config: self.backoff_config,
            max_decoded_bytes: self.max_decoded_bytes,
        })
    }
}

impl std::fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientBuilder").finish_non_exhaustive()
    }
}

/// Top-level cluster-wide client.
///
/// This client can be used to query some cluster-wide metadata and construct task-specific sub-clients like
/// [`ControllerClient`] and [`PartitionClient`].
///
/// Must be constructed using [`ClientBuilder`].
#[derive(Debug)]
pub struct Client {
    brokers: Arc<BrokerConnector>,
    backoff_config: Arc<BackoffConfig>,
    max_decoded_bytes: usize,
}

impl Client {
    /// Returns a client for performing certain cluster-wide operations.
    pub fn controller_client(&self) -> Result<ControllerClient> {
        Ok(ControllerClient::new(
            Arc::clone(&self.brokers),
            Arc::clone(&self.backoff_config),
        ))
    }

    /// Returns a client for performing operations on a specific partition
    pub async fn partition_client(
        &self,
        topic: impl Into<String> + Send,
        partition: i32,
        unknown_topic_handling: UnknownTopicHandling,
    ) -> Result<PartitionClient> {
        PartitionClient::new(
            topic.into(),
            partition,
            Arc::clone(&self.brokers),
            unknown_topic_handling,
            Arc::clone(&self.backoff_config),
            self.max_decoded_bytes,
        )
        .await
    }

    /// Vejas patch (ADR-0044): the partitions of one topic, from a metadata
    /// request that names it alone; `None` when the broker does not know it.
    /// No request the client sends asks the broker to create a topic, so a
    /// consumer that reads a topic's partitions again and again does not make
    /// one up once it is missing or deleted. [`list_topics`](Self::list_topics)
    /// asks for every topic of the cluster.
    pub async fn describe_topic(&self, name: &str) -> Result<Option<Topic>> {
        let (response, _gen) = self
            .brokers
            .request_metadata(
                &MetadataLookupMode::ArbitraryBroker,
                Some(vec![name.to_owned()]),
            )
            .await?;
        let Some(topic) = response.topics.into_iter().find(|t| t.name.0 == name) else {
            return Err(Error::InvalidResponse(format!(
                "The broker's metadata leaves out topic {name:?}, which the request named"
            )));
        };
        match topic.error {
            None => Ok(Some(Topic {
                name: topic.name.0,
                partitions: topic
                    .partitions
                    .into_iter()
                    .map(|p| p.partition_index.0)
                    .collect(),
                cluster_id: response.cluster_id.and_then(|id| id.0),
                topic_id: topic.topic_id,
            })),
            Some(ProtocolError::UnknownTopicOrPartition) => Ok(None),
            Some(protocol_error) => Err(Error::ServerError {
                protocol_error,
                error_message: None,
                request: RequestContext::Topic(name.to_owned()),
                response: None,
                is_virtual: false,
            }),
        }
    }

    /// Returns a list of topics in the cluster
    pub async fn list_topics(&self) -> Result<Vec<Topic>> {
        // Do not used a cached metadata response to satisfy this request, in
        // order to prevent:
        //
        //  * Client creates a topic
        //  * Client calls list_topics() and does not see new topic
        //
        // Because this is an unconstrained metadata request (all topics) it
        // will update the cached metadata entry.
        let (response, _gen) = self
            .brokers
            .request_metadata(&MetadataLookupMode::ArbitraryBroker, None)
            .await?;

        let cluster_id = response.cluster_id.and_then(|id| id.0);
        Ok(response
            .topics
            .into_iter()
            .filter(|t| !matches!(t.is_internal, Some(Boolean(true))))
            .map(|t| Topic {
                name: t.name.0,
                partitions: t
                    .partitions
                    .into_iter()
                    .map(|p| p.partition_index.0)
                    .collect(),
                cluster_id: cluster_id.clone(),
                topic_id: t.topic_id,
            })
            .collect())
    }
}
