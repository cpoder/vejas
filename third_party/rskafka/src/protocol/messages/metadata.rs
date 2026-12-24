use std::io::{Read, Write};

use super::{
    ReadVersionedError, ReadVersionedType, RequestBody, WriteVersionedError, WriteVersionedType,
};
use crate::protocol::api_version::ApiVersionRange;
use crate::protocol::messages::{
    read_compact_versioned_array, read_versioned_array, write_compact_versioned_array,
    write_versioned_array,
};
use crate::protocol::{
    api_key::ApiKey,
    api_version::ApiVersion,
    error::Error,
    primitives::*,
    traits::{ReadError, ReadType, WriteError, WriteType},
};

#[derive(Debug)]
pub struct MetadataRequest {
    /// The topics to fetch metadata for
    ///
    /// Requests data for all topics if None
    pub topics: Option<Vec<MetadataRequestTopic>>,

    /// If this is true, the broker may auto-create topics that we requested
    /// which do not already exist, if it is configured to do so.
    ///
    /// Vejas patch (ADR-0044): `None` is written as false, where upstream
    /// wrote true. The client never sets it, so no request it sends asks the
    /// broker to create a topic.
    ///
    /// Added in version 4
    pub allow_auto_topic_creation: Option<Boolean>,
}

impl RequestBody for MetadataRequest {
    type ResponseBody = MetadataResponse;

    const API_KEY: ApiKey = ApiKey::Metadata;

    /// Vejas patch (ADR-0044): upstream stops at version 4. Version 10 is
    /// the first that gives a topic's id, and version 9 the first in the
    /// flexible form.
    const API_VERSION_RANGE: ApiVersionRange =
        ApiVersionRange::new(ApiVersion(Int16(0)), ApiVersion(Int16(12)));

    const FIRST_TAGGED_FIELD_IN_REQUEST_VERSION: ApiVersion = ApiVersion(Int16(9));
}

impl<W> WriteVersionedType<W> for MetadataRequest
where
    W: Write,
{
    fn write_versioned(
        &self,
        writer: &mut W,
        version: ApiVersion,
    ) -> Result<(), WriteVersionedError> {
        let v = version.0.0;
        assert!(v <= 12);

        if v < 4 && self.allow_auto_topic_creation.is_some() {
            return Err(WriteVersionedError::FieldNotAvailable {
                version,
                field: "allow_auto_topic_creation".to_string(),
            });
        }
        // Vejas patch (ADR-0044): before version 4 a request cannot say no,
        // and a broker that creates topics on demand creates each topic a
        // request names. Such a request is refused; one for every topic names
        // none. A broker that reads record batches, which the client needs,
        // takes version 4 (Kafka 0.11).
        if v < 4
            && self
                .topics
                .as_ref()
                .is_some_and(|topics| !topics.is_empty())
        {
            return Err(WriteVersionedError::FieldNotAvailable {
                version,
                field: "allow_auto_topic_creation".to_string(),
            });
        }

        // Vejas patch (ADR-0044): the flexible form from version 9
        if v >= 9 {
            write_compact_versioned_array(writer, version, self.topics.as_deref())?;
        } else {
            write_versioned_array(writer, version, self.topics.as_deref())?;
        }
        if v >= 4 {
            match self.allow_auto_topic_creation {
                // Vejas patch (ADR-0044): upstream allowed topic creation
                // here, as the Java consumer does by default. A request for a
                // topic that is missing, or was deleted, would have the broker
                // make it up, with the broker's defaults.
                None => Boolean(false).write(writer)?,
                Some(b) => b.write(writer)?,
            }
        }
        // Vejas patch (ADR-0044): the authorized operations are never asked
        if (8..=10).contains(&v) {
            Boolean(false).write(writer)?; // the cluster's
        }
        if v >= 8 {
            Boolean(false).write(writer)?; // the topics'
        }
        if v >= 9 {
            TaggedFields::default().write(writer)?;
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct MetadataRequestTopic {
    /// The topic name
    pub name: String_,
}

impl<W> WriteVersionedType<W> for MetadataRequestTopic
where
    W: Write,
{
    fn write_versioned(
        &self,
        writer: &mut W,
        version: ApiVersion,
    ) -> Result<(), WriteVersionedError> {
        let v = version.0.0;
        assert!(v <= 12);
        // Vejas patch (ADR-0044): a topic is asked for by its name; from
        // version 10 the request has a place for an id, all zeros: none
        if v >= 10 {
            writer.write_all(&[0; 16]).map_err(WriteError::from)?;
        }
        if v >= 9 {
            // the same bytes as the nullable form of version 10
            CompactStringRef(&self.name.0).write(writer)?;
            TaggedFields::default().write(writer)?;
        } else {
            self.name.write(writer)?;
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct MetadataResponse {
    /// The duration in milliseconds for which the request was throttled due to
    /// a quota violation, or zero if the request did not violate any quota.
    ///
    /// Added in version 3
    pub throttle_time_ms: Option<Int32>,

    /// Each broker in the response
    pub brokers: Vec<MetadataResponseBroker>,

    /// The cluster ID that responding broker belongs to.
    ///
    /// Added in version 2
    pub cluster_id: Option<NullableString>,

    /// The ID of the controller broker.
    ///
    /// Added in version 1
    pub controller_id: Option<Int32>,

    /// Each topic in the response
    pub topics: Vec<MetadataResponseTopic>,
}

impl<R> ReadVersionedType<R> for MetadataResponse
where
    R: Read,
{
    fn read_versioned(reader: &mut R, version: ApiVersion) -> Result<Self, ReadVersionedError> {
        let v = version.0.0;
        assert!(v <= 12);

        let throttle_time_ms = (v >= 3).then(|| Int32::read(reader)).transpose()?;
        let brokers = array(reader, version)?;
        let cluster_id = (v >= 2)
            .then(|| nullable_string(reader, v).map(NullableString))
            .transpose()?;
        let controller_id = (v >= 1).then(|| Int32::read(reader)).transpose()?;
        let topics = array(reader, version)?;
        if (8..=10).contains(&v) {
            Int32::read(reader)?; // the cluster's authorized operations
        }
        tagged(reader, v)?;

        Ok(Self {
            throttle_time_ms,
            brokers,
            topics,
            cluster_id,
            controller_id,
        })
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct MetadataResponseBroker {
    /// The broker ID
    pub node_id: Int32,
    /// The broker hostname
    pub host: String_,
    /// The broker port
    pub port: Int32,
    /// Added in version 1
    pub rack: Option<NullableString>,
}

impl<R> ReadVersionedType<R> for MetadataResponseBroker
where
    R: Read,
{
    fn read_versioned(reader: &mut R, version: ApiVersion) -> Result<Self, ReadVersionedError> {
        let v = version.0.0;
        assert!(v <= 12);

        let node_id = Int32::read(reader)?;
        let host = string(reader, v)?;
        let port = Int32::read(reader)?;
        let rack = (v >= 1)
            .then(|| nullable_string(reader, v).map(NullableString))
            .transpose()?;
        tagged(reader, v)?;

        Ok(Self {
            node_id,
            host,
            port,
            rack,
        })
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct MetadataResponseTopic {
    /// The topic error if any
    pub error: Option<Error>,
    /// The topic name; empty when the broker gives none (version 12)
    pub name: String_,
    /// Vejas patch (ADR-0044): the topic's id, from version 10; None when the
    /// broker gives none (all zeros)
    pub topic_id: Option<[u8; 16]>,
    /// True if the topic is internal
    pub is_internal: Option<Boolean>,
    /// Each partition in the topic
    pub partitions: Vec<MetadataResponsePartition>,
}

impl<R> ReadVersionedType<R> for MetadataResponseTopic
where
    R: Read,
{
    fn read_versioned(reader: &mut R, version: ApiVersion) -> Result<Self, ReadVersionedError> {
        let v = version.0.0;
        assert!(v <= 12);

        let error = Error::new(Int16::read(reader)?.0);
        let name = if v >= 12 {
            String_(CompactNullableString::read(reader)?.0.unwrap_or_default())
        } else {
            string(reader, v)?
        };
        let mut topic_id = None;
        if v >= 10 {
            let mut id = [0; 16];
            reader.read_exact(&mut id).map_err(ReadError::from)?;
            topic_id = (id != [0; 16]).then_some(id);
        }
        let is_internal = (v >= 1).then(|| Boolean::read(reader)).transpose()?;
        let partitions = array(reader, version)?;
        if v >= 8 {
            Int32::read(reader)?; // the topic's authorized operations
        }
        tagged(reader, v)?;

        Ok(Self {
            error,
            name,
            topic_id,
            is_internal,
            partitions,
        })
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct MetadataResponsePartition {
    /// The partition error if any
    pub error: Option<Error>,
    /// The partition index
    pub partition_index: Int32,
    /// The ID of the leader broker
    pub leader_id: Int32,
    /// The set of all nodes that host this partition
    pub replica_nodes: Array<Int32>,
    /// The set of all nodes that are in sync with the leader for this partition
    pub isr_nodes: Array<Int32>,
}

impl<R> ReadVersionedType<R> for MetadataResponsePartition
where
    R: Read,
{
    fn read_versioned(reader: &mut R, version: ApiVersion) -> Result<Self, ReadVersionedError> {
        let v = version.0.0;
        assert!(v <= 12);

        let error = Error::new(Int16::read(reader)?.0);
        let partition_index = Int32::read(reader)?;
        let leader_id = Int32::read(reader)?;
        if v >= 7 {
            Int32::read(reader)?; // the leader's epoch
        }
        let replica_nodes = nodes(reader, v)?;
        let isr_nodes = nodes(reader, v)?;
        if v >= 5 {
            nodes(reader, v)?; // the offline replicas
        }
        tagged(reader, v)?;

        Ok(Self {
            error,
            partition_index,
            leader_id,
            replica_nodes,
            isr_nodes,
        })
    }
}

// Vejas patch (ADR-0044): from version 9 an answer is in the flexible form,
// with compact arrays and strings, and tagged fields, read and let go.
fn array<R: Read, T: ReadVersionedType<R>>(
    reader: &mut R,
    version: ApiVersion,
) -> Result<Vec<T>, ReadVersionedError> {
    let read = if version.0.0 >= 9 {
        read_compact_versioned_array(reader, version)?
    } else {
        read_versioned_array(reader, version)?
    };
    Ok(read.unwrap_or_default())
}

fn string<R: Read>(reader: &mut R, v: i16) -> Result<String_, ReadError> {
    if v >= 9 {
        Ok(String_(CompactString::read(reader)?.0))
    } else {
        String_::read(reader)
    }
}

fn nullable_string<R: Read>(reader: &mut R, v: i16) -> Result<Option<String>, ReadError> {
    if v >= 9 {
        Ok(CompactNullableString::read(reader)?.0)
    } else {
        Ok(NullableString::read(reader)?.0)
    }
}

fn nodes<R: Read>(reader: &mut R, v: i16) -> Result<Array<Int32>, ReadError> {
    if v >= 9 {
        Ok(Array(CompactArray::read(reader)?.0))
    } else {
        Array::read(reader)
    }
}

fn tagged<R: Read>(reader: &mut R, v: i16) -> Result<(), ReadError> {
    if v >= 9 {
        TaggedFields::read(reader)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Vejas patch (ADR-0044): no request the client writes asks the broker
    /// to create a topic.
    #[test]
    fn a_request_never_asks_for_a_topic_to_be_created() {
        let named = MetadataRequest {
            topics: Some(vec![MetadataRequestTopic {
                name: String_("t".to_string()),
            }]),
            allow_auto_topic_creation: None,
        };
        let mut written = vec![];
        named
            .write_versioned(&mut written, ApiVersion(Int16(4)))
            .unwrap();
        // the topics' count, the name's length and the name, then false
        assert_eq!(written, vec![0, 0, 0, 1, 0, 1, b't', 0]);

        // below version 4 a request naming a topic cannot say no: refused
        for v in 0..4 {
            assert!(
                named
                    .write_versioned(&mut vec![], ApiVersion(Int16(v)))
                    .is_err(),
                "version {v}"
            );
        }
        // one for every topic names none
        let all = MetadataRequest {
            topics: None,
            allow_auto_topic_creation: None,
        };
        assert!(
            all.write_versioned(&mut vec![], ApiVersion(Int16(1)))
                .is_ok()
        );
        let mut written = vec![];
        all.write_versioned(&mut written, ApiVersion(Int16(4)))
            .unwrap();
        assert_eq!(written.last(), Some(&0));
    }

    /// Vejas patch (ADR-0044): the request of a named topic in the forms of
    /// versions 8, 9 and 10 to 12; each says no to topic creation.
    #[test]
    fn a_request_is_written_in_the_form_of_its_version() {
        let named = MetadataRequest {
            topics: Some(vec![MetadataRequestTopic {
                name: String_("t".to_string()),
            }]),
            allow_auto_topic_creation: None,
        };
        let written = |v| {
            let mut written = vec![];
            named
                .write_versioned(&mut written, ApiVersion(Int16(v)))
                .unwrap();
            written
        };
        assert_eq!(written(8), [0, 0, 0, 1, 0, 1, b't', 0, 0, 0]);
        assert_eq!(written(9), [2, 2, b't', 0, 0, 0, 0, 0]);
        for v in [10, 12] {
            let mut want = vec![2];
            want.extend([0; 16]);
            // the name, the topic's tags, no creation
            want.extend([2, b't', 0, 0]);
            // version 10 still asks for the cluster's operations or not
            want.extend(if v == 10 { &[0, 0, 0][..] } else { &[0, 0] });
            assert_eq!(written(v), want, "version {v}");
        }
    }

    const ID: [u8; 16] = [
        0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
        0x01,
    ];

    /// An answer of one broker, one topic "t" and one partition, byte by
    /// byte, as version `v` puts it.
    fn literal(v: i16) -> Vec<u8> {
        let flexible = v >= 9;
        let mut out = vec![0, 0, 0, 0]; // throttle
        let count = |out: &mut Vec<u8>, n: u8| {
            if flexible {
                out.push(n + 1)
            } else {
                out.extend([0, 0, 0, n])
            }
        };
        let text = |out: &mut Vec<u8>, s: &str| {
            if flexible {
                out.push(s.len() as u8 + 1)
            } else {
                out.extend([0, s.len() as u8])
            }
            out.extend(s.as_bytes());
        };
        // tagged fields: one of 2 bytes, which the reader lets go
        let tags = |out: &mut Vec<u8>| {
            if flexible {
                out.extend([1, 7, 2, 0xab, 0xcd])
            }
        };
        count(&mut out, 1); // brokers
        out.extend([0, 0, 0, 5]);
        text(&mut out, "h");
        out.extend([0, 0, 0x23, 0x84]);
        if flexible {
            out.push(0); // no rack
        } else {
            out.extend([0xff, 0xff]);
        }
        tags(&mut out);
        text(&mut out, "cl"); // cluster id
        out.extend([0, 0, 0, 5]); // controller
        count(&mut out, 1); // topics
        out.extend([0, 0]);
        text(&mut out, "t");
        if v >= 10 {
            out.extend(ID);
        }
        out.push(0); // internal
        count(&mut out, 1); // partitions
        out.extend([0, 0, 0, 0, 0, 0, 0, 0, 0, 5]);
        if v >= 7 {
            out.extend([0, 0, 0, 3]); // leader epoch
        }
        for _ in 0..if v >= 5 { 3 } else { 2 } {
            count(&mut out, 1);
            out.extend([0, 0, 0, 5]);
        }
        tags(&mut out);
        if v >= 8 {
            out.extend([0x80, 0, 0, 0]); // the topic's operations
        }
        tags(&mut out);
        if (8..=10).contains(&v) {
            out.extend([0x80, 0, 0, 0]); // the cluster's
        }
        tags(&mut out);
        out
    }

    #[test]
    fn a_literal_answer_is_read_in_each_form() {
        for v in [4, 8, 9, 10, 12] {
            let bytes = literal(v);
            let mut reader = std::io::Cursor::new(bytes.as_slice());
            let read = MetadataResponse::read_versioned(&mut reader, ApiVersion(Int16(v)))
                .unwrap_or_else(|e| panic!("version {v}: {e}"));
            assert_eq!(reader.position(), bytes.len() as u64, "version {v}");
            assert_eq!(read.cluster_id, Some(NullableString(Some("cl".into()))));
            assert_eq!(read.brokers[0].host.0, "h");
            assert_eq!(read.brokers[0].port.0, 9092);
            let topic = &read.topics[0];
            assert_eq!((topic.name.0.as_str(), topic.error), ("t", None));
            assert_eq!(topic.topic_id, (v >= 10).then_some(ID), "version {v}");
            let partition = &topic.partitions[0];
            assert_eq!(partition.leader_id.0, 5);
            assert_eq!(partition.isr_nodes, Array(Some(vec![Int32(5)])));
        }
    }

    #[test]
    fn a_topic_id_of_zeros_and_a_null_name_are_none() {
        let mut bytes = literal(12);
        let at = bytes.windows(16).position(|w| w == ID).unwrap();
        bytes[at..at + 16].fill(0);
        // the name, two bytes before the id, made null
        bytes.splice(at - 2..at, [0]);
        let read = MetadataResponse::read_versioned(
            &mut std::io::Cursor::new(bytes),
            ApiVersion(Int16(12)),
        )
        .unwrap();
        assert_eq!(read.topics[0].topic_id, None);
        assert_eq!(read.topics[0].name.0, "");
    }

    #[test]
    fn a_length_that_lies_is_an_error() {
        for v in [4, 9, 12] {
            let good = literal(v);
            for cut in 0..good.len() {
                let read = MetadataResponse::read_versioned(
                    &mut std::io::Cursor::new(&good[..cut]),
                    ApiVersion(Int16(v)),
                );
                assert!(read.is_err(), "version {v}, cut at {cut}");
            }
            // the brokers' count says more than there is
            let mut lies = good.clone();
            if v >= 9 {
                lies.splice(4..5, [0xff, 0xff, 0xff, 0xff, 0x0f]);
            } else {
                lies.splice(4..8, [0x7f, 0xff, 0xff, 0xff]);
            }
            let read = MetadataResponse::read_versioned(
                &mut std::io::Cursor::new(lies),
                ApiVersion(Int16(v)),
            );
            assert!(read.is_err(), "version {v}");
        }
    }

    proptest::proptest! {
        /// Any bytes are read to an answer or to an error.
        #[test]
        fn any_bytes_are_read_or_refused(
            input in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..600),
            v in 0i16..=12,
        ) {
            let _ = MetadataResponse::read_versioned(
                &mut std::io::Cursor::new(input),
                ApiVersion(Int16(v)),
            );
        }

        /// An answer with some bytes changed, the same.
        #[test]
        fn a_changed_answer_is_read_or_refused(
            changes in proptest::collection::vec((0usize..200, proptest::prelude::any::<u8>()), 1..6),
            v in 0i16..=12,
        ) {
            let mut bytes = literal(v);
            let len = bytes.len();
            for (at, byte) in changes {
                bytes[at % len] = byte;
            }
            let _ = MetadataResponse::read_versioned(
                &mut std::io::Cursor::new(bytes),
                ApiVersion(Int16(v)),
            );
        }
    }
}
