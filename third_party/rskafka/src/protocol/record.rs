//! The actual payload message which is also the on-disk format for Kafka.
//!
//! The format evolved twice in [KIP-32] and [KIP-98]. We only support the latest generation (message version 2).
//!
//!
//! # CRC
//! The CRC used to check payload data is `CRC-32C` / iSCSI as documented by the following sources:
//!
//! - <https://kafka.apache.org/documentation/#recordbatch>
//! - <https://docs.oracle.com/javase/9/docs/api/java/util/zip/CRC32C.html>
//! - <https://reveng.sourceforge.io/crc-catalogue/all.htm>
//!
//!
//! # References
//! - [KIP-32]
//! - [KIP-98]
//! - <https://kafka.apache.org/documentation/#messageformat>
//!
//!
//! [KIP-32]: https://cwiki.apache.org/confluence/display/KAFKA/KIP-32+-+Add+timestamps+to+Kafka+message
//! [KIP-98]: https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging
use std::{
    cell::Cell,
    collections::BTreeSet,
    io::{Cursor, Read, Write},
    sync::{Mutex, PoisonError},
};

#[cfg(test)]
use proptest::prelude::*;

use super::{
    primitives::{Int8, Int16, Int32, Int64, Varint, Varlong},
    traits::{ReadError, ReadType, WriteError, WriteType},
    vec_builder::VecBuilder,
};

/// Record Header
///
/// # References
/// - <https://kafka.apache.org/documentation/#recordheader>
#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct RecordHeader {
    /// Vejas patch (ADR-0044): the name as its bytes on the wire, which
    /// clients in other languages need not write as UTF-8.
    pub key: Vec<u8>,
    /// Vejas patch (ADR-0044): the value, or `None` for a null one, written
    /// with the length -1.
    pub value: Option<Vec<u8>>,
}

impl<R> ReadType<R> for RecordHeader
where
    R: Read,
{
    fn read(reader: &mut R) -> Result<Self, ReadError> {
        Self::read_within(reader, &DecodeBudget::unbounded())
    }
}

impl RecordHeader {
    /// Vejas patch (ADR-0044): reads a header whose name and value may take
    /// what is left of `budget` ([`read_bytes`]).
    fn read_within<R>(reader: &mut R, budget: &DecodeBudget) -> Result<Self, ReadError>
    where
        R: Read,
    {
        // key
        let len = Varint::read(reader)?.0;
        let key = read_bytes(reader, len, budget)?;

        // value
        // Vejas patch (ADR-0044): -1 is a null value; below it, the length
        // is refused as for any field
        let value = match Varint::read(reader)?.0 {
            -1 => None,
            len => Some(read_bytes(reader, len, budget)?),
        };

        Ok(Self { key, value })
    }
}

/// Vejas patch (ADR-0044): reads a key, a value or a header's name of `len`
/// bytes. One longer than what is left of `budget` is refused before anything
/// is allocated for it: its bytes would go past the budget as they are read.
/// One within it is read into a vector of its length: read in blocks, as
/// upstream read it, a large value was copied into one vector once read.
fn read_bytes<R>(reader: &mut R, len: i32, budget: &DecodeBudget) -> Result<Vec<u8>, ReadError>
where
    R: Read,
{
    let len = usize::try_from(len).map_err(|e| ReadError::Malformed(Box::new(e)))?;
    budget
        .check(len)
        .map_err(|e| ReadError::Malformed(Box::new(e)))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(len)
        .map_err(|e| ReadError::Malformed(Box::new(e)))?;
    // the pages are touched as the bytes come, not before
    Read::take(&mut *reader, len as u64).read_to_end(&mut bytes)?;
    if bytes.len() != len {
        return Err(ReadError::IO(std::io::ErrorKind::UnexpectedEof.into()));
    }
    Ok(bytes)
}

impl<W> WriteType<W> for RecordHeader
where
    W: Write,
{
    fn write(&self, writer: &mut W) -> Result<(), WriteError> {
        // key
        let l = i32::try_from(self.key.len()).map_err(|e| WriteError::Malformed(Box::new(e)))?;
        Varint(l).write(writer)?;
        writer.write_all(&self.key)?;

        // value
        match &self.value {
            Some(value) => {
                let l = i32::try_from(value.len()).map_err(|e| WriteError::Malformed(Box::new(e)))?;
                Varint(l).write(writer)?;
                writer.write_all(value)?;
            }
            None => Varint(-1).write(writer)?,
        }

        Ok(())
    }
}

/// Record
///
/// # References
/// - <https://kafka.apache.org/documentation/#record>
#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct Record {
    pub timestamp_delta: i64,
    pub offset_delta: i32,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<RecordHeader>,
}

impl<R> ReadType<R> for Record
where
    R: Read,
{
    fn read(reader: &mut R) -> Result<Self, ReadError> {
        Self::read_within(reader, &DecodeBudget::unbounded())
    }
}

impl Record {
    /// Vejas patch (ADR-0044): reads a record whose key, value and headers
    /// may take what is left of `budget` ([`read_bytes`]), and charges it the
    /// memory its list of headers takes before it is allocated: a header of
    /// an empty name and an empty value is 2 bytes on the wire and 48 in
    /// memory.
    fn read_within<R>(reader: &mut R, budget: &DecodeBudget) -> Result<Self, ReadError>
    where
        R: Read,
    {
        // length
        let len = Varint::read(reader)?;
        let len = u64::try_from(len.0).map_err(|e| ReadError::Malformed(Box::new(e)))?;
        let reader = &mut reader.take(len);

        // attributes
        Int8::read(reader)?;

        // timestampDelta
        let timestamp_delta = Varlong::read(reader)?.0;

        // offsetDelta
        let offset_delta = Varint::read(reader)?.0;

        // key
        let len = Varint::read(reader)?.0;
        let key = if len == -1 {
            None
        } else {
            Some(read_bytes(reader, len, budget)?)
        };

        // value
        let len = Varint::read(reader)?.0;
        let value = if len == -1 {
            None
        } else {
            Some(read_bytes(reader, len, budget)?)
        };

        // headers
        // Note: This is NOT a normal array but uses a Varint instead.
        let n_headers = Varint::read(reader)?;
        let n_headers =
            usize::try_from(n_headers.0).map_err(|e| ReadError::Malformed(Box::new(e)))?;
        // Vejas patch (ADR-0044): charged before the list is allocated
        budget
            .charge(n_headers.saturating_mul(std::mem::size_of::<RecordHeader>()))
            .map_err(|e| ReadError::Malformed(Box::new(e)))?;
        let mut headers = Vec::new();
        headers
            .try_reserve_exact(n_headers)
            .map_err(|e| ReadError::Malformed(Box::new(e)))?;
        for _ in 0..n_headers {
            headers.push(RecordHeader::read_within(reader, budget)?);
        }

        // check if there is any trailing data because this is likely a bug
        if reader.limit() != 0 {
            return Err(ReadError::Malformed(
                format!("Found {} trailing bytes after Record", reader.limit()).into(),
            ));
        }

        Ok(Self {
            timestamp_delta,
            offset_delta,
            key,
            value,
            headers,
        })
    }
}

impl<W> WriteType<W> for Record
where
    W: Write,
{
    fn write(&self, writer: &mut W) -> Result<(), WriteError> {
        // ============================================================================================
        // ======================================== inner data ========================================
        // write data to buffer because we need to prepend the length
        let mut data = vec![];

        // attributes
        Int8(0).write(&mut data)?;

        // timestampDelta
        Varlong(self.timestamp_delta).write(&mut data)?;

        // offsetDelta
        Varint(self.offset_delta).write(&mut data)?;

        // key
        match &self.key {
            Some(key) => {
                let l = i32::try_from(key.len()).map_err(|e| WriteError::Malformed(Box::new(e)))?;
                Varint(l).write(&mut data)?;
                data.write_all(key)?;
            }
            None => {
                Varint(-1).write(&mut data)?;
            }
        }

        // value
        match &self.value {
            Some(value) => {
                let l =
                    i32::try_from(value.len()).map_err(|e| WriteError::Malformed(Box::new(e)))?;
                Varint(l).write(&mut data)?;
                data.write_all(value)?;
            }
            None => {
                Varint(-1).write(&mut data)?;
            }
        }

        // headers
        // Note: This is NOT a normal array but uses a Varint instead.
        let l =
            i32::try_from(self.headers.len()).map_err(|e| WriteError::Malformed(Box::new(e)))?;
        Varint(l).write(&mut data)?;
        for header in &self.headers {
            header.write(&mut data)?;
        }

        // ============================================================================================
        // ============================================================================================

        // now write accumulated data
        let l = i32::try_from(data.len()).map_err(|e| WriteError::Malformed(Box::new(e)))?;
        Varint(l).write(writer)?;
        writer.write_all(&data)?;

        Ok(())
    }
}

/// Control Batch Record
///
/// # References
/// - <https://kafka.apache.org/documentation/#controlbatch>
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum ControlBatchRecord {
    Abort,
    Commit,
    /// Vejas patch (ADR-0044): a marker of a type this client does not know,
    /// which a fetch skips, as the Java consumer does.
    #[cfg_attr(test, proptest(skip))]
    Unknown(i16),
    /// Vejas patch (ADR-0044): a control batch with no record in it, as the
    /// log cleaner leaves one: a marker with no effect, which a fetch skips,
    /// as the Java consumer does.
    Empty,
}

impl<R> ReadType<R> for ControlBatchRecord
where
    R: Read,
{
    fn read(reader: &mut R) -> Result<Self, ReadError> {
        // Vejas patch (ADR-0044): read as the Java consumer reads a control
        // record (ControlRecordType.parse). A key version above 0 is read as
        // version 0, with the type after it, so an ABORT or a COMMIT keeps its
        // meaning; a type other than those two is a marker the fetch skips.
        // Upstream refused both, so a broker newer than the client would have
        // made the marker of every transaction a batch to set aside. Each new
        // version or type is logged once. A negative version is a broken
        // record, as Java has it.
        let version = Int16::read(reader)?.0;
        if version < 0 {
            return Err(ReadError::Malformed(
                format!("Invalid control batch record version: {version}").into(),
            ));
        }
        if version > 0 {
            note_unknown_marker(UnknownMarker::KeyVersion(version));
        }

        let t = Int16::read(reader)?.0;
        match t {
            0 => Ok(Self::Abort),
            1 => Ok(Self::Commit),
            _ => {
                note_unknown_marker(UnknownMarker::Type(t));
                Ok(Self::Unknown(t))
            }
        }
    }
}

/// Vejas patch (ADR-0044): what a control record holds that this client does
/// not know.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum UnknownMarker {
    KeyVersion(i16),
    Type(i16),
}

/// Vejas patch (ADR-0044): logs a key version or a type of control record that
/// this client does not know, once for the whole process: a broker newer than
/// the client would write one in every transaction. Returns whether it logged.
fn note_unknown_marker(marker: UnknownMarker) -> bool {
    static SEEN: Mutex<BTreeSet<UnknownMarker>> = Mutex::new(BTreeSet::new());
    let first = SEEN
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(marker);
    if first {
        match marker {
            UnknownMarker::KeyVersion(version) => tracing::warn!(
                version,
                "A transaction marker's key has a version this client does not know: \
                 read as version 0, as the Java consumer reads it (logged once)"
            ),
            UnknownMarker::Type(marker_type) => tracing::warn!(
                marker_type,
                "A transaction marker of a type this client does not know: skipped, \
                 as the Java consumer skips it (logged once)"
            ),
        }
    }
    first
}

impl<W> WriteType<W> for ControlBatchRecord
where
    W: Write,
{
    fn write(&self, writer: &mut W) -> Result<(), WriteError> {
        // version
        Int16(0).write(writer)?;

        // type
        let t = match self {
            Self::Abort => 0,
            Self::Commit => 1,
            Self::Unknown(t) => *t,
            Self::Empty => {
                return Err(WriteError::Malformed(
                    "an empty control batch holds no control record".into(),
                ));
            }
        };
        Int16(t).write(writer)?;

        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum ControlBatchOrRecords {
    ControlBatch(ControlBatchRecord),

    // tell proptest to only generate small vectors, otherwise tests take forever
    #[cfg_attr(
        test,
        proptest(
            strategy = "prop::collection::vec(any::<Record>(), 0..2).prop_map(ControlBatchOrRecords::Records)"
        )
    )]
    Records(Vec<Record>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum RecordBatchCompression {
    NoCompression,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

/// Record batch timestamp type.
///
/// # References
/// - <https://kafka.apache.org/documentation/#messageset> (this is the old message format, but the flag is the same)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum RecordBatchTimestampType {
    CreateTime,
    LogAppendTime,
}

/// Record Batch
///
/// # References
/// - <https://kafka.apache.org/documentation/#recordbatch>
#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct RecordBatch {
    pub base_offset: i64,
    pub partition_leader_epoch: i32,
    pub last_offset_delta: i32,
    pub first_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub records: ControlBatchOrRecords,
    pub compression: RecordBatchCompression,
    pub is_transactional: bool,
    pub timestamp_type: RecordBatchTimestampType,
}

impl<R> ReadType<R> for RecordBatch
where
    R: Read,
{
    fn read(reader: &mut R) -> Result<Self, ReadError> {
        Self::read_within(reader, &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES))
    }
}

impl RecordBatch {
    /// Vejas patch (ADR-0044): reads a batch whose records may take what is
    /// left of `budget`, and no more. When they would take more, the error is
    /// [`ReadError::Malformed`] holding a [`DecodeLimitExceeded`].
    pub fn read_within<R>(reader: &mut R, budget: &DecodeBudget) -> Result<Self, ReadError>
    where
        R: Read,
    {
        let head = Self::read_head(reader)?;

        // data
        let mut data = VecBuilder::new(head.len);
        data = data.read_exact(reader)?;
        let data: Vec<u8> = data.into();
        Self::read_sealed(head, &data, budget)
    }

    /// Vejas patch (ADR-0044): reads the one batch `batch` holds whole, where
    /// it lies. [`read_within`](Self::read_within) copies a batch to check
    /// its CRC before it reads the records from the copy.
    fn read_whole(batch: &[u8], budget: &DecodeBudget) -> Result<Self, ReadError> {
        let mut reader = Cursor::new(batch);
        let head = Self::read_head(&mut reader)?;
        let data = &batch[reader.position() as usize..];
        if data.len() != head.len {
            return Err(ReadError::Malformed(
                format!(
                    "Record batch of {} bytes after its CRC holds {}",
                    head.len,
                    data.len()
                )
                .into(),
            ));
        }
        Self::read_sealed(head, data, budget)
    }

    /// The fields of a batch up to its CRC, and the length of what follows.
    fn read_head<R>(reader: &mut R) -> Result<BatchHead, ReadError>
    where
        R: Read,
    {
        // baseOffset
        let base_offset = Int64::read(reader)?.0;

        // batchLength
        //
        // Contains all fields AFTER the length field (so excluding `baseOffset` and `batchLength`). To determine the
        // size of the CRC-checked part we must substract all sized from this field to and including the CRC field.
        let len = Int32::read(reader)?;
        let len = usize::try_from(len.0).map_err(|e| ReadError::Malformed(Box::new(e)))?;
        let len = len
            .checked_sub(
                4 // partitionLeaderEpoch
            + 1 // magic
            + 4, // crc
            )
            .ok_or_else(|| {
                ReadError::Malformed(format!("Record batch len too small: {}", len).into())
            })?;

        // partitionLeaderEpoch
        let partition_leader_epoch = Int32::read(reader)?.0;

        // magic
        let magic = Int8::read(reader)?.0;
        if magic != 2 {
            return Err(ReadError::Malformed(
                format!("Invalid magic number in record batch: {}", magic).into(),
            ));
        }

        // crc
        let crc = Int32::read(reader)?.0;
        let crc = u32::from_be_bytes(crc.to_be_bytes());

        Ok(BatchHead {
            base_offset,
            partition_leader_epoch,
            crc,
            len,
        })
    }

    /// Checks the CRC of what follows a batch's head, and reads it.
    fn read_sealed(head: BatchHead, data: &[u8], budget: &DecodeBudget) -> Result<Self, ReadError> {
        let BatchHead {
            base_offset,
            partition_leader_epoch,
            crc,
            ..
        } = head;
        let actual_crc = crc32c::crc32c(data);
        if crc != actual_crc {
            return Err(ReadError::Malformed(
                format!("CRC error, got 0x{:x}, expected 0x{:x}", actual_crc, crc).into(),
            ));
        }

        // ==========================================================================================
        // ======================================== CRC data ========================================
        let mut data = Cursor::new(data);
        let body = RecordBatchBody::read_within(&mut data, budget)?;

        // check if there is any trailing data because this is likely a bug
        let bytes_read = data.position();
        let bytes_total = u64::try_from(data.into_inner().len()).map_err(ReadError::Overflow)?;
        let bytes_left = bytes_total - bytes_read;
        if bytes_left != 0 {
            return Err(ReadError::Malformed(
                format!("Found {} trailing bytes after RecordBatch", bytes_left).into(),
            ));
        }

        // ==========================================================================================
        // ==========================================================================================

        Ok(Self {
            base_offset,
            partition_leader_epoch,
            last_offset_delta: body.last_offset_delta,
            first_timestamp: body.first_timestamp,
            max_timestamp: body.max_timestamp,
            producer_id: body.producer_id,
            producer_epoch: body.producer_epoch,
            base_sequence: body.base_sequence,
            compression: body.compression,
            timestamp_type: body.timestamp_type,
            is_transactional: body.is_transactional,
            records: body.records,
        })
    }
}

/// Vejas patch (ADR-0044): the fields of a batch up to its CRC, and the length
/// of what follows.
struct BatchHead {
    base_offset: i64,
    partition_leader_epoch: i32,
    crc: u32,
    len: usize,
}

impl<W> WriteType<W> for RecordBatch
where
    W: Write,
{
    fn write(&self, writer: &mut W) -> Result<(), WriteError> {
        // ==========================================================================================
        // ======================================== CRC data ========================================
        // collect everything that should be part of the CRC calculation
        let mut data = vec![];
        let body_ref = RecordBatchBodyRef {
            last_offset_delta: self.last_offset_delta,
            first_timestamp: self.first_timestamp,
            max_timestamp: self.max_timestamp,
            producer_id: self.producer_id,
            producer_epoch: self.producer_epoch,
            base_sequence: self.base_sequence,
            records: &self.records,
            compression: self.compression,
            is_transactional: self.is_transactional,
            timestamp_type: self.timestamp_type,
        };
        body_ref.write(&mut data)?;

        // ==========================================================================================
        // ==========================================================================================

        // baseOffset
        Int64(self.base_offset).write(writer)?;

        // batchLength
        //
        // Contains all fields AFTER the length field (so excluding `baseOffset` and `batchLength`, but including
        // `partitionLeaderEpoch`, `magic`, and `crc).
        //
        // See
        // https://github.com/kafka-rust/kafka-rust/blob/657202832806cda77d0a1801d618dc6c382b4d79/src/protocol/produce.rs#L224-L226
        let l = i32::try_from(
            data.len()
            + 4 // partitionLeaderEpoch
            + 1 // magic
            + 4, // crc
        )
        .map_err(|e| WriteError::Malformed(Box::new(e)))?;
        Int32(l).write(writer)?;

        // partitionLeaderEpoch
        Int32(self.partition_leader_epoch).write(writer)?;

        // magic
        Int8(2).write(writer)?;

        // crc
        // See
        // https://github.com/kafka-rust/kafka-rust/blob/a551b6231a7adc9b715552b635a69ac2856ec8a1/src/protocol/mod.rs#L161-L163
        // WARNING: the range in the code linked above is correct but the polynomial is wrong!
        let crc = crc32c::crc32c(&data);
        let crc = i32::from_be_bytes(crc.to_be_bytes());
        Int32(crc).write(writer)?;

        // the actual CRC-checked data
        writer.write_all(&data)?;

        Ok(())
    }
}

/// Inner part of a [`RecordBatch`] that is protected by a header containing its length and a CRC checksum.
#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct RecordBatchBody {
    pub last_offset_delta: i32,
    pub first_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub records: ControlBatchOrRecords,
    pub compression: RecordBatchCompression,
    pub is_transactional: bool,
    pub timestamp_type: RecordBatchTimestampType,
}

impl RecordBatchBody {
    /// Vejas patch (ADR-0044): `reader` charges `budget` the bytes the records
    /// are read from, and this charges it the memory each record takes before
    /// the list is allocated.
    fn read_records<R>(
        reader: &mut R,
        is_control: bool,
        n_records: usize,
        budget: &DecodeBudget,
    ) -> Result<ControlBatchOrRecords, ReadError>
    where
        R: Read,
    {
        if is_control {
            // Vejas patch (ADR-0044): the log cleaner keeps the last batch of a
            // producer the broker still tracks, for its epoch and sequence.
            // When that batch is a marker whose record the cleaner drops, it
            // keeps the batch with no record in it (`RETAIN_EMPTY`). The Java
            // consumer reads such a batch as no ABORT and skips it. Upstream
            // refused it, and the fetch stopped there.
            if n_records == 0 {
                return Ok(ControlBatchOrRecords::ControlBatch(
                    ControlBatchRecord::Empty,
                ));
            }
            if n_records != 1 {
                return Err(ReadError::Malformed(
                    format!("Expected 1 control record but got {}", n_records).into(),
                ));
            }

            // Vejas patch (ADR-0044): a control batch holds one record, and
            // its key is the control record: a version and a type. Upstream
            // read them where the record starts, from its length and
            // attributes, so no marker a broker wrote ever read, and a fetch
            // that met one failed whole.
            let record = Record::read_within(reader, budget)?;
            let key = record.key.ok_or_else(|| {
                ReadError::Malformed("Control record without a key".to_string().into())
            })?;
            let record = ControlBatchRecord::read(&mut Cursor::new(key))?;
            Ok(ControlBatchOrRecords::ControlBatch(record))
        } else {
            budget
                .charge(n_records.saturating_mul(std::mem::size_of::<Record>()))
                .map_err(|e| ReadError::Malformed(Box::new(e)))?;
            // Vejas patch (ADR-0044): charged, the list is allocated whole:
            // in blocks, it was copied into one vector once read
            let mut records = Vec::new();
            records
                .try_reserve_exact(n_records)
                .map_err(|e| ReadError::Malformed(Box::new(e)))?;
            for _ in 0..n_records {
                records.push(Record::read_within(reader, budget)?);
            }
            Ok(ControlBatchOrRecords::Records(records))
        }
    }
}

impl<R> ReadType<R> for RecordBatchBody
where
    R: Read,
{
    fn read(reader: &mut R) -> Result<Self, ReadError> {
        Self::read_within(reader, &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES))
    }
}

impl RecordBatchBody {
    /// Vejas patch (ADR-0044): reads the body of a batch whose records may
    /// take what is left of `budget`. Each codec's decoder hands the records
    /// out through a reader that charges the budget, and any error once the
    /// budget is spent is the limit's.
    fn read_within<R>(reader: &mut R, budget: &DecodeBudget) -> Result<Self, ReadError>
    where
        R: Read,
    {
        let body = Self::read_body(reader, budget);
        match body {
            Err(_) if budget.exceeded() => {
                Err(ReadError::Malformed(Box::new(DecodeLimitExceeded {
                    limit: budget.limit(),
                })))
            }
            body => body,
        }
    }

    fn read_body<R>(reader: &mut R, budget: &DecodeBudget) -> Result<Self, ReadError>
    where
        R: Read,
    {
        // attributes
        let attributes = Int16::read(reader)?.0;
        let compression = match attributes & 0x7 {
            0 => RecordBatchCompression::NoCompression,
            1 => RecordBatchCompression::Gzip,
            2 => RecordBatchCompression::Snappy,
            3 => RecordBatchCompression::Lz4,
            4 => RecordBatchCompression::Zstd,
            other => {
                return Err(ReadError::Malformed(
                    format!("Invalid compression type: {}", other).into(),
                ));
            }
        };
        let timestamp_type = if ((attributes >> 3) & 0x1) == 0 {
            RecordBatchTimestampType::CreateTime
        } else {
            RecordBatchTimestampType::LogAppendTime
        };
        let is_transactional = ((attributes >> 4) & 0x1) == 1;
        let is_control = ((attributes >> 5) & 0x1) == 1;

        // lastOffsetDelta
        let last_offset_delta = Int32::read(reader)?.0;

        // firstTimestamp
        let first_timestamp = Int64::read(reader)?.0;

        // maxTimestamp
        let max_timestamp = Int64::read(reader)?.0;

        // producerId
        let producer_id = Int64::read(reader)?.0;

        // producerEpoch
        let producer_epoch = Int16::read(reader)?.0;

        // baseSequence
        let base_sequence = Int32::read(reader)?.0;

        // records
        let n_records = match Int32::read(reader)?.0 {
            -1 => 0,
            n => usize::try_from(n)?,
        };
        let records = match compression {
            RecordBatchCompression::NoCompression => {
                let mut reader = Charged::new(reader, budget);
                Self::read_records(&mut reader, is_control, n_records, budget)?
            }
            #[cfg(feature = "compression-gzip")]
            RecordBatchCompression::Gzip => {
                use flate2::read::GzDecoder;

                let mut decoder = Charged::new(GzDecoder::new(reader), budget);
                let records = Self::read_records(&mut decoder, is_control, n_records, budget)?;

                ensure_eof(&mut decoder, "Data left in gzip block")?;

                records
            }
            #[cfg(feature = "compression-lz4")]
            RecordBatchCompression::Lz4 => {
                // Vejas patch (ADR-0044): the LZ4 frame decoder of lz4_flex, in
                // pure Rust, in place of liblz4's. lz4_flex checks the header
                // checksum, the block checksums when the frame declares them,
                // and at the EndMark the content size and the content checksum
                // when the frame declares them. It reads an end of input where
                // a block header should be as the end of the frame, so
                // `WatchEof` tells a frame cut before its EndMark, which
                // liblz4's `finish` refused, from a whole one.
                let mut input = WatchEof::new(reader);
                let records = {
                    let decoder = lz4_flex::frame::FrameDecoder::new(&mut input);
                    let mut decoder = Charged::new(decoder, budget);
                    let records = Self::read_records(&mut decoder, is_control, n_records, budget)?;

                    // read on to the EndMark: no data may be left in the frame,
                    // and the frame may not stop short of it
                    ensure_frame_end(&mut decoder, "LZ4")?;
                    records
                };
                if input.ran_dry {
                    return Err(ReadError::Malformed(
                        "LZ4 frame cut short: no EndMark".into(),
                    ));
                }

                records
            }
            #[cfg(feature = "compression-snappy")]
            RecordBatchCompression::Snappy => {
                use crate::protocol::vec_builder::DEFAULT_BLOCK_SIZE;

                // Construct the input for the raw decoder.
                let mut input = vec![];
                reader.read_to_end(&mut input)?;

                // Vejas patch (ADR-0044): snappy decodes a whole block at
                // once, into a buffer of the length the block declares. A
                // block that declares more than what is left of the budget is
                // refused before that buffer is allocated.
                let within = |block: &[u8], held: usize| -> Result<usize, ReadError> {
                    let len = snap::raw::decompress_len(block)
                        .map_err(|e| ReadError::Malformed(Box::new(e)))?;
                    budget
                        .check(held.saturating_add(len))
                        .map_err(|e| ReadError::Malformed(Box::new(e)))?;
                    Ok(len)
                };

                const JAVA_MAGIC: &[u8] = &[0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0];

                // There are "normal" compression libs, and there is Java
                // See https://github.com/edenhill/librdkafka/blob/2b76b65212e5efda213961d5f84e565038036270/src/rdkafka_msgset_reader.c#L307-L318
                let output = if input.starts_with(JAVA_MAGIC) {
                    let cursor_content = &input[JAVA_MAGIC.len()..];
                    let mut cursor = Cursor::new(cursor_content);

                    let mut buf_version = [0u8; 4];
                    cursor.read_exact(&mut buf_version)?;
                    if buf_version != [0, 0, 0, 1] {
                        return Err(ReadError::Malformed(
                            format!("Detected Java-specific Snappy compression, but got unknown version: {buf_version:?}").into(),
                        ));
                    }

                    let mut buf_compatible = [0u8; 4];
                    cursor.read_exact(&mut buf_compatible)?;
                    if buf_compatible != [0, 0, 0, 1] {
                        return Err(ReadError::Malformed(
                            format!("Detected Java-specific Snappy compression, but got unknown compat flags: {buf_compatible:?}").into(),
                        ));
                    }

                    // Vejas patch (ADR-0044): the chunks are walked twice, to
                    // sum the lengths they declare within the budget, then to
                    // decode each in its place in one buffer of that sum.
                    // Upstream appended each decoded chunk to a buffer that
                    // doubled as it grew: a chunk of 59 MiB, then one of 1
                    // MiB, left 118 MiB allocated for 60.
                    let chunks = &cursor_content[cursor.position() as usize..];
                    let mut total = 0usize;
                    for chunk in java_snappy_chunks(chunks) {
                        total = total.saturating_add(within(chunk?, total)?);
                    }
                    let mut output = vec![];
                    output
                        .try_reserve_exact(total)
                        .map_err(|e| ReadError::Malformed(Box::new(e)))?;
                    output.resize(total, 0);
                    let mut decoder = snap::raw::Decoder::new();
                    let mut at = 0;
                    for chunk in java_snappy_chunks(chunks) {
                        let chunk = chunk?;
                        let len = snap::raw::decompress_len(chunk)
                            .map_err(|e| ReadError::Malformed(Box::new(e)))?;
                        // snap checks the chunk decodes to the length it declares
                        decoder
                            .decompress(chunk, &mut output[at..at + len])
                            .map_err(|e| ReadError::Malformed(Box::new(e)))?;
                        at += len;
                    }

                    output
                } else {
                    within(&input, 0)?;
                    carefully_decompress_snappy(&input, DEFAULT_BLOCK_SIZE)?
                };

                // Read uncompressed records.
                let mut decoder = Charged::new(Cursor::new(output), budget);
                let records = Self::read_records(&mut decoder, is_control, n_records, budget)?;

                // Check that there's no data left within the uncompressed block.
                ensure_eof(&mut decoder, "Data left in Snappy block")?;

                records
            }
            #[cfg(feature = "compression-zstd")]
            RecordBatchCompression::Zstd => {
                // Vejas patch (ADR-0044): the zstd decoder of ruzstd, in pure
                // Rust, in place of libzstd's. ruzstd refuses a frame cut
                // short. It reads the XXH64 content checksum a frame may carry
                // but does not compare it, and it does not compare the content
                // size a frame header may declare with what the frame holds.
                // Both comparisons are below, as libzstd made them.
                //
                // A frame that declares more content than what is left of the
                // budget is refused before it is decoded, and the window of
                // one that declares a larger window than that is cut down to
                // it (`FrameStart`). One that declares a window past 128 MiB
                // is refused at every limit.
                let check = |declared: Option<u64>| match declared {
                    Some(size) => budget
                        .check(usize::try_from(size).unwrap_or(usize::MAX))
                        .map_err(|e| ReadError::Malformed(Box::new(e))),
                    None => Ok(()),
                };
                let too_large = |declared: u64| {
                    ReadError::Malformed(
                        format!(
                            "zstd frame declares a window of {declared} bytes, past the \
                             {ZSTD_MAX_WINDOW} bytes libzstd decodes at its defaults"
                        )
                        .into(),
                    )
                };
                let mut start = FrameStart::new(reader, budget.left());
                let decoder = match ruzstd::decoding::StreamingDecoder::new(&mut start) {
                    Ok(decoder) => decoder,
                    Err(e) => {
                        if let Some(declared) = start.too_large {
                            return Err(too_large(declared));
                        }
                        // ruzstd refuses a single-segment frame of more than
                        // 128 MiB: that is past the budget first
                        check(start.content_size())?;
                        return Err(ReadError::Malformed(Box::new(e)));
                    }
                };
                // ruzstd 0.9.1 refuses such a window itself, past its
                // `DEFAULT_MAX_WINDOW_SIZE` of 128 MiB, so a frame that
                // declares one does not get here: this holds should that rise
                if let Some(declared) = decoder.get_ref().too_large {
                    return Err(too_large(declared));
                }
                let declared = decoder.get_ref().content_size();
                check(declared)?;
                let cut = decoder.get_ref().cut;
                let mut decoder = Charged::new(decoder, budget);
                let read = Self::read_records(&mut decoder, is_control, n_records, budget)
                    .and_then(|records| ensure_frame_end(&mut decoder, "zstd").map(|()| records));
                if let (Err(_), Some(size)) = (&read, decoder.inner.get_ref().literals_past) {
                    return Err(ReadError::Malformed(
                        format!(
                            "zstd block's literals take {size} bytes, past the {ZSTD_MAX_BLOCK} \
                             a block may hold"
                        )
                        .into(),
                    ));
                }
                let records = match read {
                    // with its window cut to what was left of the budget, the
                    // frame needed more than that
                    Err(e)
                        if decoder.failed
                            && cut.is_some_and(|cut| {
                                let collectable = decoder.inner.decoder.can_collect();
                                short_window(&e, cut, decoder.handed_out, collectable)
                            }) =>
                    {
                        return Err(ReadError::Malformed(Box::new(budget.spent())));
                    }
                    read => read?,
                };
                if let Some(size) = declared {
                    if decoder.handed_out != size {
                        return Err(ReadError::Malformed(
                            format!(
                                "zstd frame declares {size} bytes of content but holds {}",
                                decoder.handed_out
                            )
                            .into(),
                        ));
                    }
                }
                // read to its end, the frame's every byte went through the hash
                let frame = decoder.inner.into_frame_decoder();
                if let Some(declared) = frame.get_checksum_from_data() {
                    if frame.get_calculated_checksum() != Some(declared) {
                        return Err(ReadError::Malformed(
                            "zstd frame's content checksum does not match its data".into(),
                        ));
                    }
                }

                records
            }
            #[allow(unreachable_patterns)]
            _ => {
                return Err(ReadError::Malformed(
                    format!("Unimplemented compression: {:?}", compression).into(),
                ));
            }
        };

        Ok(Self {
            last_offset_delta,
            first_timestamp,
            max_timestamp,
            producer_id,
            producer_epoch,
            base_sequence,
            compression,
            timestamp_type,
            is_transactional,
            records,
        })
    }
}

impl<W> WriteType<W> for RecordBatchBody
where
    W: Write,
{
    fn write(&self, writer: &mut W) -> Result<(), WriteError> {
        let body_ref = RecordBatchBodyRef {
            last_offset_delta: self.last_offset_delta,
            first_timestamp: self.first_timestamp,
            max_timestamp: self.max_timestamp,
            producer_id: self.producer_id,
            producer_epoch: self.producer_epoch,
            base_sequence: self.base_sequence,
            records: &self.records,
            compression: self.compression,
            is_transactional: self.is_transactional,
            timestamp_type: self.timestamp_type,
        };
        body_ref.write(writer)
    }
}

/// Same as [`RecordBatchBody`] but contains referenced data.
///
/// This only supports writing.
#[derive(Debug)]
struct RecordBatchBodyRef<'a> {
    pub last_offset_delta: i32,
    pub first_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub records: &'a ControlBatchOrRecords,
    pub compression: RecordBatchCompression,
    pub is_transactional: bool,
    pub timestamp_type: RecordBatchTimestampType,
}

impl RecordBatchBodyRef<'_> {
    fn write_records<W>(writer: &mut W, records: &ControlBatchOrRecords) -> Result<(), WriteError>
    where
        W: Write,
    {
        match records {
            // Vejas patch (ADR-0044): written as the log cleaner leaves it
            ControlBatchOrRecords::ControlBatch(ControlBatchRecord::Empty) => Ok(()),
            ControlBatchOrRecords::ControlBatch(control_batch) => {
                // Vejas patch (ADR-0044): a control batch holds one record. Its
                // key is the control record; its value, a version and the
                // coordinator's epoch, is written as a broker writes it, with
                // epoch 0.
                let mut key = vec![];
                control_batch.write(&mut key)?;
                Record {
                    timestamp_delta: 0,
                    offset_delta: 0,
                    key: Some(key),
                    value: Some(vec![0; 6]),
                    headers: vec![],
                }
                .write(writer)
            }
            ControlBatchOrRecords::Records(records) => {
                for record in records {
                    record.write(writer)?;
                }
                Ok(())
            }
        }
    }
}

impl<W> WriteType<W> for RecordBatchBodyRef<'_>
where
    W: Write,
{
    fn write(&self, writer: &mut W) -> Result<(), WriteError> {
        // attributes
        let mut attributes: i16 = match self.compression {
            RecordBatchCompression::NoCompression => 0,
            RecordBatchCompression::Gzip => 1,
            RecordBatchCompression::Snappy => 2,
            RecordBatchCompression::Lz4 => 3,
            RecordBatchCompression::Zstd => 4,
        };
        match self.timestamp_type {
            RecordBatchTimestampType::CreateTime => (),
            RecordBatchTimestampType::LogAppendTime => {
                attributes |= 1 << 3;
            }
        }
        if self.is_transactional {
            attributes |= 1 << 4;
        }
        if matches!(self.records, ControlBatchOrRecords::ControlBatch(_)) {
            attributes |= 1 << 5;
        }
        Int16(attributes).write(writer)?;

        // lastOffsetDelta
        Int32(self.last_offset_delta).write(writer)?;

        // firstTimestamp
        Int64(self.first_timestamp).write(writer)?;

        // maxTimestamp
        Int64(self.max_timestamp).write(writer)?;

        // producerId
        Int64(self.producer_id).write(writer)?;

        // producerEpoch
        Int16(self.producer_epoch).write(writer)?;

        // baseSequence
        Int32(self.base_sequence).write(writer)?;

        // records
        let n_records = match &self.records {
            ControlBatchOrRecords::ControlBatch(ControlBatchRecord::Empty) => 0,
            ControlBatchOrRecords::ControlBatch(_) => 1,
            ControlBatchOrRecords::Records(records) => records.len(),
        };
        Int32(i32::try_from(n_records)?).write(writer)?;
        match self.compression {
            RecordBatchCompression::NoCompression => {
                Self::write_records(writer, self.records)?;
            }
            #[cfg(feature = "compression-gzip")]
            RecordBatchCompression::Gzip => {
                use flate2::{Compression, write::GzEncoder};

                let mut encoder = GzEncoder::new(writer, Compression::default());
                Self::write_records(&mut encoder, self.records)?;
                encoder.finish()?;
            }
            #[cfg(feature = "compression-lz4")]
            RecordBatchCompression::Lz4 => {
                // Vejas patch (ADR-0044): the LZ4 frame encoder of lz4_flex, in
                // pure Rust, in place of liblz4's
                let info = lz4_flex::frame::FrameInfo::new().block_mode(
                    // the only one supported by Kafka
                    lz4_flex::frame::BlockMode::Independent,
                );
                let mut encoder = lz4_flex::frame::FrameEncoder::with_frame_info(info, writer);
                Self::write_records(&mut encoder, self.records)?;
                encoder
                    .finish()
                    .map_err(|e| WriteError::Malformed(Box::new(e)))?;
            }
            #[cfg(feature = "compression-snappy")]
            RecordBatchCompression::Snappy => {
                use snap::raw::{Encoder, max_compress_len};

                let mut input = vec![];
                Self::write_records(&mut input, self.records)?;

                let mut encoder = Encoder::new();
                let mut output = vec![0; max_compress_len(input.len())];
                let len = encoder
                    .compress(&input, &mut output)
                    .map_err(|e| WriteError::Malformed(Box::new(e)))?;

                writer.write_all(&output[..len])?;
            }
            #[cfg(feature = "compression-zstd")]
            RecordBatchCompression::Zstd => {
                // Vejas patch (ADR-0044): the zstd encoder of ruzstd, in pure
                // Rust, in place of libzstd's. Its fastest level, about zstd's
                // level 1, is the only one it has that is quick enough to
                // produce with; it compresses the whole batch at once.
                let mut input = vec![];
                Self::write_records(&mut input, self.records)?;
                let output = ruzstd::encoding::compress_to_vec(
                    &input[..],
                    ruzstd::encoding::CompressionLevel::Fastest,
                );
                writer.write_all(&output)?;
            }
            #[allow(unreachable_patterns)]
            _ => {
                return Err(WriteError::Malformed(
                    format!("Unimplemented compression: {:?}", self.compression).into(),
                ));
            }
        }

        Ok(())
    }
}

/// Vejas patch (ADR-0044): the batches of a fetched record set, read in order.
/// A whole batch that cannot be read is set aside at its place, and the
/// reading goes on past it, by its length field.
#[derive(Debug)]
pub struct RecordSet {
    pub batches: Vec<RecordBatch>,
    /// The whole batches that cannot be read, in order, each at its place
    /// among `batches`.
    pub refused: Vec<Refused>,
    /// The batch the reading stopped at, its records past what the budget
    /// had left after the batches before it. Its CRC holds. The next fetch
    /// starts at it, and reads it with the whole budget.
    pub stopped: Option<UnreadBatch>,
}

/// Vejas patch (ADR-0044): a whole batch of a record set that cannot be read,
/// where it lies, and what follows it.
#[derive(Debug)]
pub struct Refused {
    /// How many of the set's `batches` come before it.
    pub at: usize,
    pub batch: UnreadBatch,
    pub after: After,
}

/// Vejas patch (ADR-0044): what follows a batch that cannot be read, in the
/// record set, past the batches next to it that cannot be read either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum After {
    /// A batch whose CRC holds, and whose offsets the log has, starts at
    /// this offset: read whole, or left for the next fetch by the budget.
    /// Its CRC checks the length fields that led to it.
    Batch(i64),
    /// No such batch: the record set ends first, or inside the next batch,
    /// or at a length field that frames no batch.
    Nothing,
}

/// Vejas patch (ADR-0044): at most this many batches that cannot be read are
/// set aside in one record set; the reading stops at the next one, which the
/// next fetch meets first.
pub const MAX_REFUSED: usize = 64;

/// Vejas patch (ADR-0044): a whole batch that could not be read, and why.
#[derive(Debug)]
pub struct UnreadBatch {
    /// Its first offset, from its header.
    pub base_offset: i64,
    /// Its last offset, from its header, when its CRC, which covers it, holds.
    pub last_offset: Option<i64>,
    /// Its last offset as its header gives it, when its CRC fails: not
    /// checked, a hint, and only when above its first offset.
    pub unverified_last_offset: Option<i64>,
    /// Its size in the record set, in bytes, as its length field gives it;
    /// for a first batch the record set ends inside of ([`LengthPastEnd`]),
    /// the bytes the record set has of it.
    pub size: usize,
    /// Whether its CRC holds: it covers every byte after it, its last offset
    /// among them, and not its first offset nor its length.
    pub crc_holds: bool,
    pub error: ReadError,
}

impl UnreadBatch {
    fn new(batch: &[u8], error: ReadError) -> Self {
        let int = |at: usize, n: usize| {
            batch[at..at + n]
                .iter()
                .fold(0i64, |v, b| (v << 8) | i64::from(*b))
        };
        // baseOffset (8), batchLength (4), partitionLeaderEpoch (4),
        // magic (1), CRC (4) of every byte after it, attributes (2),
        // lastOffsetDelta (4)
        let base_offset = int(0, 8);
        let v2 = batch.len() >= 27 && batch[16] == 2;
        let sealed = v2 && crc32c::crc32c(&batch[21..]) == int(17, 4) as u32;
        let last_offset = sealed
            .then(|| int(23, 4) as i32)
            .filter(|delta| *delta >= 0)
            .and_then(|delta| base_offset.checked_add(i64::from(delta)));
        let unverified_last_offset = (v2 && !sealed)
            .then(|| int(23, 4) as i32)
            .filter(|delta| *delta > 0)
            .and_then(|delta| base_offset.checked_add(i64::from(delta)));
        Self {
            base_offset,
            last_offset,
            unverified_last_offset,
            size: batch.len(),
            crc_holds: sealed,
            error: unheld(error),
        }
    }
}

/// Vejas patch (ADR-0044): what a batch set aside keeps of the error that
/// refused it, with none of its records' bytes. A header key that is not
/// UTF-8 fails with the key inside its error (`FromUtf8Error`), as many bytes
/// as the budget had left, and the budget takes the batch's bytes back when
/// it is set aside: kept, the errors of the batches set aside held a budget
/// each. The error is kept as its text, cut at [`ERROR_TEXT_KEPT`] bytes, but
/// for the two kinds a reader tells apart, which hold numbers only.
fn unheld(error: ReadError) -> ReadError {
    let cut = |mut text: String| {
        if text.len() > ERROR_TEXT_KEPT {
            let mut at = ERROR_TEXT_KEPT;
            while !text.is_char_boundary(at) {
                at -= 1;
            }
            text.truncate(at);
            text.push_str("\u{2026}");
        }
        text
    };
    match error {
        ReadError::Malformed(inner)
            if inner.is::<OffsetsOutsideLog>()
                || inner.is::<DecodeLimitExceeded>()
                || inner.is::<LengthPastEnd>() =>
        {
            ReadError::Malformed(inner)
        }
        ReadError::Malformed(inner) => ReadError::Malformed(cut(inner.to_string()).into()),
        ReadError::IO(e) => ReadError::IO(std::io::Error::new(e.kind(), cut(e.to_string()))),
        other => other,
    }
}

/// How much of an error's text a batch set aside keeps.
pub const ERROR_TEXT_KEPT: usize = 1024;

/// Vejas patch (ADR-0044): splits the record set of a fetch response into its
/// batches, by their length fields, and reads each with what is left of
/// `budget`. A whole batch that cannot be read, or whose records alone go
/// past the whole budget, is set aside, and the reading goes on past it: its
/// length field frames it, and a batch after it whose CRC holds checks that
/// framing. The reading stops at a batch whose records would go past what the
/// budget has left after the batches before it, at a length that frames no
/// batch, and at the [`MAX_REFUSED`]th batch set aside. Upstream stopped at
/// the first batch it could not read, and a consumer that fetched again from
/// there met it first again, the readable batches after it never handed out.
///
/// With the `high_watermark` of a fetch, a batch whose CRC holds and whose
/// offsets a log cannot have is set aside as well ([`OffsetsOutsideLog`]):
/// below 0, at or past the high watermark, or not past the batch before it.
/// Its first offset is outside its CRC, and its records would be handed out
/// under offsets the log does not have. `None` checks no offset: a record
/// set that no fetch got.
///
/// A batch the record set ends inside of is one the broker cut at the fetch's
/// size limit, and is left out: the next fetch starts at it. Since fetch v3
/// the broker sends the first batch whole whatever the limit (KIP-74), so a
/// first batch the record set ends inside of has a length field that says
/// more than the batch holds. It is set aside with what the record set has
/// of it ([`LengthPastEnd`]), and the reading stops there; a record set that
/// ends inside the first batch's length field is an error. Upstream took any
/// end of input met while reading a batch for that cut, an end met inside a
/// whole batch whose records are malformed too, and then handed out the
/// batches before it with no error: a consumer fetched that batch again, and
/// again, and never got past it.
pub fn read_record_set(
    bytes: &[u8],
    budget: &DecodeBudget,
    high_watermark: Option<i64>,
) -> Result<RecordSet, ReadError> {
    // Vejas patch (ADR-0044): the batches' list is allocated once, at the
    // count their length fields give, where it doubled as it grew. The
    // budget does not charge a batch's own struct: a fetch's size bounds them.
    let mut batches = Vec::with_capacity(batch_count(bytes));
    let mut refused: Vec<Refused> = Vec::new();
    // the batches set aside since the last one whose CRC held: what follows
    // them is not known yet
    let mut open = 0;
    // the last offset of the last batch whose CRC held, and whose offsets a
    // log can have
    let mut previous = None;
    let mut rest = bytes;
    let mut stopped = None;
    while !rest.is_empty() {
        let size = match rest.get(8..12) {
            // baseOffset and batchLength, then batchLength bytes; a negative
            // length is the batch reader's to refuse
            Some(len) => {
                let len = i32::from_be_bytes(len.try_into().expect("4 bytes"));
                usize::try_from(len).map_or(12, |len| len.saturating_add(12))
            }
            None => usize::MAX,
        };
        if size > rest.len() {
            if batches.is_empty() && refused.is_empty() {
                if rest.len() < 12 {
                    return Err(ReadError::Malformed(
                        format!(
                            "the record set ends inside its first batch: {} bytes of it",
                            rest.len()
                        )
                        .into(),
                    ));
                }
                // its length field is wrong: where the batch ends is not
                // known, and nothing after it is read
                let past = LengthPastEnd {
                    size,
                    received: rest.len(),
                };
                let mut unread = UnreadBatch::new(rest, ReadError::Malformed(Box::new(past)));
                unread.last_offset = unread.last_offset.filter(|last| {
                    in_log(unread.base_offset, *last, high_watermark, None).is_ok()
                });
                refused.push(Refused {
                    at: 0,
                    batch: unread,
                    after: After::Nothing,
                });
            }
            break;
        }
        let (batch, after) = rest.split_at(size);
        let used = budget.used();
        let read = RecordBatch::read_whole(batch, budget).and_then(|read| {
            let last = read
                .base_offset
                .saturating_add(i64::from(read.last_offset_delta));
            in_log(read.base_offset, last, high_watermark, previous)?;
            Ok(read)
        });
        let unread = match read {
            Ok(read) => {
                for set_aside in &mut refused[open..] {
                    set_aside.after = After::Batch(read.base_offset);
                }
                open = refused.len();
                previous = Some(
                    read.base_offset
                        .saturating_add(i64::from(read.last_offset_delta)),
                );
                batches.push(read);
                rest = after;
                continue;
            }
            Err(error) => {
                // what the batch's records took is freed with them
                budget.restore(used);
                UnreadBatch::new(batch, error)
            }
        };
        let past_budget = DecodeLimitExceeded::find(&unread.error).is_some();
        // a header that holds under its CRC: its offsets are checked as a
        // batch read whole would be
        let unread = match unread.last_offset {
            Some(last) if OffsetsOutsideLog::find(&unread.error).is_none() => {
                match in_log(unread.base_offset, last, high_watermark, previous) {
                    Ok(()) => {
                        previous = Some(last);
                        unread
                    }
                    Err(error) => UnreadBatch { error, ..unread },
                }
            }
            _ => unread,
        };
        let outside = OffsetsOutsideLog::find(&unread.error).is_some();
        if past_budget && !outside && used > 0 {
            // the budget's, not the batch's: the next fetch starts at it, and
            // reads it with the whole budget
            for set_aside in &mut refused[open..] {
                set_aside.after = After::Batch(unread.base_offset);
            }
            stopped = Some(unread);
            break;
        }
        if refused.len() == MAX_REFUSED {
            break;
        }
        refused.push(Refused {
            at: batches.len(),
            batch: UnreadBatch {
                // its header holds under its CRC, and still says nothing of
                // where it lies
                last_offset: if outside { None } else { unread.last_offset },
                ..unread
            },
            after: After::Nothing,
        });
        // a length shorter than any batch frames nothing after it
        if size < 12 + MIN_BATCH_AFTER_LENGTH {
            break;
        }
        rest = after;
    }
    Ok(RecordSet {
        batches,
        refused,
        stopped,
    })
}

/// Vejas patch (ADR-0044): refuses offsets a log cannot have: below 0, a
/// last one before the first, at or past its high watermark, or not past the
/// last offset of the batch before them.
fn in_log(
    first_offset: i64,
    last_offset: i64,
    high_watermark: Option<i64>,
    previous: Option<i64>,
) -> Result<(), ReadError> {
    let Some(high_watermark) = high_watermark else { return Ok(()) };
    let back = previous.filter(|previous| first_offset <= *previous);
    if first_offset < 0 || last_offset < first_offset || last_offset >= high_watermark || back.is_some()
    {
        return Err(ReadError::Malformed(Box::new(OffsetsOutsideLog {
            first_offset,
            last_offset,
            high_watermark,
            previous_last_offset: back,
        })));
    }
    Ok(())
}

/// Vejas patch (ADR-0044): the least a v2 batch takes after its length
/// field: its header, with no record. 61 bytes in all, as the log cleaner
/// leaves an emptied marker.
const MIN_BATCH_AFTER_LENGTH: usize = 49;

/// Vejas patch (ADR-0044): how many whole batches a record set holds, by
/// their length fields alone. A length shorter than any batch ends the count,
/// as it ends the reading: a response of short entries reserves no list for
/// them, where counting each of 12 bytes reserved 80 bytes for it.
fn batch_count(bytes: &[u8]) -> usize {
    let mut count = 0;
    let mut rest = bytes;
    while let Some(len) = rest.get(8..12) {
        let len = i32::from_be_bytes(len.try_into().expect("4 bytes"));
        let Some(size) = usize::try_from(len)
            .ok()
            .filter(|len| *len >= MIN_BATCH_AFTER_LENGTH)
            .and_then(|len| len.checked_add(12))
        else {
            break;
        };
        if size > rest.len() {
            break;
        }
        count += 1;
        rest = &rest[size..];
    }
    count
}

/// Vejas patch (ADR-0044): what the records of one fetch may take in memory
/// once decoded, unless the client is told otherwise.
pub const DEFAULT_MAX_DECODED_BYTES: usize = 64 * 1024 * 1024;

/// Vejas patch (ADR-0044): the memory the records read from one fetch may
/// take once decoded. Every byte a batch's records are read from is charged,
/// as its codec's decoder hands it out, and each record and each header is
/// charged the memory it takes before it is allocated: a record of an empty
/// key and value is 7 bytes on the wire and 88 in memory.
#[derive(Debug)]
pub struct DecodeBudget {
    limit: usize,
    used: Cell<usize>,
    exceeded: Cell<bool>,
}

impl DecodeBudget {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            used: Cell::new(0),
            exceeded: Cell::new(false),
        }
    }

    /// A budget that nothing goes past, for the readers of one record or one
    /// header alone, as upstream read them.
    fn unbounded() -> Self {
        Self::new(usize::MAX)
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Whether a charge went past the limit.
    pub fn exceeded(&self) -> bool {
        self.exceeded.get()
    }

    /// What the charges took.
    pub fn used(&self) -> usize {
        self.used.get()
    }

    /// Gives back what was charged since the budget had `used` taken: the
    /// records of a batch that could not be read are freed with it, and the
    /// batches after it are read within what is left.
    fn restore(&self, used: usize) {
        self.used.set(used);
        self.exceeded.set(false);
    }

    /// Takes `n` bytes, or fails when fewer are left.
    pub fn charge(&self, n: usize) -> Result<(), DecodeLimitExceeded> {
        self.check(n)?;
        self.used.set(self.used.get() + n);
        Ok(())
    }

    /// Fails as [`charge`](Self::charge) would, and takes nothing.
    fn check(&self, n: usize) -> Result<(), DecodeLimitExceeded> {
        match self.used.get().checked_add(n) {
            Some(used) if used <= self.limit => Ok(()),
            _ => Err(self.spent()),
        }
    }

    /// What is left.
    #[cfg(feature = "compression-zstd")]
    fn left(&self) -> usize {
        self.limit.saturating_sub(self.used.get())
    }

    /// Marks the budget as gone past, and gives the error that says so.
    fn spent(&self) -> DecodeLimitExceeded {
        self.exceeded.set(true);
        DecodeLimitExceeded { limit: self.limit }
    }
}

/// Vejas patch (ADR-0044): the error, inside [`ReadError::Malformed`], that
/// refuses a batch whose CRC holds and whose header gives offsets a log
/// cannot have: below 0, a last one before the first, at or past the
/// partition's high watermark, or not past the batch before it in the
/// record set. Its first offset is outside its CRC, so a CRC that holds says
/// nothing of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetsOutsideLog {
    pub first_offset: i64,
    pub last_offset: i64,
    pub high_watermark: i64,
    /// The last offset of the batch before it, when it does not start past
    /// it.
    pub previous_last_offset: Option<i64>,
}

impl std::fmt::Display for OffsetsOutsideLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { first_offset, last_offset, high_watermark, previous_last_offset } = self;
        match previous_last_offset {
            Some(previous) => write!(
                f,
                "its header gives offsets {first_offset} to {last_offset}, which do not come after the batch before it, whose last offset is {previous}: a log cannot have them"
            ),
            None => write!(
                f,
                "its header gives offsets {first_offset} to {last_offset}, which the log does not have: its high watermark is {high_watermark}"
            ),
        }
    }
}

impl std::error::Error for OffsetsOutsideLog {}

impl OffsetsOutsideLog {
    /// The offsets `error` reports, when it is this one.
    pub fn find(error: &ReadError) -> Option<Self> {
        match error {
            ReadError::Malformed(e) => e.downcast_ref::<Self>().copied(),
            _ => None,
        }
    }
}

/// Vejas patch (ADR-0044): the error, inside [`ReadError::Malformed`], that
/// refuses a batch whose records would take more than what is left of its
/// fetch's [`DecodeBudget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the records would take more than {limit} bytes once decoded")]
pub struct DecodeLimitExceeded {
    pub limit: usize,
}

impl DecodeLimitExceeded {
    /// The limit `error` reports, when it is this one.
    pub fn find(error: &ReadError) -> Option<Self> {
        match error {
            ReadError::Malformed(e) => e.downcast_ref::<Self>().copied(),
            _ => None,
        }
    }
}

/// Vejas patch (ADR-0044): the error, inside [`ReadError::Malformed`], that
/// refuses the first batch of a record set whose length field goes past the
/// record set's end. Since fetch v3 a broker sends the first batch whole
/// (KIP-74), so the field, outside the CRC, says more than the batch holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("its length field gives {size} bytes, and the response ends {received} bytes into it")]
pub struct LengthPastEnd {
    /// Its size by its length field, with the 12 bytes before it.
    pub size: usize,
    /// The bytes of it the record set has.
    pub received: usize,
}

impl LengthPastEnd {
    /// The sizes `error` reports, when it is this one.
    pub fn find(error: &ReadError) -> Option<Self> {
        match error {
            ReadError::Malformed(e) => e.downcast_ref::<Self>().copied(),
            _ => None,
        }
    }
}

/// Vejas patch (ADR-0044): hands out what a decoder decodes, and charges the
/// budget each byte it hands out.
struct Charged<'a, R> {
    inner: R,
    budget: &'a DecodeBudget,
    handed_out: u64,
    /// Whether the decoder failed.
    failed: bool,
}

impl<'a, R> Charged<'a, R> {
    fn new(inner: R, budget: &'a DecodeBudget) -> Self {
        Self {
            inner,
            budget,
            handed_out: 0,
            failed: false,
        }
    }
}

impl<R> Read for Charged<'_, R>
where
    R: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = match self.inner.read(buf) {
            Ok(n) => n,
            Err(e) => {
                self.failed = true;
                return Err(e);
            }
        };
        self.budget.charge(n).map_err(std::io::Error::other)?;
        self.handed_out += n as u64;
        Ok(n)
    }
}

/// Vejas patch (ADR-0044): reads a zstd frame's header as it passes through
/// to the decoder, and cuts the window it declares down to what was left of
/// the budget when the frame started.
///
/// ruzstd hands out nothing until it holds more than one window, or the frame
/// ends, and the budget is charged what it hands out: a frame that declares a
/// window of 128 MiB and holds more had ruzstd decode 128 MiB before the
/// budget saw a byte. A frame refers back only to what it decoded before, and
/// one that fits the budget decodes no more than what is left of it, so the
/// cut window still decodes every frame that fits. One that does not fit may
/// fail in the decoder, which is the budget's refusal when the error comes
/// from the cut ([`short_window`]). A single-segment frame has no window
/// descriptor: its window is its content size, which is checked against the
/// budget before anything is decoded.
///
/// A frame that declares a window past [`ZSTD_MAX_WINDOW`] is not cut: it is
/// refused at every limit, as libzstd refuses it at its defaults. Cut, it
/// would read under a limit of 128 MiB or less and be refused above.
///
/// Past the header, it walks the frame's blocks, and refuses a compressed
/// block whose literals take more than [`ZSTD_MAX_BLOCK`], as libzstd does.
/// ruzstd does not check them, and holds a block's whole output past its
/// window: 1 MiB of literals made it round its buffer up to the next power
/// of two, twice the window, which no frame needs.
#[cfg(feature = "compression-zstd")]
struct FrameStart<R> {
    inner: R,
    /// What was left of the budget when the frame started.
    left: u64,
    /// The frame header read so far, as the frame wrote it.
    head: [u8; ZSTD_MAX_HEADER],
    seen: usize,
    /// The window the frame declared and the one the decoder was given, when
    /// the window was cut.
    cut: Option<(u64, u64)>,
    /// The window the frame declared, when past [`ZSTD_MAX_WINDOW`].
    too_large: Option<u64>,
    /// Where the walk of the frame's blocks is, past its header.
    blocks: ZstdBlocks,
    /// What the literals of a compressed block declared, when past
    /// [`ZSTD_MAX_BLOCK`].
    literals_past: Option<u64>,
}

/// Vejas patch (ADR-0044): where [`FrameStart`] is in a zstd frame's blocks.
#[cfg(feature = "compression-zstd")]
#[derive(Debug, Clone, Copy)]
enum ZstdBlocks {
    /// In a block header, `seen` bytes of it read.
    Header { head: [u8; 3], seen: usize },
    /// In a block's content, `left` bytes of it to pass. A compressed block
    /// starts with its literals section header, `seen` bytes of it read.
    Content {
        left: usize,
        literals: Option<([u8; 5], usize)>,
        last: bool,
    },
    /// Past the last block: the content checksum, which the decoder reads.
    End,
}

/// Vejas patch (ADR-0044): the most a zstd block may hold, 128 KiB
/// (`Block_Maximum_Size`, RFC 8878 3.1.1.2.4), and the most its literals may
/// take (3.1.1.3.1).
#[cfg(feature = "compression-zstd")]
const ZSTD_MAX_BLOCK: u64 = 128 * 1024;

/// Vejas patch (ADR-0044): the largest window a zstd frame may declare,
/// 128 MiB: libzstd's default limit (`ZSTD_WINDOWLOG_LIMIT_DEFAULT`, 27), with
/// which the Java consumer decodes, and ruzstd's (`DEFAULT_MAX_WINDOW_SIZE`).
#[cfg(feature = "compression-zstd")]
const ZSTD_MAX_WINDOW: u64 = 1 << 27;

/// Magic_Number (4), Frame_Header_Descriptor (1), Window_Descriptor (1),
/// Dictionary_ID (4 at most), Frame_Content_Size (8 at most).
#[cfg(feature = "compression-zstd")]
const ZSTD_MAX_HEADER: usize = 18;

#[cfg(feature = "compression-zstd")]
impl<R> FrameStart<R> {
    fn new(inner: R, left: usize) -> Self {
        Self {
            inner,
            left: u64::try_from(left).unwrap_or(u64::MAX),
            head: [0; ZSTD_MAX_HEADER],
            seen: 0,
            cut: None,
            too_large: None,
            blocks: ZstdBlocks::Header {
                head: [0; 3],
                seen: 0,
            },
            literals_past: None,
        }
    }

    /// Walks `bytes`, the frame's next past its header, through its blocks,
    /// and stops the decoder at a compressed block whose literals take more
    /// than [`ZSTD_MAX_BLOCK`].
    fn walk(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        let mut at = 0;
        loop {
            self.blocks = match self.blocks {
                ZstdBlocks::Content { left: 0, last, .. } => {
                    if last {
                        ZstdBlocks::End
                    } else {
                        ZstdBlocks::Header {
                            head: [0; 3],
                            seen: 0,
                        }
                    }
                }
                _ if at == bytes.len() => return Ok(()),
                ZstdBlocks::Header { mut head, seen } => {
                    head[seen] = bytes[at];
                    at += 1;
                    if seen < 2 {
                        ZstdBlocks::Header {
                            head,
                            seen: seen + 1,
                        }
                    } else {
                        let header = u32::from_le_bytes([head[0], head[1], head[2], 0]);
                        let last = header & 1 == 1;
                        let size = (header >> 3) as usize;
                        match (header >> 1) & 3 {
                            // Raw_Block
                            0 => ZstdBlocks::Content {
                                left: size,
                                literals: None,
                                last,
                            },
                            // RLE_Block: one byte, repeated
                            1 => ZstdBlocks::Content {
                                left: 1,
                                literals: None,
                                last,
                            },
                            // Compressed_Block
                            2 => ZstdBlocks::Content {
                                left: size,
                                literals: Some(([0; 5], 0)),
                                last,
                            },
                            // Reserved, which the decoder refuses
                            _ => ZstdBlocks::End,
                        }
                    }
                }
                ZstdBlocks::Content {
                    left,
                    literals: Some((mut head, seen)),
                    last,
                } => {
                    head[seen] = bytes[at];
                    at += 1;
                    let literals = match zstd_literals_size(&head[..=seen]) {
                        Some(size) if size > ZSTD_MAX_BLOCK => {
                            self.literals_past = Some(size);
                            return Err(std::io::Error::other(format!(
                                "zstd block's literals take {size} bytes, past the \
                                 {ZSTD_MAX_BLOCK} a block may hold"
                            )));
                        }
                        Some(_) => None,
                        None => Some((head, seen + 1)),
                    };
                    ZstdBlocks::Content {
                        left: left - 1,
                        literals,
                        last,
                    }
                }
                ZstdBlocks::Content {
                    left,
                    literals: None,
                    last,
                } => {
                    let n = left.min(bytes.len() - at);
                    at += n;
                    ZstdBlocks::Content {
                        left: left - n,
                        literals: None,
                        last,
                    }
                }
                ZstdBlocks::End => return Ok(()),
            };
        }
    }

    /// The Frame_Header_Descriptor, once read, of a zstd frame.
    fn descriptor(&self) -> Option<u8> {
        (self.seen > 4 && self.head[..4] == [0x28, 0xb5, 0x2f, 0xfd]).then_some(self.head[4])
    }

    /// The size of the Frame_Content_Size field the descriptor announces.
    fn content_size_len(descriptor: u8) -> usize {
        match descriptor >> 6 {
            // one byte when the frame is a single segment, else none
            0 => usize::from(descriptor & 0x20 != 0),
            1 => 2,
            2 => 4,
            _ => 8,
        }
    }

    /// The length of the frame header the descriptor announces.
    fn header_len(descriptor: u8) -> usize {
        let window = usize::from(descriptor & 0x20 == 0);
        let dictionary = [0, 1, 2, 4][usize::from(descriptor & 0x03)];
        4 + 1 + window + dictionary + Self::content_size_len(descriptor)
    }

    /// The content size the frame header declares, once read whole.
    fn content_size(&self) -> Option<u64> {
        let descriptor = self.descriptor()?;
        let end = Self::header_len(descriptor);
        let len = Self::content_size_len(descriptor);
        if len == 0 || self.seen < end {
            return None;
        }
        let size = self.head[end - len..end]
            .iter()
            .rev()
            .fold(0u64, |size, byte| (size << 8) | u64::from(*byte));
        // a size on two bytes is stored less 256
        Some(if len == 2 { size + 256 } else { size })
    }
}

/// The Window_Size a Window_Descriptor declares.
#[cfg(feature = "compression-zstd")]
fn zstd_window_size(descriptor: u8) -> u64 {
    let base = 1u64 << (10 + (descriptor >> 3));
    base + base / 8 * u64::from(descriptor & 0x07)
}

/// The Window_Descriptor of the smallest window that holds `size` bytes. A
/// larger descriptor declares a larger window.
#[cfg(feature = "compression-zstd")]
fn zstd_window_descriptor(size: u64) -> u8 {
    (0..=u8::MAX)
        .find(|descriptor| zstd_window_size(*descriptor) >= size)
        .unwrap_or(u8::MAX)
}

/// Vejas patch (ADR-0044): whether a decoder error comes from a window cut
/// down to the budget. The frame declares a window of `declared` bytes and
/// decodes with one of `window`. The decoder failed once it had handed out
/// `handed_out` bytes, holding `collectable` bytes past the window.
///
/// The cut window lowers what a block may decode to under 128 KiB, and drops
/// what lies further back than it as the decoder hands bytes out. Two errors
/// come from it, and would not have come at the declared window: a block
/// within the frame's own limit, the smaller of its window and 128 KiB, and a
/// back-reference within the declared window that reaches into the bytes
/// handed out. The frame then decodes to more than the budget had left. Any
/// other error is the frame's own, a reference past the window it declares or
/// to before its start among them: the frame is malformed.
#[cfg(feature = "compression-zstd")]
fn short_window(
    error: &ReadError,
    (declared, window): (u64, u64),
    handed_out: u64,
    collectable: usize,
) -> bool {
    use ruzstd::decoding::errors::{
        DecodeBufferError, DecompressBlockError, ExecuteSequencesError,
    };

    let io = match error {
        ReadError::IO(e) => e,
        ReadError::Malformed(e) => match e.downcast_ref::<std::io::Error>() {
            Some(e) => e,
            None => return false,
        },
        _ => return false,
    };
    let bytes = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
    let block_limit = declared.min(128 * 1024);
    let mut source = io
        .get_ref()
        .map(|e| e as &(dyn std::error::Error + 'static));
    while let Some(e) = source {
        if let Some(e) = e.downcast_ref::<DecodeBufferError>() {
            // how far back the reference reached, and what the decoder held.
            // ruzstd names it one way or the other as it had counted more
            // than the window or not: it counts literals and matches, not raw
            // and RLE blocks
            let (offset, held) = match e {
                DecodeBufferError::OffsetTooBig { offset, buf_len } => {
                    (bytes(*offset), bytes(*buf_len))
                }
                // `need` is how far it reached past what was held, and once
                // bytes were handed out, the decoder holds the window and
                // what it could hand out next
                DecodeBufferError::NotEnoughBytesInDictionary { need, .. } => {
                    let held = window.saturating_add(bytes(collectable));
                    (bytes(*need).saturating_add(held), held)
                }
                _ => return false,
            };
            return offset <= declared && offset.saturating_sub(held) <= handed_out;
        }
        if let Some(ExecuteSequencesError::TooManyBytesGenerated { decoded, .. }) = e.downcast_ref()
        {
            return bytes(*decoded) <= block_limit;
        }
        if let Some(DecompressBlockError::DecompressedSizeTooLarge { at_least, .. }) =
            e.downcast_ref()
        {
            return bytes(*at_least) <= block_limit;
        }
        source = e.source();
    }
    false
}

#[cfg(feature = "compression-zstd")]
impl<R> Read for FrameStart<R>
where
    R: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        let mut at = 0;
        for byte in &mut buf[..n] {
            let end = self.descriptor().map_or(5, Self::header_len);
            if self.seen >= end {
                break;
            }
            at += 1;
            self.head[self.seen] = *byte;
            self.seen += 1;
            if self.seen == 6 && self.descriptor().is_some_and(|d| d & 0x20 == 0) {
                // the Window_Descriptor
                let declared = zstd_window_size(*byte);
                let cut = zstd_window_descriptor(self.left);
                if declared > ZSTD_MAX_WINDOW {
                    self.too_large = Some(declared);
                } else if zstd_window_size(cut) < declared {
                    *byte = cut;
                    self.cut = Some((declared, zstd_window_size(cut)));
                }
            }
        }
        if self
            .descriptor()
            .is_some_and(|descriptor| self.seen >= Self::header_len(descriptor))
        {
            self.walk(&buf[at..n])?;
        }
        Ok(n)
    }
}

/// Vejas patch (ADR-0044): the Regenerated_Size a zstd Literals_Section_Header
/// declares, once `head` holds the header whole (RFC 8878 3.1.1.3.1.1).
#[cfg(feature = "compression-zstd")]
fn zstd_literals_size(head: &[u8]) -> Option<u64> {
    let first = *head.first()?;
    let (len, bits) = match (first & 3, (first >> 2) & 3) {
        // Raw and RLE literals: their size on 5, 12 or 20 bits
        (0 | 1, 0 | 2) => return Some(u64::from(first >> 3)),
        (0 | 1, 1) => (2, 12),
        (0 | 1, _) => (3, 20),
        // Compressed and Treeless literals: on 10, 14 or 18 bits, then
        // their compressed size
        (_, 0 | 1) => (3, 10),
        (_, 2) => (4, 14),
        (_, _) => (5, 18),
    };
    let header = head
        .get(..len)?
        .iter()
        .rev()
        .fold(0u64, |header, byte| (header << 8) | u64::from(*byte));
    Some((header >> 4) & ((1 << bits) - 1))
}

/// Ensure that given reader is at EOF.
#[allow(dead_code)] // only use by some features
fn ensure_eof<R>(reader: &mut R, msg: &str) -> Result<(), ReadError>
where
    R: Read,
{
    let mut buf = [0u8; 1];
    match reader.read(&mut buf) {
        Ok(0) => Ok(()),
        Ok(_) => Err(ReadError::Malformed(msg.to_string().into())),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(()),
        Err(e) => Err(ReadError::IO(e)),
    }
}

/// Vejas patch (ADR-0044): [`ensure_eof`] for the pure-Rust LZ4 and zstd
/// decoders, which reads an `UnexpectedEof` as what it is from them: a frame
/// cut short, not its end.
#[cfg(any(feature = "compression-lz4", feature = "compression-zstd"))]
fn ensure_frame_end<R>(decoder: &mut R, codec: &str) -> Result<(), ReadError>
where
    R: Read,
{
    let mut buf = [0u8; 1];
    match decoder.read(&mut buf) {
        Ok(0) => Ok(()),
        Ok(_) => Err(ReadError::Malformed(
            format!("Data left in {codec} block").into(),
        )),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Err(ReadError::Malformed(
            format!("{codec} frame cut short: {e}").into(),
        )),
        Err(e) => Err(ReadError::IO(e)),
    }
}

/// Vejas patch (ADR-0044): a reader that notes when its input runs dry. A
/// whole LZ4 frame ends with its EndMark, and its content checksum when it
/// declares one, and the decoder reads nothing past them. Only a frame cut
/// short makes the decoder read on to the end of the input.
#[cfg(feature = "compression-lz4")]
struct WatchEof<R> {
    inner: R,
    ran_dry: bool,
}

#[cfg(feature = "compression-lz4")]
impl<R> WatchEof<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            ran_dry: false,
        }
    }
}

#[cfg(feature = "compression-lz4")]
impl<R> Read for WatchEof<R>
where
    R: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n == 0 && !buf.is_empty() {
            self.ran_dry = true;
        }
        Ok(n)
    }
}

/// Vejas patch (ADR-0044): the chunks of Java-framed snappy, after its magic,
/// version and compatibility flags: each a length of 4 bytes, then that many.
#[cfg(feature = "compression-snappy")]
fn java_snappy_chunks(mut rest: &[u8]) -> impl Iterator<Item = Result<&[u8], ReadError>> {
    std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        let Some((length, after)) = rest.split_first_chunk::<4>() else {
            rest = &[];
            return Some(Err(ReadError::IO(std::io::ErrorKind::UnexpectedEof.into())));
        };
        let chunk_length = u32::from_be_bytes(*length) as usize;
        let bytes_left = after.len();
        if chunk_length > bytes_left {
            rest = &[];
            // do NOT try to allocate massive buffer for `chunk_data` but instead fail early
            return Some(Err(ReadError::Malformed(format!("Java-specific Snappy-compressed data has illegal chunk length, got {chunk_length} bytes but only {bytes_left} bytes are left.").into())));
        }
        let (chunk, after) = after.split_at(chunk_length);
        rest = after;
        Some(Ok(chunk))
    })
}

/// Try to decompress a snappy message without blindly believing the uncompressed size encoded at the start of the
/// message (and therefore potentially OOMing).
#[cfg(feature = "compression-snappy")]
fn carefully_decompress_snappy(
    input: &[u8],
    start_block_size: usize,
) -> Result<Vec<u8>, ReadError> {
    use crate::protocol::primitives::UnsignedVarint;
    use snap::raw::{Decoder, decompress_len};

    // early exit, otherwise `uncompressed_size_encoded_length` will be 1 even though there was no input
    if input.is_empty() {
        return Err(ReadError::Malformed(Box::new(snap::Error::Empty)));
    }

    // The snappy compression used here is unframed aka "raw". So we first need to figure out the
    // uncompressed length. See
    //
    // - https://github.com/edenhill/librdkafka/blob/2b76b65212e5efda213961d5f84e565038036270/src/rdkafka_msgset_reader.c#L345-L348
    // - https://github.com/edenhill/librdkafka/blob/747f77c98fbddf7dc6508f76398e0fc9ee91450f/src/snappy.c#L779
    let uncompressed_size = decompress_len(input).map_err(|e| ReadError::Malformed(Box::new(e)))?;

    // Vejas patch (ADR-0044): the bytes the length takes in the input, as the
    // reference decoder reads them: up to the first byte without its
    // continuation bit, redundant continuation bytes included (`0x9d 0x00` is
    // 29 on two bytes). The compressed data starts after them.
    let uncompressed_size_encoded_length = input
        .iter()
        .position(|b| b & 0x80 == 0)
        .map(|at| at + 1)
        .ok_or_else(|| ReadError::Malformed(Box::new(snap::Error::Header)))?;

    // Decode snappy payload.
    // The uncompressed length is unchecked and can be up to 2^32-1 bytes. To avoid a DDoS vector we try to
    // limit it to a small size and if that fails we double that size;
    let mut max_uncompressed_size = start_block_size;

    // Try to decode the message with growing output buffers.
    loop {
        let try_uncompressed_size = uncompressed_size.min(max_uncompressed_size);

        // We need to lie to the snap decoder about the target length, otherwise it will reject our shortened test
        // straight away. Luckily that's rather easy and we just need fake the length stored right at the beginning of
        // the message.
        let try_input = {
            let mut buf = Cursor::new(Vec::with_capacity(input.len()));
            UnsignedVarint(try_uncompressed_size as u64)
                .write(&mut buf)
                .expect("this write should never fail");
            buf.write_all(&input[uncompressed_size_encoded_length..])
                .expect("this write should never fail");
            buf.into_inner()
        };

        let mut decoder = Decoder::new();
        let mut output = vec![0; try_uncompressed_size];
        let actual_uncompressed_size = match decoder.decompress(&try_input, &mut output) {
            Ok(size) => size,
            Err(e) => {
                let looks_like_dst_too_small = match e {
                    // `CopyWrite` only occurs when the dst buffer is too small.
                    snap::Error::CopyWrite { .. } => true,

                    // `Literal` may occur due to src or dst errors, so need to check
                    snap::Error::Literal {
                        len,
                        dst_len,
                        src_len,
                    } => (dst_len < len) && (src_len >= len),

                    // `HeaderMismatch` may also occur when the output was smaller than we predicted, in which case the
                    // header would actually be broken
                    snap::Error::HeaderMismatch {
                        expected_len,
                        got_len,
                    } => expected_len < got_len,

                    // `BufferTooSmall` cannot happed by construction, because we just allocated the right buffer
                    snap::Error::BufferTooSmall { .. } => {
                        unreachable!("Just allocated a correctly-sized output buffer.")
                    }

                    // `Offset` does NOT occur due undersized dst but due to invalid offset calculations. Instead
                    // `CopyWrite` would be used.
                    snap::Error::Offset { .. } => false,

                    // All other errors are real errors
                    _ => false,
                };
                let used_smaller_dst = max_uncompressed_size < uncompressed_size;

                if looks_like_dst_too_small && used_smaller_dst {
                    // try larger buffer
                    max_uncompressed_size *= 2;
                    continue;
                } else {
                    return Err(ReadError::Malformed(Box::new(e)));
                }
            }
        };
        if actual_uncompressed_size != uncompressed_size {
            return Err(ReadError::Malformed(
                "broken snappy data".to_string().into(),
            ));
        }

        break Ok(output);
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use crate::protocol::test_utils::test_roundtrip;

    use super::*;

    use assert_matches::assert_matches;

    test_roundtrip!(RecordHeader, test_record_header_roundtrip);

    /// Vejas patch (ADR-0044): a header with a null value, and one whose name
    /// is no UTF-8, read and written as they are on the wire.
    #[test]
    fn a_null_value_and_a_name_of_any_bytes_are_kept() {
        for (wire, key, value) in [
            // the name's length (zigzag), the name, then the value's
            (&[2, b'n', 1][..], &b"n"[..], None),
            (&[2, b'n', 0][..], &b"n"[..], Some(vec![])),
            (&[2, 0xe9, 2, b'v'][..], &[0xe9][..], Some(b"v".to_vec())),
        ] {
            let header = RecordHeader::read(&mut Cursor::new(wire)).unwrap();
            assert_eq!(header, RecordHeader { key: key.to_vec(), value });
            let mut written = vec![];
            header.write(&mut written).unwrap();
            assert_eq!(written, wire);
        }
        // a value's length below -1, and a name's below 0: -2 and -1
        for wire in [&[2, b'n', 3][..], &[1, 0][..]] {
            assert_matches!(
                RecordHeader::read(&mut Cursor::new(wire)),
                Err(ReadError::Malformed(_))
            );
        }
    }

    test_roundtrip!(Record, test_record_roundtrip);

    test_roundtrip!(ControlBatchRecord, test_control_batch_record_roundtrip);

    /// A control record's key: its version and its type, then what else a
    /// newer version may carry.
    fn control_key(version: i16, t: i16, more: &[u8]) -> Cursor<Vec<u8>> {
        let mut buf = Cursor::new(Vec::<u8>::new());
        Int16(version).write(&mut buf).unwrap();
        Int16(t).write(&mut buf).unwrap();
        buf.write_all(more).unwrap();
        buf.set_position(0);
        buf
    }

    /// Vejas patch (ADR-0044): a key version above 0 is read as version 0, as
    /// the Java consumer reads it, so an ABORT stays an ABORT. Upstream
    /// refused it.
    #[test]
    fn test_control_batch_record_newer_version_is_read_as_version_0() {
        let read = |version, t, more: &[u8]| {
            ControlBatchRecord::read(&mut control_key(version, t, more)).unwrap()
        };
        assert_eq!(read(1, 0, &[]), ControlBatchRecord::Abort);
        assert_eq!(read(3, 1, &[0, 42]), ControlBatchRecord::Commit);
    }

    /// Vejas patch (ADR-0044): a type other than ABORT and COMMIT is a marker
    /// the fetch skips, as the Java consumer skips it. Upstream refused it.
    #[test]
    fn test_control_batch_record_unknown_type_is_read() {
        assert_eq!(
            ControlBatchRecord::read(&mut control_key(0, 2, &[])).unwrap(),
            ControlBatchRecord::Unknown(2)
        );
    }

    /// Vejas patch (ADR-0044): a negative version is a broken record, as the
    /// Java consumer has it.
    #[test]
    fn test_control_batch_record_negative_version_is_refused() {
        let err = ControlBatchRecord::read(&mut control_key(-1, 0, &[])).unwrap_err();
        assert_matches!(err, ReadError::Malformed(_));
        assert_eq!(
            err.to_string(),
            "Malformed data: Invalid control batch record version: -1",
        );
    }

    /// Vejas patch (ADR-0044): a control batch with no record, as the log
    /// cleaner of Kafka 4.4.0 left it on a compacted topic a transactional
    /// producer wrote (the second review of #90): offset 1, producer 7, no
    /// first timestamp. It reads as a marker with no effect, and is written
    /// again the same.
    #[test]
    fn test_an_empty_control_batch_is_a_marker_with_no_effect() {
        let data = from_hex(
            "00000000000000010000003100000000028fe5ad72003000000000ffffffffffffffff\
             000001a2362c0b8500000000000000070001ffffffff00000000",
        );
        assert_eq!(data.len(), 61);
        let batch = RecordBatch::read(&mut Cursor::new(&data)).unwrap();
        assert_eq!(
            batch.records,
            ControlBatchOrRecords::ControlBatch(ControlBatchRecord::Empty)
        );
        assert_eq!((batch.base_offset, batch.last_offset_delta), (1, 0));
        assert_eq!((batch.producer_id, batch.producer_epoch), (7, 1));
        assert!(batch.is_transactional);

        let mut again = vec![];
        batch.write(&mut again).unwrap();
        assert_eq!(again, data);

        // more than one record is still refused
        let mut two = data.clone();
        two[57..61].copy_from_slice(&2i32.to_be_bytes());
        let err = RecordBatch::read(&mut Cursor::new(reseal(two))).unwrap_err();
        assert!(
            err.to_string()
                .contains("Expected 1 control record but got 2"),
            "{err}"
        );
    }

    /// Vejas patch (ADR-0044): a key version or a type the client does not
    /// know is logged once for the process, however many markers carry it.
    /// The values are this test's own, since the tests share one process.
    #[test]
    fn test_an_unknown_marker_is_logged_once() {
        for _ in 0..2 {
            assert_eq!(
                ControlBatchRecord::read(&mut control_key(4241, 4242, &[])).unwrap(),
                ControlBatchRecord::Unknown(4242)
            );
        }
        // reading them noted them: neither is logged again
        assert!(!note_unknown_marker(UnknownMarker::KeyVersion(4241)));
        assert!(!note_unknown_marker(UnknownMarker::Type(4242)));
        // a value not met yet is logged, once
        assert!(note_unknown_marker(UnknownMarker::Type(4243)));
        assert!(!note_unknown_marker(UnknownMarker::Type(4243)));
    }

    test_roundtrip!(RecordBatchBody, test_record_batch_body_roundtrip);

    test_roundtrip!(RecordBatch, test_record_batch_roundtrip);

    #[test]
    fn test_decode_fixture_nocompression() {
        // This data was obtained by watching rdkafka.
        let data = [
            b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x4b\x00\x00\x00\x00".to_vec(),
            b"\x02\x27\x24\xfe\xcd\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x61".to_vec(),
            b"\xd5\x9b\x77\x00\x00\x00\x00\x61\xd5\x9b\x77\xff\xff\xff\xff\xff".to_vec(),
            b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x00\x01\x32\x00\x00".to_vec(),
            b"\x00\x00\x16\x68\x65\x6c\x6c\x6f\x20\x6b\x61\x66\x6b\x61\x02\x06".to_vec(),
            b"\x66\x6f\x6f\x06\x62\x61\x72".to_vec(),
        ]
        .concat();

        let actual = RecordBatch::read(&mut Cursor::new(data.clone())).unwrap();
        let expected = RecordBatch {
            base_offset: 0,
            partition_leader_epoch: 0,
            last_offset_delta: 0,
            first_timestamp: 1641388919,
            max_timestamp: 1641388919,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records: ControlBatchOrRecords::Records(vec![Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: Some(vec![]),
                value: Some(b"hello kafka".to_vec()),
                headers: vec![RecordHeader {
                    key: b"foo".to_vec(),
                    value: Some(b"bar".to_vec()),
                }],
            }]),
            compression: RecordBatchCompression::NoCompression,
            is_transactional: false,
            timestamp_type: RecordBatchTimestampType::CreateTime,
        };
        assert_eq!(actual, expected);

        let mut data2 = vec![];
        actual.write(&mut data2).unwrap();
        assert_eq!(data, data2);
    }

    #[cfg(feature = "compression-gzip")]
    #[test]
    fn test_decode_fixture_gzip() {
        // This data was obtained by watching rdkafka.
        let data = [
            b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x64\x00\x00\x00\x00".to_vec(),
            b"\x02\xba\x41\x46\x65\x00\x01\x00\x00\x00\x00\x00\x00\x01\x7e\x90".to_vec(),
            b"\xb3\x34\x67\x00\x00\x01\x7e\x90\xb3\x34\x67\xff\xff\xff\xff\xff".to_vec(),
            b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x00\x01\x1f\x8b\x08".to_vec(),
            b"\x00\x00\x00\x00\x00\x00\x03\xfb\xc3\xc8\xc0\xc0\x70\x82\xb1\x82".to_vec(),
            b"\x0e\x40\x2c\x23\x35\x27\x27\x5f\x21\x3b\x31\x2d\x3b\x91\x89\x2d".to_vec(),
            b"\x2d\x3f\x9f\x2d\x29\xb1\x08\x00\xe4\xcd\xba\x1f\x80\x00\x00\x00".to_vec(),
        ]
        .concat();

        let actual = RecordBatch::read(&mut Cursor::new(data)).unwrap();
        let expected = RecordBatch {
            base_offset: 0,
            partition_leader_epoch: 0,
            last_offset_delta: 0,
            first_timestamp: 1643105170535,
            max_timestamp: 1643105170535,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records: ControlBatchOrRecords::Records(vec![Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: Some(vec![b'x'; 100]),
                value: Some(b"hello kafka".to_vec()),
                headers: vec![RecordHeader {
                    key: b"foo".to_vec(),
                    value: Some(b"bar".to_vec()),
                }],
            }]),
            compression: RecordBatchCompression::Gzip,
            is_transactional: false,
            timestamp_type: RecordBatchTimestampType::CreateTime,
        };
        assert_eq!(actual, expected);

        let mut data2 = vec![];
        actual.write(&mut data2).unwrap();

        // don't compare if the data is equal because compression encoder might work slightly differently, use another
        // roundtrip instead
        let actual2 = RecordBatch::read(&mut Cursor::new(data2)).unwrap();
        assert_eq!(actual2, expected);
    }

    #[cfg(feature = "compression-lz4")]
    #[test]
    fn test_decode_fixture_lz4() {
        // This data was obtained by watching rdkafka.
        let data = [
            b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x63\x00\x00\x00\x00".to_vec(),
            b"\x02\x1b\xa5\x92\x35\x00\x03\x00\x00\x00\x00\x00\x00\x01\x7e\xb1".to_vec(),
            b"\x1f\xc7\x24\x00\x00\x01\x7e\xb1\x1f\xc7\x24\xff\xff\xff\xff\xff".to_vec(),
            b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x00\x01\x04\x22\x4d".to_vec(),
            b"\x18\x60\x40\x82\x23\x00\x00\x00\x8f\xfc\x01\x00\x00\x00\xc8\x01".to_vec(),
            b"\x78\x01\x00\x50\xf0\x06\x16\x68\x65\x6c\x6c\x6f\x20\x6b\x61\x66".to_vec(),
            b"\x6b\x61\x02\x06\x66\x6f\x6f\x06\x62\x61\x72\x00\x00\x00\x00".to_vec(),
        ]
        .concat();

        let actual = RecordBatch::read(&mut Cursor::new(data)).unwrap();
        let expected = RecordBatch {
            base_offset: 0,
            partition_leader_epoch: 0,
            last_offset_delta: 0,
            first_timestamp: 1643649156900,
            max_timestamp: 1643649156900,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records: ControlBatchOrRecords::Records(vec![Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: Some(vec![b'x'; 100]),
                value: Some(b"hello kafka".to_vec()),
                headers: vec![RecordHeader {
                    key: b"foo".to_vec(),
                    value: Some(b"bar".to_vec()),
                }],
            }]),
            compression: RecordBatchCompression::Lz4,
            is_transactional: false,
            timestamp_type: RecordBatchTimestampType::CreateTime,
        };
        assert_eq!(actual, expected);

        let mut data2 = vec![];
        actual.write(&mut data2).unwrap();

        // don't compare if the data is equal because compression encoder might work slightly differently, use another
        // roundtrip instead
        let actual2 = RecordBatch::read(&mut Cursor::new(data2)).unwrap();
        assert_eq!(actual2, expected);
    }

    #[cfg(feature = "compression-snappy")]
    mod snappy {
        use super::*;

        #[test]
        fn test_decode_fixture_snappy() {
            // This data was obtained by watching rdkafka.
            let data = [
                b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x58\x00\x00\x00\x00".to_vec(),
                b"\x02\xad\x86\xf4\xf4\x00\x02\x00\x00\x00\x00\x00\x00\x01\x7e\xb6".to_vec(),
                b"\x45\x0e\x52\x00\x00\x01\x7e\xb6\x45\x0e\x52\xff\xff\xff\xff\xff".to_vec(),
                b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x00\x01\x80\x01\x1c".to_vec(),
                b"\xfc\x01\x00\x00\x00\xc8\x01\x78\xfe\x01\x00\x8a\x01\x00\x50\x16".to_vec(),
                b"\x68\x65\x6c\x6c\x6f\x20\x6b\x61\x66\x6b\x61\x02\x06\x66\x6f\x6f".to_vec(),
                b"\x06\x62\x61\x72".to_vec(),
            ]
            .concat();

            let actual = RecordBatch::read(&mut Cursor::new(data)).unwrap();
            let expected = RecordBatch {
                base_offset: 0,
                partition_leader_epoch: 0,
                last_offset_delta: 0,
                first_timestamp: 1643735486034,
                max_timestamp: 1643735486034,
                producer_id: -1,
                producer_epoch: -1,
                base_sequence: -1,
                records: ControlBatchOrRecords::Records(vec![Record {
                    timestamp_delta: 0,
                    offset_delta: 0,
                    key: Some(vec![b'x'; 100]),
                    value: Some(b"hello kafka".to_vec()),
                    headers: vec![RecordHeader {
                        key: b"foo".to_vec(),
                        value: Some(b"bar".to_vec()),
                    }],
                }]),
                compression: RecordBatchCompression::Snappy,
                is_transactional: false,
                timestamp_type: RecordBatchTimestampType::CreateTime,
            };
            assert_eq!(actual, expected);

            let mut data2 = vec![];
            actual.write(&mut data2).unwrap();

            // don't compare if the data is equal because compression encoder might work slightly differently, use another
            // roundtrip instead
            let actual2 = RecordBatch::read(&mut Cursor::new(data2)).unwrap();
            assert_eq!(actual2, expected);
        }

        #[test]
        fn test_decode_fixture_snappy_java() {
            // This data was obtained by watching Kafka returning a recording to rskafka that was produced by the official
            // Java client.
            let data = [
                b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x8c\x00\x00\x00\x00".to_vec(),
                b"\x02\x79\x1e\x2d\xce\x00\x02\x00\x00\x00\x01\x00\x00\x01\x7f\x07".to_vec(),
                b"\x25\x7a\xb1\x00\x00\x01\x7f\x07\x25\x7a\xb1\xff\xff\xff\xff\xff".to_vec(),
                b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x00\x02\x82\x53\x4e".to_vec(),
                b"\x41\x50\x50\x59\x00\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00".to_vec(),
                b"\x47\xff\x01\x1c\xfc\x01\x00\x00\x00\xc8\x01\x78\xfe\x01\x00\x8a".to_vec(),
                b"\x01\x00\x64\x16\x68\x65\x6c\x6c\x6f\x20\x6b\x61\x66\x6b\x61\x02".to_vec(),
                b"\x06\x66\x6f\x6f\x06\x62\x61\x72\xfa\x01\x00\x00\x02\xfe\x80\x00".to_vec(),
                b"\x96\x80\x00\x4c\x14\x73\x6f\x6d\x65\x20\x76\x61\x6c\x75\x65\x02".to_vec(),
                b"\x06\x66\x6f\x6f\x06\x62\x61\x72".to_vec(),
            ]
            .concat();

            let actual = RecordBatch::read(&mut Cursor::new(data)).unwrap();
            let expected = RecordBatch {
                base_offset: 0,
                partition_leader_epoch: 0,
                last_offset_delta: 1,
                first_timestamp: 1645092371121,
                max_timestamp: 1645092371121,
                producer_id: -1,
                producer_epoch: -1,
                base_sequence: -1,
                records: ControlBatchOrRecords::Records(vec![
                    Record {
                        timestamp_delta: 0,
                        offset_delta: 0,
                        key: Some(vec![b'x'; 100]),
                        value: Some(b"hello kafka".to_vec()),
                        headers: vec![RecordHeader {
                            key: b"foo".to_vec(),
                            value: Some(b"bar".to_vec()),
                        }],
                    },
                    Record {
                        timestamp_delta: 0,
                        offset_delta: 1,
                        key: Some(vec![b'x'; 100]),
                        value: Some(b"some value".to_vec()),
                        headers: vec![RecordHeader {
                            key: b"foo".to_vec(),
                            value: Some(b"bar".to_vec()),
                        }],
                    },
                ]),
                compression: RecordBatchCompression::Snappy,
                is_transactional: false,
                timestamp_type: RecordBatchTimestampType::CreateTime,
            };
            assert_eq!(actual, expected);

            let mut data2 = vec![];
            actual.write(&mut data2).unwrap();

            // don't compare if the data is equal because compression encoder might work slightly differently, use another
            // roundtrip instead
            let actual2 = RecordBatch::read(&mut Cursor::new(data2)).unwrap();
            assert_eq!(actual2, expected);
        }

        #[test]
        fn test_decode_java_specific_oom() {
            // Found by the fuzzer, this should return an error instead of OOM.
            let data = [
                0x0a, 0x0a, 0x83, 0x00, 0xd4, 0x00, 0x00, 0x22, 0x00, 0x4b, 0x08, 0xd2, 0x22, 0xfb,
                0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x9b, 0x00, 0x9b, 0x0a, 0x40,
                0x00, 0x00, 0x4b, 0x00, 0x00, 0x00, 0x40, 0x30, 0x00, 0x57, 0x00, 0xd3, 0x82, 0x53,
                0x4e, 0x41, 0x50, 0x50, 0x59, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
                0x00, 0x00, 0x00, 0x03, 0x01, 0x00, 0x00, 0xfc, 0x00, 0x09, 0x09, 0x09, 0x09, 0x09,
                0x09, 0x50, 0x50, 0x59, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40, 0x30, 0x00, 0x57, 0x00, 0x00, 0x80,
                0x00, 0x00, 0x00, 0x00, 0xb0, 0x9b, 0x00,
            ]
            .to_vec();

            let err = RecordBatchBody::read(&mut Cursor::new(data)).unwrap_err();
            assert_matches!(err, ReadError::Malformed(_));
            assert_eq!(
                err.to_string(),
                "Malformed data: Java-specific Snappy-compressed data has illegal chunk length, got 4227860745 bytes but only 38 bytes are left."
            );
        }

        #[test]
        fn test_carefully_decompress_snappy_empty_input() {
            let err = carefully_decompress_snappy(&[], 1).unwrap_err();
            assert_matches!(err, ReadError::Malformed(_));
        }

        #[test]
        fn test_carefully_decompress_snappy_empty_payload() {
            let compressed = compress(&[]);
            let data = carefully_decompress_snappy(&compressed, 1).unwrap();
            assert!(data.is_empty());
        }

        proptest! {
            #![proptest_config(ProptestConfig{cases: 200, ..Default::default()})]
            #[test]
            fn test_carefully_decompress_snappy(input in prop::collection::vec(any::<u8>(), 0..10_000)) {
                let compressed = compress(&input);
                let input2 = carefully_decompress_snappy(&compressed, 1).unwrap();
                assert_eq!(input, input2);
            }
        }

        /// Vejas patch (ADR-0044): `n` as a varint on `bytes` bytes, the
        /// bytes past those it needs written as redundant continuations.
        fn varint_on(n: u64, bytes: usize) -> Vec<u8> {
            assert_eq!(n >> (7 * bytes), 0, "{n} does not fit in {bytes} bytes");
            (0..bytes)
                .map(|i| {
                    let group = ((n >> (7 * i)) & 0x7f) as u8;
                    if i + 1 < bytes { group | 0x80 } else { group }
                })
                .collect()
        }

        /// Vejas patch (ADR-0044): the raw snappy stream `compressed`, its
        /// length header written on `bytes` bytes.
        fn header_on(compressed: &[u8], bytes: usize) -> Vec<u8> {
            let len = snap::raw::decompress_len(compressed).unwrap() as u64;
            let taken = compressed.iter().position(|b| b & 0x80 == 0).unwrap() + 1;
            let mut out = varint_on(len, bytes);
            out.extend_from_slice(&compressed[taken..]);
            out
        }

        /// Vejas patch (ADR-0044): a raw snappy length header is read as the
        /// reference decoder reads it, on as many bytes as it takes, up to
        /// the five a 32-bit length may take.
        #[test]
        fn test_snappy_length_header_read_as_the_reference_decoder_reads_it() {
            for data in [vec![], b"x".to_vec(), b"value 0 value 1 value 2".repeat(9), (0..=255).collect()] {
                let compressed = compress(&data);
                let shortest = compressed.iter().position(|b| b & 0x80 == 0).unwrap() + 1;
                for bytes in shortest..=5 {
                    let stream = header_on(&compressed, bytes);
                    let reference = snap::raw::Decoder::new().decompress_vec(&stream).unwrap();
                    assert_eq!(reference, data, "snap, a header of {bytes} bytes");
                    // a buffer of one byte first, then of the length declared
                    for start in [1, crate::protocol::vec_builder::DEFAULT_BLOCK_SIZE] {
                        let read = carefully_decompress_snappy(&stream, start).unwrap();
                        assert_eq!(read, data, "a header of {bytes} bytes, a first buffer of {start}");
                    }
                }
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig{cases: 200, ..Default::default()})]
            /// Vejas patch (ADR-0044): whatever the data and the header's
            /// length, the stream reads as snap reads it.
            #[test]
            fn test_snappy_any_header_length_reads_as_snap(
                input in prop::collection::vec(any::<u8>(), 0..10_000),
                extra in 0usize..4,
            ) {
                let compressed = compress(&input);
                let shortest = compressed.iter().position(|b| b & 0x80 == 0).unwrap() + 1;
                let stream = header_on(&compressed, (shortest + extra).min(5));
                let reference = snap::raw::Decoder::new().decompress_vec(&stream).unwrap();
                assert_eq!(carefully_decompress_snappy(&stream, 1).unwrap(), reference);
            }
        }

        /// Vejas patch (ADR-0044): a batch of three records in raw snappy,
        /// as this crate writes it, and the same batch with its length
        /// header on two bytes, sealed again, read alike.
        #[test]
        fn test_snappy_batch_with_a_longer_length_header_reads_alike() {
            let batch = || RecordBatch {
                base_offset: 0,
                partition_leader_epoch: 0,
                last_offset_delta: 2,
                first_timestamp: 0,
                max_timestamp: 0,
                producer_id: -1,
                producer_epoch: -1,
                base_sequence: -1,
                records: ControlBatchOrRecords::Records(
                    (0..3)
                        .map(|i| Record {
                            timestamp_delta: 0,
                            offset_delta: i,
                            key: None,
                            value: Some(format!("value {i}").into_bytes()),
                            headers: vec![],
                        })
                        .collect(),
                ),
                compression: RecordBatchCompression::Snappy,
                is_transactional: false,
                timestamp_type: RecordBatchTimestampType::CreateTime,
            };
            let mut plain = vec![];
            batch().write(&mut plain).unwrap();
            let mut longer = plain[..HEADER].to_vec();
            longer.extend_from_slice(&header_on(&plain[HEADER..], 2));
            let longer = reseal(longer);
            assert_eq!(longer.len(), plain.len() + 1, "one byte more in the header");

            let read = |bytes: &[u8]| {
                let set = read_record_set(bytes, &DecodeBudget::new(1 << 20), Some(1_000)).unwrap();
                assert!(set.refused.is_empty(), "refused: {}", set.refused[0].batch.error);
                set.batches
            };
            assert_eq!(read(&plain), vec![batch()]);
            assert_eq!(read(&longer), vec![batch()]);
        }

        /// Vejas patch (ADR-0044): a record whose snappy stream has its
        /// length header on two bytes holds the value snap reads.
        #[test]
        fn test_snappy_record_value_is_the_one_snap_reads() {
            let mut batch = vec![];
            RecordBatch {
                base_offset: 0,
                partition_leader_epoch: 0,
                last_offset_delta: 0,
                first_timestamp: 0,
                max_timestamp: 0,
                producer_id: -1,
                producer_epoch: -1,
                base_sequence: -1,
                records: ControlBatchOrRecords::Records(vec![Record {
                    timestamp_delta: 0,
                    offset_delta: 0,
                    key: None,
                    value: Some(b"x".to_vec()),
                    headers: vec![],
                }]),
                compression: RecordBatchCompression::Snappy,
                is_transactional: false,
                timestamp_type: RecordBatchTimestampType::CreateTime,
            }
            .write(&mut batch)
            .unwrap();
            batch.truncate(HEADER);
            // the length, 29, on two bytes, then the stream's elements
            let mut stream = vec![0x80 | 29, 0x00, 56, 56, 0, 0, 0, 1, 44];
            stream.extend_from_slice(br#"{"risk":""#);
            stream.extend_from_slice(&[52, 48]);
            stream.extend_from_slice(br#"","ok":true}"#);
            stream.push(0);
            let reference = snap::raw::Decoder::new().decompress_vec(&stream).unwrap();
            assert_eq!(&reference[6..28], br#"{"risk":"0","ok":true}"#);
            batch.extend_from_slice(&stream);

            let set = read_record_set(&reseal(batch), &DecodeBudget::new(1 << 20), Some(1_000)).unwrap();
            assert!(set.refused.is_empty(), "refused: {}", set.refused[0].batch.error);
            let [read] = &set.batches[..] else { panic!("{} batches", set.batches.len()) };
            let ControlBatchOrRecords::Records(records) = &read.records else { panic!("a control batch") };
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].value.as_deref(), Some(&reference[6..28]));
        }

        fn compress(data: &[u8]) -> Vec<u8> {
            use snap::raw::{Encoder, max_compress_len};

            let mut encoder = Encoder::new();
            let mut output = vec![0; max_compress_len(data.len())];
            let l = encoder.compress(data, &mut output).unwrap();

            output[..l].to_vec()
        }
    }

    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_decode_fixture_zstd() {
        // This data was obtained by watching rdkafka.
        let data = [
            b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x5d\x00\x00\x00\x00".to_vec(),
            b"\x02\xa1\x6e\x4e\x95\x00\x04\x00\x00\x00\x00\x00\x00\x01\x7e\xbf".to_vec(),
            b"\x78\xf3\xad\x00\x00\x01\x7e\xbf\x78\xf3\xad\xff\xff\xff\xff\xff".to_vec(),
            b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x00\x01\x28\xb5\x2f".to_vec(),
            b"\xfd\x00\x58\x1d\x01\x00\xe8\xfc\x01\x00\x00\x00\xc8\x01\x78\x16".to_vec(),
            b"\x68\x65\x6c\x6c\x6f\x20\x6b\x61\x66\x6b\x61\x02\x06\x66\x6f\x6f".to_vec(),
            b"\x06\x62\x61\x72\x01\x00\x20\x05\x5c".to_vec(),
        ]
        .concat();

        let actual = RecordBatch::read(&mut Cursor::new(data)).unwrap();
        let expected = RecordBatch {
            base_offset: 0,
            partition_leader_epoch: 0,
            last_offset_delta: 0,
            first_timestamp: 1643889882029,
            max_timestamp: 1643889882029,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records: ControlBatchOrRecords::Records(vec![Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: Some(vec![b'x'; 100]),
                value: Some(b"hello kafka".to_vec()),
                headers: vec![RecordHeader {
                    key: b"foo".to_vec(),
                    value: Some(b"bar".to_vec()),
                }],
            }]),
            compression: RecordBatchCompression::Zstd,
            is_transactional: false,
            timestamp_type: RecordBatchTimestampType::CreateTime,
        };
        assert_eq!(actual, expected);

        let mut data2 = vec![];
        actual.write(&mut data2).unwrap();

        // don't compare if the data is equal because compression encoder might work slightly differently, use another
        // roundtrip instead
        let actual2 = RecordBatch::read(&mut Cursor::new(data2)).unwrap();
        assert_eq!(actual2, expected);
    }

    #[test]
    fn test_decode_fixture_null_key() {
        // This data was obtained by watching rdkafka driven by IOx.
        let data = [
            b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x1a\x00\x00\x00\x00".to_vec(),
            b"\x02\x67\x98\xb9\x54\x00\x00\x00\x00\x00\x00\x00\x00\x01\x7e\xbe".to_vec(),
            b"\xdc\x91\xf6\x00\x00\x01\x7e\xbe\xdc\x91\xf6\xff\xff\xff\xff\xff".to_vec(),
            b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\x00\x01\xce\x03\x00".to_vec(),
            b"\x00\x00\x01\xce\x01\x0a\x65\x0a\x2f\x74\x65\x73\x74\x5f\x74\x6f".to_vec(),
            b"\x70\x69\x63\x5f\x33\x37\x33\x39\x38\x66\x38\x64\x2d\x39\x35\x66".to_vec(),
            b"\x38\x2d\x34\x34\x65\x65\x2d\x38\x33\x61\x34\x2d\x34\x64\x30\x63".to_vec(),
            b"\x35\x39\x32\x62\x34\x34\x36\x64\x12\x32\x0a\x03\x75\x70\x63\x12".to_vec(),
            b"\x17\x0a\x04\x75\x73\x65\x72\x10\x03\x1a\x0a\x12\x08\x00\x00\x00".to_vec(),
            b"\x00\x00\x00\xf0\x3f\x22\x01\x00\x12\x10\x0a\x04\x74\x69\x6d\x65".to_vec(),
            b"\x10\x04\x1a\x03\x0a\x01\x64\x22\x01\x00\x18\x01\x04\x18\x63\x6f".to_vec(),
            b"\x6e\x74\x65\x6e\x74\x2d\x74\x79\x70\x65\xa4\x01\x61\x70\x70\x6c".to_vec(),
            b"\x69\x63\x61\x74\x69\x6f\x6e\x2f\x78\x2d\x70\x72\x6f\x74\x6f\x62".to_vec(),
            b"\x75\x66\x3b\x20\x73\x63\x68\x65\x6d\x61\x3d\x22\x69\x6e\x66\x6c".to_vec(),
            b"\x75\x78\x64\x61\x74\x61\x2e\x69\x6f\x78\x2e\x77\x72\x69\x74\x65".to_vec(),
            b"\x5f\x62\x75\x66\x66\x65\x72\x2e\x76\x31\x2e\x57\x72\x69\x74\x65".to_vec(),
            b"\x42\x75\x66\x66\x65\x72\x50\x61\x79\x6c\x6f\x61\x64\x22\x1a\x69".to_vec(),
            b"\x6f\x78\x2d\x6e\x61\x6d\x65\x73\x70\x61\x63\x65\x12\x6e\x61\x6d".to_vec(),
            b"\x65\x73\x70\x61\x63\x65".to_vec(),
        ]
        .concat();

        let actual = RecordBatch::read(&mut Cursor::new(data.clone())).unwrap();
        let expected = RecordBatch {
            base_offset: 0,
            partition_leader_epoch: 0,
            last_offset_delta: 0,
            first_timestamp: 1643879633398,
            max_timestamp: 1643879633398,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records: ControlBatchOrRecords::Records(vec![Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: None,
                value: Some(vec![
                    10, 101, 10, 47, 116, 101, 115, 116, 95, 116, 111, 112, 105, 99, 95, 51, 55,
                    51, 57, 56, 102, 56, 100, 45, 57, 53, 102, 56, 45, 52, 52, 101, 101, 45, 56,
                    51, 97, 52, 45, 52, 100, 48, 99, 53, 57, 50, 98, 52, 52, 54, 100, 18, 50, 10,
                    3, 117, 112, 99, 18, 23, 10, 4, 117, 115, 101, 114, 16, 3, 26, 10, 18, 8, 0, 0,
                    0, 0, 0, 0, 240, 63, 34, 1, 0, 18, 16, 10, 4, 116, 105, 109, 101, 16, 4, 26, 3,
                    10, 1, 100, 34, 1, 0, 24, 1,
                ]),
                headers: vec![
                    RecordHeader {
                        key: b"content-type".to_vec(),
                        value: Some(br#"application/x-protobuf; schema="influxdata.iox.write_buffer.v1.WriteBufferPayload""#.to_vec()),
                    },
                    RecordHeader {
                        key: b"iox-namespace".to_vec(),
                        value: Some(b"namespace".to_vec()),
                    },
                ],
            }]),
            compression: RecordBatchCompression::NoCompression,
            is_transactional: false,
            timestamp_type: RecordBatchTimestampType::CreateTime,
        };
        assert_eq!(actual, expected);

        let mut data2 = vec![];
        actual.write(&mut data2).unwrap();
        assert_eq!(data, data2);
    }

    /// Vejas patch (ADR-0044): batches the Java producer of Apache Kafka 3.7.2
    /// wrote (its console producer, three lines in one batch), as the broker
    /// stored them. lz4-java and zstd-jni compressed them; lz4_flex and ruzstd
    /// read them, then write them again. Each record has a key, a value and the
    /// header eventType twice.
    const JAVA_LZ4: &str = "\
        0000000000000000000000aa0000000002ca027456000300000002000001a227\
        964301000001a22796433200000000000000020000000000000000000304224d\
        186040826a000000f7158c010000000a7372762d300e7b226e223a307d061265\
        76656e74547970650a6c6f67696e1000f10f617564697420782d636f7272656c\
        6174696f6e2d69640463308c010062024800123148001f314800221031480011\
        044800123248001f3248001e50696404633200000000\
    ";

    const JAVA_ZSTD: &str = "\
        00000000000000000000009c0000000002ed3f7a72000400000002000001a227\
        965cfd000001a227965d3600000000000000040000000000000000000328b52f\
        fd0058fc020094048c010000000a7372762d300e7b226e223a307d0612657665\
        6e74547970650a6c6f67696e617564697420782d636f7272656c6174696f6e2d\
        69640463308c010072023131310432323208000247001e680656113807c85c42\
        cb9c789201010000\
    ";

    fn from_hex(s: &str) -> Vec<u8> {
        let s: String = s.split_whitespace().collect();
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    fn check_java_batch(hex: &str, compression: RecordBatchCompression) {
        let data = from_hex(hex);
        let actual = RecordBatch::read(&mut Cursor::new(data)).unwrap();
        assert_eq!(actual.compression, compression);
        assert_eq!(actual.timestamp_type, RecordBatchTimestampType::CreateTime);
        let records = match &actual.records {
            ControlBatchOrRecords::Records(records) => records,
            ControlBatchOrRecords::ControlBatch(_) => panic!("a control batch"),
        };
        assert_eq!(records.len(), 3);
        for (n, record) in records.iter().enumerate() {
            assert_eq!(record.offset_delta, n as i32);
            assert_eq!(record.key, Some(format!("srv-{n}").into_bytes()));
            assert_eq!(record.value, Some(format!(r#"{{"n":{n}}}"#).into_bytes()));
            let headers: Vec<(&[u8], Option<Vec<u8>>)> = record
                .headers
                .iter()
                .map(|h| (h.key.as_slice(), h.value.clone()))
                .collect();
            assert_eq!(
                headers,
                vec![
                    (&b"eventType"[..], Some(b"login".to_vec())),
                    (&b"eventType"[..], Some(b"audit".to_vec())),
                    (&b"x-correlation-id"[..], Some(format!("c{n}").into_bytes())),
                ]
            );
        }

        // written again by the pure-Rust encoder, and read back the same
        let mut data2 = vec![];
        actual.write(&mut data2).unwrap();
        let actual2 = RecordBatch::read(&mut Cursor::new(data2)).unwrap();
        assert_eq!(actual2, actual);
    }

    const JAVA_ZSTD_L22: &str = "\
        0000000000000000000004680000000002d2f90a63000400000006000001a236\
        5864b6000001a2365864d700000000000000010000000000000000000728b52f\
        fd00885c21001a61ac0f2590a9f4fff3bbbbcbf80b29428a24c92e89842b1979\
        ec2cbb6c6f51fb55db1522838fc75f5aed00e700eb006e4c6892ff99900b8f20\
        d10dd684d514ae77fdb88e504432d0a747c13d99eeb8689dc6770c579b6567ad\
        58ba4ff11184b3e82eb06e300eb5f61d7568df3086e11002c931970b27339cd8\
        b35053233bfcc94413171a83a8e6283cac3b68534ac97aead050a5626d987f28\
        77ad9026cb6ae273393931441cc3c548222769faec732f8c464dc894e12c90dd\
        215be313939b579fa162cbeaaac4a4557ec9aec5c5b7dadcb98b4b0bf508c58a\
        4cc6acb6fcb179f31e979a2cfa0f79a47f56e1fded2552cf4c11318216757003\
        a39346124664b0b1fc91ba417e9f91464abd1deb000b1648a00d6e6e0003060c\
        0eb820f3b4ac6e36120f0ae1f09bd5eb4aa84464047a2248e0805c128c3ab21c\
        da534efb8bc553bd177a7511119a58f65778c6ace1479807ba93eeb1ccf3c113\
        866988d58fa8bd61cea622db2ea4a4b39c86f862d3dc6197d96d642f390c54cd\
        47eb10d7dc4836df0a59b916960b34928754bc11a67cd11e4b9d66515e8ac84a\
        8ca4c0b03ba5375886c5ccb76012b15e89042368911f9e145ba30a9467acde66\
        79960e944d976a675b469e8f7fb53f6abea6c12f85eabab209d7c748a090670a\
        5f70a27f3fe3b19bba6027647c6b4b2bbd6517becd307288cc7752da2d4a25c9\
        51dc702b4cc0a3da9b099b9e8288c6a68c2b299868125287a861d34845c32057\
        b3dc46c678031dd2b8a2cafcb51cb52597182f53e1bdfcf6c91bcd67c4a35321\
        160d74e7fb7458144b920826e38253939882489d8899c1d4b045d069fb4bb4c2\
        d0b4fe44945b52eb8631987be485294b84e3ffb129a1628d7a7dc25f6b4c958a\
        af9cea2941e3e3a07848ed34e8ebe31423abed7bcc9411fbce7b610a81160973\
        d16491c44f2ac82b628da9ce9de3aa4482d1d244416304d98c7b197e3ce32b24\
        67d6b4f91eb1d31fd7595bd4fe3965dba03bf657c2c9022bc12034d5f15b01fb\
        c914d59a4e797a2d9abbda0e7ca84c43257a527d080f142081030e384080040d\
        34d0c0000f1e3c10c08103070154a0c05bd0d5364060bf01040d1c7cfb5c0304\
        1880a00177030a2660008008180406d0b14265182f2a2cca842328847ac61fc6\
        354ec2e4fb1d078196b33625536eccae220989531c0a14469e8310b4c6d2217f\
        3ef7b0f880923df6186c95ba60fce612ab0405364c21d1e7e328be9c281d73d9\
        5f6419a7885abd6721e82d2b74cb53ad065561e7c73345a8927e8a07379ee179\
        ea804240f3f248e274639b9376149cdc62b986aed6561b037a607252f9d848a4\
        02546d9138f698e1e8ff211f9419fc04dbf75239b894316bc5202459af3de318\
        5cab25b1354d0a75a982bd6ec8e527595388f438041ca8206ae5941f65241d60\
        83542b638068a6e57fddffcfdc0d64a48bfc2a254252f0a125568e1c7f155bde\
        3d6db6acb4a109a4b9bd73a897ed706b01010000\
    ";

    /// Vejas patch (ADR-0044): a batch the Java producer of Apache Kafka
    /// 4.4.0 wrote at zstd level 22 (its console producer, seven lines in one
    /// batch): zstd-jni declares a window of 128 MiB. The first and the last
    /// values are the same 1,500 letters, so the last is a match 1.7 KB back.
    /// It reads whole with its window cut to the least budget it fits in, and
    /// is refused by one byte less.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_java_level_22_reads_with_its_window_cut() {
        let batch = from_hex(JAVA_ZSTD_L22);
        assert_eq!(batch[HEADER + 5], 17 << 3, "a window of 128 MiB");
        let all = DecodeBudget::unbounded();
        let read = RecordBatch::read_within(&mut Cursor::new(&batch), &all).unwrap();
        let ControlBatchOrRecords::Records(records) = &read.records else {
            panic!("a control batch");
        };
        assert_eq!(records.len(), 7);
        for (n, record) in records.iter().enumerate() {
            assert_eq!(record.key, Some(format!("order-{}", n + 1).into_bytes()));
        }
        assert_eq!(records[0].value.as_ref().map(Vec::len), Some(1500));
        assert_eq!(records[6].value, records[0].value);

        let needed = all.used.get();
        let fits = RecordBatch::read_within(&mut Cursor::new(&batch), &DecodeBudget::new(needed));
        assert_eq!(fits.unwrap(), read);
        let refusal = refused_by_limit(&batch, needed - 1, "one byte short");
        assert_eq!(refusal.limit, needed - 1);
    }

    #[cfg(feature = "compression-lz4")]
    #[test]
    fn test_decode_java_fixture_lz4() {
        check_java_batch(JAVA_LZ4, RecordBatchCompression::Lz4);
    }

    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_decode_java_fixture_zstd() {
        check_java_batch(JAVA_ZSTD, RecordBatchCompression::Zstd);
    }

    /// Vejas patch (ADR-0044): the batch header's length; the compressed
    /// records start after it.
    const HEADER: usize = 61;

    /// Vejas patch (ADR-0044): `batch` with its length and its CRC32C computed
    /// again, as a producer that means harm, or a proxy with a bug, would send
    /// it. A change to the records then reaches the decoder; without this, the
    /// batch's CRC check refuses it first.
    fn reseal(mut batch: Vec<u8>) -> Vec<u8> {
        // baseOffset (8) and batchLength (4), partitionLeaderEpoch (4) and
        // magic (1), then the CRC (4) of every byte after it
        let len = i32::try_from(batch.len() - 12).unwrap();
        batch[8..12].copy_from_slice(&len.to_be_bytes());
        let crc = crc32c::crc32c(&batch[21..]);
        batch[17..21].copy_from_slice(&crc.to_be_bytes());
        batch
    }

    /// Vejas patch (ADR-0044): reads `batch`, sealed again, and returns the
    /// error that refuses it. Its CRC is right, so a decoder refused it.
    fn refused(batch: Vec<u8>, what: &str) -> String {
        let err = RecordBatch::read(&mut Cursor::new(reseal(batch)))
            .err()
            .unwrap_or_else(|| panic!("{what}: read as a whole batch"))
            .to_string();
        assert!(!err.contains("CRC error"), "{what}: {err}");
        err
    }

    /// Vejas patch (ADR-0044): a broken frame is an error, not a panic or a
    /// short read, in both pure-Rust decoders. Each batch is sealed again
    /// once a byte is flipped, so the decoder sees the broken frame: at its
    /// magic number, in its first block and in its last bytes. In LZ4 those
    /// are the EndMark, which then reads as the header of a block that never
    /// comes.
    #[cfg(all(feature = "compression-lz4", feature = "compression-zstd"))]
    #[test]
    fn test_decode_corrupt_java_fixtures() {
        for (hex, name) in [(JAVA_LZ4, "lz4"), (JAVA_ZSTD, "zstd")] {
            let data = from_hex(hex);
            // sealed again but whole, the batch still reads
            RecordBatch::read(&mut Cursor::new(reseal(data.clone()))).unwrap();
            for at in [HEADER, HEADER + 9, data.len() - 3] {
                let mut corrupt = data.clone();
                corrupt[at] ^= 0x5a;
                let err = refused(corrupt, &format!("{name}: byte {at} flipped"));
                if name == "lz4" && at == data.len() - 3 {
                    assert!(err.contains("LZ4 frame cut short"), "{err}");
                }
            }
        }
    }

    /// Vejas patch (ADR-0044): an LZ4 frame that stops short of its EndMark is
    /// refused, as liblz4 refused it. lz4_flex alone reads the end of the input
    /// as the end of the frame.
    #[cfg(feature = "compression-lz4")]
    #[test]
    fn test_lz4_frame_without_its_end_mark_is_refused() {
        let data = from_hex(JAVA_LZ4);
        // the Java producer declares no content checksum: its frame ends with
        // the EndMark, four zero bytes
        assert_eq!(data[data.len() - 4..], [0, 0, 0, 0]);
        for cut in 1..=4 {
            let what = format!("the EndMark's last {cut} bytes cut off");
            let err = refused(data[..data.len() - cut].to_vec(), &what);
            assert!(err.contains("LZ4 frame cut short"), "{what}: {err}");
        }
    }

    /// Vejas patch (ADR-0044): an LZ4 frame that declares a content checksum
    /// reads only when the checksum is there and its data matches it. The Java
    /// producer declares none; other producers may.
    #[cfg(feature = "compression-lz4")]
    #[test]
    fn test_lz4_content_checksum_is_checked() {
        use lz4_flex::frame::{BlockMode, FrameDecoder, FrameEncoder, FrameInfo};

        let java = from_hex(JAVA_LZ4);
        let mut records = vec![];
        FrameDecoder::new(&java[HEADER..])
            .read_to_end(&mut records)
            .unwrap();
        // the Java batch's records, framed again with a content checksum
        let info = FrameInfo::new()
            .block_mode(BlockMode::Independent)
            .content_checksum(true);
        let mut encoder = FrameEncoder::with_frame_info(info, vec![]);
        encoder.write_all(&records).unwrap();
        let frame = encoder.finish().unwrap();
        let batch = |frame: &[u8]| [&java[..HEADER], frame].concat();

        let whole = RecordBatch::read(&mut Cursor::new(reseal(batch(&frame)))).unwrap();
        assert_eq!(
            whole,
            RecordBatch::read(&mut Cursor::new(java.clone())).unwrap()
        );

        // the checksum is the frame's last four bytes, after the EndMark
        let mut wrong = frame.clone();
        *wrong.last_mut().unwrap() ^= 0xff;
        refused(batch(&wrong), "a wrong content checksum");
        for (cut, what) in [(4, "the checksum cut off"), (8, "the EndMark too")] {
            let err = refused(batch(&frame[..frame.len() - cut]), what);
            assert!(err.contains("LZ4 frame cut short"), "{what}: {err}");
        }
    }

    /// Vejas patch (ADR-0044): a zstd frame that carries a content checksum
    /// reads only when its data matches it. The client writes one in each
    /// frame (ruzstd's `hash` feature); the Java producer writes none.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_zstd_content_checksum_is_checked() {
        let java = RecordBatch::read(&mut Cursor::new(from_hex(JAVA_ZSTD))).unwrap();
        let mut ours = vec![];
        java.write(&mut ours).unwrap();
        // the magic number, then the frame header descriptor: its bit 2 says
        // the frame ends with a content checksum
        assert_eq!(ours[HEADER..HEADER + 4], [0x28, 0xb5, 0x2f, 0xfd]);
        assert_ne!(ours[HEADER + 4] & 0x04, 0, "the client wrote no checksum");
        assert_eq!(
            RecordBatch::read(&mut Cursor::new(ours.clone())).unwrap(),
            java
        );

        // the checksum is the frame's last four bytes
        let mut wrong = ours.clone();
        *wrong.last_mut().unwrap() ^= 0xff;
        let err = refused(wrong, "a wrong content checksum");
        assert!(err.contains("content checksum does not match"), "{err}");
        refused(ours[..ours.len() - 4].to_vec(), "the checksum cut off");
    }

    /// Vejas patch (ADR-0044): a frame that holds more records than its batch
    /// header counts is refused, not read short. The Java producer writes no
    /// content checksum, so in its frames this check is the only one that
    /// sees it.
    #[cfg(all(feature = "compression-lz4", feature = "compression-zstd"))]
    #[test]
    fn test_records_past_the_batch_count_are_refused() {
        for (hex, codec) in [(JAVA_LZ4, "LZ4"), (JAVA_ZSTD, "zstd")] {
            let mut data = from_hex(hex);
            // the record count is the header's last field
            let count = i32::from_be_bytes(data[HEADER - 4..HEADER].try_into().unwrap());
            assert!(count > 0, "{codec}: {count} records");
            data[HEADER - 4..HEADER].copy_from_slice(&(count - 1).to_be_bytes());
            let what = format!("{codec}: {count} records under a count of {}", count - 1);
            let err = refused(data, &what);
            assert!(
                err.contains(&format!("Data left in {codec} block")),
                "{what}: {err}"
            );
        }
    }

    /// Vejas patch (ADR-0044): reads `batch` with a budget of `limit` bytes,
    /// and returns the limit that refused it.
    fn refused_by_limit(batch: &[u8], limit: usize, what: &str) -> DecodeLimitExceeded {
        let err = RecordBatch::read_within(&mut Cursor::new(batch), &DecodeBudget::new(limit))
            .err()
            .unwrap_or_else(|| panic!("{what}: read within {limit} bytes"));
        DecodeLimitExceeded::find(&err).unwrap_or_else(|| panic!("{what}: refused for {err}"))
    }

    /// Vejas patch (ADR-0044): a batch of one record whose value is
    /// `value_len` bytes of `A`, written by the client in `compression`.
    fn one_big_value(compression: RecordBatchCompression, value_len: usize) -> Vec<u8> {
        let batch = RecordBatch {
            base_offset: 0,
            partition_leader_epoch: 0,
            last_offset_delta: 0,
            first_timestamp: 0,
            max_timestamp: 0,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records: ControlBatchOrRecords::Records(vec![Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: None,
                value: Some(vec![b'A'; value_len]),
                headers: vec![],
            }]),
            compression,
            is_transactional: false,
            timestamp_type: RecordBatchTimestampType::CreateTime,
        };
        let mut data = vec![];
        batch.write(&mut data).unwrap();
        data
    }

    /// Vejas patch (ADR-0044): a fetch holds its records once. Upstream read a
    /// value, a list of records and a list of headers in blocks of 10 MiB,
    /// then copied them into one vector, and copied each batch to check its
    /// CRC: a value of 60 MiB took 180 MiB uncompressed, 120 MiB in LZ4, and
    /// 660,000 empty records 113 MiB (the second review of #90). Each is
    /// allocated whole now, once the budget let it through, and a batch is
    /// read where it lies.
    #[test]
    fn test_a_fetch_holds_its_records_once() {
        use crate::protocol::test_utils::heap;
        const MIB: usize = 1024 * 1024;
        let written = |compression: RecordBatchCompression, records: Vec<Record>| {
            let mut data = vec![];
            RecordBatch {
                base_offset: 0,
                partition_leader_epoch: 0,
                last_offset_delta: i32::try_from(records.len()).unwrap() - 1,
                first_timestamp: 0,
                max_timestamp: 0,
                producer_id: -1,
                producer_epoch: -1,
                base_sequence: -1,
                records: ControlBatchOrRecords::Records(records),
                compression,
                is_transactional: false,
                timestamp_type: RecordBatchTimestampType::CreateTime,
            }
            .write(&mut data)
            .unwrap();
            data
        };
        let empty = |offset_delta: i32, headers: usize| Record {
            timestamp_delta: 0,
            offset_delta,
            key: None,
            value: None,
            headers: (0..headers)
                .map(|_| RecordHeader {
                    key: vec![],
                    value: Some(vec![]),
                })
                .collect(),
        };
        #[cfg(feature = "compression-lz4")]
        let compressed = RecordBatchCompression::Lz4;
        #[cfg(not(feature = "compression-lz4"))]
        let compressed = RecordBatchCompression::NoCompression;

        let value = 24 * MIB;
        let n_records = 300_000;
        let n_headers = 250_000;
        let cases = [
            (
                "a value of 24 MiB, uncompressed",
                one_big_value(RecordBatchCompression::NoCompression, value),
                value,
            ),
            (
                "a value of 24 MiB, compressed",
                one_big_value(compressed, value),
                value,
            ),
            (
                "300,000 empty records",
                written(compressed, (0..n_records).map(|i| empty(i, 0)).collect()),
                300_000 * std::mem::size_of::<Record>(),
            ),
            (
                "a record of 250,000 empty headers",
                written(compressed, vec![empty(0, n_headers)]),
                250_000 * std::mem::size_of::<RecordHeader>(),
            ),
            #[cfg(feature = "compression-zstd")]
            (
                "a value of 24 MiB, zstd",
                one_big_value(RecordBatchCompression::Zstd, value),
                value,
            ),
        ];
        for (what, batch, held) in cases {
            let (read, peak) = heap::peak(|| read_record_set(&batch, &DecodeBudget::new(32 * MIB), None));
            let read = read.unwrap();
            assert!(read.refused.is_empty() && read.stopped.is_none(), "{what}");
            assert!(
                peak <= held + MIB,
                "{what}: {:.1} MiB for {:.1} MiB of records",
                peak as f64 / MIB as f64,
                held as f64 / MIB as f64
            );
        }
    }

    /// Vejas patch (ADR-0044): a batch whose records would take more than its
    /// budget once decoded is refused, in each codec, and so is one that
    /// declares more than the budget before it is decoded (snappy).
    #[test]
    fn test_a_batch_past_the_decode_limit_is_refused_in_each_codec() {
        const MIB: usize = 1024 * 1024;
        for compression in [
            RecordBatchCompression::NoCompression,
            #[cfg(feature = "compression-gzip")]
            RecordBatchCompression::Gzip,
            #[cfg(feature = "compression-lz4")]
            RecordBatchCompression::Lz4,
            #[cfg(feature = "compression-snappy")]
            RecordBatchCompression::Snappy,
            #[cfg(feature = "compression-zstd")]
            RecordBatchCompression::Zstd,
        ] {
            let what = format!("{compression:?}");
            let batch = one_big_value(compression, 4 * MIB);
            // the batch reads within a budget that holds it
            RecordBatch::read_within(&mut Cursor::new(&batch), &DecodeBudget::new(5 * MIB))
                .unwrap_or_else(|e| panic!("{what}: {e}"));
            let refusal = refused_by_limit(&batch, MIB, &what);
            assert_eq!(refusal, DecodeLimitExceeded { limit: MIB }, "{what}");
        }
    }

    /// Vejas patch (ADR-0044): what the header of a hand-made zstd frame
    /// declares.
    #[cfg(feature = "compression-zstd")]
    #[derive(Debug, Clone, Copy)]
    enum ZstdHeader {
        /// No content size, and a window of 2 to this power.
        Window(u8),
        /// No content size, and this Window_Descriptor.
        Descriptor(u8),
        /// The Single_Segment_flag, and this content size on four bytes.
        SingleSegment(i64),
        /// The Single_Segment_flag, and the frame's own content size.
        SingleSegmentWhole,
    }

    /// Vejas patch (ADR-0044): the reviews' zstd bomb, by hand: one record
    /// whose value is `value_len` bytes of `A`, in RLE blocks of 128 KiB: 4
    /// bytes on the wire for each 128 KiB of value.
    #[cfg(feature = "compression-zstd")]
    fn rle_zstd_batch(value_len: usize, header: ZstdHeader) -> Vec<u8> {
        rle_zstd_records(&[value_len], header)
    }

    /// Vejas patch (ADR-0044): a record for each of `values`, as
    /// [`rle_zstd_batch`] writes one.
    #[cfg(feature = "compression-zstd")]
    fn rle_zstd_records(values: &[usize], header: ZstdHeader) -> Vec<u8> {
        // each record's head in a raw block, its value in RLE blocks, then
        // its header count in a raw block
        let mut pieces: Vec<(u32, Vec<u8>, usize)> = vec![];
        for (offset_delta, value_len) in values.iter().copied().enumerate() {
            let mut head = vec![];
            Int8(0).write(&mut head).unwrap(); // attributes
            Varlong(0).write(&mut head).unwrap(); // timestampDelta
            Varint(i32::try_from(offset_delta).unwrap())
                .write(&mut head)
                .unwrap();
            Varint(-1).write(&mut head).unwrap(); // no key
            Varint(i32::try_from(value_len).unwrap())
                .write(&mut head)
                .unwrap();
            let record_len = head.len() + value_len + 1; // and the header count
            let mut record = vec![];
            Varint(i32::try_from(record_len).unwrap())
                .write(&mut record)
                .unwrap();
            record.extend(head);
            let n = record.len();
            pieces.push((0, record, n));
            let mut left = value_len;
            while left > 0 {
                let n = left.min(128 * 1024);
                pieces.push((1, vec![b'A'], n));
                left -= n;
            }
            pieces.push((0, vec![0], 1)); // no headers
        }
        let content: usize = pieces.iter().map(|(_, _, size)| size).sum();

        let block = |last: bool, kind: u32, size: usize| -> [u8; 3] {
            let h = u32::from(last) | (kind << 1) | ((size as u32) << 3);
            [h as u8, (h >> 8) as u8, (h >> 16) as u8]
        };
        let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd];
        match header {
            ZstdHeader::Window(log) => frame.extend([0x00, (log - 10) << 3]),
            ZstdHeader::Descriptor(descriptor) => frame.extend([0x00, descriptor]),
            ZstdHeader::SingleSegment(size) => {
                frame.push(0xa0);
                frame.extend((size as u32).to_le_bytes());
            }
            ZstdHeader::SingleSegmentWhole => {
                frame.push(0xa0);
                frame.extend(u32::try_from(content).unwrap().to_le_bytes());
            }
        }
        let last = pieces.len() - 1;
        for (i, (kind, bytes, size)) in pieces.into_iter().enumerate() {
            frame.extend(block(i == last, kind, size));
            frame.extend(bytes);
        }

        // a batch header of these records, zstd, then the frame
        let n_records = i32::try_from(values.len()).unwrap();
        let mut batch = vec![0u8; HEADER];
        batch[21..23].copy_from_slice(&4i16.to_be_bytes());
        batch[23..27].copy_from_slice(&(n_records - 1).to_be_bytes());
        batch[43..53].fill(0xff); // producerId -1, producerEpoch -1
        batch[53..57].copy_from_slice(&(-1i32).to_be_bytes());
        batch[57..61].copy_from_slice(&n_records.to_be_bytes());
        batch[16] = 2; // magic
        batch.extend(frame);
        let batch = reseal(batch);
        assert!(content > 0);
        batch
    }

    /// Vejas patch (ADR-0044): the bomb of the review of PR #83. Upstream, and
    /// this client before the limit, read 64 MiB, or 1 GiB, from it; now the
    /// default limit refuses it once 64 MiB are decoded.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_the_zstd_bomb_is_refused() {
        const MIB: usize = 1024 * 1024;
        let bomb = rle_zstd_batch(65 * MIB, ZstdHeader::Window(17));
        assert!(bomb.len() < 2_200, "{} bytes on the wire", bomb.len());
        let err = RecordBatch::read(&mut Cursor::new(&bomb)).unwrap_err();
        assert_eq!(
            DecodeLimitExceeded::find(&err),
            Some(DecodeLimitExceeded {
                limit: DEFAULT_MAX_DECODED_BYTES
            }),
            "{err}"
        );

        // a smaller one reads whole within a budget that holds it, and is
        // refused by one that does not
        let small = rle_zstd_batch(2 * MIB, ZstdHeader::Window(17));
        RecordBatch::read_within(&mut Cursor::new(&small), &DecodeBudget::new(3 * MIB)).unwrap();
        refused_by_limit(&small, MIB, "2 MiB in a budget of 1 MiB");
    }

    /// Vejas patch (ADR-0044): ruzstd hands out nothing until it holds more
    /// than one window, and the budget is charged what it hands out. A frame
    /// that declared a window of 128 MiB and held more took about 192 MiB
    /// whatever the budget (the second review of #90). Its window is now cut
    /// to what is left of the budget, so it takes about the budget, and half
    /// as much again for a moment while ruzstd's buffer doubles: measured
    /// 2.0, 12.5 and 96.5 MiB at budgets of 1, 8 and 64 MiB. A single-segment
    /// frame, whose window is its content size, is refused before anything is
    /// decoded when that size is past the budget.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_a_zstd_window_past_the_budget_is_cut_to_it() {
        use crate::protocol::test_utils::heap;
        const MIB: usize = 1024 * 1024;
        let bomb = rle_zstd_batch(129 * MIB, ZstdHeader::Window(27));
        assert!(bomb.len() < 4_300, "{} bytes on the wire", bomb.len());
        let single_segment = |size: usize| {
            rle_zstd_batch(
                size,
                ZstdHeader::SingleSegment(i64::try_from(size + 10).unwrap()),
            )
        };
        for (batch, what) in [
            (bomb, "a window of 128 MiB"),
            // ruzstd decodes frames of 128 MiB at most: this one it refuses
            (single_segment(129 * MIB), "a single segment of 129 MiB"),
            (single_segment(100 * MIB), "a single segment of 100 MiB"),
        ] {
            for budget in [MIB, 8 * MIB, DEFAULT_MAX_DECODED_BYTES] {
                let (read, peak) =
                    heap::peak(|| read_record_set(&batch, &DecodeBudget::new(budget), None));
                let unread = read.unwrap().refused.pop().expect("refused").batch;
                assert_eq!(
                    DecodeLimitExceeded::find(&unread.error),
                    Some(DecodeLimitExceeded { limit: budget }),
                    "{what}: {}",
                    unread.error
                );
                // the margin: ruzstd's buffer doubles, and holds the old one
                // and the new one for a moment
                assert!(
                    peak <= budget + budget / 2 + MIB,
                    "{what}: {:.1} MiB at a budget of {} MiB",
                    peak as f64 / MIB as f64,
                    budget / MIB
                );
            }
        }

        // after a batch that took half the budget, the window is cut to the
        // half that is left: what the fetch holds stays within the margin
        let half = rle_zstd_batch(32 * MIB - 64, ZstdHeader::Window(17));
        let set = [half, rle_zstd_batch(129 * MIB, ZstdHeader::Window(27))].concat();
        let budget = DEFAULT_MAX_DECODED_BYTES;
        let (read, peak) = heap::peak(|| read_record_set(&set, &DecodeBudget::new(budget), None));
        let read = read.unwrap();
        assert_eq!(read.batches.len(), 1);
        // past what the first batch left: the next fetch reads it first
        let unread = read.stopped.expect("stopped");
        assert!(
            DecodeLimitExceeded::find(&unread.error).is_some(),
            "{}",
            unread.error
        );
        assert!(
            peak <= budget + budget / 2 + MIB,
            "after half the budget: {:.1} MiB",
            peak as f64 / MIB as f64
        );
    }

    /// Vejas patch (ADR-0044): a frame whose window was cut to the budget and
    /// that the decoder then fails needed more than what was left of it, and
    /// is refused by the budget. Here a block of 4 KiB in a window cut to 1
    /// KiB: a block may not hold more than its window.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_a_decoder_error_in_a_cut_window_is_the_budgets() {
        let batch = rle_zstd_batch(4096, ZstdHeader::Window(27));
        let refusal = refused_by_limit(&batch, 1024, "a block of 4 KiB in a window of 1 KiB");
        assert_eq!(refusal.limit, 1024);
        // with the budget it needs, it reads
        RecordBatch::read_within(&mut Cursor::new(&batch), &DecodeBudget::new(8192)).unwrap();
    }

    /// Vejas patch (ADR-0044): the window a frame declares is cut to the
    /// smallest window its descriptor can declare that holds what is left of
    /// the budget, and only when it declares more. Nothing else in the frame
    /// changes, and a frame of another kind passes untouched.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_the_window_descriptor_is_cut_to_what_is_left() {
        const MIB: usize = 1024 * 1024;
        let pass = |frame: &[u8], left: usize| -> (Vec<u8>, Option<(u64, u64)>, Option<u64>) {
            let mut start = FrameStart::new(Cursor::new(frame.to_vec()), left);
            let mut out = vec![];
            // in pieces of 3 bytes, as a decoder may read
            let mut piece = [0u8; 3];
            loop {
                let n = start.read(&mut piece).unwrap();
                if n == 0 {
                    break;
                }
                out.extend(&piece[..n]);
            }
            (out, start.cut, start.content_size())
        };
        let magic = [0x28, 0xb5, 0x2f, 0xfd];
        let frame = |descriptor: u8, window: u8| -> Vec<u8> {
            [&magic[..], &[descriptor, window], &[1, 2, 3, 4, 5, 6]].concat()
        };
        for (declared, left, expected, window) in [
            (17 << 3, 64 * MIB, 16 << 3, 64 * MIB),
            (17 << 3, 64 * MIB + 1, (16 << 3) | 1, 72 * MIB),
            (17 << 3, 1025, 1, 1152),
            (17 << 3, 0, 0, 1024),
            (17 << 3, 1024, 0, 1024),
            ((11 << 3) | 7, 3 * MIB, (11 << 3) | 4, 3 * MIB),
        ] {
            let (out, cut, _) = pass(&frame(0x00, declared), left);
            assert_eq!(out, frame(0x00, expected), "{declared:#x} with {left} left");
            assert_eq!(cut, Some((zstd_window_size(declared), window as u64)));
            assert_eq!(zstd_window_size(expected), window as u64);
        }
        // no more than what is left, or than the smallest window that holds
        // it: unchanged
        for (declared, left) in [(11 << 3, 2 * MIB), (11 << 3, 64 * MIB), (0, 0), (1, 1025)] {
            let (out, cut, _) = pass(&frame(0x00, declared), left);
            assert_eq!(out, frame(0x00, declared));
            assert_eq!(cut, None);
        }
        // a single segment has no window descriptor: its first byte is the
        // content size (flag 0), or the size less 256 on two bytes (flag 1)
        let (out, cut, size) = pass(&frame(0x20, 0xc8), 0);
        assert_eq!((out, cut, size), (frame(0x20, 0xc8), None, Some(0xc8)));
        let (out, cut, size) = pass(&frame(0x60, 0x10), 0);
        assert_eq!(
            (out, cut, size),
            (frame(0x60, 0x10), None, Some(0x0110 + 256))
        );
        // a window, then a dictionary id of one byte, then a content size of
        // four bytes
        let (out, _, size) = pass(&frame(0x81, 17 << 3), 0);
        assert_eq!(out[5], 0);
        assert_eq!(size, Some(0x0504_0302));
        // a skippable frame
        let skippable = [&[0x50, 0x2a, 0x4d, 0x18][..], &[0, 17 << 3, 0, 0]].concat();
        assert_eq!(pass(&skippable, 0), (skippable, None, None));
    }

    /// Vejas patch (ADR-0044): a zstd frame whose header declares a content
    /// size reads only when it holds that much, as libzstd reads it. ruzstd
    /// alone does not compare. A frame that declares more than the budget is
    /// refused before it is decoded.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_zstd_declared_content_size_is_compared() {
        let value_len = 256 * 1024;
        // the record's length, its head and the header count, as built above
        let content = |batch: &[u8]| -> i64 {
            let mut frame = vec![];
            ruzstd::decoding::StreamingDecoder::new(&batch[HEADER..])
                .unwrap()
                .read_to_end(&mut frame)
                .unwrap();
            frame.len() as i64
        };
        let actual = content(&rle_zstd_batch(value_len, ZstdHeader::Window(17)));
        RecordBatch::read(&mut Cursor::new(rle_zstd_batch(
            value_len,
            ZstdHeader::SingleSegment(actual),
        )))
        .unwrap();
        for declared in [actual + 1, actual - 1] {
            let what = format!("{actual} bytes declared as {declared}");
            let err = RecordBatch::read(&mut Cursor::new(rle_zstd_batch(
                value_len,
                ZstdHeader::SingleSegment(declared),
            )))
            .err()
            .unwrap_or_else(|| panic!("{what}: read"))
            .to_string();
            assert!(err.contains("declares"), "{what}: {err}");
        }
        let refusal = refused_by_limit(
            &rle_zstd_batch(value_len, ZstdHeader::SingleSegment(actual)),
            value_len / 2,
            "declared past the budget",
        );
        assert_eq!(refusal.limit, value_len / 2);
    }

    /// Vejas patch (ADR-0044): a record is charged the memory it takes, not
    /// only its bytes: an empty record is 7 bytes on the wire and 88 in
    /// memory, an empty header 2 and 48. A batch of many is refused by a
    /// budget its bytes fit in.
    #[test]
    fn test_records_and_headers_are_charged_their_size_in_memory() {
        let batch = |records: Vec<Record>| {
            let mut data = vec![];
            RecordBatch {
                base_offset: 0,
                partition_leader_epoch: 0,
                last_offset_delta: records.len() as i32 - 1,
                first_timestamp: 0,
                max_timestamp: 0,
                producer_id: -1,
                producer_epoch: -1,
                base_sequence: -1,
                records: ControlBatchOrRecords::Records(records),
                compression: RecordBatchCompression::NoCompression,
                is_transactional: false,
                timestamp_type: RecordBatchTimestampType::CreateTime,
            }
            .write(&mut data)
            .unwrap();
            data
        };
        let empty = |offset_delta: i32, headers: usize| Record {
            timestamp_delta: 0,
            offset_delta,
            key: None,
            value: None,
            headers: (0..headers)
                .map(|_| RecordHeader {
                    key: vec![],
                    value: Some(vec![]),
                })
                .collect(),
        };
        const LIMIT: usize = 1024 * 1024;

        let records = batch((0..20_000).map(|n| empty(n % 64, 0)).collect());
        assert!(records.len() < LIMIT / 4, "{} bytes", records.len());
        refused_by_limit(&records, LIMIT, "20,000 empty records");

        let headers = batch(vec![empty(0, 40_000)]);
        assert!(headers.len() < LIMIT / 4, "{} bytes", headers.len());
        refused_by_limit(&headers, LIMIT, "40,000 empty headers");
    }

    /// Vejas patch (ADR-0044): the count that sizes the batches' list stops
    /// at a length no batch has, below the 49 bytes of a header with no
    /// record, so a response of short entries reserves nothing for them.
    /// Counted, 1 MiB of entries of 12 bytes reserved 7 MiB (the review of
    /// #93).
    #[test]
    fn test_short_entries_reserve_no_batch() {
        let smallest = from_hex(
            "00000000000000010000003100000000028fe5ad72003000000000ffffffffffffffff\
             000001a2362c0b8500000000000000070001ffffffff00000000",
        );
        let entry = |len: i32| {
            let mut e = vec![0u8; 12];
            e[8..12].copy_from_slice(&len.to_be_bytes());
            e.resize(12 + usize::try_from(len).unwrap_or(0), 0);
            e
        };
        let many = |e: Vec<u8>, n: usize| e.repeat(n);

        assert_eq!(batch_count(&many(entry(0), 1000)), 0);
        assert_eq!(batch_count(&many(entry(48), 1000)), 0);
        assert_eq!(batch_count(&many(entry(-1), 1000)), 0);
        // a length of 49 may be a batch, and counts
        assert_eq!(batch_count(&many(entry(49), 1000)), 1000);
        assert_eq!(batch_count(&smallest), 1);
        // the count ends at the first short one, as the reading does. The
        // base offset is outside the CRC: each batch is moved past the one
        // before it, as in a log
        let at = |base: i64| {
            let mut batch = smallest.clone();
            batch[..8].copy_from_slice(&base.to_be_bytes());
            batch
        };
        let mut set = [at(1), at(2), at(3)].concat();
        set.extend(many(entry(0), 1000));
        set.extend(at(4));
        assert_eq!(batch_count(&set), 3);
        let read = read_record_set(&set, &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES), None).unwrap();
        assert_eq!(read.batches.len(), 3);
        // a length of 0 frames nothing after it: the reading stops there
        assert_eq!(read.refused.len(), 1);
        assert_eq!(read.refused[0].after, After::Nothing);

        // 1 MiB of entries of 12 bytes: no list for them
        let flood = many(entry(0), 1024 * 1024 / 12);
        let (read, held) = crate::protocol::test_utils::heap::peak(|| {
            read_record_set(&flood, &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES), None)
                .map(|set| set.batches.len())
        });
        assert!(matches!(read, Err(_) | Ok(0)), "{read:?}");
        assert!(held < 64 * 1024, "{held} bytes held for a set of no batch");
    }

    /// Vejas patch (ADR-0044): the budget is the fetch's. Batches that each
    /// fit in it but not all together are read up to the one that would go
    /// past it, and the reading stops there, for the next fetch to read it
    /// first. A batch past it alone is set aside, what its records took is
    /// given back, and the reading goes on past it.
    #[test]
    fn test_the_budget_is_shared_by_the_batches_of_a_record_set() {
        const KIB: usize = 1024;
        let mut set = vec![];
        for base_offset in 0..3 {
            let mut data = one_big_value(RecordBatchCompression::NoCompression, 100 * KIB);
            data[..8].copy_from_slice(&(base_offset as i64).to_be_bytes());
            set.extend(data);
        }
        let read = read_record_set(&set, &DecodeBudget::new(250 * KIB), None).unwrap();
        assert_eq!(read.batches.len(), 2);
        assert!(read.refused.is_empty());
        let unread = read.stopped.expect("the third batch is past the budget");
        assert_eq!((unread.base_offset, unread.last_offset), (2, Some(2)));
        assert!(
            DecodeLimitExceeded::find(&unread.error).is_some(),
            "{}",
            unread.error
        );

        // each past the budget alone: each set aside, none stops the reading
        let read = read_record_set(&set, &DecodeBudget::new(50 * KIB), None).unwrap();
        assert!(read.batches.is_empty() && read.stopped.is_none());
        let set_aside: Vec<(usize, i64, Option<i64>, After)> = read
            .refused
            .iter()
            .map(|r| (r.at, r.batch.base_offset, r.batch.last_offset, r.after))
            .collect();
        assert_eq!(
            set_aside,
            vec![
                (0, 0, Some(0), After::Nothing),
                (0, 1, Some(1), After::Nothing),
                (0, 2, Some(2), After::Nothing)
            ]
        );

        // one past the budget alone, then one within it: the second is read
        // with the whole budget, what the first took given back
        let mut small = one_big_value(RecordBatchCompression::NoCompression, 40 * KIB);
        small[..8].copy_from_slice(&3i64.to_be_bytes());
        let set = [&set[..set.len() / 3], small.as_slice()].concat();
        let read = read_record_set(&set, &DecodeBudget::new(64 * KIB), None).unwrap();
        assert_eq!(read.batches.len(), 1);
        assert_eq!(read.batches[0].base_offset, 3);
        assert_eq!(read.refused.len(), 1);
        assert_eq!((read.refused[0].at, read.refused[0].after), (0, After::Batch(3)));
    }

    /// Vejas patch (ADR-0044): a whole batch whose records end before its
    /// record count is refused, and the batches before it are read. Upstream
    /// took the end of input met inside it for a batch the broker cut short,
    /// and handed out the batches before it with no error.
    #[test]
    fn test_a_whole_batch_whose_records_end_early_is_refused() {
        let first = one_big_value(RecordBatchCompression::NoCompression, 10);
        let mut second = first.clone();
        second[..8].copy_from_slice(&1i64.to_be_bytes());
        // two records counted, one there: the second's length is read past
        // the end of the batch
        second[HEADER - 4..HEADER].copy_from_slice(&2i32.to_be_bytes());
        let second = reseal(second);
        let set = [first.as_slice(), second.as_slice()].concat();

        let read = read_record_set(&set, &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES), None).unwrap();
        assert_eq!(read.batches.len(), 1);
        let refused = &read.refused[0];
        assert_eq!((refused.at, refused.after), (1, After::Nothing));
        let unread = &refused.batch;
        assert_eq!((unread.base_offset, unread.last_offset), (1, Some(1)));

        // a batch the record set ends inside of is one the broker cut short
        let cut = &set[..set.len() - 1];
        let read = read_record_set(cut, &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES), None).unwrap();
        assert_eq!(read.batches.len(), 1);
        assert!(read.refused.is_empty() && read.stopped.is_none());
        // unless it is the first: since fetch v3 the broker sends it whole,
        // so its length field is wrong. It is set aside, with what the
        // record set has of it, and nothing after it is read
        let read = read_record_set(&first[..first.len() - 1], &DecodeBudget::new(1024), None).unwrap();
        assert!(read.batches.is_empty() && read.stopped.is_none());
        let refused = &read.refused[0];
        assert_eq!((read.refused.len(), refused.at, refused.after), (1, 0, After::Nothing));
        let past = LengthPastEnd::find(&refused.batch.error).unwrap();
        assert_eq!((past.size, past.received), (first.len(), first.len() - 1));
        let unread = &refused.batch;
        assert_eq!((unread.base_offset, unread.size, unread.crc_holds), (0, first.len() - 1, false));
        // a record set that ends inside its first length field is an error
        read_record_set(&first[..11], &DecodeBudget::new(1024), None).unwrap_err();
    }

    /// Vejas patch (ADR-0044): a first batch whose length field alone is
    /// wrong, the batch whole in the record set and its CRC holding: its
    /// last offset is given, when the log has it, and nothing after it is
    /// read.
    #[test]
    fn a_first_batch_whose_length_field_goes_past_the_end_is_set_aside() {
        let mut batch = one_big_value(RecordBatchCompression::NoCompression, 10);
        let whole = batch.len();
        let longer = i32::try_from(whole - 12 + 10).unwrap();
        batch[8..12].copy_from_slice(&longer.to_be_bytes());
        for (high_watermark, last) in [(Some(5), Some(0)), (Some(0), None), (None, Some(0))] {
            let read = read_record_set(&batch, &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES), high_watermark).unwrap();
            assert!(read.batches.is_empty());
            let refused = &read.refused[0];
            assert_eq!((read.refused.len(), refused.after), (1, After::Nothing));
            let unread = &refused.batch;
            assert!(unread.crc_holds);
            assert_eq!((unread.last_offset, unread.size), (last, whole), "{high_watermark:?}");
            assert_eq!(
                LengthPastEnd::find(&unread.error),
                Some(LengthPastEnd { size: whole + 10, received: whole })
            );
        }
        // past i32::MAX, and with a valid batch after it in the record set
        batch[8..12].copy_from_slice(&i32::MAX.to_be_bytes());
        let set = [batch.as_slice(), &one_big_value(RecordBatchCompression::NoCompression, 10)].concat();
        let read = read_record_set(&set, &DecodeBudget::new(DEFAULT_MAX_DECODED_BYTES), Some(5)).unwrap();
        assert!(read.batches.is_empty());
        let unread = &read.refused[0].batch;
        assert!(!unread.crc_holds);
        assert_eq!((unread.last_offset, unread.size), (None, set.len()));
    }

    /// A batch of one record at `base`, its records `delta + 1` by its
    /// header, written in place: the base offset is outside the CRC, the
    /// delta under it.
    fn batch_at(base: i64, delta: i32) -> Vec<u8> {
        let mut batch = one_big_value(RecordBatchCompression::NoCompression, 10);
        batch[..8].copy_from_slice(&base.to_be_bytes());
        batch[23..27].copy_from_slice(&delta.to_be_bytes());
        reseal(batch)
    }

    /// The same, its CRC broken.
    fn broken_at(base: i64, delta: i32) -> Vec<u8> {
        let mut batch = batch_at(base, delta);
        let at = batch.len() - 2;
        batch[at] ^= 0xff;
        batch
    }

    fn shape(read: &RecordSet) -> (Vec<i64>, Vec<(usize, i64, After)>) {
        (
            read.batches.iter().map(|b| b.base_offset).collect(),
            read.refused
                .iter()
                .map(|r| (r.at, r.batch.base_offset, r.after))
                .collect(),
        )
    }

    /// Vejas patch (ADR-0044): the reading goes on past a whole batch that
    /// cannot be read, by its length field. Each batch set aside says the
    /// first offset of the next batch whose CRC holds, past those next to it
    /// that cannot be read either. Upstream stopped at it, and the batches
    /// after it were never handed out: the broker sent it first again.
    #[test]
    fn test_the_reading_goes_on_past_a_batch_that_cannot_be_read() {
        let set = [
            batch_at(0, 0),
            broken_at(1, 0),
            batch_at(2, 0),
            broken_at(3, 0),
            // a header that says 40 records, under a CRC that fails
            broken_at(4, 39),
            batch_at(5, 0),
            broken_at(6, 0),
        ]
        .concat();
        let read = read_record_set(&set, &DecodeBudget::new(1024), Some(100)).unwrap();
        assert_eq!(
            shape(&read),
            (
                vec![0, 2, 5],
                vec![
                    (1, 1, After::Batch(2)),
                    (2, 3, After::Batch(5)),
                    (2, 4, After::Batch(5)),
                    (3, 6, After::Nothing)
                ]
            )
        );
        let hint = &read.refused[2].batch;
        assert_eq!((hint.last_offset, hint.unverified_last_offset), (None, Some(43)));
        assert!(read.stopped.is_none());

        // a batch the reading stops at for the budget bounds the one before
        // it too: its CRC holds
        let mut big = one_big_value(RecordBatchCompression::NoCompression, 2048);
        big[..8].copy_from_slice(&9i64.to_be_bytes());
        let set = [batch_at(7, 0), broken_at(8, 0), big].concat();
        let read = read_record_set(&set, &DecodeBudget::new(1500), Some(100)).unwrap();
        assert_eq!(shape(&read), (vec![7], vec![(1, 8, After::Batch(9))]));
        assert_eq!(read.stopped.map(|s| s.base_offset), Some(9));

        // no more than MAX_REFUSED set aside: the reading stops at the next
        let many: Vec<u8> = (0..70).flat_map(|n| broken_at(n, 0)).collect();
        let read = read_record_set(&many, &DecodeBudget::new(1024), Some(100)).unwrap();
        assert_eq!(read.refused.len(), MAX_REFUSED);
        assert_eq!(read.refused[MAX_REFUSED - 1].batch.base_offset, 63);
    }

    /// Vejas patch (ADR-0044): a batch whose CRC holds and whose offsets a
    /// log cannot have is set aside, with no last offset: below 0, a last
    /// one at or past the high watermark, or not past the batch before it.
    /// Its base offset is outside its CRC: its records would be handed out
    /// under offsets it made up, and the fetch would go on past them.
    #[test]
    fn test_a_batch_set_aside_keeps_no_record_bytes_in_its_error() {
        // a header key that is not UTF-8: its error holds the key
        let error = ReadError::Malformed(Box::new(String::from_utf8(vec![0xff; 1 << 20]).unwrap_err()));
        let kept = unheld(error);
        let ReadError::Malformed(inner) = &kept else {
            panic!("{kept:?}")
        };
        assert!(!inner.is::<std::string::FromUtf8Error>());
        assert!(kept.to_string().contains("invalid utf-8"), "{kept}");
        // the kinds a reader tells apart stay what they are
        let limit = unheld(ReadError::Malformed(Box::new(DecodeLimitExceeded { limit: 5 })));
        assert_eq!(DecodeLimitExceeded::find(&limit), Some(DecodeLimitExceeded { limit: 5 }));
        // a long text is cut
        let long = unheld(ReadError::Malformed("e".repeat(5000).into()));
        assert!(long.to_string().len() < ERROR_TEXT_KEPT + 64, "{}", long.to_string().len());
    }

    #[test]
    fn test_a_batch_whose_offsets_the_log_cannot_have_is_set_aside() {
        let outside = |read: &RecordSet, n: usize| {
            let r = &read.refused[n];
            assert_eq!(r.batch.last_offset, None, "{:?}", r.batch);
            OffsetsOutsideLog::find(&r.batch.error).unwrap_or_else(|| panic!("{}", r.batch.error))
        };
        // at the high watermark, and past it
        let set = [batch_at(3, 0), batch_at(4, 0), batch_at(1_000_000, 1)].concat();
        let read = read_record_set(&set, &DecodeBudget::new(1024), Some(4)).unwrap();
        assert_eq!(
            shape(&read),
            (vec![3], vec![(1, 4, After::Nothing), (1, 1_000_000, After::Nothing)])
        );
        let e = outside(&read, 0);
        assert_eq!((e.first_offset, e.last_offset, e.high_watermark, e.previous_last_offset), (4, 4, 4, None));
        assert!(e.to_string().contains("high watermark is 4"), "{e}");
        outside(&read, 1);
        // a last offset that reaches the high watermark
        let read = read_record_set(&batch_at(3, 1), &DecodeBudget::new(1024), Some(4)).unwrap();
        assert_eq!(outside(&read, 0).last_offset, 4);
        // below 0
        let read = read_record_set(&batch_at(-2, 0), &DecodeBudget::new(1024), Some(4)).unwrap();
        assert_eq!(outside(&read, 0).first_offset, -2);

        // back: the second does not start past the first. A gap is no
        // reason (a compacted log has them)
        let set = [batch_at(5, 2), batch_at(7, 0), batch_at(8, 0), batch_at(20, 0)].concat();
        let read = read_record_set(&set, &DecodeBudget::new(1024), Some(100)).unwrap();
        assert_eq!(shape(&read), (vec![5, 8, 20], vec![(1, 7, After::Batch(8))]));
        let e = outside(&read, 0);
        assert_eq!(e.previous_last_offset, Some(7));
        assert!(e.to_string().contains("do not come after the batch before it"), "{e}");

        // set aside, a batch outside the log bounds no batch before it
        let set = [broken_at(2, 0), batch_at(1_000_000, 0), batch_at(3, 0)].concat();
        let read = read_record_set(&set, &DecodeBudget::new(1024), Some(100)).unwrap();
        assert_eq!(
            shape(&read),
            (vec![3], vec![(0, 2, After::Batch(3)), (0, 1_000_000, After::Batch(3))])
        );
    }

    /// Vejas patch (ADR-0044): a batch whose CRC does not hold gives no last
    /// offset: its header's lastOffsetDelta is not to be trusted. It gives
    /// that offset as an unverified hint instead, when it is above the first
    /// one, for a consumer to skip the batch by.
    #[test]
    fn test_a_batch_whose_crc_fails_gives_no_last_offset() {
        let mut batch = one_big_value(RecordBatchCompression::NoCompression, 10);
        batch[0..8].copy_from_slice(&40i64.to_be_bytes());
        let at = batch.len() - 2;
        batch[at] ^= 0xff;
        let unread = |batch: &[u8]| {
            let read = read_record_set(batch, &DecodeBudget::new(1024), None).unwrap();
            read.refused.into_iter().next().expect("refused").batch
        };
        let refused = unread(&batch);
        assert_eq!(
            (
                refused.base_offset,
                refused.last_offset,
                refused.unverified_last_offset
            ),
            (40, None, None),
            "lastOffsetDelta 0: no hint"
        );
        assert!(
            refused.error.to_string().contains("CRC error"),
            "{}",
            refused.error
        );

        // lastOffsetDelta 6, under the same failed CRC
        batch[23..27].copy_from_slice(&6i32.to_be_bytes());
        let refused = unread(&batch);
        assert_eq!(
            (refused.last_offset, refused.unverified_last_offset),
            (None, Some(46))
        );
        // a negative one gives none
        batch[23..27].copy_from_slice(&(-6i32).to_be_bytes());
        assert_eq!(unread(&batch).unverified_last_offset, None);

        // a batch whose CRC holds, refused for a record count one more than
        // it holds, gives its last offset, and no hint
        let mut sealed = batch.clone();
        sealed[at] ^= 0xff;
        sealed[23..27].copy_from_slice(&6i32.to_be_bytes());
        sealed[57..61].copy_from_slice(&2i32.to_be_bytes());
        let refused = unread(&reseal(sealed));
        assert_eq!(
            (refused.last_offset, refused.unverified_last_offset),
            (Some(46), None),
            "{}",
            refused.error
        );
    }

    /// Vejas patch (ADR-0044): a snappy block that declares more than what is
    /// left of the budget is refused for the limit before it is decoded, its
    /// buffer never allocated, whatever it holds.
    #[cfg(feature = "compression-snappy")]
    #[test]
    fn test_a_snappy_block_declaring_past_the_budget_is_refused_before_decoding() {
        use crate::protocol::primitives::UnsignedVarint;

        let batch = one_big_value(RecordBatchCompression::Snappy, 4096);
        let block = &batch[HEADER..];
        let declared = snap::raw::decompress_len(block).unwrap();
        let mut length = vec![];
        UnsignedVarint(declared as u64).write(&mut length).unwrap();
        // the same block, its length field saying 1 GiB
        let mut lying = vec![];
        UnsignedVarint(1 << 30).write(&mut lying).unwrap();
        lying.extend(&block[length.len()..]);
        let lying = reseal([&batch[..HEADER], &lying[..]].concat());

        let refusal = refused_by_limit(&lying, 1024 * 1024, "1 GiB declared");
        assert_eq!(refusal.limit, 1024 * 1024);
    }

    /// Vejas patch (ADR-0044): in Java's framing, each chunk is checked
    /// before it is decoded, with what the chunks before it took: a batch of
    /// many chunks is refused at the first that goes past the budget, before
    /// it is decoded. The second chunk here would go past it, and does not
    /// decode: refused for the limit, not as malformed.
    #[cfg(feature = "compression-snappy")]
    #[test]
    fn test_a_java_framed_snappy_chunk_past_the_budget_is_refused_before_decoding() {
        use crate::protocol::primitives::UnsignedVarint;

        let chunk = |block: Vec<u8>| [&(block.len() as u32).to_be_bytes()[..], &block].concat();
        let first = snap::raw::Encoder::new()
            .compress_vec(&vec![b'A'; 600 * 1024])
            .unwrap();
        // declares 600 KiB, then a copy from 4 GiB back
        let mut second = vec![];
        UnsignedVarint(600 * 1024).write(&mut second).unwrap();
        second.extend([0xff; 16]);
        let framed = [
            &[
                0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1,
            ][..],
            &chunk(first),
            &chunk(second),
        ]
        .concat();
        let mut head = vec![0u8; HEADER];
        head[16] = 2; // magic
        head[21..23].copy_from_slice(&2i16.to_be_bytes()); // snappy
        head[43..53].fill(0xff); // producerId -1, producerEpoch -1
        head[53..57].copy_from_slice(&(-1i32).to_be_bytes());
        head[57..61].copy_from_slice(&1i32.to_be_bytes());
        let batch = reseal([head, framed].concat());

        let refusal = refused_by_limit(&batch, 1024 * 1024, "600 KiB, then 600 KiB more");
        assert_eq!(refusal.limit, 1024 * 1024);
    }

    /// Java-framed snappy of an uncompressed batch's records, in chunks of
    /// the sizes `sizes` gives, then one of the rest.
    #[cfg(feature = "compression-snappy")]
    fn java_snappy_batch(plain: &[u8], sizes: &[usize]) -> Vec<u8> {
        let mut records = &plain[HEADER..];
        let mut framed = vec![
            0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1,
        ];
        let mut sizes = sizes.iter();
        while !records.is_empty() {
            let size = sizes
                .next()
                .map_or(records.len(), |size| (*size).min(records.len()));
            let (chunk, rest) = records.split_at(size);
            let block = snap::raw::Encoder::new().compress_vec(chunk).unwrap();
            framed.extend(u32::try_from(block.len()).unwrap().to_be_bytes());
            framed.extend(block);
            records = rest;
        }
        let mut head = plain[..HEADER].to_vec();
        head[21..23].copy_from_slice(&2i16.to_be_bytes()); // snappy
        reseal([head, framed].concat())
    }

    /// Vejas patch (ADR-0044): Java-framed snappy decodes into one buffer of
    /// the length its chunks declare. Upstream appended each chunk to a
    /// buffer that doubled as it grew: a chunk of 23 MiB, then one of 1 MiB,
    /// left 46 MiB allocated for 24, on top of the records.
    #[cfg(feature = "compression-snappy")]
    #[test]
    fn test_java_framed_snappy_decodes_into_one_buffer() {
        use crate::protocol::test_utils::heap;
        const MIB: usize = 1024 * 1024;
        let value = 24 * MIB;
        let plain = one_big_value(RecordBatchCompression::NoCompression, value);
        for sizes in [&[23 * MIB][..], &[32 * 1024; 24 * 32 + 1][..], &[]] {
            let batch = java_snappy_batch(&plain, sizes);
            let (read, peak) = heap::peak(|| read_record_set(&batch, &DecodeBudget::new(32 * MIB), None));
            let read = read.unwrap();
            assert!(read.refused.is_empty() && read.stopped.is_none(), "{} chunks", sizes.len() + 1);
            let records = &read.batches[0].records;
            assert!(
                matches!(records, ControlBatchOrRecords::Records(records)
                    if records[0].value.as_deref() == Some(&vec![b'A'; value][..])),
                "{} chunks",
                sizes.len() + 1
            );
            // the records, the decoded chunks, and a copy of the batch
            assert!(
                peak <= 2 * value + batch.len() + MIB,
                "{} chunks: {:.1} MiB",
                sizes.len() + 1,
                peak as f64 / MIB as f64
            );
        }
    }

    /// Vejas patch (ADR-0044): a zstd frame that declares more content than
    /// what is left of the budget is refused before it is decoded. This one
    /// declares 2 MiB, then a block of the reserved type, which does not
    /// decode: refused for the limit, not as malformed.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_a_zstd_content_size_past_the_budget_is_refused_before_decoding() {
        let batch = rle_zstd_batch(16, ZstdHeader::SingleSegment(2 * 1024 * 1024));
        // the frame header is 9 bytes, then the first block's header: make
        // it a last block of the reserved type 3
        let mut batch = batch;
        batch[HEADER + 9] = 0b111;
        let batch = reseal(batch);

        let refusal = refused_by_limit(&batch, 1024 * 1024, "2 MiB declared");
        assert_eq!(refusal.limit, 1024 * 1024);
        // within a budget that holds what it declares, the block is refused
        let err = RecordBatch::read_within(&mut Cursor::new(&batch), &DecodeBudget::new(4 << 20))
            .unwrap_err();
        assert!(DecodeLimitExceeded::find(&err).is_none(), "{err}");
    }

    /// Vejas patch (ADR-0044): an uncompressed batch made a zstd batch by
    /// hand, in a frame that declares the Window_Descriptor `descriptor`:
    /// blocks of 16 KiB, but for one compressed block at `at` that holds
    /// `literals`, then one match of `length` bytes from `offset` bytes back.
    /// The match's three codes are RLE, so its bit stream holds only their
    /// extra bits: the offset's, then the match length's, read from the end.
    /// The blocks around it are raw, or, when `counted`, compressed blocks of
    /// literals alone: ruzstd counts those in its output, and not raw blocks.
    #[cfg(feature = "compression-zstd")]
    fn zstd_batch_with_a_match(
        plain: &[u8],
        descriptor: u8,
        counted: bool,
        at: usize,
        literals: &[u8],
        offset: u32,
        length: u32,
    ) -> Vec<u8> {
        let block = |last: bool, kind: u32, size: usize| -> [u8; 3] {
            let h = u32::from(last) | (kind << 1) | ((size as u32) << 3);
            [h as u8, (h >> 8) as u8, (h >> 16) as u8]
        };
        let raw = |frame: &mut Vec<u8>, bytes: &[u8], last: bool| {
            let pieces: Vec<&[u8]> = bytes.chunks(16 * 1024).collect();
            for (i, piece) in pieces.iter().enumerate() {
                let last = last && i + 1 == pieces.len();
                if counted {
                    // raw literals, their size on 20 bits, then no sequence
                    let size = piece.len();
                    frame.extend(block(last, 2, 3 + size + 1));
                    frame.extend([0x0c | ((size & 0xf) as u8) << 4, (size >> 4) as u8]);
                    frame.push((size >> 12) as u8);
                    frame.extend(*piece);
                    frame.push(0);
                } else {
                    frame.extend(block(last, 0, piece.len()));
                    frame.extend(*piece);
                }
            }
        };
        // the baselines and extra bits of Match_Length codes 32 to 52
        const ML: [(u32, u32); 21] = [
            (35, 1),
            (37, 1),
            (39, 1),
            (41, 1),
            (43, 2),
            (47, 2),
            (51, 3),
            (59, 3),
            (67, 4),
            (83, 4),
            (99, 5),
            (131, 7),
            (259, 8),
            (515, 9),
            (1027, 10),
            (2051, 11),
            (4099, 12),
            (8195, 13),
            (16387, 14),
            (32771, 15),
            (65539, 16),
        ];
        let (ml_code, ml_bits, ml_extra) = if length < 35 {
            (length - 3, 0, 0)
        } else {
            let i = ML.iter().rposition(|(base, _)| *base <= length).unwrap();
            (32 + i as u32, ML[i].1, length - ML[i].0)
        };
        assert!(ml_extra < 1 << ml_bits);
        // past the three repeat offsets
        let of_value = offset + 3;
        let of_code = 31 - of_value.leading_zeros();
        let of_extra = of_value - (1 << of_code);
        // a Literals_Length code of no extra bit
        assert!(literals.len() < 16);
        let bits = of_code + ml_bits;
        let stream = u64::from(ml_extra) | (u64::from(of_extra) << ml_bits) | (1u64 << bits);
        // raw literals, their size on five bits
        let mut content = vec![(literals.len() as u8) << 3];
        content.extend(literals);
        // one sequence, its codes RLE: literals length, offset, match length
        content.extend([1, 0x54, literals.len() as u8, of_code as u8, ml_code as u8]);
        content.extend(&stream.to_le_bytes()[..bits as usize / 8 + 1]);

        let records = &plain[HEADER..];
        let after = at + literals.len() + length as usize;
        assert!(after < records.len());
        let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, 0x00, descriptor];
        raw(&mut frame, &records[..at], false);
        frame.extend(block(false, 2, content.len()));
        frame.extend(content);
        raw(&mut frame, &records[after..], true);
        let mut head = plain[..HEADER].to_vec();
        head[21..23].copy_from_slice(&4i16.to_be_bytes()); // zstd
        reseal([head, frame].concat())
    }

    /// Vejas patch (ADR-0044): an uncompressed batch of `n` records, each
    /// value `value_len` bytes of `A`.
    #[cfg(feature = "compression-zstd")]
    fn plain_batch(n: i32, value_len: usize) -> Vec<u8> {
        let mut data = vec![];
        RecordBatch {
            base_offset: 0,
            partition_leader_epoch: 0,
            last_offset_delta: n - 1,
            first_timestamp: 0,
            max_timestamp: 0,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            records: ControlBatchOrRecords::Records(
                (0..n)
                    .map(|offset_delta| Record {
                        timestamp_delta: 0,
                        offset_delta,
                        key: None,
                        value: Some(vec![b'A'; value_len]),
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

    /// Vejas patch (ADR-0044): a decoder error the cut window does not cause
    /// stays malformed. The third review of #90 found every decoder error
    /// read as past the limit once the window was cut, under every limit up to
    /// 120 MiB for a frame that declares 128 MiB. Its batch: such a frame,
    /// whose last block has the reserved type.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_a_decoder_error_the_cut_does_not_cause_is_malformed() {
        const MIB: usize = 1024 * 1024;
        let corrupt = from_hex(
            "00000000000000000000004a0000000002f1df8961000400000000000001a2368fe0c6\
             000001a2368fe0c6ffffffffffffffffffffffffffff0000000128b52ffd0088400000\
             9e03000000019003420600410f000000",
        );
        assert_eq!(corrupt.len(), 86);
        // the same frame whose last block is raw
        let mut sound = corrupt.clone();
        sound[82] = 0x09;
        let sound = reseal(sound);
        for limit in [4 * MIB, 64 * MIB, 65 * MIB, 127 * MIB, 129 * MIB, 200 * MIB] {
            let budget = DecodeBudget::new(limit);
            let err = RecordBatch::read_within(&mut Cursor::new(&corrupt), &budget).unwrap_err();
            assert!(DecodeLimitExceeded::find(&err).is_none(), "{limit}: {err}");
            assert!(err.to_string().contains("Reserved block"), "{limit}: {err}");
            RecordBatch::read_within(&mut Cursor::new(&sound), &DecodeBudget::new(limit)).unwrap();
        }
    }

    /// Vejas patch (ADR-0044): the errors a window cut down to the budget
    /// causes are the budget's, and the same errors past what the frame itself
    /// declares are malformed. Each frame is made by hand, and the sound ones
    /// read once the limit holds their window.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_the_errors_a_cut_window_causes_are_the_budgets() {
        const KIB: usize = 1024;
        let read = |batch: &[u8], limit: usize| {
            RecordBatch::read_within(&mut Cursor::new(batch), &DecodeBudget::new(limit))
        };
        let limit_of = |batch: &[u8], limit: usize, what: &str| -> bool {
            let err = read(batch, limit).expect_err(what);
            DecodeLimitExceeded::find(&err).is_some()
        };
        // refused as malformed, for the decoder error `error`
        let malformed = |batch: &[u8], limit: usize, error: &[&str], what: &str| {
            let err = read(batch, limit).expect_err(what);
            assert!(DecodeLimitExceeded::find(&err).is_none(), "{what}: {err}");
            let err = err.to_string();
            assert!(error.iter().any(|e| err.contains(e)), "{what}: {err}");
        };

        // a back-reference of 100 KiB, to records of 2 KiB values of A
        let plain = plain_batch(100, 2 * KIB);
        let records = &plain[HEADER..];
        let all_a = |from: usize| records[from..from + 32].iter().all(|b| *b == b'A');
        let back = 100 * KIB;
        let at = (back + 4 * KIB..)
            .find(|at| all_a(*at) && all_a(*at - back))
            .unwrap();
        let expected = RecordBatch::read(&mut Cursor::new(&plain)).unwrap().records;
        // around raw blocks, ruzstd names the reference as one to a
        // dictionary; around literals, as an offset too big
        for (counted, reference) in [
            (false, "NotEnoughBytesInDictionary"),
            (true, "OffsetTooBig"),
        ] {
            // a window of 1 MiB: cut to 64 KiB, the reference reaches past it
            let within =
                zstd_batch_with_a_match(&plain, 10 << 3, counted, at, &[], back as u32, 32);
            assert!(limit_of(&within, 64 * KIB, "100 KiB back, in 1 MiB"));
            assert_eq!(read(&within, 1024 * KIB).unwrap().records, expected);
            // a window of 96 KiB: the reference reaches past it too
            let past =
                zstd_batch_with_a_match(&plain, (6 << 3) | 4, counted, at, &[], back as u32, 32);
            malformed(
                &past,
                64 * KIB,
                &[reference],
                "100 KiB back, in 96 KiB, cut",
            );
            malformed(&past, 1024 * KIB, &[reference], "100 KiB back, in 96 KiB");
            // one byte past a window of 96 KiB, after a literal: past the
            // window, though not past the window and the literal the decoder
            // holds (ruzstd follows it at the declared window, from bytes it
            // has not handed out yet)
            let a_byte_past = zstd_batch_with_a_match(
                &plain,
                (6 << 3) | 4,
                counted,
                at,
                b"A",
                96 * KIB as u32 + 1,
                32,
            );
            malformed(
                &a_byte_past,
                64 * KIB,
                &[reference],
                "a byte past 96 KiB, cut",
            );
            // to before the frame's start, after bytes were handed out
            let before = zstd_batch_with_a_match(
                &plain,
                10 << 3,
                counted,
                at,
                &[],
                (at + 8 * KIB) as u32,
                32,
            );
            malformed(
                &before,
                64 * KIB,
                &[reference],
                "before the frame, cut, handed out",
            );
            let reference = ["NotEnoughBytesInDictionary"];
            malformed(
                &before,
                1024 * KIB,
                &reference,
                "before the frame, handed out",
            );
        }
        // a reference to before the frame, decoded before anything was
        // handed out: under a window cut to 64 KiB, the frame holds 8 KiB
        let plain_small = plain_batch(4, 2 * KIB);
        let records_small = &plain_small[HEADER..];
        let at = (5 * KIB..)
            .find(|at| records_small[*at..*at + 32].iter().all(|b| *b == b'A'))
            .unwrap();
        for counted in [false, true] {
            let before = zstd_batch_with_a_match(
                &plain_small,
                10 << 3,
                counted,
                at,
                &[],
                6 * KIB as u32,
                32,
            );
            // nothing handed out, ruzstd counted less than the window
            let reference = ["NotEnoughBytesInDictionary"];
            malformed(&before, 64 * KIB, &reference, "before the frame, cut");
            malformed(&before, 1024 * KIB, &reference, "before the frame");
        }

        // a compressed block of 40,001 bytes: one literal, then 40,000 more
        let plain = plain_batch(1, 48 * KIB);
        let at = plain[HEADER..].iter().position(|b| *b == b'A').unwrap();
        // a window of 1 MiB: cut to 32 KiB, the block outgrows it
        let within = zstd_batch_with_a_match(&plain, 10 << 3, false, at, b"A", 1, 40_000);
        assert!(limit_of(&within, 32 * KIB, "40,001 bytes, in 1 MiB"));
        let expected = RecordBatch::read(&mut Cursor::new(&plain)).unwrap().records;
        assert_eq!(read(&within, 1024 * KIB).unwrap().records, expected);
        // a window of 32 KiB: the block outgrows it too
        let past = zstd_batch_with_a_match(&plain, 5 << 3, false, at, b"A", 1, 40_000);
        let too_many = ["TooManyBytesGenerated"];
        malformed(&past, 16 * KIB, &too_many, "40,001 bytes, in 32 KiB, cut");
        malformed(&past, 1024 * KIB, &too_many, "40,001 bytes, in 32 KiB");

        // an RLE block of 4 KiB in a window of 2 KiB: past it, cut or not
        // (`test_a_decoder_error_in_a_cut_window_is_the_budgets` has it in a
        // window of 128 MiB)
        let past = rle_zstd_batch(4 * KIB, ZstdHeader::Window(11));
        let too_large = ["DecompressedSizeTooLarge"];
        malformed(
            &past,
            KIB,
            &too_large,
            "an RLE block of 4 KiB, in 2 KiB, cut",
        );
        malformed(
            &past,
            1024 * KIB,
            &too_large,
            "an RLE block of 4 KiB, in 2 KiB",
        );
    }

    /// Vejas patch (ADR-0044): a frame that declares a window past 128 MiB is
    /// refused at every limit, as libzstd refuses it at its defaults. The
    /// third review of #90 found such frames read once their window was cut,
    /// under a limit of 128 MiB or less: windows of 144 MiB, 256 MiB and the
    /// largest (3.75 TiB).
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_a_window_past_128_mib_is_refused_at_every_limit() {
        const MIB: usize = 1024 * 1024;
        let limits = [4 * MIB, 64 * MIB, 65 * MIB, 127 * MIB, 129 * MIB, 200 * MIB];
        for descriptor in [(17 << 3) | 1, 18 << 3, u8::MAX] {
            let batch = rle_zstd_batch(3 * MIB, ZstdHeader::Descriptor(descriptor));
            for limit in limits {
                let budget = DecodeBudget::new(limit);
                let err = RecordBatch::read_within(&mut Cursor::new(&batch), &budget).unwrap_err();
                assert!(
                    DecodeLimitExceeded::find(&err).is_none(),
                    "{descriptor:#x} at {limit}: {err}"
                );
                assert!(
                    err.to_string().contains("declares a window of"),
                    "{descriptor:#x} at {limit}: {err}"
                );
            }
        }
        // 128 MiB reads, its window cut or not
        let batch = rle_zstd_batch(3 * MIB, ZstdHeader::Descriptor(17 << 3));
        for limit in limits {
            RecordBatch::read_within(&mut Cursor::new(&batch), &DecodeBudget::new(limit)).unwrap();
        }
    }

    /// Vejas patch (ADR-0044): while a zstd frame decodes, a fetch takes at
    /// most its limit, plus `P`, plus 512 KiB in these frames, where `P` is
    /// the window ruzstd decodes with rounded up to a power of two: its ring
    /// buffer ends at `P` and 256 KiB, and holds the one before, half as
    /// large, while it doubles. That is about twice the limit at a power of
    /// two, and close to three times just above one (the third review of
    /// #90). The frames here hold raw and RLE blocks only: the decoder's
    /// tables for compressed ones take up to 4 MiB more.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_a_zstd_frame_takes_at_most_its_limit_and_its_ring_buffer() {
        use crate::protocol::test_utils::heap;
        const MIB: usize = 1024 * 1024;
        let bound = |limit: usize, window: usize| limit + window.next_power_of_two() + 512 * 1024;
        let cut = |limit: usize| zstd_window_size(zstd_window_descriptor(limit as u64)) as usize;
        for (what, batch, limit, window, reads) in [
            (
                "65 MiB less 1 KiB at 65 MiB",
                rle_zstd_batch(65 * MIB - 1024, ZstdHeader::Window(27)),
                65 * MIB,
                cut(65 * MIB),
                true,
            ),
            (
                "60 MiB at 64 MiB",
                rle_zstd_batch(60 * MIB, ZstdHeader::Window(27)),
                64 * MIB,
                cut(64 * MIB),
                true,
            ),
            (
                "the bomb at 33 MiB",
                rle_zstd_batch(129 * MIB, ZstdHeader::Window(27)),
                33 * MIB,
                cut(33 * MIB),
                false,
            ),
            (
                "60 MiB then 64 MiB, at 64 MiB",
                rle_zstd_records(&[60 * MIB, 64 * MIB], ZstdHeader::Window(27)),
                64 * MIB,
                cut(64 * MIB),
                false,
            ),
            (
                "a single segment of 66 MiB at 66.5 MiB",
                rle_zstd_batch(66 * MIB, ZstdHeader::SingleSegmentWhole),
                66 * MIB + MIB / 2,
                66 * MIB + 13,
                true,
            ),
        ] {
            let (read, peak) = heap::peak(|| read_record_set(&batch, &DecodeBudget::new(limit), None));
            let read = read.unwrap();
            assert_eq!(read.refused.is_empty() && read.stopped.is_none(), reads, "{what}");
            eprintln!(
                "{what}: {:.1} MiB, bound {:.1} MiB",
                peak as f64 / MIB as f64,
                bound(limit, window) as f64 / MIB as f64
            );
            assert!(
                peak <= bound(limit, window),
                "{what}: {:.1} MiB, bound {:.1} MiB",
                peak as f64 / MIB as f64,
                bound(limit, window) as f64 / MIB as f64
            );
        }
    }

    /// Vejas patch (ADR-0044): one record whose value is `value_len` bytes of
    /// `A`: RLE blocks, but for a compressed block at `at` of `literals`
    /// bytes, RLE literals and no sequence, in a frame of `header`.
    #[cfg(feature = "compression-zstd")]
    fn zstd_literals_batch(
        value_len: usize,
        at: usize,
        literals: usize,
        header: ZstdHeader,
    ) -> Vec<u8> {
        let plain = rle_zstd_batch(value_len, header);
        // the frame's header, then the record's head in a raw block
        let frame = &plain[HEADER..];
        let head_len = usize::from(frame[6]) | usize::from(frame[7]) << 8;
        let head_len = (head_len | usize::from(frame[8]) << 16) >> 3;
        let mut batch = plain[..HEADER + 6 + 3 + head_len].to_vec();
        let block = |last: bool, kind: u32, size: usize| -> [u8; 3] {
            let h = u32::from(last) | (kind << 1) | ((size as u32) << 3);
            [h as u8, (h >> 8) as u8, (h >> 16) as u8]
        };
        let rle = |batch: &mut Vec<u8>, mut left: usize| {
            while left > 0 {
                let n = left.min(128 * 1024);
                batch.extend(block(false, 1, n));
                batch.push(b'A');
                left -= n;
            }
        };
        rle(&mut batch, at);
        // RLE literals, their size on 20 bits, then no sequence
        batch.extend(block(false, 2, 5));
        batch.extend([
            0x0d | ((literals & 0xf) as u8) << 4,
            (literals >> 4) as u8,
            (literals >> 12) as u8,
        ]);
        batch.extend([b'A', 0]);
        rle(&mut batch, value_len - at - literals);
        batch.extend(block(true, 0, 1));
        batch.push(0); // no headers
        reseal(batch)
    }

    /// Vejas patch (ADR-0044): a compressed block whose literals take more
    /// than 128 KiB is refused, as libzstd refuses it. ruzstd took 1 MiB of
    /// them, and holds a block's whole output past its window: at a window's
    /// edge, they made it round its buffer up to twice the window. A frame of
    /// a window of 4 MiB took 13.5 MiB at a limit of 4 MiB, and takes 6.5
    /// now, refused at that block.
    #[cfg(feature = "compression-zstd")]
    #[test]
    fn test_a_zstd_block_whose_literals_pass_128_kib_is_refused() {
        use crate::protocol::test_utils::heap;
        const KIB: usize = 1024;
        const MIB: usize = 1024 * KIB;
        let refused = |batch: &[u8], limit: usize, what: &str| {
            let err = RecordBatch::read_within(&mut Cursor::new(batch), &DecodeBudget::new(limit))
                .expect_err(what);
            assert!(DecodeLimitExceeded::find(&err).is_none(), "{what}: {err}");
            assert!(err.to_string().contains("literals take"), "{what}: {err}");
        };

        // 128 KiB of literals read, one more is refused
        let at_most = zstd_literals_batch(128 * KIB, 0, 128 * KIB, ZstdHeader::Window(20));
        let read =
            RecordBatch::read_within(&mut Cursor::new(&at_most), &DecodeBudget::new(MIB)).unwrap();
        let ControlBatchOrRecords::Records(records) = read.records else {
            panic!("records");
        };
        assert_eq!(records[0].value, Some(vec![b'A'; 128 * KIB]));
        let past = zstd_literals_batch(128 * KIB + 1, 0, 128 * KIB + 1, ZstdHeader::Window(20));
        refused(&past, MIB, "RLE literals of 128 KiB and one byte");

        // compressed literals, refused from their header
        let mut huffman = at_most.clone();
        let at = huffman
            .windows(5)
            .position(|w| w == [0x0d, 0x00, 0x20, b'A', 0])
            .unwrap();
        let size = 128 * KIB as u64 + 1;
        let header = 2 | (3 << 2) | (size << 4) | (10 << 22);
        huffman.splice(at..at + 5, header.to_le_bytes()[..5].iter().copied());
        refused(
            &reseal(huffman),
            MIB,
            "compressed literals of 128 KiB and one byte",
        );

        // 1 MiB of literals at the edge of a window of 4 MiB, at a limit of
        // 4 MiB: refused before the decoder holds them
        let edge =
            zstd_literals_batch(5 * MIB, 4 * MIB - 64 * KIB, MIB - 1, ZstdHeader::Window(27));
        let (_, peak) = heap::peak(|| refused(&edge, 4 * MIB, "1 MiB of literals"));
        let bound = 4 * MIB + 4 * MIB + 512 * KIB;
        assert!(peak <= bound, "{:.1} MiB", peak as f64 / MIB as f64);
    }
}
