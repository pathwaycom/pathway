// Copyright © 2026 Pathway

use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
use std::sync::Arc;

use arcstr::ArcStr;
use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::Xxh3 as Hasher;

use crate::connectors::data_storage::data_lake::iceberg::IcebergSnapshotId;
use crate::engine::value::HashInto;
use crate::persistence::cached_object_storage::CachedObjectVersion;

/// Identifies the type of `RabbitMQ` stream for offset tracking.
///
/// This is `#[non_exhaustive]` to allow adding Super Streams support later
/// (where each partition is a separate physical stream) without breaking
/// serialized persistence snapshots.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Ord, PartialOrd)]
#[non_exhaustive]
pub enum RabbitmqStreamType {
    /// A plain `RabbitMQ` stream identified by name.
    Stream(ArcStr),
}

/// Identifies the progress axis of a Pulsar offset. The two reading
/// mechanisms of the Pulsar input connector track their progress along
/// different axes, so the key carries which one is in use.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Ord, PartialOrd)]
pub enum PulsarOffsetKey {
    /// The subscription reading modes. The broker distributes a shared
    /// subscription between the workers arbitrarily, so a partition position
    /// is meaningless there — the only monotonic progress measure is the
    /// number of entries the given worker has read.
    Worker(usize),
    /// One partition of a topic in the partition-reader (Kafka-like) mode:
    /// `(base topic, partition index)`; the partition index is `-1` for a
    /// non-partitioned topic. Keyed by the partition rather than the worker,
    /// so the checkpointed positions survive the reassignment of partitions
    /// to workers across restarts.
    Partition(ArcStr, i32),
}

#[allow(clippy::module_name_repetitions)]
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize, Ord, PartialOrd)]
pub enum OffsetKey {
    Kafka(ArcStr, i32),
    Nats(usize),
    Empty,
    Kinesis(ArcStr),
    MongoDb,
    Rabbitmq(RabbitmqStreamType),
    Mssql,
    Mysql,
    ElasticSearch,
    Pulsar(PulsarOffsetKey),
    // Appended last: snapshots serialize the variants by index (see the note
    // on `OffsetValue`).
    Postgres,
}

impl HashInto for OffsetKey {
    fn hash_into(&self, hasher: &mut Hasher) {
        match self {
            OffsetKey::Kafka(topic_name, partition)
            | OffsetKey::Pulsar(PulsarOffsetKey::Partition(topic_name, partition)) => {
                hasher.update(topic_name.as_bytes());
                partition.hash_into(hasher);
            }
            OffsetKey::Nats(worker_index)
            | OffsetKey::Pulsar(PulsarOffsetKey::Worker(worker_index)) => {
                worker_index.hash_into(hasher);
            }
            OffsetKey::Rabbitmq(RabbitmqStreamType::Stream(stream_name)) => {
                hasher.update(stream_name.as_bytes());
            }
            OffsetKey::Kinesis(shard) => hasher.update(shard.as_bytes()),
            OffsetKey::Empty
            | OffsetKey::MongoDb
            | OffsetKey::Mssql
            | OffsetKey::Mysql
            | OffsetKey::ElasticSearch
            | OffsetKey::Postgres => {}
        }
    }
}

#[allow(clippy::module_name_repetitions)]
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, Ord, PartialOrd)]
pub enum OffsetValue {
    KafkaOffset(i64),
    FilePosition {
        total_entries_read: u64,
        path: Arc<PathBuf>,
        bytes_offset: u64,
    },
    S3ObjectPosition {
        total_entries_read: u64,
        path: ArcStr,
        bytes_offset: u64,
    },
    PosixLikeOffset {
        total_entries_read: u64,
        path: Arc<[u8]>,
        bytes_offset: u64, // Not used by persistence, but used to autogenerate primary key
        cached_object_version: Option<CachedObjectVersion>,
    },
    PythonCursor {
        raw_external_offset: Arc<[u8]>,
        total_entries_read: u64,
    },
    DeltaTablePosition {
        version: i64,
        rows_read_within_version: i64,
    },
    IcebergSnapshot {
        snapshot_id: IcebergSnapshotId,
    },
    NatsReadEntriesCount(usize),
    MqttReadEntriesCount(usize),
    PostgresReadEntriesCount(usize),
    KinesisOffset(String),
    /// Raw `BSON` bytes of a `MongoDB` change-stream resume token.
    /// `MongoDB` guarantees that tokens are lexicographically ordered by oplog position,
    /// so byte-wise comparison is a valid ordering.
    MongoDbOplogToken(Vec<u8>),
    Empty,
    RabbitmqOffset(u64),
    /// Raw bytes of a SQL Server Change Data Capture Log Sequence Number
    /// (10-byte fixed-width big-endian triple of VLF sequence / log block / slot).
    /// `fn_cdc_get_max_lsn` returns LSNs in this exact binary layout.  Because
    /// SQL Server guarantees LSNs are monotonically increasing and fixed-width,
    /// byte-wise comparison is a valid ordering — the same strategy used for
    /// [`Self::MongoDbOplogToken`].
    MssqlCdcLsn(Vec<u8>),
    /// A position within `MySQL`'s binary log: the binary-log file name plus the
    /// byte offset within that file. `MySQL` rotates binary-log files with a
    /// monotonically increasing numeric suffix (e.g. `mysql-bin.000001`).
    /// Frontier comparison orders these by parsing that suffix as a number (see
    /// `binlog_coords_cmp`), so ordering stays correct even once the suffix
    /// widens past six digits — a plain lexicographic compare would wrongly sort
    /// `mysql-bin.1000000` before `mysql-bin.999999`.
    MysqlBinlogPos {
        filename: String,
        position: u64,
    },
    /// Persistent state of a timestamp-based polling reader (any source driven by
    /// the generic `PollingReader`).
    ///
    /// * `watermark` — the highest `timestamp_column` value strictly below which
    ///   every row has already been delivered and will never be re-read.
    /// * `entries_read` — a monotonically increasing count of delivered rows. It
    ///   carries no semantic state on its own; it exists only so that two
    ///   frontiers can be ordered (the `watermark` stalls at the live edge while
    ///   rows keep arriving, so it cannot serve as the progress key by itself).
    /// * `pending` — the already-delivered rows that still fall inside the overlap
    ///   window (`timestamp_column >= watermark`), each as an `(id_column,
    ///   timestamp_column)` pair, and must be deduplicated when the next poll
    ///   re-reads them. The timestamp is kept alongside the id so the reader can
    ///   evict an entry once it settles without re-reading the whole window. Stored
    ///   sorted so the serialized representation and the `Ord` derive are
    ///   deterministic.
    PollingWatermark {
        watermark: i64,
        entries_read: u64,
        pending: Vec<(String, i64)>,
    },
    // NB: snapshots serialize these variants by index (bincode 1.x), so new
    // variants must be appended at the end of the enum — inserting one in
    // the middle shifts the tags of every variant after it and corrupts the
    // recovery of older persisted pipelines.
    Pulsar(PulsarOffsetValue),
    /// A position in the `PostgreSQL` write-ahead log, used by the streaming
    /// reader that consumes a replication slot it doesn't own.
    ///
    /// * `lsn` — the LSN to resume streaming from: every transaction whose
    ///   commit record lies below it has been delivered, and none at or past
    ///   it. This is the value `PostgreSQL` takes as the start of
    ///   `START_REPLICATION` and as the slot's confirmed position.
    /// * `entries_read` — the number of rows delivered so far. It makes the
    ///   offsets of the rows of one transaction (which share the LSN) distinct,
    ///   as row keys of tables without a primary key are derived from it.
    PostgresWalPosition {
        lsn: u64,
        entries_read: u64,
    },
}

/// The progress value of a Pulsar offset. Each variant pairs with the
/// matching [`PulsarOffsetKey`] axis: a `Worker` key always carries an
/// `EntriesCount` value and a `Partition` key always carries a
/// `MessagePosition`, so values of different variants are never compared.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, Ord, PartialOrd)]
pub enum PulsarOffsetValue {
    /// The number of entries the worker has read (the subscription modes).
    EntriesCount(usize),
    /// The position of the last delivered message within one partition of a
    /// Pulsar topic, in the partition-reader (Kafka-like) mode. Positions are
    /// ordered lexicographically: ledger ids grow monotonically within a
    /// topic, entry ids within a ledger, and batch indexes within an entry
    /// (all the messages of one producer batch share a single entry).
    MessagePosition {
        ledger_id: u64,
        entry_id: u64,
        batch_index: i32,
    },
}

impl OffsetValue {
    pub fn as_posix_like_offset(&self) -> Option<OffsetValue> {
        match self {
            Self::PosixLikeOffset { .. } => Some(self.clone()),
            Self::FilePosition {
                total_entries_read,
                path,
                bytes_offset,
            } => Some(Self::PosixLikeOffset {
                total_entries_read: *total_entries_read,
                path: path.as_os_str().as_bytes().into(),
                bytes_offset: *bytes_offset,
                cached_object_version: None,
            }),
            Self::S3ObjectPosition {
                total_entries_read,
                path,
                bytes_offset,
            } => Some(Self::PosixLikeOffset {
                total_entries_read: *total_entries_read,
                path: path.as_bytes().into(),
                bytes_offset: *bytes_offset,
                cached_object_version: None,
            }),
            _ => None,
        }
    }
}

/// Used to autogenerate row primary key
impl HashInto for OffsetValue {
    fn hash_into(&self, hasher: &mut Hasher) {
        match self {
            OffsetValue::KafkaOffset(offset) => offset.hash_into(hasher),
            OffsetValue::FilePosition {
                path, bytes_offset, ..
            } => {
                hasher.update(path.as_os_str().as_bytes());
                bytes_offset.hash_into(hasher);
            }
            OffsetValue::S3ObjectPosition {
                path, bytes_offset, ..
            } => {
                hasher.update(path.as_bytes());
                bytes_offset.hash_into(hasher);
            }
            OffsetValue::PosixLikeOffset {
                path, bytes_offset, ..
            } => {
                hasher.update(path);
                bytes_offset.hash_into(hasher);
            }
            OffsetValue::PythonCursor {
                total_entries_read,
                raw_external_offset,
            } => {
                total_entries_read.hash_into(hasher);
                hasher.update(raw_external_offset);
            }
            OffsetValue::DeltaTablePosition {
                version,
                rows_read_within_version,
            } => {
                version.hash_into(hasher);
                rows_read_within_version.hash_into(hasher);
            }
            OffsetValue::NatsReadEntriesCount(count)
            | OffsetValue::MqttReadEntriesCount(count)
            | OffsetValue::PostgresReadEntriesCount(count)
            | OffsetValue::Pulsar(PulsarOffsetValue::EntriesCount(count)) => {
                count.hash_into(hasher);
            }
            OffsetValue::Pulsar(PulsarOffsetValue::MessagePosition {
                ledger_id,
                entry_id,
                batch_index,
            }) => {
                ledger_id.hash_into(hasher);
                entry_id.hash_into(hasher);
                batch_index.hash_into(hasher);
            }
            OffsetValue::RabbitmqOffset(offset) => {
                offset.hash_into(hasher);
            }
            OffsetValue::IcebergSnapshot { snapshot_id } => {
                snapshot_id.hash_into(hasher);
            }
            OffsetValue::KinesisOffset(offset) => {
                offset.hash_into(hasher);
            }
            OffsetValue::MongoDbOplogToken(bytes) | OffsetValue::MssqlCdcLsn(bytes) => {
                hasher.update(bytes);
            }
            OffsetValue::MysqlBinlogPos { filename, position } => {
                hasher.update(filename.as_bytes());
                position.hash_into(hasher);
            }
            OffsetValue::PollingWatermark {
                watermark,
                entries_read,
                ..
            } => {
                watermark.hash_into(hasher);
                entries_read.hash_into(hasher);
            }
            OffsetValue::PostgresWalPosition { lsn, entries_read } => {
                lsn.hash_into(hasher);
                entries_read.hash_into(hasher);
            }
            OffsetValue::Empty => {}
        }
    }
}

pub type Offset = (OffsetKey, OffsetValue);

/// Empty offset for connectors that don't support persistence
pub const EMPTY_OFFSET: Offset = (OffsetKey::Empty, OffsetValue::Empty);
