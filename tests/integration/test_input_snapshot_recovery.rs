// Copyright © 2026 Pathway

//! Recovery of input snapshots that no checkpoint covers yet.
//!
//! A snapshot is restored up to the threshold of the latest metadata version
//! with a block from every worker. Until such a version exists, no checkpoint
//! has been completed and the snapshot may be incomplete: a chunk whose
//! upload failed can be missing while the later chunks are stored.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::channel::oneshot;
use tempfile::tempdir;

use pathway_engine::connectors::{OffsetKey, OffsetValue, PersistenceMode, SnapshotAccess};
use pathway_engine::engine::{Key, Timestamp, Value};
use pathway_engine::persistence::backends::{
    BackendPutFuture, Error as BackendError, FilesystemKVStorage, PersistenceBackend,
};
use pathway_engine::persistence::config::{
    PersistenceManagerOuterConfig, PersistentStorageConfig, ReadersQueryPurpose,
};
use pathway_engine::persistence::frontier::OffsetAntichain;
use pathway_engine::persistence::input_snapshot::{Event, InputSnapshotWriter, SnapshotMode};
use pathway_engine::persistence::tracker::WorkerPersistentStorage;
use pathway_engine::persistence::PersistentId;

const PERSISTENT_ID: PersistentId = 7;

/// The filesystem backend, except that the first upload fails.
#[derive(Debug)]
struct FirstUploadFails {
    inner: FilesystemKVStorage,
    failed: AtomicBool,
}

impl PersistenceBackend for FirstUploadFails {
    fn list_keys(&self) -> Result<Vec<String>, BackendError> {
        self.inner.list_keys()
    }

    fn get_value(&self, key: &str) -> Result<Vec<u8>, BackendError> {
        self.inner.get_value(key)
    }

    fn put_value(&self, key: &str, value: Vec<u8>) -> BackendPutFuture {
        if self.failed.swap(true, Ordering::SeqCst) {
            return self.inner.put_value(key, value);
        }
        let (sender, receiver) = oneshot::channel();
        sender
            .send(Err(BackendError::Io(std::io::Error::other(
                "injected upload failure",
            ))))
            .expect("the receiver is alive");
        receiver
    }

    fn remove_key(&self, key: &str) -> Result<(), BackendError> {
        self.inner.remove_key(key)
    }
}

fn kafka_frontier(last_offset: i64) -> OffsetAntichain {
    let mut frontier = OffsetAntichain::new();
    frontier.advance_offset(
        OffsetKey::Kafka("topic".into(), 0),
        OffsetValue::KafkaOffset(last_offset),
    );
    frontier
}

fn create_worker_storage(path: &std::path::Path) -> WorkerPersistentStorage {
    let outer_config = PersistenceManagerOuterConfig::new(
        Duration::ZERO,
        PersistentStorageConfig::Filesystem(path.to_path_buf()),
        SnapshotAccess::Full,
        PersistenceMode::Persisting,
        true,
        false,
        Duration::ZERO,
    );
    WorkerPersistentStorage::new(outer_config.into_inner(0, 1))
        .expect("Failed to create persistence manager")
}

/// Replays the snapshot as recovery does; returns the number of rows and the
/// frontier the source is moved to.
fn recover(path: &std::path::Path) -> (usize, OffsetAntichain) {
    let storage = create_worker_storage(path);
    let mut rows = 0;
    for mut reader in storage
        .create_snapshot_readers(PERSISTENT_ID, ReadersQueryPurpose::ReadSnapshot)
        .expect("Failed to create snapshot readers")
    {
        loop {
            match reader.read().expect("Failed to read the snapshot") {
                Event::Finished => break,
                Event::Insert(_, _) | Event::Delete(_, _) => rows += 1,
                Event::AdvanceTime(_, _) => {}
            }
        }
    }
    let mut frontier = OffsetAntichain::new();
    for mut reader in storage
        .create_snapshot_readers(PERSISTENT_ID, ReadersQueryPurpose::ReconstructFrontier)
        .expect("Failed to create snapshot readers")
    {
        while !matches!(
            reader.read().expect("Failed to read the snapshot"),
            Event::Finished
        ) {}
        frontier = reader.last_frontier().clone();
    }
    (rows, frontier)
}

fn write_rows(writer: &mut InputSnapshotWriter, offsets: std::ops::Range<i64>) {
    for offset in offsets {
        writer.write(&Event::Insert(Key::random(), vec![Value::Int(offset)]));
    }
}

#[test]
fn test_recovery_restores_nothing_before_the_first_checkpoint() {
    let test_storage = tempdir().expect("Tempdir creation failed");
    let root = test_storage.path();
    // Creates the snapshot directory of worker 0.
    drop(
        create_worker_storage(root)
            .create_snapshot_writer(PERSISTENT_ID, SnapshotMode::Full)
            .expect("Failed to create snapshot writer"),
    );
    let snapshot_path = root.join(format!("streams/0/{PERSISTENT_ID}"));

    // A large first batch: the first chunk fills up, its upload fails, the
    // next chunk with an AdvanceTime covering all rows is stored.
    let backend = FirstUploadFails {
        inner: FilesystemKVStorage::new(&snapshot_path).expect("Failed to create FS backend"),
        failed: AtomicBool::new(false),
    };
    let mut writer = InputSnapshotWriter::new(Box::new(backend), SnapshotMode::Full)
        .expect("Failed to create snapshot writer");
    let total_rows = 150_000;
    writer.write(&Event::AdvanceTime(Timestamp(10), OffsetAntichain::new()));
    write_rows(&mut writer, 0..total_rows);
    writer.write(&Event::AdvanceTime(
        Timestamp(12),
        kafka_frontier(total_rows - 1),
    ));
    let upload_results: Vec<bool> = writer
        .flush()
        .into_iter()
        .map(|future| {
            futures::executor::block_on(future)
                .expect("upload future dropped")
                .is_ok()
        })
        .collect();
    assert_eq!(upload_results, vec![false, true]);

    // The commit fails on the lost upload, the program stops before any
    // checkpoint. Every row below the restored frontier must be replayed: as
    // nothing was checkpointed, nothing is replayed and the source is read
    // again from the start.
    let (rows, frontier) = recover(root);
    assert_eq!(rows, 0);
    assert!(frontier.is_empty(), "restored frontier: {frontier:?}");

    // The chunks are gone, so the next run's checkpoints don't cover them.
    let remaining_chunks = FilesystemKVStorage::new(&snapshot_path)
        .expect("Failed to create FS backend")
        .list_keys()
        .expect("Failed to list chunks");
    assert!(
        remaining_chunks.is_empty(),
        "chunks left: {remaining_chunks:?}"
    );
}

#[test]
fn test_recovery_restores_the_snapshot_up_to_the_checkpoint() {
    let test_storage = tempdir().expect("Tempdir creation failed");
    let root = test_storage.path();

    let mut storage = create_worker_storage(root);
    let sink_id = storage.register_sink();
    let writer = storage
        .create_snapshot_writer(PERSISTENT_ID, SnapshotMode::Full)
        .expect("Failed to create snapshot writer");
    {
        let mut writer = writer.lock().unwrap();
        writer.write(&Event::AdvanceTime(Timestamp(2), OffsetAntichain::new()));
        write_rows(&mut writer, 0..3);
        writer.write(&Event::AdvanceTime(Timestamp(4), kafka_frontier(2)));
    }
    storage
        .update_sink_finalized_time(sink_id, Some(Timestamp(4)))
        .expect("Checkpoint commit failed");
    {
        // Read after the checkpoint: not restored.
        let mut writer = writer.lock().unwrap();
        write_rows(&mut writer, 3..5);
        writer.write(&Event::AdvanceTime(Timestamp(6), kafka_frontier(4)));
        for future in writer.flush() {
            futures::executor::block_on(future)
                .expect("upload future dropped")
                .expect("upload failed");
        }
    }
    drop(storage);

    let (rows, frontier) = recover(root);
    assert_eq!(rows, 3);
    assert_eq!(frontier, kafka_frontier(2));
}
