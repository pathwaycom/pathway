// Copyright © 2026 Pathway

//! The filesystem scanner verifies provisional reads and objects restored
//! from older snapshots by reading them again. When the contents turn out to
//! be unchanged, nothing is emitted, so the cache must keep describing the
//! rows that were actually emitted: a later retraction is built from it.

use super::helpers::{create_persistence_manager, full_cycle_read};

use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::time::{Duration, SystemTime};

use pathway_engine::connectors::data_format::{IdentityParser, KeyGenerationPolicy, ParsedEvent};
use pathway_engine::connectors::data_storage::scanner::{
    FilesystemScanner, PosixLikeScanner, QueuedAction,
};
use pathway_engine::connectors::data_storage::sharding::ShardSelector;
use pathway_engine::connectors::data_storage::{
    ConnectorMode, ReadError, ReadMethod, ReadResult, Reader,
};
use pathway_engine::connectors::data_tokenize::BufReaderTokenizer;
use pathway_engine::connectors::metadata::{FileLikeMetadata, SourceMetadata};
use pathway_engine::connectors::posix_like::PosixLikeReader;
use pathway_engine::connectors::SessionType;
use pathway_engine::persistence::backends::MockKVStorage;
use pathway_engine::persistence::cached_object_storage::{CachedObjectStorage, EventsBatch};

fn set_mtime(path: &Path, time: SystemTime) {
    OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(time)
        .unwrap();
}

/// Appends to the file right before its first read and keeps the write
/// fresh, so that the read is provisional and needs a final verification.
struct LateWriteScanner {
    inner: FilesystemScanner,
    late_write: Option<&'static [u8]>,
}

impl PosixLikeScanner for LateWriteScanner {
    fn object_metadata(&mut self, path: &[u8]) -> Result<Option<FileLikeMetadata>, ReadError> {
        self.inner.object_metadata(path)
    }

    fn read_object(&mut self, path: &[u8]) -> Result<Vec<u8>, ReadError> {
        if let Some(bytes) = self.late_write.take() {
            let os_path = std::str::from_utf8(path).unwrap();
            let mut file = OpenOptions::new().append(true).open(os_path).unwrap();
            file.write_all(bytes).unwrap();
            file.set_modified(SystemTime::now() + Duration::from_secs(1))
                .unwrap();
        }
        self.inner.read_object(path)
    }

    fn next_scanner_actions(
        &mut self,
        are_deletions_enabled: bool,
        cached_object_storage: &CachedObjectStorage,
    ) -> Result<Vec<QueuedAction>, ReadError> {
        self.inner
            .next_scanner_actions(are_deletions_enabled, cached_object_storage)
    }

    fn prepare_metadata_for_cache(&mut self, path: &[u8], metadata: &mut FileLikeMetadata) {
        self.inner.prepare_metadata_for_cache(path, metadata);
    }

    fn has_pending_actions(&self) -> bool {
        false
    }

    fn short_description(&self) -> String {
        "LateWriteScanner".to_string()
    }

    fn can_object_change_during_read(&self) -> bool {
        true
    }
}

/// Reads until the next source and returns its user-visible metadata.
fn next_source(reader: &mut PosixLikeReader) -> (String, serde_json::Value) {
    loop {
        if let ReadResult::NewSource(SourceMetadata::FileLike(metadata)) = reader.read().unwrap() {
            let name = metadata.path.rsplit('/').next().unwrap().to_string();
            return (name, serde_json::to_value(&metadata).unwrap());
        }
    }
}

#[test]
fn test_retraction_after_verification_carries_the_inserted_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a");
    std::fs::write(&path, b"").unwrap();
    set_mtime(&path, SystemTime::now() - Duration::from_secs(10));
    let scanner = LateWriteScanner {
        inner: FilesystemScanner::new(
            dir.path().to_str().unwrap(),
            "*",
            ShardSelector::new(0, 1),
            ConnectorMode::Streaming,
        )
        .unwrap(),
        late_write: Some(b"first---\n"),
    };
    let mut reader = PosixLikeReader::new(
        Box::new(scanner),
        Box::new(BufReaderTokenizer::new(ReadMethod::ByLine)),
        ConnectorMode::Streaming,
        false,
        false,
    )
    .unwrap();

    let (name, inserted) = next_source(&mut reader);
    assert_eq!(name, "a");

    // Let the late write settle; the verification of `a` then finds its
    // contents unchanged and emits nothing. The sentinel is read afterwards,
    // in a later second than the insertion of `a`.
    std::thread::sleep(Duration::from_millis(2100));
    std::fs::write(dir.path().join("b"), b"sentinel\n").unwrap();
    let (name, _) = next_source(&mut reader);
    assert_eq!(name, "b");

    // A real change retracts the rows of `a` with the metadata they were
    // inserted with, not with the metadata of the silent verification.
    std::fs::write(&path, b"second--\n").unwrap();
    set_mtime(&path, SystemTime::now() - Duration::from_secs(5));
    let (name, retracted) = next_source(&mut reader);
    assert_eq!(name, "a");
    assert_eq!(retracted, inserted);
}

fn metadata_only_reader(path: &Path) -> PosixLikeReader {
    let scanner = FilesystemScanner::new(
        path.to_str().unwrap(),
        "*",
        ShardSelector::new(0, 1),
        ConnectorMode::Static,
    )
    .unwrap();
    PosixLikeReader::new(
        Box::new(scanner),
        Box::new(BufReaderTokenizer::new(ReadMethod::Full)),
        ConnectorMode::Static,
        true, // only metadata
        true, // persisted
    )
    .unwrap()
}

fn metadata_only_parser() -> IdentityParser {
    IdentityParser::new(
        &["data".to_string(), "_metadata".to_string()],
        false,
        None,
        KeyGenerationPolicy::PreferMessageKey,
        SessionType::Native,
    )
}

/// Rewrites every cached-object batch in the format written before the
/// filesystem state extension.
fn downgrade_to_legacy_batches(root: &Path) {
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            downgrade_to_legacy_batches(&path);
        } else if path.extension().is_some_and(|ext| ext == "metadata") {
            if let Ok(batch) = bincode::deserialize::<EventsBatch>(&std::fs::read(&path).unwrap()) {
                std::fs::write(&path, bincode::serialize(&batch).unwrap()).unwrap();
            }
        }
    }
}

#[test]
fn test_metadata_only_upgrade_from_legacy_snapshot_emits_nothing() {
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("input");
    let pstorage = root.path().join("pstorage");
    std::fs::create_dir(&input).unwrap();
    for name in ["a", "b"] {
        let path = input.join(name);
        std::fs::write(&path, b"contents that are never read\n").unwrap();
        set_mtime(&path, SystemTime::now() - Duration::from_secs(60));
    }

    let tracker = create_persistence_manager(&pstorage, true);
    let first = full_cycle_read(
        Box::new(metadata_only_reader(&input)),
        &mut metadata_only_parser(),
        Some(&tracker),
        Some(1),
    );
    let inserted = first
        .new_parsed_entries
        .iter()
        .filter(|event| matches!(event, ParsedEvent::Insert(_)))
        .count();
    assert_eq!(inserted, 2, "{:?}", first.new_parsed_entries);
    drop(tracker);

    downgrade_to_legacy_batches(&pstorage);

    // The restored entries have no inode yet. Learning it must neither read
    // the contents, which a metadata-only source never stores, nor retract
    // and reinsert the unchanged metadata rows.
    let tracker = create_persistence_manager(&pstorage, false);
    let second = full_cycle_read(
        Box::new(metadata_only_reader(&input)),
        &mut metadata_only_parser(),
        Some(&tracker),
        Some(1),
    );
    assert!(
        second.new_parsed_entries.is_empty(),
        "{:?}",
        second.new_parsed_entries
    );
}

fn open_files_under(dir: &Path) -> Vec<String> {
    // The descriptor links show the resolved path.
    let dir = std::fs::canonicalize(dir).unwrap();
    let dir = dir.to_str().unwrap();
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .map(|target| target.to_string_lossy().to_string())
        .filter(|target| target.starts_with(dir))
        .collect()
}

#[test]
fn test_streaming_scan_keeps_no_probe_open_between_scans() {
    // Where the filesystem has no anonymous files (e.g. NFS), a probe kept
    // open after its unlink stays listed in the directory as `.nfsXXXX`
    // until it is closed, and would eventually be read as data. So no file
    // of the scanned directory may stay open once a scan is over.
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("data.txt");
    std::fs::write(&target, b"payload").unwrap();
    set_mtime(&target, SystemTime::now() - Duration::from_secs(5));
    let mut scanner = FilesystemScanner::new(
        dir.path().to_str().unwrap(),
        "*",
        ShardSelector::new(0, 1),
        ConnectorMode::Streaming,
    )
    .unwrap();
    let cache = CachedObjectStorage::new(Box::new(MockKVStorage {})).unwrap();
    for _ in 0..2 {
        assert_eq!(scanner.next_scanner_actions(true, &cache).unwrap().len(), 1);
        let contents = scanner.read_object(target.as_os_str().as_encoded_bytes());
        assert_eq!(contents.unwrap(), b"payload");
        assert_eq!(open_files_under(dir.path()), Vec::<String>::new());
    }
}
