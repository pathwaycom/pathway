// Copyright © 2026 Pathway

use pathway_engine::connectors::data_storage::scanner::{FilesystemScanner, PosixLikeScanner};
use pathway_engine::connectors::data_storage::sharding::ShardSelector;
use pathway_engine::connectors::data_storage::ConnectorMode;
use pathway_engine::persistence::backends::MockKVStorage;
use pathway_engine::persistence::cached_object_storage::CachedObjectStorage;
use std::os::unix::ffi::OsStrExt;
use std::time::{Duration, SystemTime};

fn storage() -> CachedObjectStorage {
    CachedObjectStorage::new(Box::new(MockKVStorage {})).unwrap()
}
fn scanner(path: &std::path::Path, mode: ConnectorMode) -> FilesystemScanner {
    FilesystemScanner::new(path.to_str().unwrap(), "*", ShardSelector::new(0, 1), mode).unwrap()
}
#[test]
fn test_recovered_inode_detects_atomic_replacement() {
    use pathway_engine::connectors::metadata::FileLikeMetadata;
    use pathway_engine::persistence::backends::FilesystemKVStorage;
    let dir = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let target = dir.path().join("data");
    let time = SystemTime::now() - Duration::from_secs(10);
    std::fs::write(&target, b"old").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&target)
        .unwrap()
        .set_modified(time)
        .unwrap();
    let meta = FileLikeMetadata::from_fs_meta(&target, &std::fs::metadata(&target).unwrap());
    let mut cache =
        CachedObjectStorage::new(Box::new(FilesystemKVStorage::new(state.path()).unwrap()))
            .unwrap();
    cache
        .place_object(target.as_os_str().as_bytes(), b"old", meta)
        .unwrap();
    let version = cache.actual_version();
    {
        let accessor = cache.get_external_accessor();
        let mut a = accessor.lock().unwrap();
        a.start_forced_state_upload().unwrap();
        a.wait_for_all_uploads().unwrap();
    }
    drop(cache);
    let mut cache =
        CachedObjectStorage::new(Box::new(FilesystemKVStorage::new(state.path()).unwrap()))
            .unwrap();
    cache.start_from_stable_version(version).unwrap();
    let mut s = scanner(dir.path(), ConnectorMode::Streaming);
    assert!(s.next_scanner_actions(true, &cache).unwrap().is_empty());
    let staged = dir.path().join("staged");
    std::fs::write(&staged, b"new").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&staged)
        .unwrap()
        .set_modified(time)
        .unwrap();
    std::fs::rename(&staged, &target).unwrap();
    assert_eq!(s.next_scanner_actions(true, &cache).unwrap().len(), 1);
}

#[test]
fn test_file_changed_after_listing_gets_final_read() {
    use pathway_engine::connectors::metadata::FileLikeMetadata;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let key = path.as_os_str().as_bytes();
    std::fs::write(&path, b"original").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(10))
        .unwrap();
    let mut s = scanner(dir.path(), ConnectorMode::Streaming);
    let mut cache = storage();
    assert_eq!(s.next_scanner_actions(true, &cache).unwrap().len(), 1);
    // The file was settled when listed; a writer changes it before the
    // queued action is read. Model the actual contents and metadata that
    // read_object_consistently returns and the reader puts into its cache.
    std::fs::write(&path, b"first---").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(SystemTime::now() + Duration::from_secs(2))
        .unwrap();
    let contents = s.read_object(key).unwrap();
    let fs_meta = std::fs::metadata(&path).unwrap();
    let mtime = fs_meta.modified().unwrap();
    let mut metadata = FileLikeMetadata::from_fs_meta(&path, &fs_meta);
    s.prepare_metadata_for_cache(key, &mut metadata);
    assert!(metadata.needs_final_read);
    cache.place_object(key, &contents, metadata).unwrap();
    // One more same-second, same-length edit after that read.
    std::fs::write(&path, b"lastedit").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(mtime)
        .unwrap();
    std::thread::sleep(Duration::from_millis(3100));
    assert_eq!(s.next_scanner_actions(true, &cache).unwrap().len(), 1);
    assert_eq!(cache.get_object_with_metadata(key).unwrap().0, b"first---");
    assert_eq!(std::fs::read(&path).unwrap(), b"lastedit");
}

#[test]
fn test_restart_retains_final_read_after_provisional_read() {
    use pathway_engine::connectors::metadata::FileLikeMetadata;
    use pathway_engine::persistence::backends::FilesystemKVStorage;
    use std::time::Instant;
    let dir = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let key = path.as_os_str().as_bytes();
    let mut cache =
        CachedObjectStorage::new(Box::new(FilesystemKVStorage::new(state.path()).unwrap()))
            .unwrap();
    let mut s = scanner(dir.path(), ConnectorMode::Streaming);
    let started = Instant::now();
    loop {
        std::fs::write(&path, b"first---").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(SystemTime::now() + Duration::from_secs(2))
            .unwrap();
        if !s.next_scanner_actions(true, &cache).unwrap().is_empty() {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(8));
        std::thread::sleep(Duration::from_millis(100));
    }
    let fs_meta = std::fs::metadata(&path).unwrap();
    let mtime = fs_meta.modified().unwrap();
    let contents = s.read_object(key).unwrap();
    let mut metadata = FileLikeMetadata::from_fs_meta(&path, &fs_meta);
    s.prepare_metadata_for_cache(key, &mut metadata);
    assert!(metadata.needs_final_read);
    cache.place_object(key, &contents, metadata).unwrap();
    let version = cache.actual_version();
    {
        let acc = cache.get_external_accessor();
        let mut a = acc.lock().unwrap();
        a.start_forced_state_upload().unwrap();
        a.wait_for_all_uploads().unwrap();
    }
    drop(cache);
    std::fs::write(&path, b"lastedit").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(mtime)
        .unwrap();
    std::thread::sleep(Duration::from_millis(3100));
    let mut cache =
        CachedObjectStorage::new(Box::new(FilesystemKVStorage::new(state.path()).unwrap()))
            .unwrap();
    cache.start_from_stable_version(version).unwrap();
    let mut restarted = scanner(dir.path(), ConnectorMode::Streaming);
    assert_eq!(
        restarted.next_scanner_actions(true, &cache).unwrap().len(),
        1
    );
    assert_eq!(
        s.next_scanner_actions(true, &cache).unwrap().len(),
        1,
        "without restart, the same file does get its final read"
    );
}

#[test]
fn test_legacy_snapshot_is_verified_before_learning_inode() -> eyre::Result<()> {
    use pathway_engine::connectors::metadata::FileLikeMetadata;
    use pathway_engine::persistence::backends::FilesystemKVStorage;
    use pathway_engine::persistence::cached_object_storage::EventsBatch;

    let dir = tempfile::tempdir()?;
    let state = tempfile::tempdir()?;
    let path = dir.path().join("data");
    let key = path.as_os_str().as_bytes();
    let mtime = SystemTime::now() - Duration::from_secs(10);
    std::fs::write(&path, b"old")?;
    let file = std::fs::File::options().write(true).open(&path)?;
    file.set_modified(mtime)?;
    let metadata = FileLikeMetadata::from_fs_meta(&path, &file.metadata()?);
    let mut cache = CachedObjectStorage::new(Box::new(FilesystemKVStorage::new(state.path())?))?;
    cache.place_object(key, b"old", metadata)?;
    let version = cache.actual_version();
    {
        let accessor = cache.get_external_accessor();
        let mut accessor = accessor.lock().unwrap();
        accessor.start_forced_state_upload()?;
        accessor.wait_for_all_uploads()?;
    }
    drop(cache);
    // Keep the original batch prefix, exactly as written before the extension.
    for entry in std::fs::read_dir(state.path())? {
        let entry = entry?;
        if entry
            .path()
            .extension()
            .is_some_and(|ext| ext == "metadata")
        {
            let legacy: EventsBatch = bincode::deserialize(&std::fs::read(entry.path())?)?;
            std::fs::write(entry.path(), bincode::serialize(&legacy)?)?;
        }
    }
    // A replacement while the process was stopped must not be silently adopted.
    let replacement = dir.path().join("replacement");
    std::fs::write(&replacement, b"new")?;
    std::fs::File::options()
        .write(true)
        .open(&replacement)?
        .set_modified(mtime)?;
    std::fs::rename(&replacement, &path)?;
    let mut cache = CachedObjectStorage::new(Box::new(FilesystemKVStorage::new(state.path())?))?;
    cache.start_from_stable_version(version)?;
    let mut s = scanner(dir.path(), ConnectorMode::Streaming);
    assert_eq!(s.next_scanner_actions(true, &cache)?.len(), 1);
    let contents = s.read_object(key)?;
    assert_eq!(contents, b"new");
    let mut metadata = s.object_metadata(key)?.unwrap();
    s.prepare_metadata_for_cache(key, &mut metadata);
    cache.place_object(key, &contents, metadata)?;
    assert!(s.next_scanner_actions(true, &cache)?.is_empty());
    let version = cache.actual_version();
    {
        let accessor = cache.get_external_accessor();
        let mut accessor = accessor.lock().unwrap();
        accessor.start_forced_state_upload()?;
        accessor.wait_for_all_uploads()?;
    }
    drop(cache);
    let mut cache = CachedObjectStorage::new(Box::new(FilesystemKVStorage::new(state.path())?))?;
    cache.start_from_stable_version(version)?;
    let mut restarted = scanner(dir.path(), ConnectorMode::Streaming);
    assert!(restarted.next_scanner_actions(true, &cache)?.is_empty());
    Ok(())
}
