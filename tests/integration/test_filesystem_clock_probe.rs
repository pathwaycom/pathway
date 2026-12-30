// Copyright © 2026 Pathway

use pathway_engine::connectors::data_storage::scanner::{FilesystemScanner, PosixLikeScanner};
use pathway_engine::connectors::data_storage::sharding::ShardSelector;
use pathway_engine::connectors::data_storage::ConnectorMode;
use pathway_engine::persistence::backends::MockKVStorage;
use pathway_engine::persistence::cached_object_storage::CachedObjectStorage;
use std::os::unix::fs::symlink;
use std::time::{Duration, SystemTime};

fn storage() -> CachedObjectStorage {
    CachedObjectStorage::new(Box::new(MockKVStorage {})).unwrap()
}

fn scanner(path: &std::path::Path, mode: ConnectorMode) -> FilesystemScanner {
    FilesystemScanner::new(path.to_str().unwrap(), "*", ShardSelector::new(0, 1), mode).unwrap()
}

#[test]
fn test_probe_preserves_existing_user_file() {
    let dir = tempfile::tempdir().unwrap();
    let probe = dir.path().join(".pathway-fs-clock-probe");
    std::fs::write(&probe, b"valuable user data").unwrap();
    let mut s = scanner(dir.path(), ConnectorMode::Streaming);
    s.next_scanner_actions(true, &storage()).unwrap();
    assert_eq!(std::fs::read(&probe).unwrap(), b"valuable user data");
    drop(s);
    assert_eq!(std::fs::read(&probe).unwrap(), b"valuable user data");
}

#[test]
fn test_probe_preserves_symlink_target() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let victim = outside.path().join("victim");
    std::fs::write(&victim, b"valuable user data").unwrap();
    symlink(&victim, dir.path().join(".pathway-fs-clock-probe")).unwrap();
    let mut s = scanner(dir.path(), ConnectorMode::Streaming);
    s.next_scanner_actions(true, &storage()).unwrap();
    assert_eq!(std::fs::read(&victim).unwrap(), b"valuable user data");
    drop(s);
    assert!(dir.path().join(".pathway-fs-clock-probe").is_symlink());
}

#[test]
fn test_static_scan_reads_former_probe_name() {
    let dir = tempfile::tempdir().unwrap();
    let probe = dir.path().join(".pathway-fs-clock-probe");
    std::fs::write(&probe, b"valid data").unwrap();
    let mut s = scanner(&probe, ConnectorMode::Static);
    assert_eq!(s.next_scanner_actions(true, &storage()).unwrap().len(), 1);
}

#[test]
fn test_streaming_probes_leave_no_directory_entries() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("data.txt");
    std::fs::write(&target, b"payload").unwrap();
    let file = std::fs::File::options().write(true).open(&target).unwrap();
    file.set_modified(SystemTime::now() - Duration::from_secs(5))
        .unwrap();
    let mut first = scanner(dir.path(), ConnectorMode::Streaming);
    let mut second = scanner(dir.path(), ConnectorMode::Streaming);
    let cache = storage();
    for _ in 0..2 {
        assert_eq!(first.next_scanner_actions(true, &cache).unwrap().len(), 1);
        assert_eq!(second.next_scanner_actions(true, &cache).unwrap().len(), 1);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
    drop(first);
    assert_eq!(second.next_scanner_actions(true, &cache).unwrap().len(), 1);
    drop(second);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn test_streaming_probe_defers_fresh_file_until_settled() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("data.txt");
    std::fs::write(&target, b"payload").unwrap();
    let file = std::fs::File::options().write(true).open(&target).unwrap();
    file.set_modified(SystemTime::now() + Duration::from_secs(1))
        .unwrap();
    let mut s = scanner(dir.path(), ConnectorMode::Streaming);
    let cache = storage();
    assert!(s.next_scanner_actions(true, &cache).unwrap().is_empty());
    std::thread::sleep(Duration::from_millis(2100));
    assert_eq!(s.next_scanner_actions(true, &cache).unwrap().len(), 1);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

// Keep writing on every scan, including across the five-second deadline.
// After a provisional read, make a final same-second edit and check that it
// is still read once the file settles, even when the metadata tag is unchanged.
fn check_bounded_deferral(existing: bool, append_final: bool, reads: usize) {
    use std::io::Write;
    use std::os::unix::ffi::OsStrExt;
    use std::time::Instant;

    use pathway_engine::connectors::data_storage::scanner::QueuedAction;
    use pathway_engine::connectors::metadata::FileLikeMetadata;

    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("active.txt");
    let key = target.as_os_str().as_bytes();
    let mut cache = storage();
    if existing {
        std::fs::write(&target, b"old").unwrap();
        let file = std::fs::File::options().write(true).open(&target).unwrap();
        file.set_modified(SystemTime::now() - Duration::from_secs(10))
            .unwrap();
        let meta = FileLikeMetadata::from_fs_meta(&target, &file.metadata().unwrap());
        cache.place_object(key, b"old", meta).unwrap();
    }
    let mut s = scanner(dir.path(), ConnectorMode::Streaming);
    let mut last_mtime = SystemTime::now();
    for read_index in 0..reads {
        let started = Instant::now();
        let mut attempts = 0;
        loop {
            let contents = format!("{attempts:08}");
            std::fs::write(&target, contents.as_bytes()).unwrap();
            // Keep the file in the unsettled window across second boundaries.
            std::fs::File::options()
                .write(true)
                .open(&target)
                .unwrap()
                .set_modified(SystemTime::now() + Duration::from_secs(2))
                .unwrap();
            let actions = s.next_scanner_actions(true, &cache).unwrap();
            if !actions.is_empty() {
                if read_index == 0 {
                    assert!(started.elapsed() >= Duration::from_secs(5));
                }
                assert_eq!(actions.len(), 1);
                if cache.contains_object(key) {
                    assert!(matches!(&actions[0], QueuedAction::Update(path, _) if path == key));
                } else {
                    assert!(matches!(&actions[0], QueuedAction::Read(path, _) if path == key));
                }
                let fs_meta = std::fs::metadata(&target).unwrap();
                last_mtime = fs_meta.modified().unwrap();
                let meta = FileLikeMetadata::from_fs_meta(&target, &fs_meta);
                cache.place_object(key, contents.as_bytes(), meta).unwrap();
                break;
            }
            assert!(started.elapsed() < Duration::from_secs(8), "file starved");
            attempts += 1;
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    if append_final {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&target)
            .unwrap();
        file.write_all(b"final addition").unwrap();
    } else {
        std::fs::write(&target, b"lastedit").unwrap();
    }
    let file = std::fs::File::options().write(true).open(&target).unwrap();
    file.set_modified(last_mtime).unwrap();
    let final_metadata = FileLikeMetadata::from_fs_meta(&target, &file.metadata().unwrap());
    if !append_final {
        assert!(!cache.is_changed(cache.stored_tag(key).unwrap(), &final_metadata));
    }
    std::thread::sleep(Duration::from_millis(3100));
    let actions = s.next_scanner_actions(true, &cache).unwrap();
    assert_eq!(actions.len(), 1);
    assert!(matches!(&actions[0], QueuedAction::Update(path, _) if path == key));
    let final_contents = s.read_object(key).unwrap();
    if append_final {
        assert!(final_contents.ends_with(b"final addition"));
    } else {
        assert_eq!(final_contents, b"lastedit");
    }
    cache
        .place_object(key, &final_contents, final_metadata)
        .unwrap();
    assert!(s.next_scanner_actions(true, &cache).unwrap().is_empty());
}

#[test]
fn test_new_active_file_is_read_after_five_seconds_and_final_append_is_seen() {
    check_bounded_deferral(false, true, 1);
}

#[test]
fn test_active_updates_are_read_every_five_seconds_and_final_same_tag_edit_is_seen() {
    check_bounded_deferral(true, false, 2);
}
