use std::collections::HashMap;
use std::ffi::OsStr;
use std::fmt::Debug;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, UNIX_EPOCH};

use log::{error, warn};

use crate::connectors::data_storage::scanner::{PosixLikeScanner, QueuedAction};
use crate::connectors::data_storage::sharding::ShardSelector;
use crate::connectors::data_storage::ConnectorMode;
use crate::connectors::metadata::FileLikeMetadata;
use crate::connectors::ReadError;
use crate::persistence::cached_object_storage::CachedObjectStorage;
use crate::timestamp::current_unix_timestamp_secs;

use glob::Pattern as GlobPattern;

/// Upper width of the "possibly still being written" window. An object whose
/// modification time is further than this ahead of the sampled clock carries
/// a forged or foreign timestamp rather than evidence of an in-progress
/// write, and is ingested immediately. This bounds the timestamp skew
/// considered by the settle-time heuristic.
const MAX_TIMESTAMP_SKEW_SECS: u64 = 300;

/// Maximum time a continuously changing file waits before another read.
const MAX_DEFERRAL: Duration = Duration::from_secs(5);

/// Checks whether writes to the object could still be in progress: until its
/// modification time falls strictly behind the filesystem clock, a later
/// write can land within the same second and leave the metadata — compared
/// at second precision — unchanged. Such an object is deferred for at most
/// five seconds, with a final reread after writes settle. Objects without a
/// modification time are ingested immediately, as before.
fn may_still_be_written(metadata: &FileLikeMetadata, fs_now_secs: u64) -> bool {
    metadata.modified_at.is_some_and(|modified_at| {
        modified_at >= fs_now_secs && modified_at - fs_now_secs <= MAX_TIMESTAMP_SKEW_SECS
    })
}

/// Samples "now" from the clock that stamps modification times on the
/// scanned filesystem, by writing to an anonymous temporary file in the scanned
/// directory and reading its mtime through the same open descriptor. The file
/// is closed right after each sample. Where the filesystem has no anonymous
/// files (`O_TMPFILE`), e.g. on NFS, the temporary file is named and unlinked
/// at once, and a file kept open after its unlink stays listed (as `.nfsXXXX`
/// on NFS) until it is closed. A probe held open across scans would therefore
/// be listed, and with its always-fresh mtime read every five seconds as data.
/// A probe that lives only for the duration of a sample is never older than
/// the settle window, so the scanner of any worker defers it and never reads it. Comparing
/// object mtimes against a same-filesystem timestamp keeps the raciness check
/// within a single clock domain: neither the local clock nor the writers' clocks take part (for a
/// network filesystem, the server stamps both the probe and the data files).
/// When the probe can't be written — a read-only mount, no fixed directory
/// in the glob — the local clock is used instead, which is exact for local
/// filesystems and a best-effort approximation for network ones.
#[derive(Debug)]
struct FsClockProbe {
    probe_directory: Option<PathBuf>,
    fallback_reported: bool,
    #[cfg(test)]
    samples_taken: usize,
}

impl FsClockProbe {
    fn new(glob_pattern: &str) -> Self {
        Self {
            probe_directory: Self::scanned_directory(glob_pattern),
            fallback_reported: false,
            #[cfg(test)]
            samples_taken: 0,
        }
    }

    /// The deepest wildcard-free existing directory of the pattern: the
    /// probe must live on the same filesystem as the scanned objects.
    fn scanned_directory(pattern: &str) -> Option<PathBuf> {
        let fixed_prefix_end = pattern.find(['*', '?', '[']).unwrap_or(pattern.len());
        let fixed_prefix = &pattern[..fixed_prefix_end];
        let mut candidate = if fixed_prefix.is_empty() {
            Path::new(".")
        } else {
            Path::new(fixed_prefix)
        };
        loop {
            if candidate.is_dir() {
                return Some(candidate.to_path_buf());
            }
            candidate = candidate.parent()?;
        }
    }

    fn sample(&mut self) -> u64 {
        #[cfg(test)]
        {
            self.samples_taken += 1;
        }
        if let Some(probe_directory) = &self.probe_directory {
            match Self::stamp_and_read(probe_directory) {
                Ok(now_secs) => return now_secs,
                Err(e) => {
                    if !self.fallback_reported {
                        warn!(
                            "Failed to refresh the filesystem clock probe in {}: {e}. Falling back \
                            to the local clock; if it diverges from the clock of the machine \
                            hosting the filesystem, files modified more than once within one \
                            second may be detected less reliably.",
                            probe_directory.display(),
                        );
                        self.fallback_reported = true;
                    }
                }
            }
        }
        current_unix_timestamp_secs()
    }

    fn stamp_and_read(probe_directory: &Path) -> io::Result<u64> {
        // Static scans never sample, so they never create a probe. The file is
        // removed when `probe` is dropped at the end of this function.
        let probe = tempfile::tempfile_in(probe_directory)?;
        // A nonempty write updates mtime using the filesystem's clock. Never
        // reopen the probe by path.
        probe.write_all_at(b"\0", 0)?;
        let modified = probe.metadata()?.modified()?;
        modified
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .map_err(io::Error::other)
    }
}

#[derive(Debug)]
struct PendingFile {
    since: Instant,
    seen: bool,
}

#[derive(Debug)]
#[allow(clippy::module_name_repetitions)]
pub struct FilesystemScanner {
    path: GlobPattern,
    object_pattern: String,
    shard_selector: ShardSelector,
    streaming_mode: ConnectorMode,
    clock_probe: FsClockProbe,
    read_clock: Option<u64>,
    pending_files: HashMap<Vec<u8>, PendingFile>,
}

impl PosixLikeScanner for FilesystemScanner {
    fn object_metadata(
        &mut self,
        object_path: &[u8],
    ) -> Result<Option<FileLikeMetadata>, ReadError> {
        let path: PathBuf = OsStr::from_bytes(object_path).into();
        match std::fs::metadata(&path) {
            Ok(metadata) => Ok(Some(FileLikeMetadata::from_fs_meta(&path, &metadata))),
            Err(e) => {
                if matches!(e.kind(), std::io::ErrorKind::NotFound) {
                    Ok(None)
                } else {
                    Err(ReadError::Io(e))
                }
            }
        }
    }

    fn read_object(&mut self, object_path: &[u8]) -> Result<Vec<u8>, ReadError> {
        let path: PathBuf = OsStr::from_bytes(object_path).into();
        if self.read_clock.is_none() && self.streaming_mode.is_polling_enabled() {
            // A read queued without a scan, e.g. by the recovery after a restart.
            self.read_clock = Some(self.clock_probe.sample());
        }
        Ok(std::fs::read(path)?)
    }

    fn next_scanner_actions(
        &mut self,
        are_deletions_enabled: bool,
        cached_object_storage: &CachedObjectStorage,
    ) -> Result<Vec<QueuedAction>, ReadError> {
        // The clock is sampled before any object is examined: an object
        // modified after its own stat below then always has mtime >= the
        // sample and gets deferred, no matter how long the listing takes.
        // Only the polling mode defers — a deferred object is picked up by
        // one of the next scans, which a one-shot static run doesn't have.
        let fs_now = self
            .streaming_mode
            .is_polling_enabled()
            .then(|| self.clock_probe.sample());
        // Every read of the actions returned here happens after this sample,
        // so it is a lower bound of the clock at each read: an object written
        // after the sample has mtime >= it and its read is marked provisional.
        // An earlier bound can only mark more reads, never fewer, and saves a
        // probe per read (about half a millisecond each on NFS).
        self.read_clock = fs_now;
        let scan_started = Instant::now();
        for pending in self.pending_files.values_mut() {
            pending.seen = false;
        }
        let mut result = Vec::new();
        if are_deletions_enabled {
            result.append(&mut self.new_deletion_and_replacement_actions(
                cached_object_storage,
                fs_now,
                scan_started,
            ));
        }
        result.append(&mut self.new_insertion_actions(
            cached_object_storage,
            fs_now,
            scan_started,
        )?);
        // Files that vanished before their first read must not leave pending state.
        self.pending_files.retain(|_, pending| pending.seen);
        Ok(result)
    }

    fn prepare_metadata_for_cache(&mut self, _path: &[u8], metadata: &mut FileLikeMetadata) {
        // Use the clock sampled BEFORE reading: the scan's sample. A later
        // sample could cross a second boundary and incorrectly declare the
        // just-read contents final.
        metadata.needs_final_read = self
            .read_clock
            .is_some_and(|now| may_still_be_written(metadata, now));
    }

    fn has_pending_actions(&self) -> bool {
        false // FS scanner doesn't provide the change actions in chunks
    }

    fn short_description(&self) -> String {
        format!("FileSystem({})", self.path)
    }

    fn can_object_change_during_read(&self) -> bool {
        // A file is created empty and written afterwards, and the two steps
        // may straddle a scan.
        true
    }
}

impl FilesystemScanner {
    pub fn new(
        path: &str,
        object_pattern: &str,
        shard_selector: ShardSelector,
        streaming_mode: ConnectorMode,
    ) -> Result<FilesystemScanner, ReadError> {
        let path_glob = GlobPattern::new(path)?;
        Ok(Self {
            path: path_glob,
            object_pattern: object_pattern.to_string(),
            shard_selector,
            streaming_mode,
            clock_probe: FsClockProbe::new(path),
            read_clock: None,
            pending_files: HashMap::new(),
        })
    }

    fn new_deletion_and_replacement_actions(
        &mut self,
        cached_object_storage: &CachedObjectStorage,
        fs_now: Option<u64>,
        scan_started: Instant,
    ) -> Vec<QueuedAction> {
        let mut result = Vec::new();
        for (encoded_path, stored_tag) in cached_object_storage.get_iter() {
            let path: PathBuf = OsStr::from_bytes(encoded_path).into();
            match std::fs::metadata(&path) {
                Err(e) => {
                    let is_deleted = e.kind() == std::io::ErrorKind::NotFound;
                    if is_deleted {
                        result.push(QueuedAction::Delete(encoded_path.to_vec()));
                    }
                }
                Ok(metadata) => {
                    let actual_metadata = FileLikeMetadata::from_fs_meta(&path, &metadata);
                    let is_updated = cached_object_storage.is_changed(stored_tag, &actual_metadata);
                    // Pending files also need a final read when their metadata
                    // matches: a same-second rewrite can leave the tag unchanged.
                    if (is_updated || self.pending_files.contains_key(encoded_path.as_ref()))
                        && self.should_read(encoded_path, &actual_metadata, fs_now, scan_started)
                    {
                        result.push(QueuedAction::Update(encoded_path.to_vec(), actual_metadata));
                    }
                }
            }
        }
        result
    }

    fn new_insertion_actions(
        &mut self,
        cached_object_storage: &CachedObjectStorage,
        fs_now: Option<u64>,
        scan_started: Instant,
    ) -> Result<Vec<QueuedAction>, ReadError> {
        let mut result = Vec::new();
        for entry in self.get_matching_file_paths()? {
            let object_key = entry.as_os_str().as_bytes();
            if !self.shard_selector.owns(object_key) {
                continue;
            }
            if cached_object_storage.contains_object(object_key) {
                continue;
            }
            let metadata = match std::fs::metadata(&entry) {
                Err(_) => continue,
                Ok(metadata) => FileLikeMetadata::from_fs_meta(&entry, &metadata),
            };
            if !self.should_read(object_key, &metadata, fs_now, scan_started) {
                continue;
            }
            result.push(QueuedAction::Read(object_key.into(), metadata));
        }
        Ok(result)
    }

    /// A forced read is provisional: retain the pending entry until a scan
    /// sees a settled file, then read it again even if its tag is unchanged.
    fn should_read(
        &mut self,
        path: &[u8],
        metadata: &FileLikeMetadata,
        fs_now: Option<u64>,
        scan_started: Instant,
    ) -> bool {
        if fs_now.is_none_or(|now| !may_still_be_written(metadata, now)) {
            self.pending_files.remove(path);
            return true;
        }
        let pending = self
            .pending_files
            .entry(path.to_vec())
            .or_insert(PendingFile {
                since: scan_started,
                seen: true,
            });
        pending.seen = true;
        if scan_started.duration_since(pending.since) >= MAX_DEFERRAL {
            pending.since = scan_started;
            return true;
        }
        false
    }

    fn get_matching_file_paths(&self) -> Result<Vec<PathBuf>, ReadError> {
        let mut result = Vec::new();

        let file_and_folder_paths = glob::glob(self.path.as_str())?.flatten();
        for entry in file_and_folder_paths {
            // If an entry is a file, it should just be added to result
            if entry.is_file() {
                result.push(entry);
                continue;
            }

            // Otherwise scan all files in all subdirectories and add them
            let Some(path) = entry.to_str() else {
                error!(
                    "Non-unicode paths are not supported. Ignoring: {}",
                    entry.display()
                );
                continue;
            };

            let folder_scan_pattern = format!("{path}/**/{}", self.object_pattern);
            let folder_contents = glob::glob(&folder_scan_pattern)?.flatten();
            for nested_entry in folder_contents {
                if nested_entry.is_file() {
                    result.push(nested_entry);
                }
            }
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::fs::File;
    use std::time::{Duration, SystemTime};

    use tempfile::tempdir;

    use crate::persistence::backends::MockKVStorage;

    fn make_scanner(dir: &Path, mode: ConnectorMode) -> FilesystemScanner {
        FilesystemScanner::new(dir.to_str().unwrap(), "*", ShardSelector::new(0, 1), mode).unwrap()
    }

    fn empty_storage() -> CachedObjectStorage {
        CachedObjectStorage::new(Box::new(MockKVStorage {})).unwrap()
    }

    fn set_mtime(path: &Path, time: SystemTime) {
        File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(time)
            .unwrap();
    }

    #[test]
    fn test_streaming_scan_defers_object_until_its_modification_second_passes() {
        let dir = tempdir().unwrap();
        let target = dir.path().join("a.txt");
        std::fs::write(&target, b"payload").unwrap();
        // Pin the mtime slightly ahead of any probe stamp this test takes:
        // for the scanner the object looks as if it were being written to
        // right now, regardless of where the second boundary falls.
        set_mtime(&target, SystemTime::now() + Duration::from_secs(2));

        let mut scanner = make_scanner(dir.path(), ConnectorMode::Streaming);
        let storage = empty_storage();
        assert!(scanner
            .next_scanner_actions(true, &storage)
            .unwrap()
            .is_empty());

        // The write burst ends: the mtime falls behind the filesystem clock
        // and the object is picked up (the probe itself is never listed).
        set_mtime(&target, SystemTime::now() - Duration::from_secs(5));
        let actions = scanner.next_scanner_actions(true, &storage).unwrap();
        assert_eq!(actions.len(), 1);
        assert!(
            matches!(&actions[0], QueuedAction::Read(path, _) if path == target.as_os_str().as_bytes())
        );
    }

    #[test]
    fn test_static_scan_reads_fresh_objects_immediately() {
        let dir = tempdir().unwrap();
        let target = dir.path().join("a.txt");
        std::fs::write(&target, b"payload").unwrap();
        set_mtime(&target, SystemTime::now() + Duration::from_secs(2));

        // A one-shot run has no next scan to defer to: the object must be
        // read right away, and no clock probe may be dropped into the
        // scanned directory.
        let mut scanner = make_scanner(dir.path(), ConnectorMode::Static);
        let storage = empty_storage();
        let actions = scanner.next_scanner_actions(true, &storage).unwrap();
        assert_eq!(actions.len(), 1);
        assert!(
            matches!(&actions[0], QueuedAction::Read(path, _) if path == target.as_os_str().as_bytes())
        );
        assert_eq!(scanner.clock_probe.samples_taken, 0);
    }

    #[test]
    fn test_rename_replacement_with_equal_mtime_size_and_owner_is_detected() {
        let dir = tempdir().unwrap();
        let target = dir.path().join("a.txt");
        let pinned_mtime = SystemTime::now() - Duration::from_mins(1);

        std::fs::write(&target, b"version-one").unwrap();
        set_mtime(&target, pinned_mtime);
        let stored_metadata =
            FileLikeMetadata::from_fs_meta(&target, &std::fs::metadata(&target).unwrap());
        let mut storage = empty_storage();
        storage
            .place_object(
                target.as_os_str().as_bytes(),
                b"version-one",
                stored_metadata,
            )
            .unwrap();

        // The atomic replacement pattern: a staged file of the same size,
        // with a deliberately identical mtime, rename-swapped over the
        // target. Only the inode betrays the change.
        let staged = dir.path().join("staged.tmp");
        std::fs::write(&staged, b"version-two").unwrap();
        set_mtime(&staged, pinned_mtime);
        std::fs::rename(&staged, &target).unwrap();

        let mut scanner = make_scanner(dir.path(), ConnectorMode::Streaming);
        let actions = scanner.next_scanner_actions(true, &storage).unwrap();
        assert_eq!(actions.len(), 1);
        assert!(
            matches!(&actions[0], QueuedAction::Update(path, _) if path == target.as_os_str().as_bytes())
        );
    }
}
