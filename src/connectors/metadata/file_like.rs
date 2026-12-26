// Copyright © 2026 Pathway

use log::error;
use std::collections::HashMap;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::DateTime;
use s3::serde_types::Object as S3Object;
use serde::{Deserialize, Serialize};

use crate::timestamp::current_unix_timestamp_secs;

/// Basic metadata for a file-like object
#[allow(clippy::module_name_repetitions)]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, Ord, PartialOrd)]
pub struct FileLikeMetadata {
    // Creation and modification time may not be available at some platforms
    // Stored in u64 for easy serialization
    created_at: Option<u64>,
    pub modified_at: Option<u64>,

    // Owner may be unavailable at some platforms
    owner: Option<String>,

    // Path should always be available. We make it String for two reasons:
    // * S3 path is denoted as a String
    // * This object is directly serialized and passed into a connector row
    pub path: String,

    // Size (in bytes) should be always available.
    pub size: u64,

    // Record acquisition time. Required for the real-time indexer processes
    // to determine the gap between finding file and indexing it.
    seen_at: u64,

    // Persisted by the cached-object batch extension, keeping the original
    // metadata encoding and user-visible JSON unchanged.
    #[serde(skip)]
    pub inode: Option<u64>,
    #[serde(skip)]
    pub needs_final_read: bool,
}

impl FileLikeMetadata {
    pub fn from_fs_meta(path: &Path, meta: &std::fs::Metadata) -> Self {
        let created_at = metadata_time_to_unix_timestamp(meta.created().ok());
        let modified_at = metadata_time_to_unix_timestamp(meta.modified().ok());
        let owner = file_owner::get_owner(meta);

        Self {
            created_at,
            modified_at,
            owner,
            path: path.to_string_lossy().to_string(),
            size: meta.len(),
            seen_at: current_unix_timestamp_secs(),
            inode: file_inode(meta),
            needs_final_read: false,
        }
    }

    pub fn from_s3_object(object: &S3Object) -> Self {
        let modified_at: Option<u64> = match DateTime::parse_from_rfc3339(&object.last_modified) {
            Ok(last_modified) => {
                if let Ok(last_modified) = last_modified.timestamp().try_into() {
                    Some(last_modified)
                } else {
                    error!("S3 modification time is not a UNIX timestamp: {last_modified}");
                    None
                }
            }
            Err(e) => {
                error!(
                    "Failed to parse RFC 3339 timestamp '{}' from S3 metadata: {e}",
                    object.last_modified
                );
                None
            }
        };

        Self {
            created_at: None,
            modified_at,
            owner: object.owner.as_ref().map(|owner| owner.id.clone()),
            path: object.key.clone(),
            size: object.size,
            seen_at: current_unix_timestamp_secs(),
            inode: None,
            needs_final_read: false,
        }
    }

    /// Checks if file contents could have been changed.
    ///
    /// `ScannerTag` and `OwnerInterner::is_changed` mirror these fields and
    /// additionally request verification of provisional reads. Keep the
    /// physical change comparisons in sync.
    pub fn is_changed(&self, other: &FileLikeMetadata) -> bool {
        self.modified_at != other.modified_at
            || self.size != other.size
            || self.owner != other.owner
            || inode_differs(self.inode, other.inode)
    }
}

/// Older snapshots have no inode. Revalidate their filesystem objects once
/// rather than silently adopting an inode for potentially replaced contents.
fn inode_differs(stored: Option<u64>, actual: Option<u64>) -> bool {
    actual.is_some() && stored != actual
}

// The `Option` matches the non-unix variant below, where no inode exists.
#[cfg(target_family = "unix")]
#[allow(clippy::unnecessary_wraps)]
fn file_inode(metadata: &std::fs::Metadata) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    Some(metadata.ino())
}

#[cfg(not(target_family = "unix"))]
fn file_inode(_metadata: &std::fs::Metadata) -> Option<u64> {
    None
}

/// A compact digest of `FileLikeMetadata` holding only the fields that
/// `FileLikeMetadata::is_changed` compares. The posix-like scanners keep one
/// tag per watched object in RAM, so it must stay small and heap-free: the
/// owner string is replaced by an id interned in `OwnerInterner`, and the
/// optional modification time and inode are manually unpacked into a value
/// plus a `has_*` flag each — `Option<u64>` has no niche and two of them
/// would inflate the struct from 32 to 48 bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScannerTag {
    modified_at: u64, // Meaningful only when `has_mtime`; 0 otherwise.
    size: u64,
    inode: u64, // Meaningful only when `has_inode`; 0 otherwise.
    owner_id: u32,
    has_mtime: bool,
    has_inode: bool,
    needs_final_read: bool,
}

// The tag is held once per watched object of the scanned corpora, multiplied
// by the hash map load factor, so every byte counts. If a new field makes it
// legitimately larger, update this assertion consciously.
const _: () = assert!(std::mem::size_of::<ScannerTag>() == 32);

impl ScannerTag {
    fn modified_at(&self) -> Option<u64> {
        self.has_mtime.then_some(self.modified_at)
    }

    fn inode(&self) -> Option<u64> {
        self.has_inode.then_some(self.inode)
    }
}

const NO_OWNER_ID: u32 = 0;

/// Maps owner strings to compact ids for `ScannerTag`. A corpus typically has
/// only a handful of distinct owners, so the side table stays tiny. Ids are
/// never reused: entries are kept even after the last object of an owner is
/// gone.
#[derive(Debug, Default)]
pub struct OwnerInterner {
    owner_ids: HashMap<String, u32>,
}

impl OwnerInterner {
    /// Builds the in-RAM tag for a metadata entry, interning its owner.
    pub fn tag(&mut self, metadata: &FileLikeMetadata) -> ScannerTag {
        ScannerTag {
            modified_at: metadata.modified_at.unwrap_or(0),
            has_mtime: metadata.modified_at.is_some(),
            inode: metadata.inode.unwrap_or(0),
            has_inode: metadata.inode.is_some(),
            needs_final_read: metadata.needs_final_read,
            size: metadata.size,
            owner_id: self.intern_owner(metadata.owner.as_deref()),
        }
    }

    /// Compares physical metadata and requests verification of provisional reads. An owner that was never interned can't be equal
    /// to any stored owner, hence it always compares as changed.
    pub fn is_changed(&self, stored: &ScannerTag, actual: &FileLikeMetadata) -> bool {
        stored.needs_final_read
            || stored.modified_at() != actual.modified_at
            || stored.size != actual.size
            || inode_differs(stored.inode(), actual.inode)
            || self.lookup_owner(actual.owner.as_deref()) != Some(stored.owner_id)
    }

    fn intern_owner(&mut self, owner: Option<&str>) -> u32 {
        let Some(owner) = owner else {
            return NO_OWNER_ID;
        };
        if let Some(id) = self.owner_ids.get(owner) {
            return *id;
        }
        let id = u32::try_from(self.owner_ids.len() + 1).expect("too many distinct owners");
        self.owner_ids.insert(owner.to_string(), id);
        id
    }

    fn lookup_owner(&self, owner: Option<&str>) -> Option<u32> {
        match owner {
            None => Some(NO_OWNER_ID),
            Some(owner) => self.owner_ids.get(owner).copied(),
        }
    }
}

#[cfg(target_os = "linux")]
mod file_owner {
    use log::{error, warn};
    use nix::unistd::User;
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, Instant};

    use crate::retry::{execute_with_retries, RetryConfig};

    const ERROR_THROTTLE_INTERVAL_PER_UID: Duration = Duration::from_mins(1);

    // NSS configuration can change at runtime (e.g. sssd coming up), so a
    // "UID not found" answer is only cached for a limited time. Positive
    // entries are kept forever.
    const NEGATIVE_CACHE_TTL: Duration = Duration::from_mins(1);

    enum CachedResolution {
        Found(String),
        NotFound(Instant),
    }

    thread_local! {
        static UID_USER_CACHE: RefCell<HashMap<u32, CachedResolution>> = RefCell::new(HashMap::new());
        static LAST_ERROR_REPORTED_AT: RefCell<HashMap<u32, Instant>> = RefCell::new(HashMap::new());
    }

    fn need_to_report_error(uid: u32) -> bool {
        LAST_ERROR_REPORTED_AT.with(|last_reported| {
            last_reported
                .borrow()
                .get(&uid)
                .is_none_or(|&last_time| last_time.elapsed() >= ERROR_THROTTLE_INTERVAL_PER_UID)
        })
    }

    fn mark_error_reported(uid: u32) {
        LAST_ERROR_REPORTED_AT.with(|last_reported| {
            last_reported.borrow_mut().insert(uid, Instant::now());
        });
    }

    fn cache_resolution(uid: u32, resolution: CachedResolution) {
        UID_USER_CACHE.with(|cache| {
            cache.borrow_mut().insert(uid, resolution);
        });
    }

    /// Returns the still-valid cached entry for the UID, if any. Expired
    /// negative entries are evicted and reported as a cache miss.
    fn get_cached_resolution(uid: u32) -> Option<CachedResolution> {
        UID_USER_CACHE.with(|cache| {
            let mut cache = cache.borrow_mut();
            match cache.get(&uid) {
                Some(CachedResolution::Found(name)) => Some(CachedResolution::Found(name.clone())),
                Some(CachedResolution::NotFound(cached_at)) => {
                    if cached_at.elapsed() < NEGATIVE_CACHE_TTL {
                        Some(CachedResolution::NotFound(*cached_at))
                    } else {
                        cache.remove(&uid);
                        None
                    }
                }
                None => None,
            }
        })
    }

    fn get_owner_impl(
        uid: u32,
        resolve: impl FnMut() -> nix::Result<Option<String>>,
    ) -> Option<String> {
        match get_cached_resolution(uid) {
            Some(CachedResolution::Found(name)) => return Some(name),
            Some(CachedResolution::NotFound(_)) => return None,
            None => {}
        }

        // Retries handle transient resolver errors (EINTR/EAGAIN/NSS
        // hiccups); a clean "not found" is `Ok(None)` and returns from
        // `execute_with_retries` immediately, without retry sleeps.
        let user = execute_with_retries(
            resolve,
            RetryConfig::new(Duration::from_millis(50), 1.5, Duration::from_millis(10)),
            5,
        );
        match user {
            Ok(Some(name)) => {
                cache_resolution(uid, CachedResolution::Found(name.clone()));
                Some(name)
            }
            Ok(None) => {
                cache_resolution(uid, CachedResolution::NotFound(Instant::now()));
                if need_to_report_error(uid) {
                    warn!("UID {uid} not found in system user database");
                    mark_error_reported(uid);
                }
                None
            }
            Err(err) => {
                // Errors are transient by assumption and aren't cached.
                if need_to_report_error(uid) {
                    error!("Failed to resolve user name for UID {uid}: {err}");
                    mark_error_reported(uid);
                }
                None
            }
        }
    }

    pub fn get_owner(metadata: &std::fs::Metadata) -> Option<String> {
        let uid = metadata.uid();
        get_owner_impl(
            uid,
            || Ok(User::from_uid(uid.into())?.map(|user| user.name)),
        )
    }

    #[cfg(test)]
    mod tests {
        use super::{get_owner_impl, ERROR_THROTTLE_INTERVAL_PER_UID, NEGATIVE_CACHE_TTL};

        // Caches are thread-local and each test runs on its own thread, but
        // distinct UIDs keep the tests independent regardless of the runner.
        const UNMAPPED_UID: u32 = 3_000_000_001;
        const MAPPED_UID: u32 = 3_000_000_002;
        const FAILING_UID: u32 = 3_000_000_003;

        #[test]
        fn test_unmapped_uid_is_resolved_once_per_ttl() {
            assert!(NEGATIVE_CACHE_TTL <= ERROR_THROTTLE_INTERVAL_PER_UID);
            let mut resolver_calls = 0;
            for _ in 0..100 {
                let owner = get_owner_impl(UNMAPPED_UID, || {
                    resolver_calls += 1;
                    Ok(None)
                });
                assert_eq!(owner, None);
            }
            assert_eq!(resolver_calls, 1);
        }

        #[test]
        fn test_mapped_uid_is_resolved_once_and_cached() {
            let mut resolver_calls = 0;
            for _ in 0..100 {
                let owner = get_owner_impl(MAPPED_UID, || {
                    resolver_calls += 1;
                    Ok(Some("pathway".to_string()))
                });
                assert_eq!(owner, Some("pathway".to_string()));
            }
            assert_eq!(resolver_calls, 1);
        }

        #[test]
        fn test_resolver_errors_are_retried_and_not_cached() {
            let mut resolver_calls = 0;
            let owner = get_owner_impl(FAILING_UID, || {
                resolver_calls += 1;
                Err(nix::errno::Errno::EAGAIN)
            });
            assert_eq!(owner, None);
            assert_eq!(resolver_calls, 6); // the initial attempt + 5 retries

            // A subsequent successful resolution isn't shadowed by the failure.
            let owner = get_owner_impl(FAILING_UID, || Ok(Some("pathway".to_string())));
            assert_eq!(owner, Some("pathway".to_string()));
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod file_owner {
    pub fn get_owner(_metadata: &std::fs::Metadata) -> Option<String> {
        None
    }
}

fn metadata_time_to_unix_timestamp(timestamp: Option<SystemTime>) -> Option<u64> {
    timestamp
        .and_then(|timestamp| timestamp.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata(
        modified_at: Option<u64>,
        size: u64,
        owner: Option<&str>,
        inode: Option<u64>,
    ) -> FileLikeMetadata {
        FileLikeMetadata {
            created_at: None,
            modified_at,
            owner: owner.map(String::from),
            path: "/data/file.txt".to_string(),
            size,
            seen_at: 0,
            inode,
            needs_final_read: false,
        }
    }

    #[test]
    fn test_scanner_tag_mirrors_is_changed() {
        let mut interner = OwnerInterner::default();
        let cases = [
            metadata(Some(10), 4, Some("alice"), Some(100)),
            metadata(Some(10), 4, Some("bob"), Some(100)),
            metadata(Some(10), 4, None, Some(100)),
            metadata(Some(11), 4, Some("alice"), Some(100)),
            metadata(Some(10), 5, Some("alice"), Some(100)),
            metadata(None, 4, Some("alice"), Some(100)),
            // `Some(0)` must stay distinct from `None`: the tag stores the
            // missing modification time as 0 plus a separate flag.
            metadata(Some(0), 4, Some("alice"), Some(100)),
            // A swapped inode alone marks a change, while a missing inode
            // (snapshot-restored metadata, non-POSIX backend) is inert.
            metadata(Some(10), 4, Some("alice"), Some(101)),
            metadata(Some(10), 4, Some("alice"), None),
            // `Some(0)` must stay distinct from `None` for the inode too.
            metadata(Some(10), 4, Some("alice"), Some(0)),
        ];
        let tags: Vec<_> = cases.iter().map(|m| interner.tag(m)).collect();
        for (stored, tag) in cases.iter().zip(&tags) {
            for actual in &cases {
                assert_eq!(
                    interner.is_changed(tag, actual),
                    stored.is_changed(actual),
                    "tag comparison diverged from FileLikeMetadata::is_changed for {stored:?} vs {actual:?}",
                );
            }
        }
    }

    #[test]
    fn test_scanner_tag_unknown_owner_counts_as_changed() {
        let mut interner = OwnerInterner::default();
        let stored = metadata(Some(10), 4, Some("alice"), None);
        let tag = interner.tag(&stored);
        // An owner string never seen by the interner can't match any stored id.
        assert!(interner.is_changed(&tag, &metadata(Some(10), 4, Some("charlie"), None)));
        assert!(interner.is_changed(&tag, &metadata(Some(10), 4, None, None)));
        assert!(!interner.is_changed(&tag, &metadata(Some(10), 4, Some("alice"), None)));

        let stored_ownerless = metadata(Some(10), 4, None, None);
        let tag_ownerless = interner.tag(&stored_ownerless);
        assert!(interner.is_changed(
            &tag_ownerless,
            &metadata(Some(10), 4, Some("charlie"), None)
        ));
        assert!(!interner.is_changed(&tag_ownerless, &metadata(Some(10), 4, None, None)));
    }

    #[test]
    fn test_inode_swap_alone_marks_file_as_changed() {
        // The rename-based atomic replacement pattern: the path points at a
        // different inode while mtime (second precision), size and owner all
        // stay equal — the inode must be the signal that catches it.
        let old = metadata(Some(10), 4, Some("alice"), Some(100));
        let renamed = metadata(Some(10), 4, Some("alice"), Some(200));
        assert!(old.is_changed(&renamed));

        // An older snapshot must be revalidated before adopting an inode.
        // A backend without inodes does not gain an identity signal.
        let unknown = metadata(Some(10), 4, Some("alice"), None);
        assert!(!old.is_changed(&unknown));
        assert!(unknown.is_changed(&old));
    }
}
