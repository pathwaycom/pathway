// Copyright © 2026 Pathway

use log::{error, info, warn};
use std::borrow::Cow;
use std::collections::VecDeque;
use std::io::Cursor;
use std::mem::take;
use std::sync::Arc;
use std::time::Duration;

use crate::connectors::data_storage::scanner::{PosixLikeScanner, QueuedAction};
use crate::connectors::data_storage::{CommitPossibility, ConnectorMode, StopSignal};
use crate::connectors::data_tokenize::Tokenize;
use crate::connectors::metadata::FileLikeMetadata;
use crate::connectors::{
    DataEventType, OffsetKey, OffsetValue, ReadError, ReadResult, Reader, StorageType,
};
use crate::persistence::backends::MockKVStorage;
use crate::persistence::cached_object_storage::CachedObjectStorage;
use crate::persistence::frontier::OffsetAntichain;
use crate::persistence::tracker::WorkerPersistentStorage;
use crate::persistence::PersistentId;

/// How many times an object is read before the reader gives up on seeing it
/// unchanged across a read (see `read_object_consistently`).
const MAX_CONSISTENT_READ_ATTEMPTS: usize = 3;

struct CurrentAction {
    action: QueuedAction,
    offset_path: Arc<[u8]>,
}

impl From<QueuedAction> for CurrentAction {
    fn from(action: QueuedAction) -> Self {
        Self {
            offset_path: action.path().into(),
            action,
        }
    }
}

#[allow(clippy::module_name_repetitions)]
pub struct PosixLikeReader {
    scanner: Box<dyn PosixLikeScanner>,
    tokenizer: Box<dyn Tokenize>,
    streaming_mode: ConnectorMode,
    only_provide_metadata: bool,
    is_persisted: bool,

    total_entries_read: u64,
    had_queue_refresh: bool,
    cached_object_storage: CachedObjectStorage,
    current_action: Option<CurrentAction>,
    scanner_actions_queue: VecDeque<QueuedAction>,
    stop: StopSignal,
}

impl PosixLikeReader {
    pub fn new(
        scanner: Box<dyn PosixLikeScanner>,
        tokenizer: Box<dyn Tokenize>,
        streaming_mode: ConnectorMode,
        only_provide_metadata: bool,
        is_persisted: bool,
    ) -> Result<Self, ReadError> {
        Ok(Self {
            scanner,
            tokenizer,
            streaming_mode,
            only_provide_metadata,
            is_persisted,

            total_entries_read: 0,
            had_queue_refresh: false,
            current_action: None,
            scanner_actions_queue: VecDeque::new(),
            cached_object_storage: CachedObjectStorage::new(Box::new(MockKVStorage {}))?,
            stop: StopSignal::new(),
        })
    }
}

impl Reader for PosixLikeReader {
    fn stop_signal(&self) -> Option<StopSignal> {
        Some(self.stop.clone())
    }

    fn seek(&mut self, frontier: &OffsetAntichain) -> Result<(), ReadError> {
        let offset_value = frontier.get_offset(&OffsetKey::Empty);
        let Some(offset_value) = offset_value else {
            self.cached_object_storage.clear()?;
            return Ok(());
        };
        let Some(OffsetValue::PosixLikeOffset {
            total_entries_read,
            path: object_path_arc,
            bytes_offset: _,
            cached_object_version,
        }) = offset_value.as_posix_like_offset()
        else {
            warn!("Incorrect type of offset value in PosixLike frontier: {offset_value:?}");
            return Ok(());
        };
        if let Some(cached_object_version) = cached_object_version {
            self.cached_object_storage
                .start_from_stable_version(cached_object_version)?;
        }

        self.current_action = None;
        self.scanner_actions_queue.clear();
        let are_deletions_enabled = self.are_deletions_enabled();
        let stored_tag = self
            .cached_object_storage
            .stored_tag(object_path_arc.as_ref());
        if let Some(stored_tag) = stored_tag {
            let actual_metadata = self.scanner.object_metadata(object_path_arc.as_ref())?;
            if let Some(metadata) = actual_metadata {
                let reread_needed = self.cached_object_storage.is_changed(stored_tag, &metadata);
                if reread_needed && are_deletions_enabled {
                    info!(
                        "The last read object has changed since it was last read. It will be reread."
                    );
                    self.scanner_actions_queue
                        .push_back(QueuedAction::Update(object_path_arc.to_vec(), metadata));
                }
            } else if are_deletions_enabled {
                info!("The last read object is no longer present in the source. It will be removed from the engine.");
                self.scanner_actions_queue
                    .push_back(QueuedAction::Delete(object_path_arc.to_vec()));
            }
        }

        // No need to set up a tokenizer here: `current_action` is set only
        // in case the object had already been read in full and requires no
        // further processing.
        self.total_entries_read = total_entries_read;
        Ok(())
    }

    fn initialize_cached_objects_storage(
        &mut self,
        persistence_manager: &mut WorkerPersistentStorage,
        persistent_id: PersistentId,
    ) -> Result<(), ReadError> {
        self.cached_object_storage =
            persistence_manager.create_cached_object_storage(persistent_id)?;
        Ok(())
    }

    fn read(&mut self) -> Result<ReadResult, ReadError> {
        // Try to continue to read the current object.
        let maybe_entry = self.tokenizer.next_entry()?;
        if let Some((entry, bytes_offset)) = maybe_entry {
            self.total_entries_read += 1;
            let offset = (
                OffsetKey::Empty,
                OffsetValue::PosixLikeOffset {
                    total_entries_read: self.total_entries_read,
                    path: self.current_action.as_ref().unwrap().offset_path.clone(),
                    bytes_offset,
                    cached_object_version: Some(self.cached_object_storage.actual_version()),
                },
            );
            return Ok(ReadResult::Data(entry, offset));
        }

        // We've failed to read the current object because it's over.
        // Then let's try to find the next one.
        let next_read_result = self.next_scanner_action()?;
        if let Some(next_read_result) = next_read_result {
            return Ok(next_read_result);
        }

        Ok(ReadResult::Finished)
    }

    fn short_description(&self) -> Cow<'static, str> {
        self.scanner.short_description().into()
    }

    fn storage_type(&self) -> StorageType {
        StorageType::PosixLike
    }
}

impl PosixLikeReader {
    fn next_scanner_action(&mut self) -> Result<Option<ReadResult>, ReadError> {
        // If there is an ongoing action, we must finalize it
        // and emit the corresponding event.
        if let Some(current_action) = take(&mut self.current_action) {
            return Ok(Some(self.finish_action(current_action.action)));
        }

        // Find the next valid action to execute
        let are_deletions_enabled = self.are_deletions_enabled();
        loop {
            let action = self.scanner_actions_queue.pop_front();
            match &action {
                Some(QueuedAction::Read(path, queued_metadata)) => {
                    let (cached_object_contents, mut metadata) = if self.only_provide_metadata {
                        (Vec::new(), queued_metadata.clone())
                    } else {
                        match self.read_object_consistently(path, queued_metadata) {
                            Ok(contents_with_metadata) => contents_with_metadata,
                            Err(e) => {
                                error!(
                                    "Failed to get contents of a queued object {queued_metadata:?}: {e}"
                                );
                                continue;
                            }
                        }
                    };
                    if !self.only_provide_metadata {
                        // Without contents there is nothing to verify later:
                        // any further change shows up in the metadata itself.
                        self.scanner.prepare_metadata_for_cache(path, &mut metadata);
                    }
                    let contents_for_caching = if are_deletions_enabled {
                        cached_object_contents.clone()
                    } else {
                        Vec::new()
                    };
                    self.cached_object_storage.place_object(
                        path.as_ref(),
                        &contents_for_caching,
                        metadata.clone(),
                    )?;
                    let reader = Box::new(Cursor::new(cached_object_contents));
                    self.tokenizer
                        .set_new_reader(reader, DataEventType::Insert)?;
                    let result = ReadResult::NewSource(metadata.into());
                    self.current_action = Some(action.unwrap().into());
                    return Ok(Some(result));
                }
                Some(QueuedAction::Delete(path) | QueuedAction::Update(path, _)) => {
                    // A disk read that happens once per deletion or
                    // modification event: the full old metadata is stored
                    // on disk, next to the object contents, while the RAM
                    // snapshot only keeps the compact comparison tags.
                    let (cached_object_contents, old_metadata) = self
                        .cached_object_storage
                        .get_object_with_metadata(path.as_ref())
                        .expect("Copy of a cached object must be present to perform deletion");
                    if let Some(QueuedAction::Update(_, queued_metadata)) = &action {
                        if self.settle_unchanged_update(
                            path,
                            queued_metadata,
                            &old_metadata,
                            &cached_object_contents,
                        )? {
                            continue;
                        }
                    }
                    self.cached_object_storage
                        .remove_object(path.as_ref())
                        .expect("Cached object storage doesn't contain an indexed object");
                    let reader = Box::new(Cursor::new(cached_object_contents));
                    self.tokenizer
                        .set_new_reader(reader, DataEventType::Delete)?;
                    let result = ReadResult::NewSource(old_metadata.into());
                    self.current_action = Some(action.unwrap().into());
                    return Ok(Some(result));
                }
                None => {
                    if self.streaming_mode.is_polling_enabled()
                        || !self.had_queue_refresh
                        || self.scanner.has_pending_actions()
                    {
                        self.had_queue_refresh = true;
                        let new_actions = self.scanner.next_scanner_actions(
                            are_deletions_enabled,
                            &self.cached_object_storage,
                        )?;
                        for action in new_actions {
                            self.scanner_actions_queue.push_back(action);
                        }
                        if self.scanner_actions_queue.is_empty() {
                            // Don't poll the backend too often.
                            if self.stop.sleep(Self::sleep_duration()) {
                                return Ok(None);
                            }
                        }
                    } else {
                        return Ok(None);
                    }
                }
            }
        }
    }

    fn finish_action(&mut self, action: QueuedAction) -> ReadResult {
        let commit_possibility = match action {
            QueuedAction::Delete(_) => CommitPossibility::Possible,
            QueuedAction::Update(path, metadata) => {
                self.scanner_actions_queue
                    .push_front(QueuedAction::Read(path, metadata));
                CommitPossibility::Forbidden
            }
            QueuedAction::Read(path, _) => {
                let are_deletions_enabled = self.are_deletions_enabled();
                if !self.is_persisted && !are_deletions_enabled {
                    // Don't store a copy in memory if it won't be
                    // needed for undoing an object.
                    self.cached_object_storage
                        .remove_object(path.as_ref())
                        .expect("Removal from InMemory cache should not fail");
                }
                CommitPossibility::Possible
            }
        };
        ReadResult::FinishedSource { commit_possibility }
    }

    /// Handles an update whose physical metadata matches the cached copy:
    /// a provisional read that only needs verification, or an object from
    /// an older snapshot that only needs to learn its inode. Returns `true`
    /// when the update is fully handled, i.e. the contents are unchanged and
    /// the cache entry is refreshed without retracting and reinserting rows,
    /// or when verification failed and will be retried on a later scan.
    ///
    /// The rows already emitted for the object carry `old_metadata`, and a
    /// later retraction is built from the cached copy, so the refreshed entry
    /// keeps every user-visible field of `old_metadata` and only updates the
    /// fields that never reach a row: the inode and the verification marker.
    fn settle_unchanged_update(
        &mut self,
        path: &[u8],
        queued_metadata: &FileLikeMetadata,
        old_metadata: &FileLikeMetadata,
        cached_object_contents: &[u8],
    ) -> Result<bool, ReadError> {
        let mut refreshed = old_metadata.clone();
        if refreshed.inode.is_none() {
            refreshed.inode = queued_metadata.inode;
        }
        if refreshed.is_changed(queued_metadata) {
            return Ok(false);
        }
        if self.only_provide_metadata {
            // Rows hold nothing but metadata, and it is physically unchanged.
            refreshed.needs_final_read = false;
            self.cached_object_storage
                .place_object(path, cached_object_contents, refreshed)?;
            return Ok(true);
        }
        match self.read_object_consistently(path, queued_metadata) {
            Ok((contents, metadata))
                if contents == cached_object_contents && !refreshed.is_changed(&metadata) =>
            {
                self.scanner
                    .prepare_metadata_for_cache(path, &mut refreshed);
                self.cached_object_storage
                    .place_object(path, &contents, refreshed)?;
                Ok(true)
            }
            Ok(_) => Ok(false),
            Err(e) => {
                error!("Failed to verify a provisional object: {e}");
                Ok(true)
            }
        }
    }

    /// Reads the object that a scan queued with `queued_metadata` and
    /// returns its contents together with the metadata they belong to.
    ///
    /// A scan may tag an object before its writer is done with it: a local
    /// file is created empty and filled afterwards. The read that follows
    /// then sees the complete contents under the stale tag, the next scan
    /// finds the object "modified", and the reader retracts and re-inserts
    /// rows that never changed. So, when the scanner allows objects to
    /// change under it, the metadata is taken again after the read, and
    /// while it differs from the one taken before, the object is read once
    /// more. An object still changing after a few attempts is kept with the
    /// metadata taken before its last read, so that the next scan reads it
    /// again.
    fn read_object_consistently(
        &mut self,
        path: &[u8],
        queued_metadata: &FileLikeMetadata,
    ) -> Result<(Vec<u8>, FileLikeMetadata), ReadError> {
        let mut expected = queued_metadata.clone();
        let mut attempts_left = MAX_CONSISTENT_READ_ATTEMPTS;
        loop {
            let contents = self.scanner.read_object(path)?;
            if !self.scanner.can_object_change_during_read() {
                return Ok((contents, expected));
            }
            let Some(actual) = self.scanner.object_metadata(path)? else {
                // Gone right after the read: the next scan reports the deletion.
                return Ok((contents, expected));
            };
            if !expected.is_changed(&actual) {
                return Ok((contents, expected));
            }
            attempts_left -= 1;
            if attempts_left == 0 {
                warn!(
                    "The object {} was changing while it was being read; it will be read again on the next scan",
                    expected.path
                );
                return Ok((contents, expected));
            }
            expected = actual;
        }
    }

    fn are_deletions_enabled(&self) -> bool {
        self.is_persisted || self.streaming_mode.is_polling_enabled()
    }

    fn sleep_duration() -> Duration {
        Duration::from_millis(500)
    }
}
