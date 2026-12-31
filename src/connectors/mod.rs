// Copyright © 2026 Pathway

use adaptors::InputAdaptor;
use crossbeam_channel::{self as channel, Sender, TryRecvError};
use itertools::Itertools;
use log::{debug, error, info};
use scopeguard::guard;
use std::cell::RefCell;
use std::mem::take;
use std::ops::ControlFlow;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime};
use timely::dataflow::operators::probe::Handle;

pub mod adaptors;
pub mod backlog;
pub mod data_format;
pub mod data_storage;
pub mod data_tokenize;
pub mod exploration;
pub mod metadata;
pub mod monitoring;
pub mod offset;
pub mod posix_like;
pub mod socket_guard;
pub mod synchronization;
pub mod wakeup;

use crate::connectors::monitoring::ConnectorMonitor;
use crate::engine::error::{DynError, Trace};
use crate::engine::report_error::{
    LogError, ReportError, SpawnWithReporter, UnwrapWithErrorLogger,
};
use crate::engine::{DataError, Key, Value};

use crate::connectors::synchronization::{ConnectorGroupAccessor, EntrySendApproval};
use crate::connectors::wakeup::WorkerWakeup;
use crate::engine::Error as EngineError;
use crate::engine::Timestamp;
use crate::persistence::config::ReadersQueryPurpose;
use crate::persistence::frontier::OffsetAntichain;
use crate::persistence::input_snapshot::{Event as SnapshotEvent, SnapshotMode};
use crate::persistence::tracker::{RequiredPersistenceMode, WorkerPersistentStorage};
use crate::persistence::{PersistentId, SharedSnapshotWriter, UniqueName};
use crate::retry::RetryConfig;

use data_format::{ParseError, ParseResult, ParsedEvent, ParsedEventWithErrors, Parser};
use data_storage::{
    DataEventType, ReadError, ReadResult, Reader, ReaderBuilder, ReaderContext, StopSignal,
    WriteError, Writer,
};

pub use adaptors::SessionType;
use backlog::BacklogTracker;
pub use data_storage::StorageType;
pub use offset::{Offset, OffsetKey, OffsetValue};

const SPECIAL_FIELD_TIME: &str = "time";
const SPECIAL_FIELD_DIFF: &str = "diff";
const MAX_EVENTS_BETWEEN_TWO_TIMELY_STEPS: usize = 100_000;
/// How many messages' rows the connector gathers into one channel message at
/// most while the reader has more data already fetched.
const CHANNEL_BATCH_SIZE: usize = 64;

/// How many rows the connector lets accumulate in the input session before
/// handing them to the dataflow ahead of the commit (see
/// `flush_between_steps`). Small enough to split a large batch into several
/// sorted runs, large enough not to flood the arrangements with tiny batches
/// at high rates and short autocommits.
const FLUSH_MIN_ROWS: usize = 32_768;

/*
    Below is the custom reader stuff.
    In most cases, the input can be separated into raw data reads and parsing.
    The custom reader is needed, when this is not the case, for example, there is a
    library, already returning some tuples of ints (or whatever, which is not a kind
    of random data).
*/
pub trait CustomReader {
    fn acquire_custom_data(&mut self) -> (ParseResult, Option<Offset>);
}

/*
    Below is the connector stuff.
    Connector is a constructor, taking the reader, the parser, the input session and proving the parsed data to the input session for the
    data source defined by reader.
*/

pub struct StartedConnectorState {
    pub poller: Box<dyn FnMut() -> ControlFlow<(), Option<SystemTime>>>,
    pub input_thread_handle: std::thread::JoinHandle<()>,
    pub stop_signal: Option<StopSignal>,
    pub connector_monitor: Rc<RefCell<ConnectorMonitor>>,
}

impl StartedConnectorState {
    pub fn new(
        poller: Box<dyn FnMut() -> ControlFlow<(), Option<SystemTime>>>,
        input_thread_handle: std::thread::JoinHandle<()>,
        stop_signal: Option<StopSignal>,
        connector_monitor: Rc<RefCell<ConnectorMonitor>>,
    ) -> Self {
        Self {
            poller,
            input_thread_handle,
            stop_signal,
            connector_monitor,
        }
    }
}

const MAX_PARSE_ERRORS_IN_LOG: usize = 128;

pub struct Connector {
    commit_duration: Option<Duration>,
    current_timestamp: Timestamp,
    // The timestamp shared by all workers for the very first ("start-up") batch.
    // Every file present when the connector starts is committed at this single
    // timestamp, so all parallel readers agree on one minibatch for the initial
    // snapshot (see `advance_time` / the `FinishedSource` handling).
    timestamp_at_start: Timestamp,
    // True when the start-up batch must be kept at the shared
    // `timestamp_at_start` until the auto-commit timer / source completion:
    // set upfront for parallel readers of one source, and turned on after
    // persistence recovery for single readers (see `RewindFinishSentinel`).
    coordinate_startup_batch: bool,
    num_columns: usize,
    current_frontier: OffsetAntichain,
    skip_all_errors: bool,
    error_logger: Rc<dyn LogError>,
    // Built once on first use: `on_parsed_data` runs per message, and boxing
    // the closure there would cost an allocation per message.
    error_removal_logic: std::cell::OnceCell<Rc<data_format::ErrorRemovalLogic>>,
    group: Option<ConnectorGroupAccessor>,
    n_parse_attempts: usize,
    n_parse_errors_in_log: usize,
    backlog_tracker: BacklogTracker,
}

#[derive(Debug)]
pub enum Entry {
    Snapshot(SnapshotEvent),
    RewindFinishSentinel {
        frontier: OffsetAntichain,
        needs_time_advancement: bool,
    },
    RealtimeEntries(
        Vec<ParsedEventWithErrors>,
        Offset,
        Option<Vec<EntrySendApproval>>,
    ),
    /// Several consecutive `RealtimeEntries` (without approvals) in one
    /// channel message, in reading order: see `Reader::has_buffered_data`.
    RealtimeEntriesBatch(Vec<(Vec<ParsedEventWithErrors>, Offset)>),
    RealtimeEvent(ReadResult),
    RealtimeParsingError(DynError),
}

#[derive(Debug, Clone, Copy)]
pub enum PersistenceMode {
    RealtimeReplay,
    SpeedrunReplay,
    Batch,
    Persisting,
    SelectivePersisting,
    UdfCaching,
    OperatorPersisting,
}

impl PersistenceMode {
    fn on_before_reading_snapshot(self, sender: &Sender<Entry>, timestamp_at_start: Timestamp) {
        // In case of Batch replay we need to start with AdvanceTime to set a new timestamp
        if matches!(self, PersistenceMode::Batch) {
            let send_res = sender.send(Entry::Snapshot(SnapshotEvent::AdvanceTime(
                timestamp_at_start,
                OffsetAntichain::new(),
            )));
            if let Err(e) = send_res {
                panic!("Failed to initialize time for batch replay: {e}");
            }
        }
    }

    fn needs_time_advancement_after_replay(self, has_persistence: bool) -> bool {
        !matches!(self, Self::Batch) || has_persistence
    }

    fn handle_snapshot_time_advancement(self, sender: &Sender<Entry>, entry_read: SnapshotEvent) {
        match self {
            PersistenceMode::Batch
            | PersistenceMode::Persisting
            | PersistenceMode::SelectivePersisting
            | PersistenceMode::UdfCaching
            | PersistenceMode::OperatorPersisting => {}
            PersistenceMode::SpeedrunReplay => {
                let send_res = sender.send(Entry::Snapshot(entry_read));
                if let Err(e) = send_res {
                    error!("Failed to send rewind entry: {e}");
                }
            }
            PersistenceMode::RealtimeReplay => {
                unreachable!()
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum SnapshotAccess {
    Replay,
    Record,
    Full,
    OffsetsOnly,
}

impl SnapshotAccess {
    fn is_replay_allowed(self) -> bool {
        match self {
            SnapshotAccess::Full | SnapshotAccess::Replay | SnapshotAccess::OffsetsOnly => true,
            SnapshotAccess::Record => false,
        }
    }

    fn is_snapshot_writing_allowed(self) -> bool {
        match self {
            SnapshotAccess::Full | SnapshotAccess::Record | SnapshotAccess::OffsetsOnly => true,
            SnapshotAccess::Replay => false,
        }
    }

    fn snapshot_mode(self) -> SnapshotMode {
        match self {
            SnapshotAccess::Full | SnapshotAccess::Record | SnapshotAccess::Replay => {
                SnapshotMode::Full
            }
            SnapshotAccess::OffsetsOnly => SnapshotMode::OffsetsOnly,
        }
    }
}

struct ParseContext<'a, F>
where
    F: FnMut(Option<&Vec<Value>>, Option<&Offset>) -> Key,
{
    session_type: SessionType,
    input_session: &'a mut dyn InputAdaptor<Timestamp>,
    values_to_key: F,
    snapshot_writer: &'a mut Option<SharedSnapshotWriter>,
    connector_monitor: Rc<RefCell<ConnectorMonitor>>,
}

impl Connector {
    /*
        The implementation for pull model of data acquisition: we explicitly inquiry the source about the newly
        arrived data.
    */
    pub fn new(
        commit_duration: Option<Duration>,
        num_columns: usize,
        skip_all_errors: bool,
        error_logger: Rc<dyn LogError>,
        group: Option<ConnectorGroupAccessor>,
        parallel_readers: usize,
    ) -> Self {
        Connector {
            commit_duration,
            current_timestamp: Timestamp(0), // default is 0 now. If changing, make sure it is even (required for alt-neu).
            timestamp_at_start: Timestamp(0), // overwritten in `run` with the shared start timestamp.
            coordinate_startup_batch: parallel_readers > 1,
            num_columns,
            current_frontier: OffsetAntichain::new(),
            skip_all_errors,
            error_logger,
            error_removal_logic: std::cell::OnceCell::new(),
            group,
            n_parse_attempts: 0,
            n_parse_errors_in_log: 0,
            backlog_tracker: BacklogTracker::new(),
        }
    }

    /// The optimization method. Used when streaming objects that are
    /// tied into atomic batches. Each batch must end up in a single
    /// Pathway minibatch, but the reverse is not necessarily true:
    /// a single Pathway minibatch can contain several atomically processed batches.
    ///
    /// This method enables the optimization of merging batches that were
    /// read within the same millisecond window, preventing excessive
    /// forced time advancements.
    fn has_clock_advanced(&self) -> bool {
        Timestamp::new_from_current_time() > self.current_timestamp
    }

    fn current_minibatch_has_data(&self) -> bool {
        self.backlog_tracker.last_timestamp_with_data() == Some(self.current_timestamp)
    }

    fn advance_time(&mut self, input_session: &mut dyn InputAdaptor<Timestamp>) -> Timestamp {
        self.advance_time_to(input_session, Timestamp::new_from_current_time())
    }

    fn advance_time_to(
        &mut self,
        input_session: &mut dyn InputAdaptor<Timestamp>,
        new_timestamp: Timestamp,
    ) -> Timestamp {
        let old_timestamp = self.current_timestamp;
        if self.current_timestamp < new_timestamp {
            self.current_timestamp = new_timestamp;
        } else if self.current_minibatch_has_data() {
            debug!("The current timestamp isn't greater than the last one saved, advancing 2ms further manually.");
            self.current_timestamp.0 += 2;
        }

        if let Some(group) = &self.group {
            self.current_timestamp = match group.forced_time_advancement() {
                Some(ft) => {
                    if ft > old_timestamp {
                        ft
                    } else {
                        self.current_timestamp
                    }
                }
                None => self.current_timestamp,
            };
            assert!(old_timestamp <= self.current_timestamp);
        }

        input_session.advance_to(self.current_timestamp);
        input_session.flush();
        if let Some(ref mut group) = self.group {
            group.report_time_advancement(self.current_timestamp);
        }

        self.current_timestamp
    }

    pub fn rewind_from_disk_snapshot(
        persistent_id: PersistentId,
        persistent_storage: &Arc<Mutex<WorkerPersistentStorage>>,
        sender: &Sender<Entry>,
        persistence_mode: PersistenceMode,
    ) -> Result<(), ReadError> {
        // TODO: note that here we read snapshots again.
        // If it's slow, some kind of snapshot reader memoization may be a good idea
        // (also note it will require some communication between workers)
        let snapshot_readers = persistent_storage
            .lock()
            .unwrap()
            .create_snapshot_readers(persistent_id, ReadersQueryPurpose::ReadSnapshot)?;

        for mut snapshot_reader in snapshot_readers {
            let mut entries_read = 0;
            loop {
                let entry_read = snapshot_reader.read()?;
                match entry_read {
                    SnapshotEvent::Finished => {
                        info!("Reached the end of the snapshot. Exiting the rewind after {entries_read} entries");
                        break;
                    }
                    SnapshotEvent::Insert(_, _) | SnapshotEvent::Delete(_, _) => {
                        entries_read += 1;
                        let send_res = sender.send(Entry::Snapshot(entry_read));
                        if let Err(e) = send_res {
                            error!("Failed to send rewind entry: {e}");
                        }
                    }
                    SnapshotEvent::AdvanceTime(_, _) => {
                        persistence_mode.handle_snapshot_time_advancement(sender, entry_read);
                    }
                }
            }
        }

        Ok(())
    }

    pub fn frontier_for(
        reader: &mut dyn Reader,
        persistent_id: PersistentId,
        persistent_storage: &Arc<Mutex<WorkerPersistentStorage>>,
    ) -> Result<OffsetAntichain, ReadError> {
        let snapshot_readers = persistent_storage
            .lock()
            .unwrap()
            .create_snapshot_readers(persistent_id, ReadersQueryPurpose::ReconstructFrontier)?;

        let mut frontier = OffsetAntichain::new();

        for mut snapshot_reader in snapshot_readers {
            let mut entries_read = 0;
            loop {
                let entry_read = snapshot_reader.read()?;
                if matches!(entry_read, SnapshotEvent::Finished) {
                    break;
                }
                entries_read += 1;
            }

            info!("Frontier recovery: merging the current frontier with {:?} (storage type: {:?}, {} entries processed)", snapshot_reader.last_frontier(), reader.storage_type(), entries_read);
            frontier = reader
                .storage_type()
                .merge_two_frontiers(&frontier, snapshot_reader.last_frontier());
        }

        Ok(frontier)
    }

    /// How often a send blocked by backpressure wakes up to service the
    /// reader's connection (see `Reader::keep_alive`).
    const BACKPRESSURE_KEEP_ALIVE_INTERVAL: Duration = Duration::from_millis(500);

    /// Sends an entry to the engine, blocking while the bounded channel
    /// (`max_backlog_size` backpressure) is full. While blocked, periodically
    /// calls `reader.keep_alive()` so the source's connection survives an
    /// arbitrarily long stall. Returns `false` if the receiver disconnected.
    fn send_entry_with_keep_alive(
        sender: &Sender<Entry>,
        reader: &mut dyn Reader,
        mut entry: Entry,
    ) -> bool {
        loop {
            match sender.send_timeout(entry, Self::BACKPRESSURE_KEEP_ALIVE_INTERVAL) {
                Ok(()) => return true,
                Err(channel::SendTimeoutError::Timeout(returned)) => {
                    entry = returned;
                    reader.keep_alive();
                }
                Err(channel::SendTimeoutError::Disconnected(_)) => return false,
            }
        }
    }

    /// Hands the gathered rows over (a lone message goes as a plain
    /// `RealtimeEntries`); true unless the receiver is gone.
    fn send_batch(
        sender: &Sender<Entry>,
        reader: &mut dyn Reader,
        batch: &mut Vec<(Vec<ParsedEventWithErrors>, Offset)>,
    ) -> bool {
        let entry = match batch.len() {
            0 => return true,
            1 => {
                let (entries, offset) = batch.pop().expect("one gathered message");
                Entry::RealtimeEntries(entries, offset, None)
            }
            _ => Entry::RealtimeEntriesBatch(take(batch)),
        };
        Self::send_entry_with_keep_alive(sender, reader, entry)
    }

    #[allow(clippy::too_many_lines)]
    pub fn read_realtime_updates(
        reader: &mut dyn Reader,
        parser: &mut dyn Parser,
        sender: &Sender<Entry>,
        wakeup: &WorkerWakeup,
        error_reporter: &(impl ReportError + 'static),
        mut group: Option<ConnectorGroupAccessor>,
        stop_signal: &StopSignal,
    ) {
        let mut consecutive_errors = 0;
        // Backoff applied between failed `reader.read()` calls. This loop
        // otherwise re-invokes `read()` immediately, so a reader stuck on a
        // persistent error (its table was dropped, CDC was disabled, the
        // server is unreachable, ...) would hot-spin: flooding the logs with
        // the same error and reopening connections fast enough to exhaust the
        // host's ephemeral source ports. Reusing `RetryConfig` gives the same
        // jittered exponential backoff the per-operation retries use; it is
        // reset after any successful read so an isolated error doesn't slow
        // down steady reading.
        let mut error_backoff = RetryConfig::default();
        // Rows gathered for one channel message; handed over before anything
        // else is sent, when full, and before a `read()` that may wait.
        let mut batch: Vec<(Vec<ParsedEventWithErrors>, Offset)> = Vec::new();
        loop {
            if !batch.is_empty() && !reader.has_buffered_data() {
                if !Self::send_batch(sender, reader, &mut batch) {
                    break;
                }
                // The engine's thread was notified when these rows were
                // gathered, before they were in the channel; a thread that
                // looked then and parked again would find them only at its
                // next timer, so notify it once more now that the rows are
                // there.
                wakeup.notify();
            }
            let row_read_result = reader.read();
            let finished = matches!(row_read_result, Ok(ReadResult::Finished));
            let is_read_error = row_read_result.is_err();

            match row_read_result {
                Ok(ReadResult::Data(reader_context, offset)) => {
                    match parser.parse(&reader_context) {
                        Ok(entries) => {
                            if group.is_none() {
                                batch.push((entries, offset));
                                if batch.len() >= CHANNEL_BATCH_SIZE
                                    && !Self::send_batch(sender, reader, &mut batch)
                                {
                                    break;
                                }
                            } else if let Some(group) = group.as_mut() {
                                let mut entries_for_sending = Vec::new();
                                let mut approvals = Vec::new();
                                let mut disconnected = false;
                                'entries: for entry in entries {
                                    let mut can_be_sent = group.can_entry_be_sent(&entry);
                                    while can_be_sent.is_wait() {
                                        if !entries_for_sending.is_empty() {
                                            let sent = Self::send_entry_with_keep_alive(
                                                sender,
                                                reader,
                                                Entry::RealtimeEntries(
                                                    take(&mut entries_for_sending),
                                                    offset.clone(),
                                                    Some(take(&mut approvals)),
                                                ),
                                            );
                                            if !sent {
                                                disconnected = true;
                                                break;
                                            }
                                        }
                                        let retry_future = can_be_sent.expect_wait();
                                        let Some(retry) = futures::executor::block_on(
                                            stop_signal.until_stopped(retry_future),
                                        ) else {
                                            // Stopped: give up the entries.
                                            disconnected = true;
                                            break 'entries;
                                        };
                                        retry.expect("retry sender must not drop");
                                        can_be_sent = group.can_entry_be_sent(&entry);
                                    }
                                    if disconnected {
                                        break;
                                    }
                                    let approval = can_be_sent.expect_approved();
                                    entries_for_sending.push(entry);
                                    approvals.push(approval);
                                }
                                let sent = Self::send_entry_with_keep_alive(
                                    sender,
                                    reader,
                                    Entry::RealtimeEntries(
                                        take(&mut entries_for_sending),
                                        offset,
                                        Some(take(&mut approvals)),
                                    ),
                                );
                                if disconnected || !sent {
                                    break;
                                }
                            }
                        }
                        Err(e) => {
                            let sent = Self::send_batch(sender, reader, &mut batch)
                                && Self::send_entry_with_keep_alive(
                                    sender,
                                    reader,
                                    Entry::RealtimeParsingError(e),
                                );
                            if !sent {
                                break;
                            }
                        }
                    };
                }
                Ok(other_read_result) => {
                    if let ReadResult::NewSource(ref metadata) = other_read_result {
                        parser.on_new_source_started(metadata);
                    }
                    let sent = Self::send_batch(sender, reader, &mut batch)
                        && Self::send_entry_with_keep_alive(
                            sender,
                            reader,
                            Entry::RealtimeEvent(other_read_result),
                        );
                    if !sent {
                        break;
                    }
                    consecutive_errors = 0;
                }
                Err(_) if stop_signal.is_stopped() => {
                    // A wait cut short by the stop often ends with an error;
                    // the run is aborted already, so it is not reported.
                    break;
                }
                Err(error) => {
                    // The gathered rows must not wait out the backoff below.
                    if !Self::send_batch(sender, reader, &mut batch) {
                        break;
                    }
                    error!("There had been an error processing the row read result: {error}");
                    consecutive_errors += 1;
                    if consecutive_errors > reader.max_allowed_consecutive_errors() {
                        error_reporter.report(EngineError::ReaderFailed(Box::new(error)));
                        // The reported error takes the whole pipeline down, and
                        // the error path of the run never joins connector
                        // threads — without this `break` the thread outlives
                        // the run, retrying and logging the same error forever
                        // in the host process.
                        break;
                    }
                    // Pause before the loop retries `read()`, growing the delay
                    // while errors persist (see `error_backoff` above).
                    if stop_signal.sleep(error_backoff.next_delay()) {
                        break;
                    }
                }
            }

            if !is_read_error {
                consecutive_errors = 0;
                error_backoff = RetryConfig::default();
            }

            if finished {
                break;
            }

            wakeup.notify();
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn read_snapshot(
        reader: &mut dyn Reader,
        persistent_storage: Option<&Arc<Mutex<WorkerPersistentStorage>>>,
        persistent_id: Option<PersistentId>,
        sender: &Sender<Entry>,
        persistence_mode: PersistenceMode,
        snapshot_access: SnapshotAccess,
        realtime_reader_needed: bool,
        timestamp_at_start: Timestamp,
    ) -> Result<(), ReadError> {
        info!(
            "Enter read_snapshot method with reader {:?}",
            reader.storage_type()
        );
        let mut frontier = OffsetAntichain::new();
        if snapshot_access.is_replay_allowed() {
            persistence_mode.on_before_reading_snapshot(sender, timestamp_at_start);
        }
        if let Some(persistent_storage) = persistent_storage {
            if let Some(persistent_id) = persistent_id {
                reader.initialize_cached_objects_storage(
                    &mut persistent_storage.lock().unwrap(),
                    persistent_id,
                )?;
                if snapshot_access.is_replay_allowed() {
                    if persistent_storage
                        .lock()
                        .unwrap()
                        .input_persistence_enabled()
                    {
                        Self::rewind_from_disk_snapshot(
                            persistent_id,
                            persistent_storage,
                            sender,
                            persistence_mode,
                        )?;
                    }

                    if realtime_reader_needed {
                        frontier = Self::frontier_for(reader, persistent_id, persistent_storage)?;
                        info!("Seek the data source to the reconstructed frontier {frontier:?}");
                        reader.seek(&frontier)?;
                    }
                }
            }
        }

        // Report that rewind has finished, so that autocommits start to work
        let send_res = sender.send(Entry::RewindFinishSentinel {
            frontier,
            needs_time_advancement: persistence_mode
                .needs_time_advancement_after_replay(persistent_storage.is_some()),
        });
        if let Err(e) = send_res {
            panic!("Failed to switch from persisted to realtime: {e}");
        }

        Ok(())
    }

    pub fn snapshot_writer(
        reader: &dyn ReaderBuilder,
        persistent_id: Option<PersistentId>,
        persistent_storage: Option<&Arc<Mutex<WorkerPersistentStorage>>>,
        snapshot_access: SnapshotAccess,
    ) -> Result<Option<SharedSnapshotWriter>, WriteError> {
        if !snapshot_access.is_snapshot_writing_allowed() {
            Ok(None)
        } else if let Some(persistent_storage) = &persistent_storage {
            if let Some(persistent_id) = persistent_id {
                Ok(Some(
                    persistent_storage
                        .lock()
                        .unwrap()
                        .create_snapshot_writer(persistent_id, snapshot_access.snapshot_mode())?,
                ))
            } else {
                let persistent_ids_enforced = persistent_storage
                    .lock()
                    .unwrap()
                    .persistent_id_generation_enabled(
                        RequiredPersistenceMode::InputOrOperatorPersistence,
                    );
                assert!(!persistent_ids_enforced || reader.is_internal());
                Ok(None)
            }
        } else {
            Ok(None)
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_lines)]
    pub fn run(
        mut self,
        reader: Box<dyn ReaderBuilder>,
        mut parser: Box<dyn Parser>,
        mut input_session: Box<dyn InputAdaptor<Timestamp>>,
        mut values_to_key: impl FnMut(Option<&Vec<Value>>, Option<&Offset>) -> Key + 'static,
        output_probe: Handle<Timestamp>,
        persistent_storage: Option<Arc<Mutex<WorkerPersistentStorage>>>,
        persistent_id: Option<PersistentId>,
        realtime_reader_needed: bool,
        unique_name: Option<&UniqueName>,
        persistence_mode: PersistenceMode,
        snapshot_access: SnapshotAccess,
        error_reporter: impl ReportError + 'static,
        max_backlog_size: Option<usize>,
        timestamp_at_start: Timestamp,
    ) -> Result<StartedConnectorState, EngineError> {
        assert_eq!(self.num_columns, parser.column_count());
        self.timestamp_at_start = timestamp_at_start;

        let wakeup = wakeup::for_current_thread();
        let (sender, receiver) = match max_backlog_size {
            Some(size) => channel::bounded(size),
            None => channel::unbounded(),
        };

        let thread_name = format!(
            "pathway:connector-{}-{}",
            reader.short_description(),
            parser.short_description()
        );
        let reader_name = reader.name(unique_name);
        let reader_stop_signal = reader.stop_signal();
        // Readers without a signal of their own get one that is never stopped.
        let stop_signal = reader_stop_signal.clone().unwrap_or_default();
        let reader_name_2 = reader_name.clone();
        let session_type = parser.session_type();
        let in_connector_group = self.group.is_some();

        let mut snapshot_writer = Self::snapshot_writer(
            reader.as_ref(),
            persistent_id,
            persistent_storage.as_ref(),
            snapshot_access,
        )
        .map_err(|e| EngineError::SnapshotWriter(Box::new(e)))?;

        let realtime_reader_group = self.group.clone();
        // Deferred broker acknowledgements are pointless without the input
        // snapshot: the ack frontier is derived from the snapshot's
        // `AdvanceTime` records. Leaving the worker untaken keeps the reader
        // acknowledging inline, exactly as in a non-persisted run.
        let deferred_acks_supported = snapshot_writer.is_some();
        let input_thread_handle = thread::Builder::new()
            .name(thread_name)
            .spawn_with_reporter(error_reporter, move |reporter| {
                let sender = guard(sender, |sender| {
                    // ensure that we always unpark the main thread after dropping the sender, so it
                    // notices we are done sending
                    drop(sender);
                    wakeup.wake();
                });

                let mut reader = reader.build()?;
                if deferred_acks_supported {
                    if let (Some(persistent_storage), Some(persistent_id)) =
                        (persistent_storage.as_ref(), persistent_id)
                    {
                        if let Some(ack_worker) = reader.take_deferred_ack_worker() {
                            persistent_storage
                                .lock()
                                .unwrap()
                                .register_deferred_ack_worker(persistent_id, ack_worker);
                        }
                    }
                }
                Self::read_snapshot(
                    &mut *reader,
                    persistent_storage.as_ref(),
                    persistent_id,
                    &sender,
                    persistence_mode,
                    snapshot_access,
                    realtime_reader_needed,
                    timestamp_at_start,
                )
                .map_err(|e| EngineError::ReaderFailed(Box::new(e)))?;
                if realtime_reader_needed {
                    Self::read_realtime_updates(
                        &mut *reader,
                        &mut *parser,
                        &sender,
                        &wakeup,
                        reporter,
                        realtime_reader_group,
                        &stop_signal,
                    );
                }

                Ok(())
            })
            .expect("connector thread creation failed");

        let mut next_commit_at = self.commit_duration.map(|x| SystemTime::now() + x);
        let mut backfilling_finished = false;

        let connector_monitor = Rc::new(RefCell::new(ConnectorMonitor::new(reader_name)));
        let cloned_connector_monitor = connector_monitor.clone();
        let mut commit_allowed = true;
        let mut deferred_events = Vec::new();
        let mut idleness_started_at = Instant::now();
        let poller = Box::new(move || {
            let iteration_start = SystemTime::now();
            if matches!(persistence_mode, PersistenceMode::SpeedrunReplay)
                && !backfilling_finished
                && output_probe.less_than(input_session.time())
            {
                return ControlFlow::Continue(Some(iteration_start));
            }

            let mut parse_context = ParseContext {
                session_type,
                input_session: input_session.as_mut(),
                values_to_key: &mut values_to_key,
                snapshot_writer: &mut snapshot_writer,
                connector_monitor: connector_monitor.clone(),
            };

            if let Some(next_commit_at_timestamp) = next_commit_at {
                if next_commit_at_timestamp <= iteration_start {
                    if backfilling_finished && commit_allowed {
                        /*
                            We don't auto-commit for the initial batch, which consists of the
                            data, which shouldn't trigger any output.

                            The end of this batch is determined by the AdvanceTime event.
                        */
                        let parsed_entries = vec![ParsedEventWithErrors::AdvanceTime];
                        self.on_parsed_data(parsed_entries, None, &mut parse_context);
                    }

                    next_commit_at = Some(next_commit_at_timestamp + self.commit_duration.unwrap());
                }
            }

            self.backlog_tracker.advance_with_probe(&output_probe);
            let mut n_entries_in_batch = 0;
            let mut rows_since_flush = 0;
            loop {
                if let Some(max_backlog_size) = max_backlog_size {
                    if self.backlog_tracker.backlog_size() >= max_backlog_size && commit_allowed {
                        // Since the backlog can't be greater than the specified size,
                        // we need to interrupt the batch.
                        // The next entries won't advance until the backlog size goes below the limit.
                        //
                        // Note that the time may have already been advanced. We check the
                        // last timestamp with data to see if that's the case.
                        if self.backlog_tracker.last_timestamp_with_data()
                            == Some(self.current_timestamp)
                        {
                            let parsed_entries = vec![ParsedEventWithErrors::AdvanceTime];
                            self.on_parsed_data(parsed_entries, None, &mut parse_context);
                        }

                        // We pass the control to timely computations.
                        return ControlFlow::Continue(next_commit_at);
                    }
                }

                // We also don't allow to send large chunks of data to timely at once,
                // as it hurts the latency, especially when `autocommit_duration_ms` is small.
                // So once the number of events within a single batch reaches the limit, we
                // yield to timely to perform the work. That may or may not lead to time advancement.
                n_entries_in_batch += 1;
                if n_entries_in_batch >= MAX_EVENTS_BETWEEN_TWO_TIMELY_STEPS {
                    Self::flush_between_steps(&mut parse_context, &mut rows_since_flush);
                    return ControlFlow::Continue(next_commit_at);
                }
                match receiver.try_recv() {
                    Ok(Entry::RealtimeEvent(ReadResult::Finished)) => {
                        if let Some(snapshot_writer) = parse_context.snapshot_writer {
                            let snapshot_event = SnapshotEvent::AdvanceTime(
                                Timestamp(self.current_timestamp.0 + 2),
                                self.current_frontier.clone(),
                            );
                            info!("Input source has ended. Terminating with snapshot event: {snapshot_event:?}");
                            snapshot_writer.lock().unwrap().write(&snapshot_event);
                        }
                        if backfilling_finished {
                            (*connector_monitor).borrow_mut().finish();
                            return ControlFlow::Break(());
                        }
                    }
                    Ok(Entry::Snapshot(SnapshotEvent::AdvanceTime(new_timestamp, _))) => {
                        input_session.flush();
                        let new_timestamp_even = (new_timestamp.0 / 2) * 2; //use only even times (required by alt-neu)
                        let new_timestamp_even = Timestamp(new_timestamp_even);

                        self.current_timestamp = new_timestamp_even;
                        input_session.advance_to(new_timestamp_even);
                        input_session.flush();

                        return ControlFlow::Continue(Some(iteration_start));
                    }
                    Ok(mut entry) => {
                        if let Entry::RealtimeEntriesBatch(ref gathered) = entry {
                            // A batch counts as its messages towards the step limit.
                            n_entries_in_batch += gathered.len().saturating_sub(1);
                        }
                        let need_to_defer_processing = match entry {
                            Entry::RealtimeEvent(ReadResult::NewSource(ref metadata)) => {
                                // Deferring events is only necessary when the data source
                                // belongs to a connector group. In such cases, the data might be
                                // partially read and waiting to proceed, which can block autocommits
                                // from happening for an indefinite amount of time.
                                in_connector_group && !metadata.commits_allowed_in_between()
                            }
                            // If the data unit is complete but commits are still not allowed,
                            // it indicates that the source data is outdated. In this case, the
                            // state of the data unit will be undone, and the current (actual) state
                            // will be reported.
                            // During this process, reading may be paused again for an indefinite period,
                            // if synchronization group blocks the arrival of the new events in the updated
                            // data unit. Therefore, deferring events depends on whether commits are allowed.
                            Entry::RealtimeEvent(ReadResult::FinishedSource {
                                ref commit_possibility,
                            }) => in_connector_group && !commit_possibility.commit_allowed(),
                            _ => !deferred_events.is_empty(),
                        };
                        if need_to_defer_processing {
                            if let Entry::RealtimeEntries(_, _, Some(ref mut approvals)) =
                                &mut entry
                            {
                                self
                                    .group
                                    .as_mut()
                                    .expect("if approvals are dispatched there must be a synchronization group")
                                    .report_entries_sent(take(approvals));
                            }
                            deferred_events.push(entry);
                            continue;
                        }
                        deferred_events.push(entry);
                        for entry in take(&mut deferred_events) {
                            rows_since_flush += self.handle_input_entry(
                                entry,
                                &mut backfilling_finished,
                                &mut commit_allowed,
                                &mut parse_context,
                            );
                        }
                    }
                    Err(TryRecvError::Empty) => {
                        if let Some(idleness_reporter) = &mut self.group.as_mut() {
                            if let Some(duration_to_consider_idle) = idleness_reporter.idle_duration
                            {
                                // If the only entry is `TryRecvError::Empty`, then the source is idle.
                                // We need to check, for how long.
                                if n_entries_in_batch == 1 {
                                    let idle_duration_elapsed = idleness_started_at.elapsed();
                                    if idle_duration_elapsed >= duration_to_consider_idle {
                                        let reader_was_active =
                                            idleness_reporter.report_source_is_idle();
                                        if reader_was_active {
                                            // Is AdvanceTime needed here?
                                            info!("The reading worker for the source '{reader_name_2}' becomes idle");
                                        }
                                    }
                                } else {
                                    idleness_started_at = Instant::now();
                                }
                            }
                        }
                        Self::flush_between_steps(&mut parse_context, &mut rows_since_flush);
                        return ControlFlow::Continue(next_commit_at);
                    }
                    Err(TryRecvError::Disconnected) => {
                        (*connector_monitor).borrow_mut().finish();
                        return ControlFlow::Break(());
                    }
                }
            }
        });
        Ok(StartedConnectorState::new(
            poller,
            input_thread_handle,
            reader_stop_signal,
            cloned_connector_monitor,
        ))
    }

    /// Returns how many rows the message put into the input session.
    fn handle_realtime_entries<F>(
        &mut self,
        mut parsed_entries: Vec<ParsedEventWithErrors>,
        offset: Offset,
        approvals: Option<Vec<EntrySendApproval>>,
        backfilling_finished: bool,
        ctx: &mut ParseContext<'_, F>,
    ) -> usize
    where
        F: FnMut(Option<&Vec<Value>>, Option<&Offset>) -> Key,
    {
        if !backfilling_finished {
            parsed_entries.retain(|x| !matches!(x, ParsedEventWithErrors::AdvanceTime));
        }
        let rows = parsed_entries.len();

        if let Some(group) = &self.group {
            if group.forced_time_advancement().is_some() {
                parsed_entries.insert(0, ParsedEventWithErrors::AdvanceTime);
            }
        }

        self.on_parsed_data(parsed_entries, Some(&offset.clone()), ctx);
        let (offset_key, offset_value) = offset;
        if ctx.snapshot_writer.is_some() {
            assert!(backfilling_finished);
            self.current_frontier
                .advance_offset(offset_key, offset_value);
        }

        if let Some(approvals) = approvals {
            self.group
                .as_mut()
                .expect("if approvals are dispatched there must be a synchronization group")
                .report_entries_sent(approvals);
        }
        rows
    }

    /// Hands the rows ingested since the last dataflow step to the dataflow
    /// now, at the current (unchanged) time, instead of holding them until
    /// the batch commits. The operators then sort and merge them in small
    /// runs spread over the batch's window, rather than in one burst at the
    /// commit: with large batches (a long `autocommit_duration_ms` at a high
    /// rate) that burst is what let the worker fall behind. Upsert sessions
    /// keep their buffer whole, since they consolidate a batch's updates
    /// per key before sending them.
    fn flush_between_steps<F>(ctx: &mut ParseContext<'_, F>, rows_since_flush: &mut usize)
    where
        F: FnMut(Option<&Vec<Value>>, Option<&Offset>) -> Key,
    {
        if *rows_since_flush >= FLUSH_MIN_ROWS && matches!(ctx.session_type, SessionType::Native) {
            ctx.input_session.flush();
            *rows_since_flush = 0;
        }
    }

    /// Returns how many rows the entry put into the input session.
    fn handle_input_entry<F>(
        &mut self,
        entry: Entry,
        backfilling_finished: &mut bool,
        commit_allowed: &mut bool,
        ctx: &mut ParseContext<'_, F>,
    ) -> usize
    where
        F: FnMut(Option<&Vec<Value>>, Option<&Offset>) -> Key,
    {
        let mut rows = 0;
        match entry {
            Entry::RealtimeEvent(read_result) => match read_result {
                ReadResult::Finished => {}
                ReadResult::FinishedSource { commit_possibility } => {
                    *commit_allowed = commit_possibility.commit_allowed();
                    // Don't split the coordinated start-up batch on per-file
                    // wall-clock advances: it is closed by the auto-commit timer,
                    // `*COMMIT*` messages, forced commits or source completion.
                    // Without an auto-commit timer a streaming source might have
                    // none of these, so there we do let `FinishedSource` close it.
                    let in_startup_batch = self.coordinate_startup_batch
                        && self.current_timestamp <= self.timestamp_at_start
                        && self.commit_duration.is_some();
                    let commit_needed = commit_possibility.commit_forced()
                        || (!in_startup_batch && self.has_clock_advanced());
                    if *commit_allowed && commit_needed {
                        let parsed_entries = vec![ParsedEventWithErrors::AdvanceTime];
                        self.on_parsed_data(parsed_entries, None, ctx); // no key generation for time advancement
                    }
                }
                ReadResult::NewSource(metadata) => {
                    *commit_allowed &= metadata.commits_allowed_in_between();
                }
                ReadResult::Data(_, _) => {
                    unreachable!("ReadResult::Data must be a part of RealtimeEntries event")
                }
            },
            Entry::RealtimeParsingError(e) => {
                self.log_parse_error(e);
            }
            Entry::RealtimeEntries(parsed_entries, offset, approvals) => {
                rows = self.handle_realtime_entries(
                    parsed_entries,
                    offset,
                    approvals,
                    *backfilling_finished,
                    ctx,
                );
            }
            Entry::RealtimeEntriesBatch(gathered) => {
                for (parsed_entries, offset) in gathered {
                    rows += self.handle_realtime_entries(
                        parsed_entries,
                        offset,
                        None,
                        *backfilling_finished,
                        ctx,
                    );
                }
            }
            Entry::RewindFinishSentinel {
                frontier: restored_frontier,
                needs_time_advancement,
            } => {
                assert!(!*backfilling_finished);
                *backfilling_finished = true;
                self.current_frontier = restored_frontier;

                if needs_time_advancement {
                    // Open the start-up batch at the shared `timestamp_at_start`,
                    // so every source sees post-recovery data at one timestamp —
                    // otherwise cross-source operators (ix, join with id=...)
                    // hit spurious "key missing" errors on restart.
                    self.coordinate_startup_batch = true;
                    let target = self.timestamp_at_start;
                    let time_advanced = self.advance_time_to(ctx.input_session, target);
                    ctx.connector_monitor.borrow_mut().commit();
                    if let Some(snapshot_writer) = ctx.snapshot_writer {
                        snapshot_writer
                            .lock()
                            .unwrap()
                            .write(&SnapshotEvent::AdvanceTime(
                                time_advanced,
                                self.current_frontier.clone(),
                            ));
                    }
                }
                info!(
                    "Realtime data starts from the time {:?}",
                    self.current_timestamp
                );
            }
            Entry::Snapshot(snapshot) => {
                assert!(!*backfilling_finished);
                match snapshot {
                    SnapshotEvent::Insert(key, value) => {
                        Self::on_insert(key, value, ctx.input_session);
                    }
                    SnapshotEvent::Delete(key, value) => {
                        Self::on_remove(key, value, ctx.input_session);
                    }
                    SnapshotEvent::AdvanceTime(_, _) | SnapshotEvent::Finished => {
                        unreachable!()
                    }
                }
            }
        }
        rows
    }

    fn on_insert(key: Key, values: Vec<Value>, input_session: &mut dyn InputAdaptor<Timestamp>) {
        input_session.insert(key, Value::Tuple(values.into()));
    }

    fn on_remove(key: Key, values: Vec<Value>, input_session: &mut dyn InputAdaptor<Timestamp>) {
        input_session.remove(key, Value::Tuple(values.into()));
    }

    fn on_parsed_data<F>(
        &mut self,
        parsed_entries: Vec<ParsedEventWithErrors>,
        offset: Option<&Offset>,
        ctx: &mut ParseContext<'_, F>,
    ) where
        F: FnMut(Option<&Vec<Value>>, Option<&Offset>) -> Key,
    {
        let error_handling_logic = self
            .error_removal_logic
            .get_or_init(|| {
                let error_logger = self.error_logger.clone();
                let logic: data_format::ErrorRemovalLogic = if self.skip_all_errors {
                    Box::new(move |values| values.into_iter().try_collect())
                } else {
                    Box::new(move |values| {
                        Ok(values
                            .into_iter()
                            .map(|value| value.unwrap_or_log(error_logger.as_ref(), Value::Error))
                            .collect())
                    })
                };
                Rc::new(logic)
            })
            .clone(); // logic to handle errors in values
        for entry in parsed_entries {
            let entry = match entry.remove_errors(&error_handling_logic) {
                Ok(entry) => {
                    self.log_parse_success();
                    entry
                }
                Err(err) => {
                    let err = if self.skip_all_errors {
                        err
                    } else {
                        // if there is an error in key
                        ParseError::ErrorInKey(err).into()
                    };
                    self.log_parse_error(err);
                    continue;
                }
            };
            let key = entry.key(&mut ctx.values_to_key, offset);
            if let Some(key) = key {
                // true for Insert, Delete
                ctx.connector_monitor.borrow_mut().increment();

                if let Some(snapshot_writer) = ctx.snapshot_writer {
                    // TODO: if the usage of Mutex+Arc hits the performance, add a buffered accessor here
                    // It must accumulate the data to the extent of the chunk size, and then unlock the mutex
                    // once and send the full chunk
                    let snapshot_event = entry
                        .snapshot_event(key)
                        .expect("Snapshot event not constructed");
                    snapshot_writer.lock().unwrap().write(&snapshot_event);
                }
            }

            match entry {
                ParsedEvent::Insert((_, values)) => {
                    if values.len() != self.num_columns {
                        error!("There are {} tokens in the entry, but the expected number of tokens was {}", values.len(), self.num_columns);
                        continue;
                    }
                    Self::on_insert(key.expect("No key"), values, ctx.input_session);
                    self.backlog_tracker.on_event(self.current_timestamp);
                }
                ParsedEvent::Delete((_, values)) => {
                    if matches!(ctx.session_type, SessionType::Native)
                        && values.len() != self.num_columns
                    {
                        error!("There are {} tokens in the entry, but the expected number of tokens was {}", values.len(), self.num_columns);
                        continue;
                    }
                    Self::on_remove(key.expect("No key"), values, ctx.input_session);
                    self.backlog_tracker.on_event(self.current_timestamp);
                }
                ParsedEvent::AdvanceTime => {
                    let time_advanced = self.advance_time(ctx.input_session);
                    ctx.connector_monitor.borrow_mut().commit();
                    if let Some(snapshot_writer) = ctx.snapshot_writer {
                        snapshot_writer
                            .lock()
                            .unwrap()
                            .write(&SnapshotEvent::AdvanceTime(
                                time_advanced,
                                self.current_frontier.clone(),
                            ));
                    }
                }
            }
        }
    }

    fn log_parse_error(&mut self, error: DynError) {
        self.n_parse_attempts += 1;
        if self.skip_all_errors {
            self.n_parse_errors_in_log += 1;
            let needs_error_log = self.n_parse_errors_in_log <= MAX_PARSE_ERRORS_IN_LOG
                || self.n_parse_errors_in_log * 10 <= self.n_parse_attempts;
            if needs_error_log {
                error!("Parse error: {error}");
            } else if self.n_parse_errors_in_log == MAX_PARSE_ERRORS_IN_LOG + 1 {
                error!("Too many parse errors, some of them will be omitted...");
            }
        } else {
            self.error_logger.log_error(error.into());
        }
    }

    fn log_parse_success(&mut self) {
        self.n_parse_attempts += 1;
    }
}

impl<T> UnwrapWithErrorLogger<T> for Result<T, ParseError> {
    #[track_caller]
    fn unwrap_or_else_log<F: FnOnce() -> T>(
        self,
        error_logger: &(impl LogError + ?Sized),
        op: F,
    ) -> T {
        self.unwrap_or_else(|err| {
            error_logger.log_error(DataError::Other(err.into()));
            op()
        })
    }
    #[track_caller]
    fn unwrap_or_log_with_trace(
        self,
        error_logger: &(impl LogError + ?Sized),
        trace: &Trace,
        default: T,
    ) -> T {
        self.unwrap_or_else(|err| {
            error_logger.log_error_with_trace(err.into(), trace);
            default
        })
    }
    fn ok_with_logger(self, error_logger: &(impl LogError + ?Sized)) -> Option<T> {
        Some(self).transpose().unwrap_or_log(error_logger, None)
    }
}
