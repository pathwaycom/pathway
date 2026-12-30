// Copyright © 2026 Pathway

use differential_dataflow::difference::Semigroup;
use differential_dataflow::ExchangeData;
use log::error;
use std::collections::{HashMap, HashSet};
use std::mem::take;
use std::sync::{Arc, Mutex};

use crate::connectors::data_storage::DeferredAckWorker;
use crate::connectors::PersistenceMode;
use crate::engine::{Timestamp, TotalFrontier};
use crate::persistence::backends::BackendPutFuture as PersistenceBackendFlushFuture;
use crate::persistence::cached_object_storage::{
    CachedObjectStorage, SharedCachedObjectsExternalAccessor,
};
use crate::persistence::config::{PersistenceManagerConfig, ReadersQueryPurpose};
use crate::persistence::input_snapshot::{ReadInputSnapshot, SnapshotMode};
use crate::persistence::operator_snapshot::{
    ConcreteSnapshotMerger, Flushable, OperatorSnapshotReader,
};
use crate::persistence::state::MetadataAccessor;
use crate::persistence::Error as PersistenceBackendError;
use crate::persistence::{
    PersistenceTime, PersistentId, SharedOperatorSnapshotWriter, SharedSnapshotWriter,
};

#[derive(Debug, Clone, Copy)]
pub enum RequiredPersistenceMode {
    OperatorPersistence,
    InputOrOperatorPersistence,
}

impl RequiredPersistenceMode {
    fn matches(self, persistence_mode: PersistenceMode) -> bool {
        matches!(
            (self, persistence_mode),
            (
                Self::OperatorPersistence,
                PersistenceMode::OperatorPersisting
            ) | (
                Self::InputOrOperatorPersistence,
                PersistenceMode::Persisting | PersistenceMode::OperatorPersisting
            )
        )
    }
}

/// The main coordinator for state persistence within a worker
/// It tracks logical time and snapshots and commits them when
/// the processing time advances.
pub struct WorkerPersistentStorage {
    metadata_storage: MetadataAccessor,
    config: PersistenceManagerConfig,

    snapshot_writers: HashMap<PersistentId, SharedSnapshotWriter>,
    operator_snapshot_writers: HashMap<PersistentId, Arc<Mutex<dyn Flushable + Send>>>,
    operator_snapshot_mergers: Vec<ConcreteSnapshotMerger>,
    sink_threshold_times: Vec<TotalFrontier<Timestamp>>,
    registered_persistent_ids: HashSet<PersistentId>,
    cached_object_accessors: Vec<SharedCachedObjectsExternalAccessor>,
    deferred_ack_workers: HashMap<PersistentId, Box<dyn DeferredAckWorker>>,
}

pub type SharedWorkerPersistentStorage = Arc<Mutex<WorkerPersistentStorage>>;

/// The information from the first phase of time finalization commit.
pub struct LogicalTimeCommitData {
    // Futures, all of which should be waited before the metadata commit.
    snapshot_futures: Vec<PersistenceBackendFlushFuture>,

    // The timestamp which needs to be committed when saving is successful
    timestamp: TotalFrontier<Timestamp>,
}

impl LogicalTimeCommitData {
    pub fn new(
        snapshot_futures: Vec<PersistenceBackendFlushFuture>,
        timestamp: TotalFrontier<Timestamp>,
    ) -> Self {
        Self {
            snapshot_futures,
            timestamp,
        }
    }

    pub fn prepare(&mut self) -> Result<(), PersistenceBackendError> {
        futures::executor::block_on(async {
            for future in take(&mut self.snapshot_futures) {
                future.await.unwrap()?;
            }
            Ok(())
        })
    }
}

impl WorkerPersistentStorage {
    pub fn new(config: PersistenceManagerConfig) -> Result<Self, PersistenceBackendError> {
        Ok(Self {
            metadata_storage: config.create_metadata_storage()?,
            config,

            snapshot_writers: HashMap::new(),
            operator_snapshot_writers: HashMap::new(),
            operator_snapshot_mergers: Vec::new(),
            sink_threshold_times: Vec::new(),
            registered_persistent_ids: HashSet::new(),
            cached_object_accessors: Vec::new(),
            deferred_ack_workers: HashMap::new(),
        })
    }

    /// Register the worker that acknowledges the source's messages once they
    /// are covered by a durable checkpoint (see `DeferredAckWorker`).
    pub fn register_deferred_ack_worker(
        &mut self,
        persistent_id: PersistentId,
        ack_worker: Box<dyn DeferredAckWorker>,
    ) {
        // The snapshot writer starts recording per-time frontiers only for
        // sources with a deferred ack worker: `take_ack_frontier` is both the
        // only consumer of the record and the only thing pruning it.
        if let Some(snapshot_writer) = self.snapshot_writers.get(&persistent_id) {
            snapshot_writer
                .lock()
                .unwrap()
                .enable_ack_frontier_tracking();
        }
        let previous = self.deferred_ack_workers.insert(persistent_id, ack_worker);
        assert!(
            previous.is_none(),
            "Deferred ack worker is registered twice for the same data source: {persistent_id}"
        );
    }

    pub fn create_cached_object_storage(
        &mut self,
        persistent_id: PersistentId,
    ) -> Result<CachedObjectStorage, PersistenceBackendError> {
        let storage = self.config.create_cached_object_storage(persistent_id)?;
        self.cached_object_accessors
            .push(storage.get_external_accessor());
        Ok(storage)
    }

    pub fn table_persistence_enabled(&self) -> bool {
        matches!(
            self.config.persistence_mode,
            PersistenceMode::Persisting
                | PersistenceMode::SelectivePersisting
                | PersistenceMode::OperatorPersisting
        )
    }

    pub fn input_persistence_enabled(&self) -> bool {
        // FIXME make sure the condition is correct
        !matches!(
            self.config.persistence_mode,
            PersistenceMode::OperatorPersisting | PersistenceMode::UdfCaching
        )
    }

    pub fn persistent_id_generation_enabled(
        &self,
        required_persistence_mode: RequiredPersistenceMode,
    ) -> bool {
        required_persistence_mode.matches(self.config.persistence_mode)
    }

    pub fn last_finalized_timestamp(&self) -> TotalFrontier<Timestamp> {
        self.metadata_storage.last_advanced_timestamp()
    }

    pub fn register_input_source(&mut self, persistent_id: PersistentId) {
        assert!(
            !self.registered_persistent_ids.contains(&persistent_id),
            "Same persistent_id belongs to more than one data source: {persistent_id}"
        );
        self.registered_persistent_ids.insert(persistent_id);
    }

    pub fn register_sink(&mut self) -> usize {
        self.sink_threshold_times
            .push(TotalFrontier::At(Timestamp(0)));
        self.sink_threshold_times.len() - 1
    }

    pub fn update_sink_finalized_time(
        &mut self,
        sink_id: usize,
        reported_timestamp: Option<Timestamp>,
    ) -> Result<(), PersistenceBackendError> {
        self.sink_threshold_times[sink_id] =
            reported_timestamp.map_or(TotalFrontier::Done, TotalFrontier::At);
        let worker_finalized_timestamp = *self
            .sink_threshold_times
            .iter()
            .min()
            .expect("no known sinks");

        let normalized_finalized_timestamp = match worker_finalized_timestamp {
            TotalFrontier::At(worker_finalized_timestamp) => TotalFrontier::At(
                worker_finalized_timestamp
                    .most_recent_possible_snapshot_time(self.config.snapshot_interval),
            ),
            TotalFrontier::Done => TotalFrontier::Done,
        };
        // Never commit a threshold before this run's start: the normalization
        // rounds down and could otherwise certify times produced by an earlier
        // crashed run, whose half-uploaded snapshot leftovers would then be
        // treated as committed state on the next recovery.
        if let (TotalFrontier::At(timestamp), Some(run_start_timestamp)) = (
            normalized_finalized_timestamp,
            self.config.run_start_timestamp,
        ) {
            if timestamp < run_start_timestamp {
                return Ok(());
            }
        }
        let timestamp_updated = normalized_finalized_timestamp != self.last_finalized_timestamp();
        if timestamp_updated {
            let mut commit_data =
                self.accept_finalized_timestamp(normalized_finalized_timestamp)?;
            commit_data.prepare()?;
            self.commit_finalized_timestamp(&commit_data)?;
        }
        Ok(())
    }

    /// This method is called when the worker has finished the processing of time `timestamp`.
    /// If `timestamp` is `None` it means that all output within this worker is finished.
    fn accept_finalized_timestamp(
        &mut self,
        finalized_timestamp: TotalFrontier<Timestamp>,
    ) -> Result<LogicalTimeCommitData, PersistenceBackendError> {
        /*
            Use the timestamp provided, or if it's None use the max timestamp across input sources
        */
        let prev_finalized_timestamp = self.last_finalized_timestamp();
        if finalized_timestamp <= prev_finalized_timestamp {
            error!("Time isn't in the increasing order. Got advancement to {finalized_timestamp:?} while last advanced timestamp was {:?}", self.last_finalized_timestamp());

            // Empty set of snapshot commit futures and non-changed timestamp
            return Ok(LogicalTimeCommitData::new(
                vec![],
                self.last_finalized_timestamp(),
            ));
        }

        for accessor in &self.cached_object_accessors {
            accessor.lock().unwrap().start_forced_state_upload()?;
        }

        let mut futures = Vec::new();
        for snapshot_writer in self.snapshot_writers.values() {
            let mut flush_futures = snapshot_writer.lock().unwrap().flush();
            futures.append(&mut flush_futures);
        }
        for operator_snapshot_writer in self.operator_snapshot_writers.values() {
            let mut flush_futures = operator_snapshot_writer
                .lock()
                .unwrap()
                .flush(finalized_timestamp);
            futures.append(&mut flush_futures);
        }

        Ok(LogicalTimeCommitData::new(futures, finalized_timestamp))
    }

    fn commit_finalized_timestamp(
        &mut self,
        commit_data: &LogicalTimeCommitData,
    ) -> Result<(), PersistenceBackendError> {
        self.metadata_storage
            .accept_finalized_timestamp(commit_data.timestamp);

        for accessor in &self.cached_object_accessors {
            accessor.lock().unwrap().wait_for_all_uploads()?;
        }

        if let Err(e) = self.metadata_storage.save_current_state() {
            // The data dump isn't corrupt, so we can continue execution.
            error!("Failed to save the current state, the data may duplicate in the re-run: {e}");
            // The checkpoint is not durable, so nothing can be acknowledged to
            // the sources: skipping the acks only postpones them (possible
            // redeliveries), while acknowledging would risk losses.
            return Ok(());
        }

        self.send_deferred_acks(commit_data.timestamp);

        Ok(())
    }

    /// The second phase of the source-side two-phase commit: after the
    /// checkpoint for `finalized_timestamp` became durable, let the registered
    /// sources acknowledge the messages the checkpoint covers. `ack_up_to`
    /// only enqueues acknowledgements into the source clients' outgoing
    /// queues, so this doesn't block the checkpoint path.
    fn send_deferred_acks(&mut self, finalized_timestamp: TotalFrontier<Timestamp>) {
        for (persistent_id, ack_worker) in &mut self.deferred_ack_workers {
            let Some(snapshot_writer) = self.snapshot_writers.get(persistent_id) else {
                continue;
            };
            let ack_frontier = snapshot_writer
                .lock()
                .unwrap()
                .take_ack_frontier(finalized_timestamp);
            if let Some(ack_frontier) = ack_frontier {
                ack_worker.ack_up_to(&ack_frontier);
            }
        }
    }

    pub fn create_snapshot_readers(
        &self,
        persistent_id: PersistentId,
        query_purpose: ReadersQueryPurpose,
    ) -> Result<Vec<Box<dyn ReadInputSnapshot>>, PersistenceBackendError> {
        self.config.create_snapshot_readers(
            persistent_id,
            self.metadata_storage.input_snapshot_threshold_time(),
            query_purpose,
        )
    }

    pub fn create_snapshot_writer(
        &mut self,
        persistent_id: PersistentId,
        snapshot_mode: SnapshotMode,
    ) -> Result<SharedSnapshotWriter, PersistenceBackendError> {
        if let Some(snapshot_writer) = self.snapshot_writers.get(&persistent_id) {
            Ok(snapshot_writer.clone())
        } else {
            let writer = self
                .config
                .create_snapshot_writer(persistent_id, snapshot_mode)?;
            self.snapshot_writers.insert(persistent_id, writer.clone());
            Ok(writer)
        }
    }

    pub fn create_operator_snapshot_reader<D, R>(
        &mut self,
        persistent_id: PersistentId,
    ) -> Result<Box<dyn OperatorSnapshotReader<D, R> + Send>, PersistenceBackendError>
    where
        D: ExchangeData,
        R: ExchangeData + Semigroup,
    {
        let (reader, merger) = self.config.create_operator_snapshot_readers::<D, R>(
            persistent_id,
            self.metadata_storage.past_runs_threshold_time(),
        )?;
        self.operator_snapshot_mergers.push(merger);
        Ok(Box::new(reader))
    }

    pub fn create_operator_snapshot_writer<D, R>(
        &mut self,
        persistent_id: PersistentId,
    ) -> Result<SharedOperatorSnapshotWriter<D, R>, PersistenceBackendError>
    where
        D: ExchangeData,
        R: ExchangeData + Semigroup,
    {
        let writer = self.config.create_operator_snapshot_writer(persistent_id)?;
        let writer = Arc::new(Mutex::new(writer));
        let writer_flushable: Arc<Mutex<dyn Flushable + Send>> = writer.clone();
        self.operator_snapshot_writers
            .insert(persistent_id, writer_flushable);
        Ok(writer)
    }
}
