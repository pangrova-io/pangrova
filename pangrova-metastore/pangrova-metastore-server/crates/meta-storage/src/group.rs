use crate::{
    batch::{AtomicBatch, BatchError, BatchLimits, Family, Mutation},
    identity::{GroupDirectory, IdentityError, StorageIdentity, FORMAT_KEY, IDENTITY_KEY},
};
use rocksdb::{ColumnFamily, DBRecoveryMode, Options, WriteBatch, WriteOptions, DB};
use std::{
    fmt, fs, io,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

mod view;
mod wal;

pub use view::{OrderedCursor, ReadView, ScanPage, ScanRecord, ScanStart, StateFamily};

#[derive(Debug)]
pub enum GroupError {
    Identity(IdentityError),
    IdentityMismatch,
    FormatMismatch,
    ColumnFamilies,
    InvalidCurrent,
    MissingWal,
    IteratorInvariant,
    Batch(BatchError),
    Poisoned,
    LogOwnerClaimed,
    StateOwnerClaimed,
    ArtifactOwnerClaimed,
    ReadViewCapacity,
    CommitAdmissionRejected,
    CommitOutcomeUnknown,
    IoUncertain(rocksdb::Error),
    IoRollbackFailed {
        write: rocksdb::Error,
        rollback: io::Error,
    },
    DirectoryIo(io::Error),
}
impl fmt::Display for GroupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity(err) => err.fmt(f),
            Self::IdentityMismatch => f.write_str("durable group identity mismatch"),
            Self::FormatMismatch => f.write_str("durable group storage format mismatch"),
            Self::ColumnFamilies => f.write_str("unexpected group column-family roster"),
            Self::InvalidCurrent => f.write_str("missing or invalid RocksDB CURRENT"),
            Self::MissingWal => f.write_str("existing RocksDB group is missing its active WAL"),
            Self::IteratorInvariant => f.write_str("inconsistent native ordered group iterator"),
            Self::Batch(err) => err.fmt(f),
            Self::ReadViewCapacity => f.write_str("group pinned read-view count exhausted"),
            Self::ArtifactOwnerClaimed => f.write_str("group already has a snapshot artifact lifecycle"),
            Self::StateOwnerClaimed => f.write_str("group already has a state-machine writer lifecycle"),
            Self::LogOwnerClaimed => f.write_str("group already has a log writer lifecycle"),
            Self::Poisoned => f.write_str("group storage unhealthy; reopen only through recovery owner"),
            Self::CommitAdmissionRejected => f.write_str("local pre-WAL admission no longer valid; no write attempted"),
            Self::CommitOutcomeUnknown => f.write_str("atomic write may be durable; resolve through original recovery owner, never retry blindly"),
            Self::IoUncertain(err) => write!(f, "RocksDB I/O outcome uncertain: {err}"),
            Self::IoRollbackFailed { write, rollback } => write!(
                f,
                "RocksDB I/O outcome uncertain: {write}; incomplete WAL rollback failed: {rollback}"
            ),
            Self::DirectoryIo(err) => write!(f, "group storage directory I/O: {err}"),
        }
    }
}
impl std::error::Error for GroupError {}
impl From<IdentityError> for GroupError {
    fn from(value: IdentityError) -> Self {
        Self::Identity(value)
    }
}
impl From<BatchError> for GroupError {
    fn from(value: BatchError) -> Self {
        Self::Batch(value)
    }
}
impl From<rocksdb::Error> for GroupError {
    fn from(value: rocksdb::Error) -> Self {
        Self::IoUncertain(value)
    }
}

struct Inner {
    db: DB,
    identity: StorageIdentity,
    directory: GroupDirectory,
    writer: Mutex<wal::Wal>,
    failed: AtomicBool,
    log_owner_claimed: AtomicBool,
    state_owner_claimed: AtomicBool,
    artifact_owner_claimed: AtomicBool,
    pinned_views: AtomicUsize,
    limits: BatchLimits,
}

/// Independent voter-local, per-group physical durable DB handle.
/// Clone shares the same writer serialization. The typed state/raft
/// owners, not this layer, decide logical validity or read leadership.
#[derive(Clone)]
pub struct GroupDb(Arc<Inner>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitOutcome {
    Applied,
    CompareFailed,
}

fn options(create: bool) -> Options {
    let mut opts = Options::default();
    opts.create_if_missing(create);
    opts.create_missing_column_families(create);
    // A Raft replica must never silently recover to an earlier valid prefix.
    // PointInTime (RocksDB default) stops before corruption and can reopen it.
    opts.set_wal_recovery_mode(DBRecoveryMode::AbsoluteConsistency);
    opts.set_paranoid_checks(true);
    opts.set_track_and_verify_wals_in_manifest(true);
    // Note: selected RocksDB tracks only closed synced WALs in MANIFEST,
    // not the current live WAL. This is not proof against live-WAL loss.
    opts
}

fn synchronous_write_options() -> WriteOptions {
    let mut opts = WriteOptions::default();
    opts.set_sync(true);
    opts.disable_wal(false);
    opts
}

fn require_roster(directory: &GroupDirectory) -> Result<(), GroupError> {
    let mut actual = DB::list_cf(&Options::default(), directory.path())?;
    let mut expected: Vec<String> = Family::NAMES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    // RocksDB has a mandatory default CF; the internal authority API cannot access it.
    expected.push("default".to_owned());
    actual.sort_unstable();
    expected.sort_unstable();
    if actual != expected {
        return Err(GroupError::ColumnFamilies);
    }
    Ok(())
}

fn family(db: &DB, cf: Family) -> Result<&ColumnFamily, GroupError> {
    db.cf_handle(cf.name()).ok_or(GroupError::ColumnFamilies)
}

fn verify_identity(db: &DB, expected: &StorageIdentity) -> Result<(), GroupError> {
    let hard = family(db, Family::HardState)?;
    let actual = db.get_pinned_cf(hard, IDENTITY_KEY)?;
    if actual.as_ref().map(|bytes| bytes.as_ref()) != Some(expected.canonical()) {
        return Err(GroupError::IdentityMismatch);
    }
    let format = db.get_pinned_cf(hard, FORMAT_KEY)?;
    if format.as_ref().map(|bytes| bytes.as_ref()) != Some(expected.format()) {
        return Err(GroupError::FormatMismatch);
    }
    Ok(())
}

impl GroupDb {
    /// True only for the same live physical owner handle. Placement equality alone
    /// is not proof two independently opened handles share one state/log owner.
    pub fn same_instance(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
    /// Quarantine this same physical handle after a verified typed invariant failure.
    pub fn quarantine(&self) {
        self.0.failed.store(true, Ordering::Release);
    }

    /// One opaque log writer lifecycle per physical handle; reader clones do not
    /// reacquire it. Failure or shutdown must reopen through the recovery owner.
    pub fn claim_log_owner(&self) -> Result<(), GroupError> {
        self.require_healthy()?;
        if self.0.log_owner_claimed.swap(true, Ordering::AcqRel) {
            return Err(GroupError::LogOwnerClaimed);
        }
        self.require_healthy()
    }

    /// The distinct state-machine trait owner shares this same physical
    /// handle, health flag and atomic batch writer; only one may be active.
    pub fn claim_state_owner(&self) -> Result<(), GroupError> {
        self.require_healthy()?;
        if self.0.state_owner_claimed.swap(true, Ordering::AcqRel) {
            return Err(GroupError::StateOwnerClaimed);
        }
        self.require_healthy()
    }

    /// One private artifact registry per live physical GroupDb. A failed
    /// owner construction must reopen through original group recovery.
    pub(crate) fn claim_artifact_owner(&self) -> Result<(), GroupError> {
        self.require_healthy()?;
        if self.0.artifact_owner_claimed.swap(true, Ordering::AcqRel) {
            return Err(GroupError::ArtifactOwnerClaimed);
        }
        self.require_healthy()
    }

    pub fn check_healthy(&self) -> Result<(), GroupError> {
        self.require_healthy()
    }
    /// The typed log/state adapters must share the exact physically
    /// admitted limits rather than discovering a mismatch after a write.
    pub fn require_limits(&self, limits: BatchLimits) -> Result<(), GroupError> {
        self.require_healthy()?;
        if limits != self.0.limits {
            return Err(GroupError::Batch(BatchError::InvalidLimits));
        }
        Ok(())
    }

    /// Bind another typed adapter to the exact verified local placement of
    /// this same handle. A wrong caller expectation is rejected without
    /// mutating or poisoning an otherwise healthy group. A changed/missing
    /// actual reserved identity after successful open quarantines the handle.
    pub fn require_identity(&self, expected: &StorageIdentity) -> Result<(), GroupError> {
        self.require_healthy()?;
        if expected != &self.0.identity {
            return Err(GroupError::IdentityMismatch);
        }
        if let Err(e) = verify_identity(&self.0.db, &self.0.identity) {
            self.quarantine();
            return Err(e);
        }
        self.require_healthy()
    }

    /// Trusted path is derived solely from the owned verified placement.
    /// A missing/changed child on a live group fails closed, not recreated.
    pub fn snapshot_directory(&self) -> Result<std::path::PathBuf, GroupError> {
        self.require_healthy()?;
        let path = self
            .0
            .directory
            .validate_snapshot_directory()
            .map_err(|e| {
                self.quarantine();
                GroupError::Identity(e)
            })?;
        self.require_healthy()?;
        Ok(path)
    }

    /// Only an explicit authorized provisioning action may invoke this method.
    /// Existing or incomplete directories are never reused or deleted.
    pub fn create_new(
        directory: &GroupDirectory,
        identity: &StorageIdentity,
        limits: BatchLimits,
    ) -> Result<Self, GroupError> {
        directory.create_new_directory()?;
        let db = DB::open_cf(&options(true), directory.path(), Family::NAMES)?;
        require_roster(directory)?;
        let hard = family(&db, Family::HardState)?;
        let mut batch = WriteBatch::default();
        batch.put_cf(hard, IDENTITY_KEY, identity.canonical());
        batch.put_cf(hard, FORMAT_KEY, identity.format());
        db.write_opt(batch, &synchronous_write_options())?;
        directory.create_snapshot_directory()?;
        directory.sync_parent()?;
        Self::from_db(db, identity.clone(), directory.clone(), limits)
    }

    /// Ordinary restart/recovery never enables RocksDB create-if-missing
    /// or create-missing-column-families, nor silently repairs identity.
    pub fn open_existing(
        directory: &GroupDirectory,
        identity: &StorageIdentity,
        limits: BatchLimits,
    ) -> Result<Self, GroupError> {
        directory.validate_existing_directory()?;
        directory.validate_snapshot_directory()?;
        let current = fs::symlink_metadata(directory.path().join("CURRENT"))
            .map_err(GroupError::DirectoryIo)?;
        if !current.is_file() || current.file_type().is_symlink() {
            return Err(GroupError::InvalidCurrent);
        }
        require_roster(directory)?;
        let manifest =
            wal::manifest::Manifest::open(directory.path()).map_err(GroupError::DirectoryIo)?;
        // Validate identity through the selected library's read-only open
        // before allowing any writable recovery on a mistakenly selected
        // operator group path. This may require replaying WAL into a private
        // read view; it is not an assertion of zero filesystem diagnostics.
        {
            let read_only =
                DB::open_cf_for_read_only(&options(false), directory.path(), Family::NAMES, false)?;
            verify_identity(&read_only, identity)?;
        }
        // Check before writable recovery can create a replacement WAL.
        let closed = manifest
            .max_closed_wal(directory.path())
            .map_err(GroupError::DirectoryIo)?;
        if wal::Wal::newest(directory.path())?.number <= closed {
            return Err(GroupError::MissingWal);
        }
        // Recheck exact identity after the DB acquires its actual writer lock.
        // The trusted placement root must not be changed concurrently by an
        // operator; there is no client-supplied path authority.
        let db = DB::open_cf(&options(false), directory.path(), Family::NAMES)?;
        verify_identity(&db, identity)?;
        directory.validate_snapshot_directory()?;
        Self::from_db(db, identity.clone(), directory.clone(), limits)
    }

    fn from_db(
        db: DB,
        identity: StorageIdentity,
        directory: GroupDirectory,
        limits: BatchLimits,
    ) -> Result<Self, GroupError> {
        // Sample after writable recovery has acquired the lock and created
        // its new WAL. Never seed this from the previous open's log numbers.
        let current = wal::Wal::newest(directory.path())?;
        Ok(Self(Arc::new(Inner {
            db,
            identity,
            directory,
            writer: Mutex::new(current),
            failed: AtomicBool::new(false),
            log_owner_claimed: AtomicBool::new(false),
            state_owner_claimed: AtomicBool::new(false),
            artifact_owner_claimed: AtomicBool::new(false),
            pinned_views: AtomicUsize::new(0),
            limits,
        })))
    }

    fn require_healthy(&self) -> Result<(), GroupError> {
        if self.0.writer.is_poisoned() {
            self.0.failed.store(true, Ordering::Release);
        }
        if self.0.failed.load(Ordering::Acquire) {
            Err(GroupError::Poisoned)
        } else {
            Ok(())
        }
    }

    fn mark_io(&self, err: rocksdb::Error) -> GroupError {
        self.0.failed.store(true, Ordering::Release);
        GroupError::IoUncertain(err)
    }

    fn mark_invalid_value(&self, error: BatchError) -> GroupError {
        self.0.failed.store(true, Ordering::Release);
        GroupError::Batch(error)
    }

    /// A single synchronous WAL-backed WriteBatch under the original group's
    /// writer guard. All exact comparisons precede all physical mutations.
    /// A RocksDB I/O failure may be uncertain, so poison this live handle.
    /// Its owner may recover only using the actual durable state.
    pub fn commit(&self, batch: AtomicBatch) -> Result<CommitOutcome, GroupError> {
        self.commit_checked(batch, || Ok(()))
    }

    /// Narrow internal use: validate the already authorized local deadline
    /// after the exact writer lock and CAS, immediately before native WAL.
    /// No provider/network I/O, storage operation, mutation, or blocking
    /// work is legal in this callback. CompareFailed never invokes it.
    /// A failed validation is a known pre-write rejection, not I/O unknown.
    pub fn commit_checked(
        &self,
        batch: AtomicBatch,
        before_write: impl FnOnce() -> Result<(), GroupError>,
    ) -> Result<CommitOutcome, GroupError> {
        batch.validate_for_commit(self.0.limits)?;
        let mut writer = self.0.writer.lock().map_err(|_| {
            self.0.failed.store(true, Ordering::Release);
            GroupError::Poisoned
        })?;
        self.require_healthy()?;
        for compare in &batch.comparisons {
            let found = self
                .0
                .db
                .get_pinned_cf(family(&self.0.db, compare.family)?, &compare.key)
                .map_err(|err| self.mark_io(err))?;
            if let Some(bytes) = &found {
                self.0
                    .limits
                    .validate_value(bytes.as_ref())
                    .map_err(|err| self.mark_invalid_value(err))?;
            }
            if found.as_ref().map(|v| v.as_ref()) != compare.expected.as_deref() {
                self.require_healthy()?;
                return Ok(CommitOutcome::CompareFailed);
            }
        }
        let mut native = WriteBatch::default();
        for mutation in batch.mutations {
            match mutation {
                Mutation::Put(cf, key, value) => native.put_cf(family(&self.0.db, cf)?, key, value),
                Mutation::Delete(cf, key) => native.delete_cf(family(&self.0.db, cf)?, key),
                Mutation::DeleteLogRange(start, end) => {
                    native.delete_range_cf(family(&self.0.db, Family::RaftLog)?, start, end)
                }
            }
        }
        self.require_healthy()?;
        // Directory enumeration and stat may block on a slow disk. Finish
        // rollback preparation before sampling the selector/purge deadline.
        let wal_before = writer
            .prepare(self.0.directory.path())
            .inspect_err(|_| self.quarantine())?;
        let options = synchronous_write_options();
        self.require_healthy()?;
        if before_write().is_err() {
            self.require_healthy()?;
            return Err(GroupError::CommitAdmissionRejected);
        }
        self.require_healthy()?;
        if let Err(err) = self.0.db.write_opt(native, &options) {
            // Quarantine readers immediately, before any blocking cleanup.
            self.quarantine();
            if let Err(rollback) = wal::rollback(self.0.directory.path(), &wal_before) {
                return Err(GroupError::IoRollbackFailed {
                    write: err,
                    rollback,
                });
            }
            return Err(GroupError::IoUncertain(err));
        }
        if self.require_healthy().is_err() {
            return Err(GroupError::CommitOutcomeUnknown);
        }
        Ok(CommitOutcome::Applied)
    }
}

#[cfg(test)]
mod tests;
