use crate::{
    batch::{AtomicBatch, BatchError, BatchLimits, Family, Mutation},
    identity::{GroupDirectory, IdentityError, StorageIdentity, FORMAT_KEY, IDENTITY_KEY},
};
use rocksdb::{ColumnFamily, DBRawIteratorWithThreadMode, DBRecoveryMode, Options, Snapshot, WriteBatch, WriteOptions, DB};
use std::{
    collections::BTreeMap,
    fmt, fs, io,
    path::{Path, PathBuf},
    sync::{atomic::{AtomicBool, AtomicUsize, Ordering}, Arc, Mutex},
};

mod wal_manifest;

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
    IoRollbackFailed { write: rocksdb::Error, rollback: io::Error },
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
    fn from(value: IdentityError) -> Self { Self::Identity(value) }
}
impl From<BatchError> for GroupError {
    fn from(value: BatchError) -> Self { Self::Batch(value) }
}
impl From<rocksdb::Error> for GroupError {
    fn from(value: rocksdb::Error) -> Self { Self::IoUncertain(value) }
}

struct Inner {
    db: DB,
    identity: StorageIdentity,
    directory: GroupDirectory,
    writer: Mutex<()>,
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

/// Every ordinary writable open creates a WAL, even before the first write.
/// MANIFEST only tracks closed synced WALs. Without any WAL the old SSTs
/// could still pass identity verification and silently roll back the group.
fn newest_wal_number(directory: &Path) -> Result<u64, GroupError> {
    let mut newest = None;
    for entry in fs::read_dir(directory).map_err(GroupError::DirectoryIo)? {
        let entry = entry.map_err(GroupError::DirectoryIo)?;
        let name = entry.file_name();
        let Some(stem) = name.to_str().and_then(|name| name.strip_suffix(".log")) else { continue };
        let Ok(number) = stem.parse::<u64>() else { continue };
        // RocksDB LogFileName uses a positive number with at least six digits.
        if number > 0 && stem == format!("{number:06}")
            && entry.file_type().map_err(GroupError::DirectoryIo)?.is_file()
        {
            newest = newest.max(Some(number));
        }
    }
    newest.ok_or(GroupError::MissingWal)
}

/// Exact live RocksDB WAL files and their committed byte lengths in this one
/// operator-owned group directory. Only numeric `<log>.log` files are WALs;
/// diagnostic LOG/LOCK/MANIFEST/CURRENT/SST files are never touched.
fn wal_sizes(directory: &Path) -> io::Result<BTreeMap<PathBuf, u64>> {
    let mut sizes = BTreeMap::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue; };
        let Some(stem) = name.strip_suffix(".log") else { continue; };
        if stem.is_empty() || !stem.bytes().all(|byte| byte.is_ascii_digit()) {
            continue;
        }
        let path = entry.path();
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if metadata.is_file() && !metadata.file_type().is_symlink() {
            sizes.insert(path, metadata.len());
        }
    }
    Ok(sizes)
}

/// A synchronous RocksDB `WriteBatch` may fail after the OS accepted only a
/// prefix of a WAL record (for example ENOSPC or RLIMIT_FSIZE with a partial
/// write). The failed batch was never acknowledged, but `AbsoluteConsistency`
/// recovery would otherwise reject the torn trailing record forever and make
/// the previously committed prefix unreadable. Restore every WAL that grew
/// during this one serialized failed write to its exact pre-write length.
fn rollback_partial_wal(
    directory: &Path,
    before: &BTreeMap<PathBuf, u64>,
) -> io::Result<()> {
    for (path, size) in wal_sizes(directory)? {
        let old = before.get(&path).copied().unwrap_or(0);
        if size > old {
            let file = match fs::OpenOptions::new().write(true).open(&path) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            file.set_len(old)?;
            file.sync_all()?;
        }
    }
    Ok(())
}

fn require_roster(directory: &GroupDirectory) -> Result<(), GroupError> {
    let mut actual = DB::list_cf(&Options::default(), directory.path())?;
    let mut expected: Vec<String> = Family::NAMES.iter().map(|name| (*name).to_owned()).collect();
    // RocksDB has a mandatory default CF; the internal authority API cannot access it.
    expected.push("default".to_owned());
    actual.sort_unstable();
    expected.sort_unstable();
    if actual != expected { return Err(GroupError::ColumnFamilies); }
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
    /// Quarantine this same physical handle after a verified typed invariant failure.
    /// True only for the same live physical owner handle. Placement equality alone
    /// is not proof two independently opened handles share one state/log owner.
    pub fn same_instance(&self,other:&Self)->bool { Arc::ptr_eq(&self.0,&other.0) }
    pub fn quarantine(&self) { self.0.failed.store(true, Ordering::Release); }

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
        if self.0.artifact_owner_claimed.swap(true,Ordering::AcqRel){
            return Err(GroupError::ArtifactOwnerClaimed)
        }
        self.require_healthy()
    }

    pub fn check_healthy(&self) -> Result<(), GroupError> { self.require_healthy() }
    /// The typed log/state adapters must share the exact physically
    /// admitted limits rather than discovering a mismatch after a write.
    pub fn require_limits(&self, limits: BatchLimits) -> Result<(), GroupError> {
        self.require_healthy()?;
        if limits != self.0.limits { return Err(GroupError::Batch(BatchError::InvalidLimits)); }
        Ok(())
    }

    /// Bind another typed adapter to the exact verified local placement of
    /// this same handle. A wrong caller expectation is rejected without
    /// mutating or poisoning an otherwise healthy group. A changed/missing
    /// actual reserved identity after successful open quarantines the handle.
    pub fn require_identity(&self, expected: &StorageIdentity) -> Result<(), GroupError> {
        self.require_healthy()?;
        if expected != &self.0.identity {return Err(GroupError::IdentityMismatch);}
        if let Err(e)=verify_identity(&self.0.db,&self.0.identity) {
            self.quarantine();
            return Err(e);
        }
        self.require_healthy()
    }

    /// Trusted path is derived solely from the owned verified placement.
    /// A missing/changed child on a live group fails closed, not recreated.
    pub fn snapshot_directory(&self)->Result<std::path::PathBuf,GroupError> {
        self.require_healthy()?;
        let path=self.0.directory.validate_snapshot_directory().map_err(|e|{self.quarantine();GroupError::Identity(e)})?;
        self.require_healthy()?;
        Ok(path)
    }

    /// Conservative quiescence of all physical ReadViews. Only the actual
    /// state owner may use this after durably switching the active selector
    /// under its mutation gate. A later ReadView sees the new selector.
    pub fn read_views_drained(&self)->Result<bool,GroupError> {
        self.require_healthy()?;
        let drained=self.0.pinned_views.load(Ordering::Acquire)==0;
        self.require_healthy()?;
        Ok(drained)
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
        Ok(Self::from_db(db, identity.clone(),directory.clone(), limits))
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
        let manifest = wal_manifest::Manifest::open(directory.path()).map_err(GroupError::DirectoryIo)?;
        // Validate identity through the selected library's read-only open
        // before allowing any writable recovery on a mistakenly selected
        // operator group path. This may require replaying WAL into a private
        // read view; it is not an assertion of zero filesystem diagnostics.
        {
            let read_only = DB::open_cf_for_read_only(
                &options(false), directory.path(), Family::NAMES, false,
            )?;
            verify_identity(&read_only, identity)?;
        }
        // Check before writable recovery can create a replacement WAL.
        let closed = manifest.max_closed_wal(directory.path()).map_err(GroupError::DirectoryIo)?;
        if newest_wal_number(directory.path())? <= closed {
            return Err(GroupError::MissingWal);
        }
        // Recheck exact identity after the DB acquires its actual writer lock.
        // The trusted placement root must not be changed concurrently by an
        // operator; there is no client-supplied path authority.
        let db = DB::open_cf(&options(false), directory.path(), Family::NAMES)?;
        verify_identity(&db, identity)?;
        directory.validate_snapshot_directory()?;
        Ok(Self::from_db(db, identity.clone(),directory.clone(), limits))
    }

    fn from_db(db: DB, identity: StorageIdentity, directory: GroupDirectory, limits: BatchLimits) -> Self {
        Self(Arc::new(Inner {
            db, identity, directory, writer: Mutex::new(()), failed: AtomicBool::new(false), log_owner_claimed: AtomicBool::new(false), state_owner_claimed: AtomicBool::new(false), artifact_owner_claimed: AtomicBool::new(false), pinned_views:AtomicUsize::new(0), limits,
        }))
    }

    fn require_healthy(&self) -> Result<(), GroupError> {
        if self.0.writer.is_poisoned() {
            self.0.failed.store(true, Ordering::Release);
        }
        if self.0.failed.load(Ordering::Acquire) { Err(GroupError::Poisoned) } else { Ok(()) }
    }

    fn mark_io(&self, err: rocksdb::Error) -> GroupError {
        self.0.failed.store(true, Ordering::Release);
        GroupError::IoUncertain(err)
    }

    fn mark_invalid_value(&self, error: BatchError) -> GroupError {
        self.0.failed.store(true, Ordering::Release);
        GroupError::Batch(error)
    }

    pub fn read(&self, cf: Family, key: &[u8]) -> Result<Option<Vec<u8>>, GroupError> {
        self.require_healthy()?;
        self.0.limits.validate_key(cf, key)?;
        let value = self.0.db.get_pinned_cf(family(&self.0.db, cf)?, key).map_err(|err| self.mark_io(err))?;
        let result = value.map(|bytes| {
            self.0.limits.validate_value(bytes.as_ref()).map_err(|err| self.mark_invalid_value(err))?;
            Ok::<_, GroupError>(bytes.to_vec())
        }).transpose()?;
        self.require_healthy()?;
        Ok(result)
    }

    /// A single synchronous WAL-backed WriteBatch under the original group's
    /// writer guard. All exact comparisons precede all physical mutations.
    /// A RocksDB I/O failure may be uncertain, so poison this live handle.
    /// Its owner may recover only using the actual durable state.
    pub fn commit(&self, batch: AtomicBatch) -> Result<CommitOutcome, GroupError> {
        self.commit_checked(batch,||Ok(()))
    }

    /// Narrow internal use: validate the already authorized local deadline
    /// after the exact writer lock and CAS, immediately before native WAL.
    /// No provider/network I/O, storage operation, mutation, or blocking
    /// work is legal in this callback. CompareFailed never invokes it.
    /// A failed validation is a known pre-write rejection, not I/O unknown.
    pub fn commit_checked(&self,batch:AtomicBatch,before_write:impl FnOnce()->Result<(),GroupError>)->Result<CommitOutcome,GroupError>{

        batch.validate_for_commit(self.0.limits)?;
        let _guard = self.0.writer.lock().map_err(|_| {
            self.0.failed.store(true, Ordering::Release);
            GroupError::Poisoned
        })?;
        self.require_healthy()?;
        for compare in &batch.comparisons {
            let found = self.0.db.get_pinned_cf(family(&self.0.db, compare.family)?, &compare.key)
                .map_err(|err| self.mark_io(err))?;
            if let Some(bytes) = &found {
                self.0.limits.validate_value(bytes.as_ref()).map_err(|err| self.mark_invalid_value(err))?;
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
                Mutation::DeleteLogRange(start, end) => native.delete_range_cf(
                    family(&self.0.db, Family::RaftLog)?, start, end,
                ),
            }
        }
        self.require_healthy()?;
        // Directory enumeration and stat may block on a slow disk. Finish
        // rollback preparation before sampling the selector/purge deadline.
        let wal_before = match wal_sizes(&self.0.directory.path()) {
            Ok(sizes) => sizes,
            Err(error) => {
                self.0.failed.store(true, Ordering::Release);
                return Err(GroupError::DirectoryIo(error));
            }
        };
        let options = synchronous_write_options();
        self.require_healthy()?;
        if before_write().is_err() {
            self.require_healthy()?;
            return Err(GroupError::CommitAdmissionRejected);
        }
        self.require_healthy()?;
        if let Err(err) = self.0.db.write_opt(native, &options) {
            if let Err(rollback) = rollback_partial_wal(&self.0.directory.path(), &wal_before) {
                self.0.failed.store(true, Ordering::Release);
                return Err(GroupError::IoRollbackFailed { write: err, rollback });
            }
            return Err(self.mark_io(err));
        }
        if self.require_healthy().is_err() {
            return Err(GroupError::CommitOutcomeUnknown);
        }
        Ok(CommitOutcome::Applied)
    }

    /// A pinned, internally consistent view. This is not a leader/read
    /// barrier; the original caller must qualify the applied and route fence.
    pub fn read_view(&self) -> Result<ReadView<'_>, GroupError> {
        self.require_healthy()?;
        // Count before acquiring the native snapshot. If a selector switch
        // races snapshot acquisition, the old generation cannot be collected
        // while the counted snapshot might still see it.
        let pin=ReadPin::acquire(self)?;
        let snapshot = self.0.db.snapshot();
        self.require_healthy()?;
        Ok(ReadView { owner: self, snapshot, _pin:pin })
    }
}

/// Typed snapshot cursors can select only these two physical families.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StateFamily { State, Auxiliary }

impl From<StateFamily> for Family {
    fn from(value: StateFamily) -> Self {
        match value { StateFamily::State => Self::State, StateFamily::Auxiliary => Self::Auxiliary }
    }
}

/// Start position within the exact same pinned physical group view.
/// The caller supplies canonical opaque keys, never an invented offset.
#[derive(Clone, Copy, Debug)]
pub enum ScanStart<'a> {
    Beginning,
    Inclusive(&'a [u8]),
    Exclusive(&'a [u8]),
}

#[derive(Debug, Eq, PartialEq)]
pub struct ScanRecord {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

/// If has_more is true the same live OrderedCursor can continue. No raw
/// external continuation token, position guess, or implicit view change.
#[derive(Debug, Eq, PartialEq)]
pub struct ScanPage {
    pub records: Vec<ScanRecord>,
    pub has_more: bool,
}

/// The iterator borrows the exact original pinned view. Its next-page
/// position cannot be detached or reused with another snapshot. At most
/// one extra last-key and exclusive-end key are retained for validation.
pub struct OrderedCursor<'view, 'db> {
    view: &'view ReadView<'db>,
    family: Family,
    iterator: DBRawIteratorWithThreadMode<'view, DB>,
    end_exclusive: Option<Vec<u8>>,
    last_emitted: Option<Vec<u8>>,
    finished: bool,
}

struct ReadPin<'a>(&'a GroupDb);
impl<'a> ReadPin<'a> {
    fn acquire(db:&'a GroupDb)->Result<Self,GroupError>{
        db.0.pinned_views.fetch_update(Ordering::AcqRel,Ordering::Acquire,|n|n.checked_add(1))
            .map_err(|_|GroupError::ReadViewCapacity)?;
        Ok(Self(db))
    }
}
impl Drop for ReadPin<'_> {
    fn drop(&mut self){self.0.0.pinned_views.fetch_sub(1,Ordering::AcqRel);}
}
pub struct ReadView<'a> {
    owner: &'a GroupDb,
    // Rust drops struct fields in declaration order. The native snapshot is
    // released BEFORE the read pin decrements; never declare the pin first.
    snapshot: Snapshot<'a>,
    _pin: ReadPin<'a>,
}

impl<'db> ReadView<'db> {
    /// Open an ordered physical log cursor pinned to this exact view.
    /// The original typed adapter still owns encoded boundaries, log-id
    /// contiguity, and authority; the physical layer invents none of them.
    pub fn log_cursor(
        &self,
        start: ScanStart<'_>,
        end_exclusive: Option<&[u8]>,
    ) -> Result<OrderedCursor<'_, 'db>, GroupError> {
        self.ordered_cursor(Family::RaftLog, start, end_exclusive)
    }

    /// State/snapshot owner only: physical key-order scan in the same pinned
    /// group view as exact point reads and other state/auxiliary cursors.
    /// Prefix/range, authorization, schema and logical continuation remain
    /// the original typed caller's responsibility. HardState, RaftLog and
    /// RocksDB default CF are not selectable through this entrance.
    pub fn state_cursor(
        &self,
        family: StateFamily,
        start: ScanStart<'_>,
        end_exclusive: Option<&[u8]>,
    ) -> Result<OrderedCursor<'_, 'db>, GroupError> {
        self.ordered_cursor(family.into(), start, end_exclusive)
    }

    fn ordered_cursor(
        &self,
        selected: Family,
        start: ScanStart<'_>,
        end_exclusive: Option<&[u8]>,
    ) -> Result<OrderedCursor<'_, 'db>, GroupError> {
        self.owner.require_healthy()?;
        let limits = self.owner.0.limits;
        if let ScanStart::Inclusive(key) | ScanStart::Exclusive(key) = start {
            limits.validate_key(selected, key)?;
        }
        if let Some(end) = end_exclusive {
            limits.validate_key(selected, end)?;
            if let ScanStart::Inclusive(key) | ScanStart::Exclusive(key) = start {
                if key > end {
                    return Err(GroupError::Batch(BatchError::InvalidScanRange));
                }
            }
        }
        let cf = family(&self.owner.0.db, selected)?;
        let mut iterator = self.snapshot.raw_iterator_cf(cf);
        match start {
            ScanStart::Beginning => iterator.seek_to_first(),
            ScanStart::Inclusive(key) => iterator.seek(key),
            ScanStart::Exclusive(key) => {
                iterator.seek(key);
                if iterator.key() == Some(key) {
                    iterator.next();
                }
            }
        }
        iterator.status().map_err(|err| self.owner.mark_io(err))?;
        self.owner.require_healthy()?;
        Ok(OrderedCursor {
            view: self,
            family: selected,
            iterator,
            end_exclusive: end_exclusive.map(<[u8]>::to_vec),
            last_emitted: None,
            finished: false,
        })
    }

    pub fn read(&self, cf: Family, key: &[u8]) -> Result<Option<Vec<u8>>, GroupError> {
        self.owner.require_healthy()?;
        self.owner.0.limits.validate_key(cf, key)?;
        let value = self.snapshot.get_pinned_cf(family(&self.owner.0.db, cf)?, key)
            .map_err(|err| self.owner.mark_io(err))?;
        let result = value.map(|bytes| {
            self.owner.0.limits.validate_value(bytes.as_ref()).map_err(|err| self.owner.mark_invalid_value(err))?;
            Ok::<_, GroupError>(bytes.to_vec())
        }).transpose()?;
        self.owner.require_healthy()?;
        Ok(result)
    }
}

impl OrderedCursor<'_, '_> {
    /// One bounded page; the native raw iterator stays at the first
    /// unreturned record when a budget is reached. Count and payload
    /// byte limits do not claim to be a complete process RSS measurement.
    pub fn next_page(&mut self, max_records: usize, max_bytes: usize) -> Result<ScanPage, GroupError> {
        self.view.owner.require_healthy()?;
        let limits = self.view.owner.0.limits;
        limits.validate_page_limits(max_records, max_bytes)?;
        if self.finished {
            return Ok(ScanPage { records: Vec::new(), has_more: false });
        }
        let mut records: Vec<ScanRecord> = Vec::new();
        let mut used = 0_usize;
        let mut has_more = false;
        while self.iterator.valid() {
            let (Some(key), Some(value)) = (self.iterator.key(), self.iterator.value()) else {
                self.view.owner.0.failed.store(true, Ordering::Release);
                return Err(GroupError::IteratorInvariant);
            };
            if self.end_exclusive.as_deref().is_some_and(|end| key >= end) {
                self.finished = true;
                break;
            }
            limits.validate_key(self.family, key).map_err(|err| self.view.owner.mark_invalid_value(err))?;
            limits.validate_value(value).map_err(|err| self.view.owner.mark_invalid_value(err))?;
            if self.last_emitted.as_deref().is_some_and(|previous| previous >= key) {
                self.view.owner.0.failed.store(true, Ordering::Release);
                return Err(GroupError::IteratorInvariant);
            }
            let next_size = used.checked_add(key.len()).and_then(|n| n.checked_add(value.len()));
            if records.len() == max_records || next_size.is_none_or(|size| size > max_bytes) {
                if records.is_empty() {
                    // A real first entry with inadequate caller budget is not EOF.
                    // The iterator does not advance; a permitted larger budget
                    // may still read the same actual entry.
                    return Err(GroupError::Batch(BatchError::Bounds));
                }
                has_more = true;
                break;
            }
            let key = key.to_vec();
            self.last_emitted = Some(key.clone());
            records.push(ScanRecord { key, value: value.to_vec() });
            // The branch above returned before consuming an entry whose
            // size cannot be represented or fits no remaining page budget.
            used = next_size.ok_or(BatchError::Bounds)?;
            self.iterator.next();
        }
        self.iterator.status().map_err(|err| self.view.owner.mark_io(err))?;
        if !has_more {
            self.finished = true;
        }
        self.view.owner.require_healthy()?;
        Ok(ScanPage { records, has_more })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::Barrier;

    struct TestRoot(PathBuf);
    impl TestRoot {
        fn new(suffix: &str) -> Self {
            let root = std::env::temp_dir().join(format!("v17-storage-{}-{suffix}", std::process::id()));
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(&root).unwrap();
            Self(fs::canonicalize(root).unwrap())
        }
    }
    impl Drop for TestRoot {
        fn drop(&mut self) {
            // Only the exclusively created synthetic test directory.
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn limits() -> BatchLimits {
        BatchLimits::new(16, 64, 128, 2048).unwrap()
    }

    fn identity(id: &[u8]) -> StorageIdentity {
        StorageIdentity::new(id, b"fixture-format", 128).unwrap()
    }

    fn directory(root: &TestRoot, name: &str) -> GroupDirectory {
        GroupDirectory::new(&root.0, std::ffi::OsStr::new(name)).unwrap()
    }

    #[test]
    fn recovery_requires_a_regular_canonical_wal_even_when_empty() {
        let root = TestRoot::new("recovery-wal");
        for name in ["LOG", "0.log", "000000.log", "1.log", "0000001.log", "18446744073709551616.log"] {
            fs::write(root.0.join(name), b"not a WAL").unwrap();
        }
        fs::create_dir(root.0.join("000002.log")).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink("LOG", root.0.join("000003.log")).unwrap();
        assert!(matches!(newest_wal_number(&root.0), Err(GroupError::MissingWal)));
        for (name, number) in [("000001.log", 1), ("1000000.log", 1_000_000)] {
            let wal = root.0.join(name);
            fs::write(&wal, b"").unwrap();
            assert_eq!(newest_wal_number(&root.0).unwrap(), number);
            fs::remove_file(wal).unwrap();
        }
    }

    #[test]
    fn manifest_rollover_preserves_closed_wal_evidence() {
        let root = TestRoot::new("wal-manifest-rollover");
        let dir = directory(&root, "group");
        let owner = identity(b"group");
        drop(GroupDb::create_new(&dir, &owner, limits()).unwrap());
        // As in the pinned upstream DBWALTest, force frequent MANIFEST
        // rollover without transferring a large data set.
        let mut opts = options(false).get_options_from_string("max_manifest_space_amp_pct=0").unwrap();
        opts.set_max_manifest_file_size(1);
        let native = DB::open_cf(&opts, dir.path(), Family::NAMES).unwrap();
        let db = GroupDb::from_db(native, owner.clone(), dir.clone(), limits());
        let current = dir.path().join("CURRENT");
        let initial = fs::read(&current).unwrap();
        for n in 0..8 {
            let mut batch = AtomicBatch::new(limits());
            batch.put(Family::State, b"data", &[n]).unwrap();
            batch.put(Family::Auxiliary, b"receipt", &[n]).unwrap();
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
            if n != 7 {
                db.0.db.flush_cf(family(&db.0.db, Family::State).unwrap()).unwrap();
            }
        }
        drop(db);
        assert_ne!(fs::read(&current).unwrap(), initial);
        let newest = newest_wal_number(dir.path()).unwrap();
        let active = dir.path().join(format!("{newest:06}.log"));
        let held = root.0.join("held-wal");
        fs::rename(&active, &held).unwrap();
        assert!(newest_wal_number(dir.path()).unwrap() < newest);
        assert!(matches!(GroupDb::open_existing(&dir, &owner, limits()), Err(GroupError::MissingWal)));
        fs::rename(held, active).unwrap();
        let db = GroupDb::open_existing(&dir, &owner, limits()).unwrap();
        assert_eq!(db.read(Family::State, b"data").unwrap().unwrap(), [7]);
        assert_eq!(db.read(Family::Auxiliary, b"receipt").unwrap().unwrap(), [7]);
    }

    #[test]
    fn changed_manifest_selection_or_length_invalidates_read_only_check() {
        let root = TestRoot::new("manifest-selection");
        let dir = directory(&root, "group");
        drop(GroupDb::create_new(&dir, &identity(b"group"), limits()).unwrap());
        let current = dir.path().join("CURRENT");
        let original = fs::read_to_string(&current).unwrap();
        let manifest = wal_manifest::Manifest::open(dir.path()).unwrap();
        fs::write(&current, b"MANIFEST-18446744073709551615\n").unwrap();
        assert!(manifest.max_closed_wal(dir.path()).is_err());

        fs::write(current, &original).unwrap();
        let manifest = wal_manifest::Manifest::open(dir.path()).unwrap();
        let file = dir.path().join(original.trim_end());
        let length = fs::metadata(&file).unwrap().len();
        fs::OpenOptions::new().write(true).open(file).unwrap().set_len(length + 1).unwrap();
        assert!(manifest.max_closed_wal(dir.path()).is_err());
    }

    #[test]
    fn damaged_manifest_checksum_fails_before_writable_recovery() {
        let root = TestRoot::new("manifest-checksum");
        let dir = directory(&root, "group");
        let owner = identity(b"group");
        drop(GroupDb::create_new(&dir, &owner, limits()).unwrap());
        let current = fs::read_to_string(dir.path().join("CURRENT")).unwrap();
        let manifest = dir.path().join(current.trim_end());
        let mut bytes = fs::read(&manifest).unwrap();
        let before = wal_sizes(dir.path()).unwrap();
        bytes[0] ^= 0x80;
        fs::write(&manifest, &bytes).unwrap();
        let Err(error) = GroupDb::open_existing(&dir, &owner, limits()) else {
            panic!("accepted a corrupted MANIFEST checksum")
        };
        assert!(error.to_string().contains("checksum mismatch"), "{error}");
        assert_eq!(fs::read(&manifest).unwrap(), bytes);
        assert_eq!(wal_sizes(dir.path()).unwrap(), before);
    }

    #[test]
    fn failed_wal_prefix_rollback_restores_only_grown_numeric_wals() {
        use std::io::Write as _;
        let root = TestRoot::new("wal-rollback");
        let committed = b"exact-committed-wal-prefix";
        let wal = root.0.join("000003.log");
        fs::write(&wal, committed).unwrap();
        fs::write(root.0.join("LOG"), b"diagnostic-log").unwrap();
        fs::write(root.0.join("MANIFEST-000001"), b"manifest").unwrap();
        let before = wal_sizes(&root.0).unwrap();
        assert_eq!(before.get(&wal).copied(), Some(committed.len() as u64));

        // Model a short/partial WAL write plus a rotation file created during
        // the failed call. Diagnostics must never be truncated.
        let mut file = fs::OpenOptions::new().append(true).open(&wal).unwrap();
        file.write_all(b"torn-unacknowledged-tail").unwrap();
        file.sync_all().unwrap();
        let rotated = root.0.join("000004.log");
        fs::write(&rotated, b"torn-new-wal").unwrap();
        let mut log = fs::OpenOptions::new().append(true).open(root.0.join("LOG")).unwrap();
        log.write_all(b"-grown").unwrap();
        log.sync_all().unwrap();

        rollback_partial_wal(&root.0, &before).unwrap();
        assert_eq!(fs::read(&wal).unwrap(), committed);
        assert_eq!(fs::read(&rotated).unwrap(), b"");
        assert_eq!(fs::read(root.0.join("LOG")).unwrap(), b"diagnostic-log-grown");
        assert_eq!(fs::read(root.0.join("MANIFEST-000001")).unwrap(), b"manifest");
        // A disappeared old WAL is not an error.
        fs::remove_file(&wal).unwrap();
        rollback_partial_wal(&root.0, &before).unwrap();
    }

    #[test]
    fn independent_group_open_reopen_identity_and_no_fallback() {
        let root = TestRoot::new("identity");
        let a = directory(&root, "group-a");
        let b = directory(&root, "group-b");
        let absent = directory(&root, "absent");
        assert!(GroupDb::open_existing(&absent, &identity(b"a"), limits()).is_err());
        assert!(!absent.path().exists());

        let first = GroupDb::create_new(&a, &identity(b"a"), limits()).unwrap();
        let second = GroupDb::create_new(&b, &identity(b"b"), limits()).unwrap();
        assert!(GroupDb::create_new(&a, &identity(b"a"), limits()).is_err());
        assert!(GroupDb::open_existing(&a, &identity(b"a"), limits()).is_err());
        for (db, value) in [(&first, b"alpha"), (&second, b"bravo")] {
            let mut batch = AtomicBatch::new(limits());
            batch.compare(Family::State, b"same-key", None).unwrap();
            batch.put(Family::State, b"same-key", value).unwrap();
            batch.put(Family::Auxiliary, b"receipt", value).unwrap();
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        }
        drop(first);
        drop(second);
        assert!(matches!(GroupDb::open_existing(&a, &identity(b"b"), limits()), Err(GroupError::IdentityMismatch)));
        let wrong_format = StorageIdentity::new(b"a", b"other-format", 128).unwrap();
        assert!(matches!(GroupDb::open_existing(&a, &wrong_format, limits()), Err(GroupError::FormatMismatch)));
        let first = GroupDb::open_existing(&a, &identity(b"a"), limits()).unwrap();
        let second = GroupDb::open_existing(&b, &identity(b"b"), limits()).unwrap();
        assert_eq!(first.read(Family::State, b"same-key").unwrap().unwrap(), b"alpha");
        assert_eq!(second.read(Family::State, b"same-key").unwrap().unwrap(), b"bravo");
        assert_eq!(first.read(Family::Auxiliary, b"receipt").unwrap().unwrap(), b"alpha");
        assert_eq!(second.read(Family::Auxiliary, b"receipt").unwrap().unwrap(), b"bravo");
    }

    #[test]
    fn sync_atomic_cas_snapshot_and_failed_prefix() {
        let root = TestRoot::new("batch");
        let directory = directory(&root, "group");
        let db = GroupDb::create_new(&directory, &identity(b"group"), limits()).unwrap();

        let mut initial = AtomicBatch::new(limits());
        initial.put(Family::HardState, b"vote", b"vote1").unwrap();
        initial.put(Family::RaftLog, b"log", b"entry1").unwrap();
        initial.put(Family::State, b"state", b"old").unwrap();
        initial.put(Family::Auxiliary, b"receipt", b"old").unwrap();
        initial.put(Family::Auxiliary, b"applied", b"1").unwrap();
        assert_eq!(db.commit(initial).unwrap(), CommitOutcome::Applied);
        let snapshot = db.read_view().unwrap();

        let mut wrong = AtomicBatch::new(limits());
        wrong.compare(Family::Auxiliary, b"applied", Some(b"0")).unwrap();
        wrong.put(Family::State, b"state", b"invalid").unwrap();
        wrong.put(Family::Auxiliary, b"receipt", b"invalid").unwrap();
        assert_eq!(db.commit(wrong).unwrap(), CommitOutcome::CompareFailed);
        assert_eq!(db.read(Family::State, b"state").unwrap().unwrap(), b"old");
        assert_eq!(db.read(Family::Auxiliary, b"receipt").unwrap().unwrap(), b"old");

        let mut broken = AtomicBatch::new(limits());
        broken.put(Family::State, b"state", b"invalidated").unwrap();
        assert!(broken.put(Family::HardState, IDENTITY_KEY, b"bad").is_err());
        assert!(matches!(db.commit(broken), Err(GroupError::Batch(BatchError::Invalidated))));
        assert_eq!(db.read(Family::State, b"state").unwrap().unwrap(), b"old");

        let barrier = Arc::new(Barrier::new(3));
        let mut handles = Vec::new();
        for candidate in [b"new-a", b"new-b"] {
            let copy = db.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let mut next = AtomicBatch::new(limits());
                next.compare(Family::Auxiliary, b"applied", Some(b"1")).unwrap();
                next.put(Family::State, b"state", candidate).unwrap();
                next.put(Family::Auxiliary, b"receipt", candidate).unwrap();
                next.put(Family::Auxiliary, b"applied", b"2").unwrap();
                barrier.wait();
                copy.commit(next).unwrap()
            }));
        }
        barrier.wait();
        let applied = handles.into_iter().map(|h| h.join().unwrap()).filter(|v| *v == CommitOutcome::Applied).count();
        assert_eq!(applied, 1);
        assert_eq!(snapshot.read(Family::State, b"state").unwrap().unwrap(), b"old");
        assert_eq!(snapshot.read(Family::Auxiliary, b"receipt").unwrap().unwrap(), b"old");
        assert_eq!(snapshot.read(Family::Auxiliary, b"applied").unwrap().unwrap(), b"1");
        drop(snapshot);

        let result = db.read(Family::State, b"state").unwrap().unwrap();
        assert!(result == b"new-a" || result == b"new-b");
        assert_eq!(db.read(Family::Auxiliary, b"receipt").unwrap().unwrap(), result);
        assert_eq!(db.read(Family::Auxiliary, b"applied").unwrap().unwrap(), b"2");
        drop(db);
        let reopened = GroupDb::open_existing(&directory, &identity(b"group"), limits()).unwrap();
        assert_eq!(reopened.read(Family::State, b"state").unwrap().unwrap(), result);
        assert_eq!(reopened.read(Family::Auxiliary, b"receipt").unwrap().unwrap(), result);
        assert_eq!(reopened.read(Family::Auxiliary, b"applied").unwrap().unwrap(), b"2");
    }

    #[test]
    fn actual_pre_wal_admission_rechecks_after_lock_and_cas_without_mutation(){
        use std::{sync::mpsc,time::{Duration,Instant}};
        let root=TestRoot::new("pre-wal-admission");
        let d=directory(&root,"a");
        let db=GroupDb::create_new(&d,&identity(b"group-a"),limits()).unwrap();
        let mut initial=AtomicBatch::new(limits());
        initial.put(Family::State,b"selector",b"old").unwrap();
        db.commit(initial).unwrap();
        // Compare-false must be known exactly, and must not call admission.
        let mut wrong=AtomicBatch::new(limits());
        wrong.compare(Family::State,b"selector",Some(b"wrong")).unwrap();
        wrong.put(Family::State,b"selector",b"bad").unwrap();
        assert_eq!(db.commit_checked(wrong,||panic!("compare-false called admission")).unwrap(),CommitOutcome::CompareFailed);

        // Hold the actual native writer lock while a real waiting caller's
        // monotonic deadline expires. No callback may run before lock/CAS.
        let writer=db.0.writer.lock().unwrap();
        let (started,seen)=mpsc::channel();
        let called=Arc::new(AtomicUsize::new(0));let worker_calls=called.clone();
        let copy=db.clone();
        let deadline=Instant::now()+Duration::from_millis(40);
        let worker=std::thread::spawn(move||{
            let mut next=AtomicBatch::new(limits());
            next.compare(Family::State,b"selector",Some(b"old")).unwrap();
            next.put(Family::State,b"selector",b"new").unwrap();
            next.put(Family::Auxiliary,b"receipt",b"new").unwrap();
            started.send(()).unwrap();
            copy.commit_checked(next,||{
                worker_calls.fetch_add(1,Ordering::AcqRel);
                if Instant::now()>=deadline{Err(GroupError::CommitAdmissionRejected)}else{Ok(())}
            })
        });
        seen.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(called.load(Ordering::Acquire),0);
        while Instant::now()<deadline{std::thread::sleep(Duration::from_millis(1))}
        drop(writer);
        assert!(matches!(worker.join().unwrap(),Err(GroupError::CommitAdmissionRejected)));
        assert_eq!(called.load(Ordering::Acquire),1);
        assert_eq!(db.read(Family::State,b"selector").unwrap().unwrap(),b"old");
        assert!(db.read(Family::Auxiliary,b"receipt").unwrap().is_none());
        db.check_healthy().unwrap();
        drop(db);
        let reopened=GroupDb::open_existing(&d,&identity(b"group-a"),limits()).unwrap();
        assert_eq!(reopened.read(Family::State,b"selector").unwrap().unwrap(),b"old");
        assert!(reopened.read(Family::Auxiliary,b"receipt").unwrap().is_none());
        let mut next=AtomicBatch::new(limits());
        next.compare(Family::State,b"selector",Some(b"old")).unwrap();
        next.put(Family::State,b"selector",b"new").unwrap();
        next.put(Family::Auxiliary,b"receipt",b"new").unwrap();
        assert_eq!(reopened.commit_checked(next,||Ok(())).unwrap(),CommitOutcome::Applied);
        assert_eq!(reopened.read(Family::Auxiliary,b"receipt").unwrap().unwrap(),b"new");
    }

    #[test]
    fn failed_wal_preparation_precedes_final_admission_and_preserves_committed_prefix() {
        let root = TestRoot::new("wal-admission-order");
        let group = directory(&root, "group");
        let owner = identity(b"group");
        let mut db = GroupDb::create_new(&group, &owner, limits()).unwrap();
        let mut initial = AtomicBatch::new(limits());
        initial.put(Family::HardState, b"selector", b"old").unwrap();
        initial.put(Family::RaftLog, b"entry", b"committed").unwrap();
        db.commit(initial).unwrap();

        let select = || {
            let mut batch = AtomicBatch::new(limits());
            batch.compare(Family::HardState, b"selector", Some(b"old")).unwrap();
            batch.put(Family::HardState, b"selector", b"new").unwrap();
            batch.delete_log_range(b"entry", b"next").unwrap();
            batch
        };
        // Fail only the directory scan without moving RocksDB's open files.
        Arc::get_mut(&mut db.0).unwrap().directory = directory(&root, "missing");
        let result = db.commit_checked(select(), || panic!("admitted before WAL preparation"));
        assert!(matches!(result, Err(GroupError::DirectoryIo(e)) if e.kind() == io::ErrorKind::NotFound));
        assert!(matches!(db.check_healthy(), Err(GroupError::Poisoned)));
        drop(db);

        let reopened = GroupDb::open_existing(&group, &owner, limits()).unwrap();
        assert!(matches!(
            reopened.commit_checked(select(), || Err(GroupError::CommitAdmissionRejected)),
            Err(GroupError::CommitAdmissionRejected)
        ));
        assert_eq!(reopened.read(Family::HardState, b"selector").unwrap().unwrap(), b"old");
        assert_eq!(reopened.read(Family::RaftLog, b"entry").unwrap().unwrap(), b"committed");
        assert_eq!(reopened.commit_checked(select(), || Ok(())).unwrap(), CommitOutcome::Applied);
        assert_eq!(reopened.read(Family::HardState, b"selector").unwrap().unwrap(), b"new");
        assert!(reopened.read(Family::RaftLog, b"entry").unwrap().is_none());
    }

    #[test]
    fn same_group_snapshot_directory_reopens_and_never_repairs_missing() {
        let root=TestRoot::new("snapshot-placement");
        let d=directory(&root,"a");let identity=identity(b"group-a");
        let db=GroupDb::create_new(&d,&identity,limits()).unwrap();
        let snapshots=db.snapshot_directory().unwrap();
        assert_eq!(snapshots,d.path().join("meta-snapshots"));
        let artifact=snapshots.join("fixture-canonical-artifact");
        fs::write(&artifact,b"immutable snapshot fixture").unwrap();
        drop(db);
        let db=GroupDb::open_existing(&d,&identity,limits()).unwrap();
        assert_eq!(db.snapshot_directory().unwrap(),snapshots);
        assert_eq!(fs::read(&artifact).unwrap(),b"immutable snapshot fixture");
        drop(db);
        // Deliberately remove only our own empty test child; ordinary open
        // must not recreate it or retrieve from an alternative root.
        fs::remove_file(&artifact).unwrap();
        fs::remove_dir(&snapshots).unwrap();
        assert!(GroupDb::open_existing(&d,&identity,limits()).is_err());
        assert!(!snapshots.exists());
    }

    #[test]
    fn read_view_quiescence_waits_until_actual_snapshot_drop() {
        let root=TestRoot::new("snapshot-quiescence");
        let d=directory(&root,"a");
        let db=GroupDb::create_new(&d,&identity(b"group-a"),limits()).unwrap();
        let clone=db.clone();
        assert!(db.read_views_drained().unwrap());
        let old=db.read_view().unwrap();
        assert!(!clone.read_views_drained().unwrap());
        let later=clone.read_view().unwrap();
        let mut batch=AtomicBatch::new(limits());
        batch.put(Family::State,b"selected",b"new").unwrap();
        db.commit(batch).unwrap();
        assert_eq!(old.read(Family::State,b"selected").unwrap(),None);
        drop(old);
        assert!(!db.read_views_drained().unwrap());
        drop(later);
        assert!(db.read_views_drained().unwrap());
        let current=clone.read_view().unwrap();
        assert_eq!(current.read(Family::State,b"selected").unwrap(),Some(b"new".to_vec()));
        assert!(!db.read_views_drained().unwrap());
        drop(current);
        assert!(db.read_views_drained().unwrap());
    }

    #[test]
    fn typed_placement_binding_rechecks_actual_reserved_identity() {
        let root=TestRoot::new("typed-placement-binding");
        let d=directory(&root,"a");
        let expected=identity(b"group-a");
        let db=GroupDb::create_new(&d,&expected,limits()).unwrap();
        assert!(db.require_identity(&expected).is_ok());
        assert!(matches!(db.require_identity(&identity(b"group-b")),Err(GroupError::IdentityMismatch)));
        assert!(db.check_healthy().is_ok());
        // In the deliberately isolated physical fixture only, bypass the
        // reserved-key AtomicBatch guard to model corrupt persisted identity.
        let hard=family(&db.0.db,Family::HardState).unwrap();
        db.0.db.put_cf(hard,IDENTITY_KEY,b"corrupt").unwrap();
        assert!(matches!(db.require_identity(&expected),Err(GroupError::IdentityMismatch)));
        assert!(matches!(db.check_healthy(),Err(GroupError::Poisoned)));
    }

    #[test]
    fn one_log_owner_and_shared_quarantine() {
        let root = TestRoot::new("exclusive-log-owner");
        let d = directory(&root, "a");
        let db = GroupDb::create_new(&d, &identity(b"group-a"), limits()).unwrap();
        db.claim_log_owner().unwrap();
        let reader = db.clone();
        assert!(matches!(reader.claim_log_owner(), Err(GroupError::LogOwnerClaimed)));
        assert!(reader.check_healthy().is_ok());
        reader.claim_state_owner().unwrap();
        let artifact=crate::ArtifactStore::open(&db,4,128).unwrap();
        assert!(crate::ArtifactStore::open(&reader,4,128).is_err());
        drop(artifact);
        assert!(crate::ArtifactStore::open(&db,4,128).is_err());
        assert!(matches!(db.claim_state_owner(), Err(GroupError::StateOwnerClaimed)));
        db.quarantine();
        assert!(matches!(reader.check_healthy(), Err(GroupError::Poisoned)));
        assert!(matches!(reader.read(Family::State, b"x"), Err(GroupError::Poisoned)));
    }

    #[test]
    fn poisoned_writer_cannot_return_a_read_or_acknowledgment() {
        let root = TestRoot::new("poison");
        let directory = directory(&root, "group");
        let db = GroupDb::create_new(&directory, &identity(b"group"), limits()).unwrap();
        let view = db.read_view().unwrap();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = db.0.writer.lock().unwrap();
            panic!("synthetic writer failure");
        }));
        assert!(panicked.is_err());
        assert!(matches!(db.read(Family::State, b"state"), Err(GroupError::Poisoned)));
        assert!(matches!(view.read(Family::State, b"state"), Err(GroupError::Poisoned)));
        let mut write = AtomicBatch::new(limits());
        write.put(Family::State, b"state", b"never").unwrap();
        assert!(matches!(db.commit(write), Err(GroupError::Poisoned)));
    }

    #[cfg(unix)]
    #[test]
    fn corrupt_or_missing_initial_wal_rejects_reopen_after_process_crash() {
        use std::io::{Read, Seek, SeekFrom, Write};
        use std::process::{Child, Command};
        use std::time::{Duration, Instant};

        const CHILD_ROOT: &str = "PANGROVA_S08_WAL_FIXTURE_ROOT";
        const CHILD_GROUP: &str = "PANGROVA_S08_WAL_FIXTURE_GROUP";
        // The exact same real test executable performs a synchronous write,
        // records a private fixture marker and is killed without DB::drop.
        if let Some(root) = std::env::var_os(CHILD_ROOT) {
            let root = PathBuf::from(root);
            let mode = std::env::var(CHILD_GROUP).unwrap();
            assert!(matches!(mode.as_str(), "intact" | "corrupt" | "missing" | "after-sst" | "rotated"));
            let dir = GroupDirectory::new(&root, std::ffi::OsStr::new(&mode)).unwrap();
            let owner = identity(mode.as_bytes());
            let mut db = GroupDb::create_new(&dir, &owner, limits()).unwrap();
            if matches!(mode.as_str(), "after-sst" | "rotated") {
                let mut old = AtomicBatch::new(limits());
                old.put(Family::State, b"data", b"old").unwrap();
                old.put(Family::Auxiliary, b"receipt", b"old").unwrap();
                assert_eq!(db.commit(old).unwrap(), CommitOutcome::Applied);
                drop(db);
                // Normal writable recovery flushes the previous WAL into SSTs.
                db = GroupDb::open_existing(&dir, &owner, limits()).unwrap();
                assert!(fs::read_dir(dir.path()).unwrap().any(|entry|
                    entry.unwrap().path().extension().is_some_and(|ext| ext == "sst")));
                assert_eq!(db.read(Family::State, b"data").unwrap().unwrap(), b"old");
                if mode == "rotated" {
                    // Force real rotation without a large workload. The unflushed
                    // receipt keeps the old WAL live while State flushes to SST.
                    let mut prior = AtomicBatch::new(limits());
                    prior.put(Family::State, b"data", b"before-rotation").unwrap();
                    prior.put(Family::Auxiliary, b"receipt", b"before-rotation").unwrap();
                    assert_eq!(db.commit(prior).unwrap(), CommitOutcome::Applied);
                    db.0.db.flush_cf(family(&db.0.db, Family::State).unwrap()).unwrap();
                }
            }
            let mut batch = AtomicBatch::new(limits());
            batch.put(Family::State, b"data", b"acknowledged").unwrap();
            batch.put(Family::Auxiliary, b"receipt", b"acknowledged").unwrap();
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
            let marker = root.join(format!("{mode}-ready"));
            let mut file = fs::OpenOptions::new().create_new(true).write(true).open(marker).unwrap();
            file.write_all(b"real-sync-write-complete").unwrap();
            file.sync_all().unwrap();
            loop { std::thread::park(); }
        }

        struct ChildGuard(Option<Child>);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                if let Some(child) = &mut self.0 {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
        }
        let root = TestRoot::new("wal");
        for mode in ["intact", "corrupt", "missing", "after-sst", "rotated"] {
            let marker = root.0.join(format!("{mode}-ready"));
            let child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "group::tests::corrupt_or_missing_initial_wal_rejects_reopen_after_process_crash", "--nocapture", "--test-threads=1"])
                .env(CHILD_ROOT, &root.0).env(CHILD_GROUP, mode)
                .spawn().unwrap();
            let mut child = ChildGuard(Some(child));
            let deadline = Instant::now() + Duration::from_secs(15);
            loop {
                if marker.is_file() && fs::read(&marker).unwrap() == b"real-sync-write-complete" { break; }
                assert!(child.0.as_mut().unwrap().try_wait().unwrap().is_none(), "fixture child exited before durable write");
                assert!(Instant::now() < deadline, "fixture child did not finish durable write");
                std::thread::sleep(Duration::from_millis(10));
            }
            let child_process = child.0.as_mut().unwrap();
            child_process.kill().unwrap();
            let status = child_process.wait().unwrap();
            child.0 = None;
            assert!(!status.success());

            let dir = directory(&root, mode);
            let mut wals: Vec<_> = fs::read_dir(dir.path()).unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "log")
                    && path.file_stem().and_then(|stem| stem.to_str())
                        .is_some_and(|stem| !stem.is_empty() && stem.bytes().all(|ch| ch.is_ascii_digit())))
                .collect();
            wals.sort_unstable_by_key(|path| path.file_stem().unwrap().to_str().unwrap().parse::<u64>().unwrap());
            assert!(!wals.is_empty(), "fixture did not produce real WAL files");
            if matches!(mode, "after-sst" | "rotated") {
                assert_eq!(wals.len(), if mode == "rotated" { 2 } else { 1 });
                let latest = wals.last().unwrap();
                let held = root.0.join("held-wal");
                fs::rename(latest, &held).unwrap();
                let before = wal_sizes(dir.path()).unwrap();
                let owner = identity(mode.as_bytes());
                assert!(matches!(GroupDb::open_existing(&dir, &owner, limits()), Err(GroupError::MissingWal)));
                assert_eq!(wal_sizes(dir.path()).unwrap(), before, "failed open changed a WAL");
                // Restore the exact bytes to the isolated crash fixture. Both
                // recovery and a subsequent restart with no writes must work.
                fs::rename(held, latest).unwrap();
                for _ in 0..2 {
                    let reopened = GroupDb::open_existing(&dir, &owner, limits()).unwrap();
                    assert_eq!(reopened.read(Family::State, b"data").unwrap().unwrap(), b"acknowledged");
                    assert_eq!(reopened.read(Family::Auxiliary, b"receipt").unwrap().unwrap(), b"acknowledged");
                }
                continue;
            } else if mode == "intact" {
                // A genuine no-corruption process crash must recover the
                // acknowledged values; otherwise negatives would be ambiguous.
                let reopened = GroupDb::open_existing(&dir, &identity(mode.as_bytes()), limits()).unwrap();
                assert_eq!(reopened.read(Family::State, b"data").unwrap().unwrap(), b"acknowledged");
                assert_eq!(reopened.read(Family::Auxiliary, b"receipt").unwrap().unwrap(), b"acknowledged");
                continue;
            } else if mode == "corrupt" {
                let last = wals.last().unwrap();
                let mut file = fs::OpenOptions::new().read(true).write(true).open(last).unwrap();
                assert!(file.metadata().unwrap().len() > 16);
                file.seek(SeekFrom::Start(8)).unwrap();
                let mut byte = [0_u8; 1];
                file.read_exact(&mut byte).unwrap();
                byte[0] ^= 0xff;
                file.seek(SeekFrom::Start(8)).unwrap();
                file.write_all(&byte).unwrap();
                file.sync_all().unwrap();
            } else {
                // This fixture has no initial identity checkpoint/SST. Removing
                // the initial WAL must not produce a newly usable empty group.
                for wal in wals { fs::remove_file(wal).unwrap(); }
            }
            assert!(GroupDb::open_existing(&dir, &identity(mode.as_bytes()), limits()).is_err());
            assert!(dir.path().exists(), "recovery must not delete/recreate uncertain group");
        }
    }

    #[test]
    fn state_auxiliary_scans_share_exact_snapshot_and_bounds() {
        let root = TestRoot::new("state-auxiliary-scan");
        let d = directory(&root, "a");
        let db = GroupDb::create_new(&d, &identity(b"group-a"), limits()).unwrap();
        let mut b = AtomicBatch::new(limits());
        for k in [b"p1", b"p2", b"q0"] {
            b.put(Family::State, k, b"old").unwrap();
            b.put(Family::Auxiliary, k, b"index").unwrap();
        }
        b.put(Family::RaftLog, b"p1", b"log").unwrap();
        db.commit(b).unwrap();
        let view = db.read_view().unwrap();
        let mut state = view.state_cursor(StateFamily::State, ScanStart::Inclusive(b"p"), Some(b"q")).unwrap();
        let mut aux = view.state_cursor(StateFamily::Auxiliary, ScanStart::Inclusive(b"p"), Some(b"q")).unwrap();
        assert!(matches!(state.next_page(1, 4), Err(GroupError::Batch(BatchError::Bounds))));
        let p = state.next_page(1, 5).unwrap();
        assert_eq!(p.records, vec![ScanRecord { key: b"p1".to_vec(), value: b"old".to_vec() }]);
        assert!(p.has_more);
        let mut b = AtomicBatch::new(limits());
        b.delete(Family::State, b"p2").unwrap();
        b.put(Family::Auxiliary, b"p2", b"new").unwrap();
        b.put(Family::State, b"p3", b"fresh").unwrap();
        db.commit(b).unwrap();
        let p = state.next_page(1, 5).unwrap();
        assert_eq!(p.records, vec![ScanRecord { key: b"p2".to_vec(), value: b"old".to_vec() }]);
        assert!(!p.has_more);
        let p = aux.next_page(2, 14).unwrap();
        assert_eq!(p.records.iter().map(|r|r.value.as_slice()).collect::<Vec<_>>(), vec![b"index", b"index"]);
        assert!(!p.has_more);
        let mut equal = view.state_cursor(StateFamily::State, ScanStart::Inclusive(b"q"), Some(b"q")).unwrap();
        assert!(equal.next_page(1, 5).unwrap().records.is_empty());
        assert!(matches!(view.state_cursor(StateFamily::State, ScanStart::Inclusive(b"q"), Some(b"p")), Err(GroupError::Batch(BatchError::InvalidScanRange))));
        let current = db.read_view().unwrap();
        let mut s = current.state_cursor(StateFamily::State, ScanStart::Exclusive(b"p1"), Some(b"q")).unwrap();
        assert_eq!(s.next_page(2, 20).unwrap().records, vec![ScanRecord { key: b"p3".to_vec(), value: b"fresh".to_vec() }]);
        let mut a = current.state_cursor(StateFamily::Auxiliary, ScanStart::Exclusive(b"p1"), Some(b"q")).unwrap();
        assert_eq!(a.next_page(2, 20).unwrap().records, vec![ScanRecord { key: b"p2".to_vec(), value: b"new".to_vec() }]);
        let mut l = current.log_cursor(ScanStart::Beginning, None).unwrap();
        assert_eq!(l.next_page(2, 20).unwrap().records, vec![ScanRecord { key: b"p1".to_vec(), value: b"log".to_vec() }]);
    }

    #[test]
    fn ordered_log_pages_exact_snapshot_and_atomic_half_open_tombstone() {
        let root = TestRoot::new("log-pages");
        let directory = directory(&root, "group");
        let db = GroupDb::create_new(&directory, &identity(b"group"), limits()).unwrap();
        let mut batch = AtomicBatch::new(limits());
        for key in [b"a", b"b", b"c", b"d"] {
            batch.put(Family::RaftLog, key, b"xx").unwrap();
        }
        batch.put(Family::HardState, b"purged", b"none").unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        let before = db.read_view().unwrap();
        let mut cursor = before.log_cursor(ScanStart::Beginning, Some(b"d")).unwrap();
        let first = cursor.next_page(2, 6).unwrap();
        assert!(first.has_more);
        assert_eq!(first.records.iter().map(|r| r.key.as_slice()).collect::<Vec<_>>(), vec![b"a".as_slice(), b"b".as_slice()]);
        let mut empty = before.log_cursor(ScanStart::Beginning, Some(b"a")).unwrap();
        assert!(empty.next_page(2, 6).unwrap().records.is_empty());
        assert!(matches!(before.log_cursor(ScanStart::Inclusive(b"d"), Some(b"a")), Err(GroupError::Batch(BatchError::InvalidScanRange))));
        assert!(matches!(before.log_cursor(ScanStart::Exclusive(b"d"), Some(b"a")), Err(GroupError::Batch(BatchError::InvalidScanRange))));
        let mut equal = before.log_cursor(ScanStart::Inclusive(b"a"), Some(b"a")).unwrap();
        assert!(equal.next_page(2, 6).unwrap().records.is_empty());
        let mut budget = before.log_cursor(ScanStart::Beginning, None).unwrap();
        assert!(matches!(budget.next_page(2, 2), Err(GroupError::Batch(BatchError::Bounds))));
        assert_eq!(budget.next_page(1, 3).unwrap().records[0].key, b"a");
        drop(budget);

        let mut reject = AtomicBatch::new(limits());
        reject.compare(Family::HardState, b"purged", Some(b"wrong")).unwrap();
        reject.delete_log_range(b"b", b"d").unwrap();
        reject.put(Family::HardState, b"purged", b"c").unwrap();
        assert_eq!(db.commit(reject).unwrap(), CommitOutcome::CompareFailed);
        assert_eq!(db.read(Family::RaftLog, b"b").unwrap().unwrap(), b"xx");
        let mut purge = AtomicBatch::new(limits());
        purge.compare(Family::HardState, b"purged", Some(b"none")).unwrap();
        purge.delete_log_range(b"b", b"d").unwrap();
        purge.put(Family::HardState, b"purged", b"c").unwrap();
        assert_eq!(db.commit(purge).unwrap(), CommitOutcome::Applied);
        let after = db.read_view().unwrap();
        let current = after.log_cursor(ScanStart::Beginning, None).unwrap().next_page(4, 12).unwrap();
        assert_eq!(current.records.iter().map(|r| r.key.as_slice()).collect::<Vec<_>>(), vec![b"a".as_slice(), b"d".as_slice()]);
        assert!(!current.has_more);
        assert_eq!(after.read(Family::HardState, b"purged").unwrap().unwrap(), b"c");
        // Continue the very same native snapshot iterator after the
        // concurrent tombstone; it must still return the original c.
        let next = cursor.next_page(2, 6).unwrap();
        assert!(!next.has_more);
        assert_eq!(next.records[0].key, b"c");
        assert!(cursor.next_page(2, 6).unwrap().records.is_empty());
        let old = before.log_cursor(ScanStart::Beginning, None).unwrap().next_page(4, 12).unwrap();
        assert_eq!(old.records.len(), 4);
        assert_eq!(before.read(Family::HardState, b"purged").unwrap().unwrap(), b"none");
    }
}
