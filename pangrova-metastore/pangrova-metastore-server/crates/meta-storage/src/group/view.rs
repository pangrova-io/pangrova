//! Physical point reads and ordered cursors tied to a group or its pinned snapshot.
use super::{family, BatchError, Family, GroupDb, GroupError};
use rocksdb::{DBRawIteratorWithThreadMode, Snapshot, DB};
use std::sync::atomic::Ordering;

impl GroupDb {
    pub fn read(&self, cf: Family, key: &[u8]) -> Result<Option<Vec<u8>>, GroupError> {
        self.read_record(cf, key, None)
    }

    fn read_record(
        &self,
        cf: Family,
        key: &[u8],
        snapshot: Option<&Snapshot<'_>>,
    ) -> Result<Option<Vec<u8>>, GroupError> {
        self.require_healthy()?;
        self.0.limits.validate_key(cf, key)?;
        let handle = family(&self.0.db, cf)?;
        let value = match snapshot {
            Some(view) => view.get_pinned_cf(handle, key),
            None => self.0.db.get_pinned_cf(handle, key),
        }
        .map_err(|err| self.mark_io(err))?;
        let result = value
            .map(|bytes| {
                self.0
                    .limits
                    .validate_value(bytes.as_ref())
                    .map_err(|err| self.mark_invalid_value(err))?;
                Ok::<_, GroupError>(bytes.to_vec())
            })
            .transpose()?;
        self.require_healthy()?;
        Ok(result)
    }

    /// Conservative quiescence of all physical ReadViews. Only the actual
    /// state owner may use this after durably switching the active selector
    /// under its mutation gate. A later ReadView sees the new selector.
    pub fn read_views_drained(&self) -> Result<bool, GroupError> {
        self.require_healthy()?;
        let drained = self.0.pinned_views.load(Ordering::Acquire) == 0;
        self.require_healthy()?;
        Ok(drained)
    }

    /// A pinned, internally consistent view. This is not a leader/read
    /// barrier; the original caller must qualify the applied and route fence.
    pub fn read_view(&self) -> Result<ReadView<'_>, GroupError> {
        self.require_healthy()?;
        // Count before acquiring the native snapshot. If a selector switch
        // races snapshot acquisition, the old generation cannot be collected
        // while the counted snapshot might still see it.
        let pin = ReadPin::acquire(self)?;
        let snapshot = self.0.db.snapshot();
        self.require_healthy()?;
        Ok(ReadView {
            owner: self,
            snapshot,
            _pin: pin,
        })
    }
}

/// Typed snapshot cursors can select only these two physical families.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StateFamily {
    State,
    Auxiliary,
}

impl From<StateFamily> for Family {
    fn from(value: StateFamily) -> Self {
        match value {
            StateFamily::State => Self::State,
            StateFamily::Auxiliary => Self::Auxiliary,
        }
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
    fn acquire(db: &'a GroupDb) -> Result<Self, GroupError> {
        db.0.pinned_views
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| GroupError::ReadViewCapacity)?;
        Ok(Self(db))
    }
}
impl Drop for ReadPin<'_> {
    fn drop(&mut self) {
        self.0 .0.pinned_views.fetch_sub(1, Ordering::AcqRel);
    }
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
        self.owner.read_record(cf, key, Some(&self.snapshot))
    }
}

impl OrderedCursor<'_, '_> {
    /// One bounded page; the native raw iterator stays at the first
    /// unreturned record when a budget is reached. Count and payload
    /// byte limits do not claim to be a complete process RSS measurement.
    pub fn next_page(
        &mut self,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<ScanPage, GroupError> {
        self.view.owner.require_healthy()?;
        let limits = self.view.owner.0.limits;
        limits.validate_page_limits(max_records, max_bytes)?;
        if self.finished {
            return Ok(ScanPage {
                records: Vec::new(),
                has_more: false,
            });
        }
        let mut records: Vec<ScanRecord> = Vec::new();
        let mut used = 0_usize;
        let mut has_more = false;
        while self.iterator.valid() {
            let (Some(key), Some(value)) = (self.iterator.key(), self.iterator.value()) else {
                self.view.owner.quarantine();
                return Err(GroupError::IteratorInvariant);
            };
            if self.end_exclusive.as_deref().is_some_and(|end| key >= end) {
                self.finished = true;
                break;
            }
            limits
                .validate_key(self.family, key)
                .map_err(|err| self.view.owner.mark_invalid_value(err))?;
            limits
                .validate_value(value)
                .map_err(|err| self.view.owner.mark_invalid_value(err))?;
            let previous = records
                .last()
                .map(|row| row.key.as_slice())
                .or(self.last_emitted.as_deref());
            if previous.is_some_and(|previous| previous >= key) {
                self.view.owner.quarantine();
                return Err(GroupError::IteratorInvariant);
            }
            let next_size = used
                .checked_add(key.len())
                .and_then(|n| n.checked_add(value.len()));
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
            records.push(ScanRecord {
                key,
                value: value.to_vec(),
            });
            // The branch above returned before consuming an entry whose
            // size cannot be represented or fits no remaining page budget.
            used = next_size.ok_or(BatchError::Bounds)?;
            self.iterator.next();
        }
        self.iterator
            .status()
            .map_err(|err| self.view.owner.mark_io(err))?;
        if has_more {
            // The page owns each key. Retain only its final key across calls.
            if let Some(last) = records.last() {
                self.last_emitted
                    .get_or_insert_with(Vec::new)
                    .clone_from(&last.key);
            }
        } else {
            self.finished = true;
            self.last_emitted = None;
        }
        self.view.owner.require_healthy()?;
        Ok(ScanPage { records, has_more })
    }
}
