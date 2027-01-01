use crate::identity::{FORMAT_KEY, IDENTITY_KEY};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Four logical authority families. RocksDB's mandatory default CF is
/// engine-only and intentionally absent from this typed physical API.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Family {
    HardState,
    RaftLog,
    State,
    Auxiliary,
}

impl Family {
    pub(crate) const NAMES: [&'static str; 4] = ["hard_state", "raft_log", "state", "auxiliary"];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::HardState => Self::NAMES[0],
            Self::RaftLog => Self::NAMES[1],
            Self::State => Self::NAMES[2],
            Self::Auxiliary => Self::NAMES[3],
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BatchLimits {
    max_entries: usize,
    max_key_bytes: usize,
    max_value_bytes: usize,
    max_total_bytes: usize,
}

/// Physical sizes supplied by the log codec. The storage layer validates
/// capacity without decoding Raft records or selecting the codec.
#[derive(Clone, Copy)]
pub struct LogRecordLayout<'a> {
    pub encoded_entry: usize,
    pub encoded_id: usize,
    pub encoded_vote: usize,
    /// Vote, committed, purged, first present and last present, in that order.
    pub marker_keys: [&'a [u8]; 5],
    pub log_key_bytes: usize,
    pub log_end_bytes: usize,
}

impl BatchLimits {
    /// Limits come from the frozen caller/admission contract, not an RPC.
    pub fn new(entries: usize, key: usize, value: usize, total: usize) -> Result<Self, BatchError> {
        if entries == 0 || key == 0 || value == 0 || total == 0 || key > total || value > total {
            return Err(BatchError::InvalidLimits);
        }
        Ok(Self {
            max_entries: entries,
            max_key_bytes: key,
            max_value_bytes: value,
            max_total_bytes: total,
        })
    }

    /// Check a typed state machine's precomputed worst-case physical
    /// compare/mutation count and byte bounds before it claims ownership.
    /// Does not reserve or mutate any data.
    pub fn covers(
        &self,
        entries: usize,
        key_bytes: usize,
        value_bytes: usize,
        total_bytes: usize,
    ) -> bool {
        entries > 0
            && key_bytes > 0
            && total_bytes > 0
            && entries <= self.max_entries
            && key_bytes <= self.max_key_bytes
            && value_bytes <= self.max_value_bytes
            && total_bytes <= self.max_total_bytes
    }

    /// Validate the complete worst-case actual log write (including canonical
    /// hard-state markers) and the full encoded record/read-page boundary.
    pub fn validate_log_store(
        &self,
        layout: LogRecordLayout<'_>,
        max_entries: usize,
        max_bytes: usize,
        page_entries: usize,
        page_bytes: usize,
    ) -> Result<(), BatchError> {
        let LogRecordLayout {
            encoded_entry,
            encoded_id,
            encoded_vote,
            marker_keys: keys,
            log_key_bytes,
            log_end_bytes,
        } = layout;
        if encoded_entry == 0
            || encoded_id == 0
            || encoded_vote == 0
            || log_key_bytes == 0
            || log_end_bytes <= log_key_bytes
            || log_end_bytes > self.max_key_bytes
            || encoded_entry.max(encoded_id).max(encoded_vote) > self.max_value_bytes
            || encoded_entry
                .checked_add(log_key_bytes)
                .is_none_or(|n| n > page_bytes)
            || max_entries
                .checked_add(2)
                .is_none_or(|n| n.max(4) > self.max_entries)
        {
            return Err(BatchError::InvalidLimits);
        }
        for key in keys {
            self.validate_key(Family::HardState, key)?;
        }
        let [vote, committed, purged, first, last] = keys.map(|k| k.len());
        let marker = |k: usize, n: usize| k.checked_add(n).ok_or(BatchError::InvalidLimits);
        let first = marker(first, encoded_id)?;
        let last = marker(last, encoded_id)?;
        let anchors = first.checked_add(last).ok_or(BatchError::InvalidLimits)?;
        let append = max_bytes
            .checked_add(anchors)
            .ok_or(BatchError::InvalidLimits)?;
        let range = log_key_bytes
            .checked_add(log_end_bytes)
            .ok_or(BatchError::InvalidLimits)?;
        let purge = range
            .checked_add(anchors)
            .and_then(|n| n.checked_add(marker(purged, encoded_id).ok()?))
            .ok_or(BatchError::InvalidLimits)?;
        let worst = append
            .max(purge)
            .max(marker(vote, encoded_vote)?)
            .max(marker(committed, encoded_id)?);
        if worst > self.max_total_bytes {
            return Err(BatchError::InvalidLimits);
        }
        self.validate_page_limits(page_entries, page_bytes)
    }

    pub(crate) fn validate_key(&self, family: Family, key: &[u8]) -> Result<(), BatchError> {
        if key.is_empty() || key.len() > self.max_key_bytes {
            return Err(BatchError::Bounds);
        }
        if family == Family::HardState && (key == IDENTITY_KEY || key == FORMAT_KEY) {
            return Err(BatchError::ReservedIdentity);
        }
        Ok(())
    }

    pub(crate) fn validate_page_limits(
        &self,
        records: usize,
        bytes: usize,
    ) -> Result<(), BatchError> {
        if records == 0 || bytes == 0 || records > self.max_entries || bytes > self.max_total_bytes
        {
            return Err(BatchError::Bounds);
        }
        Ok(())
    }

    pub(crate) fn validate_value(&self, value: &[u8]) -> Result<(), BatchError> {
        if value.len() > self.max_value_bytes {
            return Err(BatchError::Bounds);
        }
        Ok(())
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum BatchError {
    InvalidLimits,
    Bounds,
    DuplicateCompare,
    DuplicateMutation,
    ReservedIdentity,
    NoMutation,
    Invalidated,
    InvalidLogRange,
    InvalidScanRange,
    AmbiguousLogRange,
}

impl fmt::Display for BatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid durable batch: {self:?}")
    }
}
impl std::error::Error for BatchError {}

pub(crate) struct Comparison {
    pub family: Family,
    pub key: Vec<u8>,
    pub expected: Option<Vec<u8>>,
}

pub(crate) enum Mutation {
    Put(Family, Vec<u8>, Vec<u8>),
    Delete(Family, Vec<u8>),
    DeleteLogRange(Vec<u8>, Vec<u8>),
}

/// Internal physical compare+mutation batch, assembled solely by the
/// authorized typed log/state adapter. Never expose it as a generic KV RPC.
pub struct AtomicBatch {
    pub(crate) limits: BatchLimits,
    pub(crate) comparisons: Vec<Comparison>,
    pub(crate) mutations: Vec<Mutation>,
    comparisons_seen: BTreeMap<(Family, Vec<u8>), usize>,
    mutations_seen: BTreeSet<(Family, Vec<u8>)>,
    total_bytes: usize,
    invalidated: bool,
    log_range: bool,
}

impl AtomicBatch {
    /// Existing fixed physical admission configuration, not an allocator or
    /// mutable policy. Typed scopes use it before accepting bounded work.
    pub fn limits(&self) -> BatchLimits {
        self.limits
    }
    pub fn new(limits: BatchLimits) -> Self {
        Self {
            limits,
            comparisons: Vec::new(),
            mutations: Vec::new(),
            comparisons_seen: BTreeMap::new(),
            mutations_seen: BTreeSet::new(),
            total_bytes: 0,
            invalidated: false,
            log_range: false,
        }
    }

    fn next_size(&self, key: &[u8], value: Option<&[u8]>) -> Result<usize, BatchError> {
        if let Some(value) = value {
            self.limits.validate_value(value)?;
        }
        self.next_size_parts(key.len(), value.map_or(0, <[u8]>::len))
    }

    fn next_size_parts(&self, first: usize, second: usize) -> Result<usize, BatchError> {
        let count = self
            .comparisons
            .len()
            .checked_add(self.mutations.len())
            .ok_or(BatchError::Bounds)?;
        let size = self
            .total_bytes
            .checked_add(first)
            .and_then(|n| n.checked_add(second))
            .ok_or(BatchError::Bounds)?;
        if count >= self.limits.max_entries || size > self.limits.max_total_bytes {
            return Err(BatchError::Bounds);
        }
        Ok(size)
    }

    pub fn compare(
        &mut self,
        family: Family,
        key: &[u8],
        expected: Option<&[u8]>,
    ) -> Result<(), BatchError> {
        self.add_comparison(family, key, expected, false)
    }

    /// Independent domain selectors may depend on the exact same physical
    /// preimage. Keep one comparison and one charge. A disagreement about
    /// existence or contents invalidates the entire batch.
    pub fn compare_shared(
        &mut self,
        family: Family,
        key: &[u8],
        expected: Option<&[u8]>,
    ) -> Result<(), BatchError> {
        self.add_comparison(family, key, expected, true)
    }

    fn add_comparison(
        &mut self,
        family: Family,
        key: &[u8],
        expected: Option<&[u8]>,
        shared: bool,
    ) -> Result<(), BatchError> {
        if self.invalidated {
            return Err(BatchError::Invalidated);
        }
        let result = (|| {
            self.limits.validate_key(family, key)?;
            let identity = (family, key.to_vec());
            if let Some(&index) = self.comparisons_seen.get(&identity) {
                if shared && self.comparisons[index].expected.as_deref() == expected {
                    return Ok(());
                }
                return Err(BatchError::DuplicateCompare);
            }
            let size = self.next_size(key, expected)?;
            self.comparisons_seen
                .insert(identity, self.comparisons.len());
            self.comparisons.push(Comparison {
                family,
                key: key.to_vec(),
                expected: expected.map(<[u8]>::to_vec),
            });
            self.total_bytes = size;
            Ok(())
        })();
        if result.is_err() {
            self.invalidated = true;
        }
        result
    }

    pub fn put(&mut self, family: Family, key: &[u8], value: &[u8]) -> Result<(), BatchError> {
        self.mutate(family, key, Some(value))
    }

    pub fn delete(&mut self, family: Family, key: &[u8]) -> Result<(), BatchError> {
        self.mutate(family, key, None)
    }

    fn mutate(
        &mut self,
        family: Family,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<(), BatchError> {
        if self.invalidated {
            return Err(BatchError::Invalidated);
        }
        let result = (|| {
            self.limits.validate_key(family, key)?;
            if self.log_range && family != Family::HardState {
                return Err(BatchError::AmbiguousLogRange);
            }
            let size = self.next_size(key, value)?;
            if !self.mutations_seen.insert((family, key.to_vec())) {
                return Err(BatchError::DuplicateMutation);
            }
            self.mutations.push(match value {
                Some(value) => Mutation::Put(family, key.to_vec(), value.to_vec()),
                None => Mutation::Delete(family, key.to_vec()),
            });
            self.total_bytes = size;
            Ok(())
        })();
        if result.is_err() {
            self.invalidated = true;
        }
        result
    }

    /// Exact opaque half-open range in the physical log CF only. The
    /// typed log store supplies both encoded boundaries and
    /// verifies monotonic indexes/purge/truncate authority. Do not mix this
    /// tombstone with point-log or domain mutations; hard-state metadata
    /// can be co-committed in the same synchronous batch.
    pub fn delete_log_range(&mut self, start: &[u8], end: &[u8]) -> Result<(), BatchError> {
        if self.invalidated {
            return Err(BatchError::Invalidated);
        }
        let result = (|| {
            self.limits.validate_key(Family::RaftLog, start)?;
            self.limits.validate_key(Family::RaftLog, end)?;
            if start >= end {
                return Err(BatchError::InvalidLogRange);
            }
            if self.log_range
                || self
                    .mutations_seen
                    .iter()
                    .any(|(cf, _)| *cf != Family::HardState)
            {
                return Err(BatchError::AmbiguousLogRange);
            }
            let size = self.next_size_parts(start.len(), end.len())?;
            self.mutations
                .push(Mutation::DeleteLogRange(start.to_vec(), end.to_vec()));
            self.log_range = true;
            self.total_bytes = size;
            Ok(())
        })();
        if result.is_err() {
            self.invalidated = true;
        }
        result
    }

    pub(crate) fn validate_for_commit(&self, group_limits: BatchLimits) -> Result<(), BatchError> {
        if self.invalidated {
            return Err(BatchError::Invalidated);
        }
        if self.limits != group_limits {
            return Err(BatchError::InvalidLimits);
        }
        if self.mutations.is_empty() {
            return Err(BatchError::NoMutation);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_preimages_charge_once_and_disagreement_invalidates_every_mutation() {
        let limits = BatchLimits::new(3, 8, 8, 8).unwrap();
        for first in [None, Some(b"abc".as_slice())] {
            let mut batch = AtomicBatch::new(limits);
            batch.compare(Family::State, b"k", first).unwrap();
            batch.compare_shared(Family::Auxiliary, b"k", None).unwrap();
            batch.put(Family::State, b"k", b"v").unwrap();
            batch.compare_shared(Family::State, b"k", first).unwrap();
            assert_eq!(batch.comparisons.len(), 2);
            batch.validate_for_commit(limits).unwrap();
            assert_eq!(
                batch.compare_shared(Family::State, b"k", Some(b"d")),
                Err(BatchError::DuplicateCompare)
            );
            assert_eq!(
                batch.validate_for_commit(limits),
                Err(BatchError::Invalidated)
            );
        }
    }

    #[test]
    fn compare_and_mutation_budget_fail_closed_after_builder_error() {
        let limits = BatchLimits::new(2, 8, 8, 8).unwrap();
        let mut rejected = AtomicBatch::new(limits);
        rejected.compare(Family::State, b"k", Some(b"abc")).unwrap();
        assert_eq!(
            rejected.put(Family::State, b"k", b"12345"),
            Err(BatchError::Bounds)
        );
        assert_eq!(
            rejected.put(Family::State, b"k", b"123"),
            Err(BatchError::Invalidated)
        );
        assert_eq!(
            rejected.validate_for_commit(limits),
            Err(BatchError::Invalidated)
        );

        let mut valid = AtomicBatch::new(limits);
        valid.compare(Family::State, b"k", Some(b"abc")).unwrap();
        valid.put(Family::State, b"k", b"123").unwrap();
        valid.validate_for_commit(limits).unwrap();
        assert_eq!(
            valid.validate_for_commit(BatchLimits::new(3, 8, 8, 8).unwrap()),
            Err(BatchError::InvalidLimits)
        );
        assert_eq!(
            AtomicBatch::new(limits).validate_for_commit(limits),
            Err(BatchError::NoMutation)
        );
        assert_eq!(valid.delete(Family::State, b"k"), Err(BatchError::Bounds));
        assert_eq!(
            valid.validate_for_commit(limits),
            Err(BatchError::Invalidated)
        );
    }

    #[test]
    fn duplicate_reserved_and_empty_keys_invalidate_whole_batch() {
        let limits = BatchLimits::new(10, 64, 32, 128).unwrap();
        for key in [IDENTITY_KEY, FORMAT_KEY] {
            let mut batch = AtomicBatch::new(limits);
            batch.put(Family::State, b"valid-prefix", b"x").unwrap();
            assert_eq!(
                batch.put(Family::HardState, key, b"bad"),
                Err(BatchError::ReservedIdentity)
            );
            assert_eq!(
                batch.validate_for_commit(limits),
                Err(BatchError::Invalidated)
            );
        }
        let mut empty = AtomicBatch::new(limits);
        assert_eq!(
            empty.compare(Family::State, b"", None),
            Err(BatchError::Bounds)
        );
        assert_eq!(
            empty.validate_for_commit(limits),
            Err(BatchError::Invalidated)
        );

        let mut duplicate_compare = AtomicBatch::new(limits);
        duplicate_compare
            .compare(Family::HardState, b"vote", None)
            .unwrap();
        assert_eq!(
            duplicate_compare.compare(Family::HardState, b"vote", None),
            Err(BatchError::DuplicateCompare)
        );
        assert_eq!(
            duplicate_compare.validate_for_commit(limits),
            Err(BatchError::Invalidated)
        );

        let mut duplicate_mutation = AtomicBatch::new(limits);
        duplicate_mutation.put(Family::State, b"key", b"x").unwrap();
        assert_eq!(
            duplicate_mutation.delete(Family::State, b"key"),
            Err(BatchError::DuplicateMutation)
        );
        assert_eq!(
            duplicate_mutation.validate_for_commit(limits),
            Err(BatchError::Invalidated)
        );

        let mut valid = AtomicBatch::new(limits);
        valid.put(Family::State, b"key", b"x").unwrap();
        valid.delete(Family::Auxiliary, b"key").unwrap();
        assert_eq!(valid.mutations.len(), 2);
        assert_eq!(Family::HardState.name(), "hard_state");
        assert_eq!(Family::RaftLog.name(), "raft_log");
        assert_eq!(Family::State.name(), "state");
        assert_eq!(Family::Auxiliary.name(), "auxiliary");
    }

    #[test]
    fn state_adapter_worst_case_physical_coverage_is_exact() {
        let limits = BatchLimits::new(10, 16, 32, 256).unwrap();
        assert!(limits.covers(10, 16, 32, 256));
        assert!(limits.covers(1, 1, 0, 1));
        assert!(!limits.covers(11, 16, 32, 256));
        assert!(!limits.covers(10, 17, 32, 256));
        assert!(!limits.covers(10, 16, 33, 256));
        assert!(!limits.covers(10, 16, 32, 257));
        assert!(!limits.covers(0, 16, 32, 256));
    }

    #[test]
    fn actual_log_entry_bound_fits_native_page_and_anchor_capacity() {
        let keys = [b"vote".as_slice(), b"comm", b"purge", b"first", b"last"];
        let limits = BatchLimits::new(10, 9, 100, 1033).unwrap();
        let layout = LogRecordLayout {
            encoded_entry: 100,
            encoded_id: 12,
            encoded_vote: 10,
            marker_keys: keys,
            log_key_bytes: 8,
            log_end_bytes: 9,
        };
        let check = |limits: BatchLimits, entry, count, bytes, page| {
            limits.validate_log_store(
                LogRecordLayout {
                    encoded_entry: entry,
                    ..layout
                },
                count,
                bytes,
                1,
                page,
            )
        };
        assert!(check(limits, 100, 8, 1000, 108).is_ok());
        assert!(check(limits, 100, 9, 1000, 108).is_err());
        assert!(check(limits, 100, 8, 1000, 107).is_err());
        assert!(check(limits, 101, 8, 1000, 109).is_err());
        assert!(check(limits, 100, 8, 1001, 108).is_err());
        assert!(check(
            BatchLimits::new(10, 9, 100, 1032).unwrap(),
            100,
            8,
            1000,
            108
        )
        .is_err());
        assert!(check(
            BatchLimits::new(10, 8, 100, 1033).unwrap(),
            100,
            8,
            1000,
            108
        )
        .is_err());
        // Four mutations are required for purge (range and 3 ID markers),
        // even where a single-entry append would use only three.
        assert!(check(
            BatchLimits::new(3, 9, 100, 1033).unwrap(),
            100,
            1,
            1000,
            108
        )
        .is_err());
        let oversized_key = [
            b"vote".as_slice(),
            b"comm",
            b"purge",
            b"first012345",
            b"last",
        ];
        assert!(limits
            .validate_log_store(
                LogRecordLayout {
                    marker_keys: oversized_key,
                    ..layout
                },
                8,
                1000,
                1,
                108
            )
            .is_err());
        // A low append payload budget still needs room for the full purge
        // range and all three independently encoded full IDs.
        let tight = BatchLimits::new(4, 9, 40, 80).unwrap();
        assert!(tight
            .validate_log_store(
                LogRecordLayout {
                    encoded_entry: 20,
                    encoded_id: 20,
                    encoded_vote: 20,
                    ..layout
                },
                1,
                28,
                1,
                28
            )
            .is_err());
    }

    #[test]
    fn log_range_is_half_open_bounded_and_never_mixed_with_other_mutations() {
        let limits = BatchLimits::new(6, 8, 16, 24).unwrap();
        let mut valid = AtomicBatch::new(limits);
        valid.put(Family::HardState, b"purge", b"bound").unwrap();
        valid.delete_log_range(b"a", b"d").unwrap();
        valid.put(Family::HardState, b"anchor", b"ok").unwrap();
        valid.validate_for_commit(limits).unwrap();
        for cf in [Family::RaftLog, Family::State, Family::Auxiliary] {
            let mut earlier = AtomicBatch::new(limits);
            earlier.put(cf, b"a", b"v").unwrap();
            assert_eq!(
                earlier.delete_log_range(b"a", b"d"),
                Err(BatchError::AmbiguousLogRange)
            );
            assert_eq!(
                earlier.validate_for_commit(limits),
                Err(BatchError::Invalidated)
            );

            let mut later = AtomicBatch::new(limits);
            later.delete_log_range(b"a", b"d").unwrap();
            assert_eq!(
                later.put(cf, b"a", b"v"),
                Err(BatchError::AmbiguousLogRange)
            );
            assert_eq!(
                later.validate_for_commit(limits),
                Err(BatchError::Invalidated)
            );
        }
        let mut reversed = AtomicBatch::new(limits);
        assert_eq!(
            reversed.delete_log_range(b"d", b"a"),
            Err(BatchError::InvalidLogRange)
        );
        let mut equal = AtomicBatch::new(limits);
        assert_eq!(
            equal.delete_log_range(b"a", b"a"),
            Err(BatchError::InvalidLogRange)
        );
        let mut repeated = AtomicBatch::new(limits);
        repeated.delete_log_range(b"a", b"b").unwrap();
        assert_eq!(
            repeated.delete_log_range(b"c", b"d"),
            Err(BatchError::AmbiguousLogRange)
        );
        let mut oversized = AtomicBatch::new(limits);
        assert_eq!(
            oversized.delete_log_range(b"a", b"123456789"),
            Err(BatchError::Bounds)
        );
        assert_eq!(limits.validate_page_limits(0, 1), Err(BatchError::Bounds));
        assert_eq!(limits.validate_page_limits(1, 25), Err(BatchError::Bounds));
        assert_eq!(limits.validate_page_limits(6, 24), Ok(()));
    }
}
