//! Original execution anchor, global never-reused token, and durable read
//! window ownership. One co-located scope and the same existing AnchorState /
//! OwnerIndex and OperationReceipt. No caller-supplied absence or drain proof.
pub use super::coordinator_work::CoordinatorWork;
pub use super::maintenance::{
    ClosedScheduledQuality, LeadershipPurpose, LeadershipTerm, ScheduledQualityCursor,
};
use crate::{
    command::{
        framed, opaque, read_frame, AnchorReceipt, InstantValue, MetaScopeRoute,
        FEATURE_RENEW_OWNED,
    },
    coordinator::{self, CoordinatorFence},
    receipt::archive::retention::{ArchiveAdmissionEvidence, FEATURE_ARCHIVE},
    root::anchor::ROOT_RECOVERY_EXECUTION_ID,
    root::directory::{EXECUTION_OWNER_SCOPE, FEATURE_ROOT_DIRECTORY, ROOT_DIRECTORY_SCOPE},
    state::{self, AnchorState, OwnerIndex},
    storage::{decode, encode, CodecError, Cursor, Kind},
};
use meta_common::digest::sha256 as sha;
use serde::{Deserialize, Serialize};
const MAX_WINDOW_PAYLOAD: usize = 16 + 2 + 512 + 12;
const MAX_PROTECTION_PAYLOAD: usize = 2 + 512 + 8 + 8 + 1 + 12;
pub const EXECUTION_OWNER_FEATURE: u64 = FEATURE_RENEW_OWNED;
/// One maximum original op id + exact Coordinator identity/fence + deadline/capacity discriminator.
pub const MIN_EXECUTION_OWNER_RECEIPT_PAYLOAD: usize =
    2 + 128 + 32 + 12 + 2 + 512 + 2 + 256 + 16 + 1;

pub const fn max_window_key_bytes() -> usize {
    9 + 2 + 2 + EXECUTION_OWNER_SCOPE.len() + 2 + 512 + 2 + 16
}
pub fn max_window_value_bytes() -> Result<usize, CodecError> {
    crate::storage::max_encoded_envelope_bytes(MAX_WINDOW_PAYLOAD + 32)
}
fn bad() -> CodecError {
    CodecError::Inconsistent
}

pub fn require_scope(scope: &[u8]) -> Result<(), CodecError> {
    if scope != EXECUTION_OWNER_SCOPE {
        return Err(bad());
    }
    Ok(())
}
pub(crate) fn id(v: &str) -> Result<(), CodecError> {
    state::authoritative_anchor_key(1, v)?;
    if v == ROOT_RECOVERY_EXECUTION_ID {
        return Err(bad());
    }
    Ok(())
}
pub(super) fn read_id(c: &mut Cursor<'_>) -> Result<String, CodecError> {
    let s = String::from_utf8(read_frame(c, 512)?).map_err(|_| CodecError::Utf8)?;
    id(&s)?;
    Ok(s)
}
pub(super) fn key(g: u64, tag: u8, scope: &[u8], fields: &[&[u8]]) -> Result<Vec<u8>, CodecError> {
    let mut out = state::generation_prefix(g)?;
    out.extend([tag, 1]);
    framed(&mut out, scope)?;
    for field in fields {
        framed(&mut out, field)?;
    }
    Ok(out)
}
/// Original globally monotonic positive execution fencing token sequence.
/// Root fixed recovery anchor and general execution acquisition share exactly
/// this root-group record. No per-ID or per-scope independent sequence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExecutionTokenHighwater {
    pub last_issued: i64,
}
impl ExecutionTokenHighwater {
    pub const fn initial() -> Self {
        Self { last_issued: 0 }
    }
    pub fn issue(self) -> Result<(Self, i64), CodecError> {
        if self.last_issued < 0 {
            return Err(bad());
        }
        let next = self.last_issued.checked_add(1).ok_or(CodecError::Bounds)?;
        Ok((Self { last_issued: next }, next))
    }
    pub fn require_issued(self, token: i64) -> Result<(), CodecError> {
        if token <= 0 || token > self.last_issued {
            return Err(bad());
        }
        Ok(())
    }
    /// The full selected generation owns one bounded exact current token set.
    /// Caller charges the same scanner count/bytes before inserting; duplicate
    /// current tokens are never accepted even if every reverse index agrees.
    pub fn require_unique_current(
        self,
        token: i64,
        seen: &mut std::collections::BTreeSet<i64>,
    ) -> Result<(), CodecError> {
        self.require_issued(token)?;
        if !seen.insert(token) {
            return Err(bad());
        }
        Ok(())
    }

    pub fn encode(self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if self.last_issued < 0 {
            return Err(bad());
        }
        encode(
            Kind::ExecutionTokenHighwater,
            revision,
            EXECUTION_OWNER_FEATURE,
            &self.last_issued.to_be_bytes(),
            8,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = decode(
            Kind::ExecutionTokenHighwater,
            raw,
            EXECUTION_OWNER_FEATURE,
            8,
        )?;
        if features != EXECUTION_OWNER_FEATURE {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            last_issued: c.u64()? as i64,
        };
        c.finish()?;
        if v.encode(rev)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
}
pub fn token_key(g: u64) -> Result<Vec<u8>, CodecError> {
    key(g, 45, ROOT_DIRECTORY_SCOPE, &[])
}
/// Signed scope maxima include all original anchor/index/protection rows and
/// both exact window records/indexes. Protection can outlive its anchor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExecutionOwnerBudget {
    pub max_anchors: u64,
    pub max_protections: u64,
    pub max_windows: u64,
    pub max_windows_per_execution: u32,
    pub max_bytes: u64,
    pub max_lease_millis: i64,
    pub anchors: u64,
    pub protections: u64,
    pub windows: u64,
    /// Physical rows plus the exact expiry row reserved for each blocked live anchor.
    pub bytes: u64,
    // Original journal pending/accepted/terminal primary and exact idempotency
    // index survive a released anchor. Their occupancy is independent and bounded.
    pub max_journal_records: u64,
    pub max_journal_bytes: u64,
    pub max_journal_event_bytes: u64,
    pub journal_records: u64,
    pub journal_bytes: u64,
    pub journal_reserved_bytes: u64,
    pub max_task_windows: u64,
    pub max_task_window_slots: u64,
    pub max_task_window_credits: u64,
    pub task_windows: u64,
    pub task_window_slots: u64,
    pub task_window_credits: u64,
    /// Released roots and their actual slots remain readable after custody ends.
    pub released_task_records: u64,
    pub table_terms: u64,
}
impl ExecutionOwnerBudget {
    const PAYLOAD_BYTES: usize = 24 * 8;

    pub fn validate(self) -> Result<(), CodecError> {
        if self.max_anchors == 0
            || self.max_protections < self.max_anchors
            || self.max_windows == 0
            || self.max_windows_per_execution == 0
            || u64::from(self.max_windows_per_execution) > self.max_windows
            || self.max_bytes == 0
            || self.max_lease_millis <= 0
            || self.anchors > self.max_anchors
            || self.protections > self.max_protections
            || self.windows > self.max_windows
            || self.bytes > self.max_bytes
            || self.protections < self.anchors
            || self.table_terms > self.max_anchors
            || (self.protections == 0 && self.table_terms == 0) != (self.bytes == 0)
            || self.windows > 0 && self.protections == 0
            || (self.max_task_windows == 0
                || self.max_task_window_slots == 0
                || self.max_task_window_credits == 0)
                && (self.max_task_windows != 0
                    || self.max_task_window_slots != 0
                    || self.max_task_window_credits != 0)
            || self.task_windows > self.max_task_windows
            || self.task_window_slots > self.max_task_window_slots
            || self.task_window_credits > self.max_task_window_credits
            || (self.max_task_windows == 0)
                && (self.task_windows != 0
                    || self.task_window_slots != 0
                    || self.task_window_credits != 0
                    || self.released_task_records != 0)
            || self.released_task_records > 0 && self.bytes == 0
            || !self.fits_record_limit()
            || (self.task_windows == 0) != (self.task_window_slots == 0)
            || (self.task_windows == 0) != (self.task_window_credits == 0)
            || self.max_journal_records < 2
            || self.max_journal_records % 2 != 0
            || self.max_journal_bytes < crate::journal::acceptance::maximum_journal_pair_bytes()?
            || self.max_journal_event_bytes == 0
            || self.max_journal_event_bytes > crate::journal::provider::MAX_JOURNAL_EVENT_BYTES
            || self.journal_records % 2 != 0
            || self.journal_records > self.max_journal_records
            || self
                .journal_bytes
                .checked_add(self.journal_reserved_bytes)
                .is_none_or(|n| n > self.max_journal_bytes)
            || (self.journal_records == 0) != (self.journal_bytes == 0)
            || self.journal_records == 0 && self.journal_reserved_bytes != 0
        {
            return Err(bad());
        }
        Ok(())
    }
    // Reserve owner, expiry and tenant indexes even when not yet materialized.
    // Read windows and journal pairs include their reverse indexes. An open
    // task window holds every slot in its envelope until proven release.
    fn records(
        anchors: u64,
        protections: u64,
        windows: u64,
        journal_records: u64,
        task_windows: u64,
        task_slots: u64,
    ) -> u128 {
        4 * u128::from(anchors)
            + u128::from(protections)
            + 2 * u128::from(windows)
            + u128::from(journal_records)
            + u128::from(task_windows)
            + u128::from(task_slots)
    }

    fn record_limit(&self) -> u128 {
        Self::records(
            self.max_anchors,
            self.max_protections,
            self.max_windows,
            self.max_journal_records,
            self.max_task_windows,
            self.max_task_window_slots,
        )
    }

    fn fits_record_limit(&self) -> bool {
        let reserved = Self::records(
            self.anchors,
            self.protections,
            self.windows,
            self.journal_records,
            self.task_windows,
            self.task_window_slots,
        );
        reserved + u128::from(self.table_terms) + u128::from(self.released_task_records)
            <= self.record_limit()
    }

    /// Active table grants share the existing record and byte ceilings. Retiring a grant
    /// frees its row, while its acquisition index remains below all future terms.
    pub fn replace_table_term(
        self,
        old_bytes: u64,
        new_bytes: u64,
    ) -> Result<Option<Self>, CodecError> {
        self.validate()?;
        let mut next = self;
        next.bytes = self
            .bytes
            .checked_sub(old_bytes)
            .and_then(|v| v.checked_add(new_bytes))
            .ok_or(CodecError::Bounds)?;
        next.table_terms = self
            .table_terms
            .checked_sub(u64::from(old_bytes != 0))
            .and_then(|v| v.checked_add(u64::from(new_bytes != 0)))
            .ok_or(CodecError::Bounds)?;
        if next.bytes > next.max_bytes || next.table_terms > next.max_anchors {
            return Ok(None);
        }
        next.admit()
    }

    fn admit(self) -> Result<Option<Self>, CodecError> {
        if !self.fits_record_limit() {
            return Ok(None);
        }
        self.validate()?;
        Ok(Some(self))
    }

    pub fn future_records(self) -> Result<u64, CodecError> {
        self.validate()?;
        u64::try_from(self.record_limit()).map_err(|_| CodecError::Bounds)
    }
    pub fn uses_task_window(&self) -> bool {
        self.max_task_windows != 0
            || self.task_windows != 0
            || self.task_window_slots != 0
            || self.task_window_credits != 0
            || self.released_task_records != 0
    }
    fn task_window_features(&self) -> u64 {
        if self.uses_task_window() {
            crate::task::window::FEATURE_TASK_WINDOW
        } else {
            0
        }
    }
    pub fn future_bytes(self) -> Result<u64, CodecError> {
        self.validate()?;
        self.max_bytes
            .checked_add(self.max_journal_bytes)
            .ok_or(CodecError::Bounds)
    }
    pub fn encode(self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = Vec::new();
        for v in [
            self.max_anchors,
            self.max_protections,
            self.max_windows,
            u64::from(self.max_windows_per_execution),
            self.max_bytes,
            self.max_lease_millis as u64,
            self.anchors,
            self.protections,
            self.windows,
            self.bytes,
            self.max_journal_records,
            self.max_journal_bytes,
            self.max_journal_event_bytes,
            self.journal_records,
            self.journal_bytes,
            self.journal_reserved_bytes,
            self.max_task_windows,
            self.max_task_window_slots,
            self.max_task_window_credits,
            self.task_windows,
            self.task_window_slots,
            self.task_window_credits,
            self.released_task_records,
            self.table_terms,
        ] {
            p.extend(v.to_be_bytes())
        }
        encode(
            Kind::ExecutionOwnerBudget,
            revision,
            EXECUTION_OWNER_FEATURE
                | crate::journal::acceptance::FEATURE_QUERY_JOURNAL
                | self.task_window_features(),
            &p,
            Self::PAYLOAD_BYTES,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let base = EXECUTION_OWNER_FEATURE | crate::journal::acceptance::FEATURE_QUERY_JOURNAL;
        let (rev, features, p) = decode(
            Kind::ExecutionOwnerBudget,
            raw,
            base | crate::task::window::FEATURE_TASK_WINDOW,
            Self::PAYLOAD_BYTES,
        )?;
        let mut c = Cursor::new(p);
        let v = Self {
            max_anchors: c.u64()?,
            max_protections: c.u64()?,
            max_windows: c.u64()?,
            max_windows_per_execution: u32::try_from(c.u64()?).map_err(|_| CodecError::Bounds)?,
            max_bytes: c.u64()?,
            max_lease_millis: c.u64()? as i64,
            anchors: c.u64()?,
            protections: c.u64()?,
            windows: c.u64()?,
            bytes: c.u64()?,
            max_journal_records: c.u64()?,
            max_journal_bytes: c.u64()?,
            max_journal_event_bytes: c.u64()?,
            journal_records: c.u64()?,
            journal_bytes: c.u64()?,
            journal_reserved_bytes: c.u64()?,
            max_task_windows: c.u64()?,
            max_task_window_slots: c.u64()?,
            max_task_window_credits: c.u64()?,
            task_windows: c.u64()?,
            task_window_slots: c.u64()?,
            task_window_credits: c.u64()?,
            released_task_records: c.u64()?,
            table_terms: c.u64()?,
        };
        c.finish()?;
        if features != (base | v.task_window_features()) {
            return Err(CodecError::Feature);
        }
        if v.encode(rev)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
    pub fn apply_task_window_change(
        self,
        old_bytes: u64,
        new_bytes: u64,
        windows_delta: i64,
        slots_delta: i64,
        credits_delta: i64,
        slots_reserved: u32,
    ) -> Result<Option<Self>, CodecError> {
        self.validate()?;
        let apply = |value: u64, delta: i64| -> Result<u64, CodecError> {
            if delta >= 0 {
                value.checked_add(delta as u64).ok_or(CodecError::Bounds)
            } else {
                value.checked_sub(delta.unsigned_abs()).ok_or_else(bad)
            }
        };
        // A released root converts its reservation to the exact surviving
        // rows once. This can only free space, even at the record ceiling.
        let released = match windows_delta {
            -1 if slots_delta < 0
                && credits_delta < 0
                && u64::from(slots_reserved) <= slots_delta.unsigned_abs() =>
            {
                1 + u64::from(slots_reserved)
            }
            0 if slots_delta == 0 && credits_delta == 0 => 0,
            1 if slots_delta > 0 && credits_delta > 0 && slots_reserved == 0 => 0,
            _ => return Err(bad()),
        };
        let task_windows = apply(self.task_windows, windows_delta)?;
        let task_window_slots = apply(self.task_window_slots, slots_delta)?;
        let task_window_credits = apply(self.task_window_credits, credits_delta)?;
        let bytes = self
            .bytes
            .checked_sub(old_bytes)
            .ok_or_else(bad)?
            .checked_add(new_bytes)
            .ok_or(CodecError::Bounds)?;
        if task_windows > self.max_task_windows
            || task_window_slots > self.max_task_window_slots
            || task_window_credits > self.max_task_window_credits
            || bytes > self.max_bytes
        {
            return Ok(None);
        }
        let next = Self {
            task_windows,
            task_window_slots,
            task_window_credits,
            released_task_records: self
                .released_task_records
                .checked_add(released)
                .ok_or(CodecError::Bounds)?,
            bytes,
            ..self
        };
        next.admit()
    }
    pub fn replace_occupancy(
        self,
        old_bytes: u64,
        new_bytes: u64,
        add_anchor: bool,
        add_protection: bool,
    ) -> Result<Option<Self>, CodecError> {
        self.validate()?;
        let next = Self {
            anchors: self
                .anchors
                .checked_add(u64::from(add_anchor))
                .ok_or(CodecError::Bounds)?,
            protections: self
                .protections
                .checked_add(u64::from(add_protection))
                .ok_or(CodecError::Bounds)?,
            bytes: self
                .bytes
                .checked_sub(old_bytes)
                .ok_or_else(bad)?
                .checked_add(new_bytes)
                .ok_or(CodecError::Bounds)?,
            ..self
        };
        if next.anchors > next.max_anchors
            || next.protections > next.max_protections
            || next.bytes > next.max_bytes
        {
            return Ok(None);
        }
        next.admit()
    }
    pub fn replace_window_occupancy(
        self,
        old_bytes: u64,
        new_bytes: u64,
        old_present: bool,
        new_present: bool,
    ) -> Result<Option<Self>, CodecError> {
        self.validate()?;
        let windows = self
            .windows
            .checked_sub(u64::from(old_present))
            .ok_or_else(bad)?
            .checked_add(u64::from(new_present))
            .ok_or(CodecError::Bounds)?;
        let bytes = self
            .bytes
            .checked_sub(old_bytes)
            .ok_or_else(bad)?
            .checked_add(new_bytes)
            .ok_or(CodecError::Bounds)?;
        if windows > self.max_windows || bytes > self.max_bytes {
            return Ok(None);
        }
        let next = Self {
            windows,
            bytes,
            ..self
        };
        next.admit()
    }
    /// Paired current original primary/index occupancy; exact old/new bytes
    /// are derived from the same selected physical key+value preimages.
    pub fn replace_journal_pair(
        self,
        old: Option<crate::journal::acceptance::JournalPairOccupancy>,
        new: Option<crate::journal::acceptance::JournalPairOccupancy>,
    ) -> Result<Option<Self>, CodecError> {
        self.validate()?;
        let records = self
            .journal_records
            .checked_sub(if old.is_some() { 2 } else { 0 })
            .ok_or_else(bad)?
            .checked_add(if new.is_some() { 2 } else { 0 })
            .ok_or(CodecError::Bounds)?;
        let bytes = self
            .journal_bytes
            .checked_sub(old.map_or(0, |v| v.bytes()))
            .ok_or_else(bad)?
            .checked_add(new.map_or(0, |v| v.bytes()))
            .ok_or(CodecError::Bounds)?;
        let reserved = self
            .journal_reserved_bytes
            .checked_sub(old.map_or(0, |v| v.reserved()))
            .ok_or_else(bad)?
            .checked_add(new.map_or(0, |v| v.reserved()))
            .ok_or(CodecError::Bounds)?;
        if records > self.max_journal_records
            || bytes
                .checked_add(reserved)
                .is_none_or(|n| n > self.max_journal_bytes)
        {
            return Ok(None);
        }
        let next = Self {
            journal_records: records,
            journal_bytes: bytes,
            journal_reserved_bytes: reserved,
            ..self
        };
        next.admit()
    }
}
pub fn budget_key(g: u64) -> Result<Vec<u8>, CodecError> {
    key(g, 46, EXECUTION_OWNER_SCOPE, &[])
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionReadWindow {
    pub read_id: [u8; 16],
    pub execution_id: String,
    pub protected_until: InstantValue,
}
impl ExecutionReadWindow {
    fn payload(&self) -> Result<Vec<u8>, CodecError> {
        id(&self.execution_id)?;
        self.protected_until.validate_micros()?;
        let mut p = self.read_id.to_vec();
        framed(&mut p, self.execution_id.as_bytes())?;
        self.protected_until.append(&mut p);
        Ok(p)
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            read_id: c.take(16)?.try_into().map_err(|_| CodecError::Truncated)?,
            execution_id: read_id(c)?,
            protected_until: InstantValue::read(c)?,
        };
        v.payload()?;
        Ok(v)
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(bad());
        }
        encode(
            Kind::ExecutionReadWindow,
            revision,
            EXECUTION_OWNER_FEATURE,
            &self.payload()?,
            MAX_WINDOW_PAYLOAD,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = decode(
            Kind::ExecutionReadWindow,
            raw,
            EXECUTION_OWNER_FEATURE,
            MAX_WINDOW_PAYLOAD,
        )?;
        if features != EXECUTION_OWNER_FEATURE {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let w = Self::read(&mut c)?;
        c.finish()?;
        if w.encode(rev)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, w))
    }
    /// Actual original V120/Shuffle SQL GREATEST, same UUID/same execution.
    /// This only plans after the original pin/current owner admission.
    pub fn extend(&self, replacement: &Self) -> Result<Self, CodecError> {
        self.payload()?;
        replacement.payload()?;
        if self.read_id != replacement.read_id || self.execution_id != replacement.execution_id {
            return Err(bad());
        }
        let mut next = self.clone();
        next.protected_until = next.protected_until.max(replacement.protected_until);
        Ok(next)
    }
}
pub fn read_window_key(g: u64, read_id: [u8; 16]) -> Result<Vec<u8>, CodecError> {
    key(g, 48, EXECUTION_OWNER_SCOPE, &[&read_id])
}
pub fn window_index_key(g: u64, execution: &str, read_id: [u8; 16]) -> Result<Vec<u8>, CodecError> {
    id(execution)?;
    key(
        g,
        49,
        EXECUTION_OWNER_SCOPE,
        &[execution.as_bytes(), &read_id],
    )
}
pub fn window_index_range(g: u64, execution: &str) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    id(execution)?;
    let lo = key(g, 49, EXECUTION_OWNER_SCOPE, &[execution.as_bytes()])?;
    let hi = crate::state::prefix_upper_bound(&lo)?;
    Ok((lo, hi))
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionReadWindowIndex {
    pub window: ExecutionReadWindow,
    pub primary_sha256: [u8; 32],
}
impl ExecutionReadWindowIndex {
    pub fn for_window(window: &ExecutionReadWindow, revision: u64) -> Result<Self, CodecError> {
        Ok(Self {
            window: window.clone(),
            primary_sha256: sha(&window.encode(revision)?),
        })
    }
    pub fn require(&self, window: &ExecutionReadWindow, revision: u64) -> Result<(), CodecError> {
        if self != &Self::for_window(window, revision)? {
            return Err(bad());
        }
        Ok(())
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.require(&self.window, revision)?;
        let mut p = self.window.payload()?;
        p.extend(self.primary_sha256);
        encode(
            Kind::ExecutionReadWindowIndex,
            revision,
            EXECUTION_OWNER_FEATURE,
            &p,
            MAX_WINDOW_PAYLOAD + 32,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = decode(
            Kind::ExecutionReadWindowIndex,
            raw,
            EXECUTION_OWNER_FEATURE,
            MAX_WINDOW_PAYLOAD + 32,
        )?;
        if features != EXECUTION_OWNER_FEATURE {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            window: ExecutionReadWindow::read(&mut c)?,
            primary_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        c.finish()?;
        if v.encode(rev)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
}
pub fn window_storage_bytes(
    g: u64,
    window: &ExecutionReadWindow,
    revision: u64,
) -> Result<u64, CodecError> {
    let i = ExecutionReadWindowIndex::for_window(window, revision)?;
    let n = read_window_key(g, window.read_id)?
        .len()
        .checked_add(window.encode(revision)?.len())
        .and_then(|v| {
            v.checked_add(
                window_index_key(g, &window.execution_id, window.read_id)
                    .ok()?
                    .len(),
            )
        })
        .and_then(|v| v.checked_add(i.encode(revision).ok()?.len()))
        .ok_or(CodecError::Bounds)?;
    u64::try_from(n).map_err(|_| CodecError::Bounds)
}
/// Exact bounded selected window roster summary. Not an externally provided
/// boolean, and not deleted merely because the original anchor is absent.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionProtection {
    pub execution_id: String,
    pub windows: u64,
    pub bytes: u64,
    pub maximum: Option<InstantValue>,
}
impl ExecutionProtection {
    pub fn empty(execution_id: String) -> Result<Self, CodecError> {
        id(&execution_id)?;
        Ok(Self {
            execution_id,
            windows: 0,
            bytes: 0,
            maximum: None,
        })
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        id(&self.execution_id)?;
        if (self.windows == 0) != (self.bytes == 0) || (self.windows == 0) != self.maximum.is_none()
        {
            return Err(bad());
        }
        let mut p = Vec::new();
        framed(&mut p, self.execution_id.as_bytes())?;
        p.extend(self.windows.to_be_bytes());
        p.extend(self.bytes.to_be_bytes());
        match self.maximum {
            None => p.push(0),
            Some(t) => {
                t.validate_micros()?;
                p.push(1);
                t.append(&mut p)
            }
        }
        encode(
            Kind::ExecutionProtection,
            revision,
            EXECUTION_OWNER_FEATURE,
            &p,
            MAX_PROTECTION_PAYLOAD,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = decode(
            Kind::ExecutionProtection,
            raw,
            EXECUTION_OWNER_FEATURE,
            MAX_PROTECTION_PAYLOAD,
        )?;
        if features != EXECUTION_OWNER_FEATURE {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            execution_id: read_id(&mut c)?,
            windows: c.u64()?,
            bytes: c.u64()?,
            maximum: match c.u8()? {
                0 => None,
                1 => Some(InstantValue::read(&mut c)?),
                _ => return Err(CodecError::NonCanonical),
            },
        };
        c.finish()?;
        if v.encode(rev)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
}
pub fn protection_key(g: u64, execution: &str) -> Result<Vec<u8>, CodecError> {
    id(execution)?;
    key(g, 47, EXECUTION_OWNER_SCOPE, &[execution.as_bytes()])
}
pub struct WindowProof {
    summary: ExecutionProtection,
}
impl WindowProof {
    /// The actual pinned storage owner supplies the complete ordered secondary
    /// range and exact primary preimages. Missing/duplicate/out-of-scope rows
    /// cannot masquerade as an empty or drained window roster.
    pub fn verify(
        execution: &str,
        protection: Option<&ExecutionProtection>,
        rows: &[(u64, ExecutionReadWindow, ExecutionReadWindowIndex)],
        max: u32,
    ) -> Result<Self, CodecError> {
        id(execution)?;
        if max == 0 || rows.len() > max as usize {
            return Err(CodecError::Bounds);
        }
        let mut summary = ExecutionProtection::empty(execution.into())?;
        let mut previous = None;
        for (revision, w, index) in rows {
            if w.execution_id != execution || previous.is_some_and(|id| id >= w.read_id) {
                return Err(bad());
            }
            index.require(w, *revision)?;
            previous = Some(w.read_id);
            summary.windows = summary.windows.checked_add(1).ok_or(CodecError::Bounds)?;
            summary.bytes = summary
                .bytes
                .checked_add(window_storage_bytes(1, w, *revision)?)
                .ok_or(CodecError::Bounds)?;
            summary.maximum = Some(
                summary
                    .maximum
                    .map_or(w.protected_until, |t| t.max(w.protected_until)),
            );
        }
        if protection.is_some_and(|v| v != &summary) || protection.is_none() && !rows.is_empty() {
            return Err(bad());
        }
        Ok(Self { summary })
    }
    pub fn summary(&self) -> &ExecutionProtection {
        &self.summary
    }
    pub fn no_live(&self, now: InstantValue) -> Result<bool, CodecError> {
        now.validate_micros()?;
        Ok(self.summary.maximum.is_none_or(|t| t <= now))
    }
    /// Window expiry fences use; it does not prove original physical drain.
    pub fn positively_drained(&self) -> bool {
        self.summary.windows == 0
    }
}
/// Pure original row mutation after the selected Shuffle pin owner has
/// independently proved exact grant/renew/positive close. No authorization,
/// wall clock inference or provider callback here.
#[derive(Clone, Debug)]
pub enum WindowMutation {
    Grant(ExecutionReadWindow),
    Release([u8; 16]),
}
pub struct WindowMutationPlan {
    pub before: Option<(u64, ExecutionReadWindow, ExecutionReadWindowIndex)>,
    pub after: Option<(u64, ExecutionReadWindow, ExecutionReadWindowIndex)>,
    pub protection: ExecutionProtection,
}
pub fn plan_window_mutation(
    execution: &str,
    protection: &ExecutionProtection,
    rows: &[(u64, ExecutionReadWindow, ExecutionReadWindowIndex)],
    mutation: &WindowMutation,
    revision: u64,
    max: u32,
) -> Result<WindowMutationPlan, CodecError> {
    let old = WindowProof::verify(execution, Some(protection), rows, max)?;
    if revision == 0 {
        return Err(bad());
    }
    let read_id = match mutation {
        WindowMutation::Grant(w) => {
            if w.execution_id != execution {
                return Err(bad());
            }
            w.payload()?;
            w.read_id
        }
        WindowMutation::Release(id) => *id,
    };
    let pos = rows.binary_search_by_key(&read_id, |(_, w, _)| w.read_id);
    let before = pos.ok().map(|i| rows[i].clone());
    let after = match mutation {
        WindowMutation::Grant(w) => {
            let value = if let Some((old_rev, prior, _)) = &before {
                if *old_rev >= revision {
                    return Err(bad());
                }
                prior.extend(w)?
            } else {
                w.clone()
            };
            Some((
                revision,
                value.clone(),
                ExecutionReadWindowIndex::for_window(&value, revision)?,
            ))
        }
        WindowMutation::Release(_) => {
            let Some((old_rev, _, _)) = &before else {
                return Err(bad());
            };
            if *old_rev >= revision {
                return Err(bad());
            }
            None
        }
    };
    let mut roster = rows.to_vec();
    match (pos, &after) {
        (Ok(i), Some(v)) => roster[i] = v.clone(),
        (Ok(i), None) => {
            roster.remove(i);
        }
        (Err(i), Some(v)) => roster.insert(i, v.clone()),
        (Err(_), None) => return Err(bad()),
    }
    if roster.len() > max as usize {
        return Err(CodecError::Bounds);
    }
    let mut next = ExecutionProtection::empty(execution.into())?;
    for (r, w, _) in &roster {
        next.windows = next.windows.checked_add(1).ok_or(CodecError::Bounds)?;
        next.bytes = next
            .bytes
            .checked_add(window_storage_bytes(1, w, *r)?)
            .ok_or(CodecError::Bounds)?;
        next.maximum = Some(
            next.maximum
                .map_or(w.protected_until, |v| v.max(w.protected_until)),
        );
    }
    WindowProof::verify(execution, Some(&next), &roster, max)?;
    if old.summary() != protection {
        return Err(bad());
    }
    Ok(WindowMutationPlan {
        before,
        after,
        protection: next,
    })
}
/// Sole bounded ordered global eligibility index. Only positively closed
/// original physical read-window ownership and absent/exited work qualify.
const EXPIRY_TAG: u8 = 53;
const FIXED_EXPIRY_PAYLOAD: usize = 2 + 12 + 16 + 16 + 64;
const MAX_EXPIRY_PAYLOAD: usize = FIXED_EXPIRY_PAYLOAD + 512;
fn ordered_time(t: InstantValue) -> Result<[u8; 12], CodecError> {
    t.validate_micros()?;
    let mut b = [0; 12];
    b[..8].copy_from_slice(&((t.epoch_second as u64) ^ (1u64 << 63)).to_be_bytes());
    b[8..].copy_from_slice(&t.nano.to_be_bytes());
    Ok(b)
}
fn expiry_prefix(g: u64) -> Result<Vec<u8>, CodecError> {
    key(g, EXPIRY_TAG, EXECUTION_OWNER_SCOPE, &[])
}
pub fn expiry_key(g: u64, expiry: InstantValue, execution: &str) -> Result<Vec<u8>, CodecError> {
    id(execution)?;
    let mut out = expiry_prefix(g)?;
    out.extend(ordered_time(expiry)?);
    out.extend(execution.as_bytes());
    Ok(out)
}
pub fn expiry_range(g: u64, now: InstantValue) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let lo = expiry_prefix(g)?;
    let mut hi = lo.clone();
    hi.extend(ordered_time(now)?);
    for i in (0..hi.len()).rev() {
        if hi[i] != 255 {
            hi[i] += 1;
            hi.truncate(i + 1);
            return Ok((lo, hi));
        }
    }
    Err(CodecError::Bounds)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionExpiryIndex {
    pub execution_id: String,
    pub eligible_after: InstantValue,
    pub anchor_revision: u64,
    pub protection_revision: u64,
    pub token: i64,
    pub version: i64,
    pub anchor_sha256: [u8; 32],
    pub protection_sha256: [u8; 32],
}
impl ExecutionExpiryIndex {
    /// A blocked live anchor keeps the exact future key and value charge.
    /// All fields except the execution id use fixed widths, including the
    /// envelope and both hashes. The record slot is in ExecutionOwnerBudget::records.
    pub fn reserved_bytes(
        g: u64,
        a: &AnchorState,
        p: &ExecutionProtection,
    ) -> Result<u64, CodecError> {
        if a.retired || !Self::blocked(a, p) {
            return Ok(0);
        }
        let id = &a.anchor.execution_id;
        let key = expiry_key(g, a.anchor.expires_at, id)?;
        let value = crate::storage::max_encoded_envelope_bytes(FIXED_EXPIRY_PAYLOAD + id.len())?;
        let total = key.len().checked_add(value).ok_or(CodecError::Bounds)?;
        u64::try_from(total).map_err(|_| CodecError::Bounds)
    }

    fn blocked(a: &AnchorState, p: &ExecutionProtection) -> bool {
        a.coordinator_work_pending() || p.windows != 0
    }

    pub fn for_selected(
        a: &AnchorState,
        ar: u64,
        p: &ExecutionProtection,
        pr: u64,
    ) -> Result<Option<Self>, CodecError> {
        a.encode(ar)?;
        p.encode(pr)?;
        id(&a.anchor.execution_id)?;
        a.anchor.expires_at.validate_micros()?;
        if ar == 0 || pr == 0 || p.execution_id != a.anchor.execution_id {
            return Err(bad());
        }
        if a.retired || Self::blocked(a, p) {
            return Ok(None);
        }
        Ok(Some(Self {
            execution_id: a.anchor.execution_id.clone(),
            eligible_after: a.anchor.expires_at,
            anchor_revision: ar,
            protection_revision: pr,
            token: a.anchor.fencing_token,
            version: a.version,
            anchor_sha256: sha(&a.encode(ar)?),
            protection_sha256: sha(&p.encode(pr)?),
        }))
    }
    pub fn revision(&self) -> u64 {
        self.anchor_revision.max(self.protection_revision)
    }
    pub fn require(
        &self,
        a: &AnchorState,
        ar: u64,
        p: &ExecutionProtection,
        pr: u64,
    ) -> Result<(), CodecError> {
        if Self::for_selected(a, ar, p, pr)?.as_ref() != Some(self) {
            return Err(bad());
        }
        Ok(())
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        expiry_key(g, self.eligible_after, &self.execution_id)
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        id(&self.execution_id)?;
        self.eligible_after.validate_micros()?;
        if self.anchor_revision == 0
            || self.protection_revision == 0
            || self.token <= 0
            || self.version <= 0
            || self.anchor_sha256 == [0; 32]
            || self.protection_sha256 == [0; 32]
        {
            return Err(bad());
        }
        let mut p = Vec::new();
        framed(&mut p, self.execution_id.as_bytes())?;
        self.eligible_after.append(&mut p);
        p.extend(self.anchor_revision.to_be_bytes());
        p.extend(self.protection_revision.to_be_bytes());
        p.extend(self.token.to_be_bytes());
        p.extend(self.version.to_be_bytes());
        p.extend(self.anchor_sha256);
        p.extend(self.protection_sha256);
        encode(
            Kind::ExecutionExpiryIndex,
            self.revision(),
            EXECUTION_OWNER_FEATURE,
            &p,
            MAX_EXPIRY_PAYLOAD,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        let (r, f, p) = decode(
            Kind::ExecutionExpiryIndex,
            raw,
            EXECUTION_OWNER_FEATURE,
            MAX_EXPIRY_PAYLOAD,
        )?;
        if f != EXECUTION_OWNER_FEATURE {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            execution_id: read_id(&mut c)?,
            eligible_after: InstantValue::read(&mut c)?,
            anchor_revision: c.u64()?,
            protection_revision: c.u64()?,
            token: c.u64()? as i64,
            version: c.u64()? as i64,
            anchor_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            protection_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        c.finish()?;
        if r != v.revision() || v.encode()? != raw {
            return Err(bad());
        }
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExpectedExecution {
    pub owner_id: String,
    pub owner_incarnation: String,
    pub token: i64,
    pub version: i64,
}
impl ExpectedExecution {
    fn append(&self, p: &mut Vec<u8>, execution: &str) -> Result<(), CodecError> {
        state::authoritative_owner_index_key(
            1,
            &self.owner_id,
            &self.owner_incarnation,
            execution,
        )?;
        if self.token <= 0 || self.version <= 0 {
            return Err(bad());
        }
        framed(p, self.owner_id.as_bytes())?;
        framed(p, self.owner_incarnation.as_bytes())?;
        p.extend(self.token.to_be_bytes());
        p.extend(self.version.to_be_bytes());
        Ok(())
    }
    fn read(c: &mut Cursor<'_>, execution: &str) -> Result<Self, CodecError> {
        let v = Self {
            owner_id: String::from_utf8(read_frame(c, 512)?).map_err(|_| CodecError::Utf8)?,
            owner_incarnation: String::from_utf8(read_frame(c, 256)?)
                .map_err(|_| CodecError::Utf8)?,
            token: c.u64()? as i64,
            version: c.u64()? as i64,
        };
        v.append(&mut Vec::new(), execution)?;
        Ok(v)
    }
    pub fn require(&self, anchor: &AnchorState, index: OwnerIndex) -> Result<(), CodecError> {
        if self.owner_id != anchor.anchor.owner_id
            || self.owner_incarnation != anchor.anchor.owner_incarnation
            || self.token != anchor.anchor.fencing_token
            || self.version != anchor.version
            || index.token != self.token
            || index.version != self.version
        {
            return Err(bad());
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExecutionAction {
    CloseExpiredScheduledQuality {
        maintenance_epoch: i64,
        after: Option<ScheduledQualityCursor>,
    },
    AcquireLeadership {
        purpose: LeadershipPurpose,
        lease_millis: i64,
    },
    RenewLeadership {
        purpose: LeadershipPurpose,
        epoch: i64,
        lease_millis: i64,
    },
    ReleaseLeadership {
        purpose: LeadershipPurpose,
        epoch: i64,
    },
    AcquireFresh {
        lease_millis: i64,
    },
    AcquireQualityRead {
        parent_execution_id: String,
        parent_fencing_token: i64,
        tenant_id: String,
        lease_millis: i64,
    },
    AcquireTenant {
        lease_millis: i64,
        tenant_id: String,
        max_concurrent_queries: u32,
    },
    Retire {
        old: ExpectedExecution,
    },
    ReserveCoordinatorWork {
        old: ExpectedExecution,
        domain_id: String,
    },
    ExitCoordinatorWork {
        old: ExpectedExecution,
        domain_id: String,
    },
    ReplaceExpired {
        old: ExpectedExecution,
        lease_millis: i64,
    },
    Yield {
        old: ExpectedExecution,
    },
    RenewOwned {
        lease_millis: i64,
    },
    YieldOwned,
    ClaimExpired {
        lease_millis: i64,
        max_batch: u32,
    },
    RecoverCoordinatorWork {
        old: ExpectedExecution,
        domain_id: String,
        reservation_operation_id: String,
    },
    SealShuffle {
        old: ExpectedExecution,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionOwnerIntent {
    pub operation_id: Vec<u8>,
    pub execution_id: String,
    pub owner: CoordinatorFence,
    pub absolute_deadline: InstantValue,
    pub action: ExecutionAction,
}
impl ExecutionAction {
    pub fn leadership_purpose(&self) -> Option<LeadershipPurpose> {
        match self {
            Self::AcquireLeadership { purpose, .. }
            | Self::RenewLeadership { purpose, .. }
            | Self::ReleaseLeadership { purpose, .. } => Some(*purpose),
            _ => None,
        }
    }
}

impl ExecutionOwnerIntent {
    /// Check all canonical intent fields without exporting the wire encoder.
    pub fn validate(&self) -> Result<(), CodecError> {
        self.append(&mut Vec::new())
    }
    /// Same original body already used by ExecutionOwnerCommand; no new
    /// intent representation or digest domain for cold admission.
    pub const MAX_CANONICAL_BODY_BYTES: usize = 4096;
    pub fn encode_body(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        if p.len() > Self::MAX_CANONICAL_BODY_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_body(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > Self::MAX_CANONICAL_BODY_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(raw);
        let v = Self::read(&mut c)?;
        c.finish()?;
        if v.encode_body()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        if matches!(
            self.action,
            ExecutionAction::AcquireLeadership { .. }
                | ExecutionAction::RenewLeadership { .. }
                | ExecutionAction::ReleaseLeadership { .. }
                | ExecutionAction::CloseExpiredScheduledQuality { .. }
                | ExecutionAction::RenewOwned { .. }
                | ExecutionAction::YieldOwned
                | ExecutionAction::ClaimExpired { .. }
        ) {
            if !self.execution_id.is_empty() {
                return Err(bad());
            }
        } else {
            id(&self.execution_id)?;
        }
        self.absolute_deadline.validate_micros()?;
        framed(p, &self.operation_id)?;
        framed(p, self.execution_id.as_bytes())?;
        coordinator::append_fence(&self.owner, p)?;
        self.absolute_deadline.append(p);
        match &self.action {
            ExecutionAction::CloseExpiredScheduledQuality {
                maintenance_epoch,
                after,
            } => {
                if *maintenance_epoch <= 0
                    || after
                        .as_ref()
                        .is_some_and(|v| v.eligible_after >= self.absolute_deadline)
                {
                    return Err(bad());
                }
                p.push(14);
                p.extend(maintenance_epoch.to_be_bytes());
                ScheduledQualityCursor::append(after, p)?;
            }
            ExecutionAction::AcquireLeadership {
                purpose,
                lease_millis,
            } => {
                if *lease_millis <= 0 {
                    return Err(bad());
                }
                p.push(purpose.action_tag(11));
                purpose.append_target(p)?;
                p.extend(lease_millis.to_be_bytes());
            }
            ExecutionAction::RenewLeadership {
                purpose,
                epoch,
                lease_millis,
            } => {
                if *epoch <= 0 || *lease_millis <= 0 {
                    return Err(bad());
                }
                p.push(purpose.action_tag(12));
                purpose.append_target(p)?;
                p.extend(epoch.to_be_bytes());
                p.extend(lease_millis.to_be_bytes());
            }
            ExecutionAction::ReleaseLeadership { purpose, epoch } => {
                if *epoch <= 0 {
                    return Err(bad());
                }
                p.push(purpose.action_tag(13));
                purpose.append_target(p)?;
                p.extend(epoch.to_be_bytes());
            }
            ExecutionAction::AcquireFresh { lease_millis } => {
                if *lease_millis <= 0 {
                    return Err(bad());
                }
                p.push(1);
                p.extend(lease_millis.to_be_bytes())
            }
            ExecutionAction::AcquireQualityRead {
                parent_execution_id,
                parent_fencing_token,
                tenant_id,
                lease_millis,
            } => {
                id(parent_execution_id)?;
                super::tenant::validate_id(tenant_id)?;
                if parent_execution_id == &self.execution_id
                    || *parent_fencing_token <= 0
                    || *lease_millis <= 0
                {
                    return Err(bad());
                }
                p.push(15);
                framed(p, parent_execution_id.as_bytes())?;
                p.extend(parent_fencing_token.to_be_bytes());
                framed(p, tenant_id.as_bytes())?;
                p.extend(lease_millis.to_be_bytes());
            }
            ExecutionAction::AcquireTenant {
                lease_millis,
                tenant_id,
                max_concurrent_queries,
            } => {
                super::tenant::validate_id(tenant_id)?;
                if *lease_millis <= 0 || !(1..=i32::MAX as u32).contains(max_concurrent_queries) {
                    return Err(bad());
                }
                p.push(7);
                p.extend(lease_millis.to_be_bytes());
                framed(p, tenant_id.as_bytes())?;
                p.extend(max_concurrent_queries.to_be_bytes());
            }
            ExecutionAction::Retire { old } => {
                p.push(8);
                old.append(p, &self.execution_id)?;
            }
            ExecutionAction::SealShuffle { old } => {
                if old.owner_id != self.owner.identity.coordinator_id
                    || old.owner_incarnation != self.owner.identity.incarnation
                {
                    return Err(bad());
                }
                p.push(23);
                old.append(p, &self.execution_id)?;
            }
            ExecutionAction::ReserveCoordinatorWork { old, domain_id }
            | ExecutionAction::ExitCoordinatorWork { old, domain_id } => {
                CoordinatorWork::require_domain(domain_id)?;
                if old.owner_id != self.owner.identity.coordinator_id
                    || old.owner_incarnation != self.owner.identity.incarnation
                {
                    return Err(bad());
                }
                p.push(
                    if matches!(self.action, ExecutionAction::ReserveCoordinatorWork { .. }) {
                        9
                    } else {
                        10
                    },
                );
                old.append(p, &self.execution_id)?;
                framed(p, domain_id.as_bytes())?;
            }
            ExecutionAction::RecoverCoordinatorWork {
                old,
                domain_id,
                reservation_operation_id,
            } => {
                CoordinatorWork::require_domain(domain_id)?;
                if !crate::command::canonical_uuid(reservation_operation_id)
                    || old.owner_id != self.owner.identity.coordinator_id
                    || old.owner_incarnation == self.owner.identity.incarnation
                    || self.operation_id == reservation_operation_id.as_bytes()
                {
                    return Err(bad());
                }
                p.push(22);
                old.append(p, &self.execution_id)?;
                framed(p, domain_id.as_bytes())?;
                framed(p, reservation_operation_id.as_bytes())?;
            }
            ExecutionAction::ReplaceExpired { old, lease_millis } => {
                if *lease_millis <= 0 {
                    return Err(bad());
                }
                p.push(2);
                old.append(p, &self.execution_id)?;
                p.extend(lease_millis.to_be_bytes())
            }
            ExecutionAction::Yield { old } => {
                p.push(3);
                old.append(p, &self.execution_id)?
            }
            ExecutionAction::RenewOwned { lease_millis } => {
                if *lease_millis <= 0 {
                    return Err(bad());
                }
                p.push(4);
                p.extend(lease_millis.to_be_bytes())
            }
            ExecutionAction::YieldOwned => p.push(5),
            ExecutionAction::ClaimExpired {
                lease_millis,
                max_batch,
            } => {
                if *lease_millis <= 0 || *max_batch == 0 {
                    return Err(bad());
                }
                p.push(6);
                p.extend(lease_millis.to_be_bytes());
                p.extend(max_batch.to_be_bytes());
            }
        }
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let operation_id = read_frame(c, 128)?;
        let execution_id = String::from_utf8(read_frame(c, 512)?).map_err(|_| CodecError::Utf8)?;
        let owner = coordinator::read_fence(c)?;
        let absolute_deadline = InstantValue::read(c)?;
        let action = match c.u8()? {
            14 => ExecutionAction::CloseExpiredScheduledQuality {
                maintenance_epoch: c.u64()? as i64,
                after: ScheduledQualityCursor::read(c)?,
            },
            tag @ (11 | 16 | 19) => ExecutionAction::AcquireLeadership {
                purpose: if tag == 19 {
                    LeadershipPurpose::read_target(c)?
                } else if tag == 11 {
                    LeadershipPurpose::MaintenanceControl
                } else {
                    LeadershipPurpose::CoordinatorLeader
                },
                lease_millis: c.u64()? as i64,
            },
            tag @ (12 | 17 | 20) => ExecutionAction::RenewLeadership {
                purpose: if tag == 20 {
                    LeadershipPurpose::read_target(c)?
                } else if tag == 12 {
                    LeadershipPurpose::MaintenanceControl
                } else {
                    LeadershipPurpose::CoordinatorLeader
                },
                epoch: c.u64()? as i64,
                lease_millis: c.u64()? as i64,
            },
            tag @ (13 | 18 | 21) => ExecutionAction::ReleaseLeadership {
                purpose: if tag == 21 {
                    LeadershipPurpose::read_target(c)?
                } else if tag == 13 {
                    LeadershipPurpose::MaintenanceControl
                } else {
                    LeadershipPurpose::CoordinatorLeader
                },
                epoch: c.u64()? as i64,
            },
            1 => ExecutionAction::AcquireFresh {
                lease_millis: c.u64()? as i64,
            },
            15 => ExecutionAction::AcquireQualityRead {
                parent_execution_id: read_id(c)?,
                parent_fencing_token: c.u64()? as i64,
                tenant_id: super::tenant::read_id(c)?,
                lease_millis: c.u64()? as i64,
            },
            7 => ExecutionAction::AcquireTenant {
                lease_millis: c.u64()? as i64,
                tenant_id: super::tenant::read_id(c)?,
                max_concurrent_queries: c.u32()?,
            },
            8 => ExecutionAction::Retire {
                old: ExpectedExecution::read(c, &execution_id)?,
            },
            23 => ExecutionAction::SealShuffle {
                old: ExpectedExecution::read(c, &execution_id)?,
            },
            9 => ExecutionAction::ReserveCoordinatorWork {
                old: ExpectedExecution::read(c, &execution_id)?,
                domain_id: crate::command::read_text(c)?,
            },
            10 => ExecutionAction::ExitCoordinatorWork {
                old: ExpectedExecution::read(c, &execution_id)?,
                domain_id: crate::command::read_text(c)?,
            },
            22 => ExecutionAction::RecoverCoordinatorWork {
                old: ExpectedExecution::read(c, &execution_id)?,
                domain_id: crate::command::read_text(c)?,
                reservation_operation_id: crate::command::read_text(c)?,
            },
            2 => ExecutionAction::ReplaceExpired {
                old: ExpectedExecution::read(c, &execution_id)?,
                lease_millis: c.u64()? as i64,
            },
            3 => ExecutionAction::Yield {
                old: ExpectedExecution::read(c, &execution_id)?,
            },
            4 => ExecutionAction::RenewOwned {
                lease_millis: c.u64()? as i64,
            },
            5 => ExecutionAction::YieldOwned,
            6 => ExecutionAction::ClaimExpired {
                lease_millis: c.u64()? as i64,
                max_batch: c.u32()?,
            },
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            operation_id,
            execution_id,
            owner,
            absolute_deadline,
            action,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        let mut p = b"PANGROVA-META-EXECUTION-OWNER-INTENT-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(sha(&p))
    }
}
/// Authenticated server fact outside stable intent, bound by selected root and
/// actual current Coordinator registry process before any receipt replay.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionOwnerCommand {
    pub route: MetaScopeRoute,
    pub canonical_intent: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub certificate_sha256: [u8; 32],
    pub enrollment_revision: u64,
    pub observed_at: InstantValue,
    pub activation_version: u64,
    pub archive_evidence: Option<ArchiveAdmissionEvidence>,
}
impl ExecutionOwnerCommand {
    pub const REQUIRED_FEATURES: u64 = FEATURE_ROOT_DIRECTORY
        | FEATURE_ARCHIVE
        | FEATURE_RENEW_OWNED
        | coordinator::FEATURE_COORDINATOR;
    pub fn from_intent(
        intent: &ExecutionOwnerIntent,
        route: MetaScopeRoute,
        certificate_sha256: [u8; 32],
        enrollment_revision: u64,
        observed_at: InstantValue,
        activation_version: u64,
        archive_evidence: Option<ArchiveAdmissionEvidence>,
    ) -> Result<Self, CodecError> {
        let canonical_intent = intent.encode_body()?;
        let v = Self {
            route,
            canonical_intent,
            intent_sha256: intent.digest()?,
            certificate_sha256,
            enrollment_revision,
            observed_at,
            activation_version,
            archive_evidence,
        };
        v.intent()?;
        Ok(v)
    }
    pub fn intent(&self) -> Result<ExecutionOwnerIntent, CodecError> {
        let mut c = Cursor::new(&self.canonical_intent);
        let v = ExecutionOwnerIntent::read(&mut c)?;
        c.finish()?;
        let mut exact = Vec::new();
        v.append(&mut exact)?;
        self.route.validate()?;
        require_scope(&self.route.scope_id)?;
        self.observed_at.validate_micros()?;
        if self.certificate_sha256 == [0; 32]
            || self.enrollment_revision == 0
            || self.activation_version == 0
            || self.observed_at >= v.absolute_deadline
            || v.digest()? != self.intent_sha256
            || exact != self.canonical_intent
        {
            return Err(bad());
        }
        Ok(v)
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.intent()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        framed(&mut p, &self.canonical_intent)?;
        p.extend(self.intent_sha256);
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        self.observed_at.append(&mut p);
        ArchiveAdmissionEvidence::append_optional(self.archive_evidence.as_ref(), &mut p, max)?;
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(
        p: &[u8],
        activation_version: u64,
        max: usize,
    ) -> Result<Self, CodecError> {
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            route: MetaScopeRoute::read(&mut c)?,
            canonical_intent: read_frame(&mut c, ExecutionOwnerIntent::MAX_CANONICAL_BODY_BYTES)?,
            intent_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            certificate_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            enrollment_revision: c.u64()?,
            observed_at: InstantValue::read(&mut c)?,
            activation_version,
            archive_evidence: ArchiveAdmissionEvidence::read_optional(&mut c, max)?,
        };
        c.finish()?;
        v.intent()?;
        Ok(v)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExecutionOwnerRejection {
    PermissionDenied,
    StaleRoute,
    ClockRegression,
    Conflict,
    Protected,
    Capacity,
    TenantCapacity,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExecutionOwnerOutcome {
    ScheduledQuality {
        closed: Option<ClosedScheduledQuality>,
        next: Option<ScheduledQualityCursor>,
    },
    Leadership {
        term: LeadershipTerm,
    },
    Anchor {
        anchor: AnchorReceipt,
        anchor_version: i64,
        recovery_drain_state: u8,
        retired: bool,
        coordinator_work: Option<CoordinatorWork>,
        quality_parent: Option<(String, i64)>,
        query_tenant: Option<String>,
        publication_revision: Option<u64>,
    },
    RenewedOwned {
        anchors: Vec<AnchorReceipt>,
    },
    OwnedLeaseCapacity,
    YieldedOwned {
        count: u32,
    },
    ClaimedExpired {
        anchors: Vec<AnchorReceipt>,
    },
    ShuffleSealed {
        has_scope: bool,
    },
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionOwnerReceipt {
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub absolute_deadline: InstantValue,
    pub applied_revision: u64,
    pub owner: CoordinatorFence,
    pub outcome: ExecutionOwnerOutcome,
}
impl ExecutionOwnerReceipt {
    pub fn is_terminal_bulk(&self) -> bool {
        matches!(
            &self.outcome,
            ExecutionOwnerOutcome::RenewedOwned { .. }
                | ExecutionOwnerOutcome::OwnedLeaseCapacity
                | ExecutionOwnerOutcome::YieldedOwned { .. }
        )
    }
    fn require_anchor_owner(&self, anchor: &AnchorReceipt) -> Result<(), CodecError> {
        id(&anchor.execution_id)?;
        if anchor.owner_id != self.owner.identity.coordinator_id
            || anchor.owner_incarnation != self.owner.identity.incarnation
        {
            return Err(bad());
        }
        Ok(())
    }
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate_micros()?;
        if self.intent_sha256 == [0; 32] || self.applied_revision == 0 {
            return Err(bad());
        }
        let mut p = Vec::new();
        framed(&mut p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(&mut p);
        coordinator::append_fence(&self.owner, &mut p)?;
        match &self.outcome {
            ExecutionOwnerOutcome::Anchor {
                anchor,
                anchor_version,
                recovery_drain_state,
                retired,
                coordinator_work,
                quality_parent,
                query_tenant,
                publication_revision,
            } => {
                self.require_anchor_owner(anchor)?;
                p.push(1);
                p.extend(
                    AnchorState {
                        publication_revision: None,
                        shuffle_sealed: false,
                        anchor: anchor.clone(),
                        version: *anchor_version,
                        recovery_drain_state: *recovery_drain_state,
                        retired: *retired,
                        coordinator_work: coordinator_work.clone(),
                        quality_parent: quality_parent.clone(),
                        query_tenant: query_tenant.clone(),
                    }
                    .payload()?,
                );
                match (query_tenant.is_some() && *anchor_version == 1, publication_revision) {
                    (true, Some(revision))
                        if *revision < self.applied_revision && *revision <= i64::MAX as u64 =>
                    {
                        p.extend(revision.to_be_bytes());
                    }
                    (false, None) => {}
                    _ => return Err(bad()),
                }
            }
            ExecutionOwnerOutcome::RenewedOwned { anchors }
            | ExecutionOwnerOutcome::ClaimedExpired { anchors } => {
                p.push(
                    if matches!(&self.outcome, ExecutionOwnerOutcome::RenewedOwned { .. }) {
                        2
                    } else {
                        5
                    },
                );
                p.extend(
                    u32::try_from(anchors.len())
                        .map_err(|_| CodecError::Bounds)?
                        .to_be_bytes(),
                );
                let mut last = None;
                let mut expiry = None;
                let mut tokens = std::collections::BTreeSet::new();
                for a in anchors {
                    self.require_anchor_owner(a)?;
                    if !tokens.insert(a.fencing_token)
                        || last.is_some_and(|l: &str| l >= a.execution_id.as_str())
                        || expiry.is_some_and(|t| t != a.expires_at)
                    {
                        return Err(CodecError::NonCanonical);
                    }
                    last = Some(a.execution_id.as_str());
                    expiry = Some(a.expires_at);
                    state::append_anchor(a, &mut p)?;
                    if p.len() > max {
                        return Err(CodecError::Bounds);
                    }
                }
            }
            ExecutionOwnerOutcome::ScheduledQuality { closed, next } => {
                if closed.is_none()
                    || next.as_ref().is_some_and(|v| {
                        v.eligible_after >= self.absolute_deadline
                            || closed
                                .as_ref()
                                .is_some_and(|p| p.execution_id != v.execution_id)
                    })
                {
                    return Err(bad());
                }
                p.push(7);
                ClosedScheduledQuality::append(closed, &mut p, self.applied_revision)?;
                ScheduledQualityCursor::append(next, &mut p)?;
            }
            ExecutionOwnerOutcome::Leadership { term } => {
                if term.holder != self.owner || term.acquired_at >= self.absolute_deadline {
                    return Err(bad());
                }
                p.push(6);
                term.append_fields(&mut p, self.applied_revision)?;
            }
            ExecutionOwnerOutcome::OwnedLeaseCapacity => p.push(3),
            ExecutionOwnerOutcome::ShuffleSealed { has_scope } => {
                p.push(8);
                p.push(u8::from(*has_scope));
            }
            ExecutionOwnerOutcome::YieldedOwned { count } => {
                p.push(4);
                p.extend(count.to_be_bytes())
            }
        }
        encode(
            Kind::ExecutionOwnerReceipt,
            self.applied_revision,
            EXECUTION_OWNER_FEATURE,
            &p,
            max,
        )
    }
    pub fn decode(raw: &[u8], max: usize, max_anchors: usize) -> Result<Self, CodecError> {
        let (rev, features, p) = decode(
            Kind::ExecutionOwnerReceipt,
            raw,
            EXECUTION_OWNER_FEATURE,
            max,
        )?;
        if features != EXECUTION_OWNER_FEATURE {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let operation_id = read_frame(&mut c, 128)?;
        let intent_sha256 = c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let absolute_deadline = InstantValue::read(&mut c)?;
        let owner = coordinator::read_fence(&mut c)?;
        let tag = c.u8()?;
        let outcome = match tag {
            1 => {
                let state = AnchorState::read_payload(&mut c)?;
                ExecutionOwnerOutcome::Anchor {
                    anchor: state.anchor,
                    anchor_version: state.version,
                    recovery_drain_state: state.recovery_drain_state,
                    retired: state.retired,
                    coordinator_work: state.coordinator_work,
                    quality_parent: state.quality_parent,
                    publication_revision: if state.query_tenant.is_some() && state.version == 1 {
                        Some(c.u64()?)
                    } else {
                        None
                    },
                    query_tenant: state.query_tenant,
                }
            }
            2 | 5 => {
                let count = usize::try_from(c.u32()?).map_err(|_| CodecError::Bounds)?;
                if count > max_anchors || count > c.rest.len() / 40 {
                    return Err(CodecError::Bounds);
                }
                let mut anchors = Vec::with_capacity(count);
                for _ in 0..count {
                    anchors.push(state::read_anchor(&mut c)?)
                }
                if tag == 2 {
                    ExecutionOwnerOutcome::RenewedOwned { anchors }
                } else {
                    ExecutionOwnerOutcome::ClaimedExpired { anchors }
                }
            }
            7 => ExecutionOwnerOutcome::ScheduledQuality {
                closed: ClosedScheduledQuality::read(&mut c)?,
                next: ScheduledQualityCursor::read(&mut c)?,
            },
            6 => ExecutionOwnerOutcome::Leadership {
                term: LeadershipTerm::read_fields(&mut c, owner.clone())?,
            },
            3 => ExecutionOwnerOutcome::OwnedLeaseCapacity,
            8 => ExecutionOwnerOutcome::ShuffleSealed {
                has_scope: match c.u8()? {
                    0 => false,
                    1 => true,
                    _ => return Err(CodecError::NonCanonical),
                },
            },
            4 => {
                let count = c.u32()?;
                if count as usize > max_anchors {
                    return Err(CodecError::Bounds);
                }
                ExecutionOwnerOutcome::YieldedOwned { count }
            }
            _ => return Err(CodecError::Kind),
        };
        c.finish()?;
        let v = Self {
            operation_id,
            intent_sha256,
            absolute_deadline,
            applied_revision: rev,
            owner,
            outcome,
        };
        if v.encode(max)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn require_replay(&self, intent: &ExecutionOwnerIntent) -> Result<(), CodecError> {
        if self.operation_id != intent.operation_id
            || self.intent_sha256 != intent.digest()?
            || self.absolute_deadline != intent.absolute_deadline
            || self.owner != intent.owner
        {
            return Err(bad());
        }
        match (&self.outcome, &intent.action) {
            (ExecutionOwnerOutcome::ShuffleSealed { .. }, ExecutionAction::SealShuffle { .. }) => {
                Ok(())
            }
            (
                ExecutionOwnerOutcome::ScheduledQuality { next, .. },
                ExecutionAction::CloseExpiredScheduledQuality {
                    maintenance_epoch,
                    after,
                },
            ) if *maintenance_epoch > 0
                && (*maintenance_epoch as u64) < self.applied_revision
                && after.as_ref().zip(next.as_ref()).is_none_or(|(a, b)| a < b) =>
            {
                Ok(())
            }
            (ExecutionOwnerOutcome::Leadership { term }, action)
                if term.holder == self.owner && term.matches(action, self.applied_revision) =>
            {
                Ok(())
            }
            (
                ExecutionOwnerOutcome::Anchor {
                    anchor,
                    anchor_version,
                    recovery_drain_state: 2,
                    retired: true,
                    coordinator_work: Some(work),
                    quality_parent: None,
                    query_tenant: Some(_),
                    publication_revision: None,
                },
                ExecutionAction::RecoverCoordinatorWork { old, domain_id, .. },
            ) if anchor.execution_id == intent.execution_id
                && anchor.owner_id == old.owner_id
                && anchor.owner_incarnation == self.owner.identity.incarnation
                && anchor.fencing_token > old.token
                && anchor.acquired_at == anchor.expires_at
                && Some(*anchor_version) == old.version.checked_add(1)
                && work.domain_id == *domain_id
                && work.incarnation_id == old.owner_incarnation
                && work.token == old.token
                && work.exited =>
            {
                Ok(())
            }
            (
                ExecutionOwnerOutcome::Anchor {
                    anchor,
                    anchor_version,
                    recovery_drain_state: 0,
                    retired: false,
                    coordinator_work: Some(work),
                    quality_parent: None,
                    query_tenant: Some(_),
                    publication_revision: None,
                },
                ExecutionAction::ReserveCoordinatorWork { old, domain_id }
                | ExecutionAction::ExitCoordinatorWork { old, domain_id },
            ) if anchor.execution_id == intent.execution_id
                && anchor.owner_id == old.owner_id
                && anchor.owner_incarnation == old.owner_incarnation
                && anchor.fencing_token == old.token
                && Some(*anchor_version) == old.version.checked_add(1)
                && work.domain_id == *domain_id
                && work.incarnation_id == old.owner_incarnation
                && work.token == old.token
                && work.exited
                    == matches!(intent.action, ExecutionAction::ExitCoordinatorWork { .. })
                && (work.exited || anchor.expires_at > anchor.acquired_at) =>
            {
                Ok(())
            }
            (
                ExecutionOwnerOutcome::Anchor {
                    anchor,
                    anchor_version: 1,
                    recovery_drain_state: 0,
                    retired: false,
                    coordinator_work: None,
                    quality_parent,
                    query_tenant,
                    publication_revision,
                },
                action,
            ) if anchor.execution_id == intent.execution_id
                && anchor.expires_at > anchor.acquired_at
                && (publication_revision.is_some() == query_tenant.is_some())
                && publication_revision.is_none_or(|v| v < self.applied_revision && v <= i64::MAX as u64)
                && match action {
                    ExecutionAction::AcquireFresh { .. } => {
                        quality_parent.is_none() && query_tenant.is_none()
                    }
                    ExecutionAction::AcquireTenant { tenant_id, .. } => {
                        quality_parent.is_none() && query_tenant.as_ref() == Some(tenant_id)
                    }
                    ExecutionAction::AcquireQualityRead {
                        parent_execution_id,
                        parent_fencing_token,
                        tenant_id,
                        lease_millis,
                    } => {
                        quality_parent.as_ref().is_some_and(|(id, token)| {
                            id == parent_execution_id
                                && token == parent_fencing_token
                                && anchor.fencing_token > *token
                        }) && query_tenant.as_ref() == Some(tenant_id)
                            && state::plus_millis(anchor.acquired_at, *lease_millis)?
                                == anchor.expires_at
                    }
                    _ => false,
                } =>
            {
                Ok(())
            }
            (
                ExecutionOwnerOutcome::Anchor {
                    anchor,
                    anchor_version,
                    recovery_drain_state: 1,
                    retired: false,
                    coordinator_work,
                    ..
                },
                ExecutionAction::ReplaceExpired { old, .. },
            ) if anchor.execution_id == intent.execution_id
                && anchor.fencing_token > old.token
                && anchor.expires_at > anchor.acquired_at
                && Some(*anchor_version) == old.version.checked_add(1)
                && coordinator_work.as_ref().is_none_or(|w| {
                    w.exited
                        && w.token <= old.token
                        && (w.token != old.token || w.incarnation_id == old.owner_incarnation)
                }) =>
            {
                Ok(())
            }
            (
                ExecutionOwnerOutcome::Anchor {
                    anchor,
                    anchor_version,
                    retired,
                    ..
                },
                ExecutionAction::Retire { old } | ExecutionAction::Yield { old },
            ) if anchor.execution_id == intent.execution_id
                && anchor.owner_id == old.owner_id
                && anchor.owner_incarnation == old.owner_incarnation
                && anchor.fencing_token == old.token
                && Some(*anchor_version) == old.version.checked_add(1)
                && *retired == matches!(intent.action, ExecutionAction::Retire { .. }) =>
            {
                Ok(())
            }
            (
                ExecutionOwnerOutcome::ClaimedExpired { anchors },
                ExecutionAction::ClaimExpired { max_batch, .. },
            ) if anchors.len() <= *max_batch as usize => Ok(()),
            (ExecutionOwnerOutcome::RenewedOwned { .. }, ExecutionAction::RenewOwned { .. })
            | (ExecutionOwnerOutcome::YieldedOwned { .. }, ExecutionAction::YieldOwned)
            | (
                ExecutionOwnerOutcome::OwnedLeaseCapacity,
                ExecutionAction::RenewOwned { .. } | ExecutionAction::YieldOwned,
            ) => Ok(()),
            _ => Err(bad()),
        }
    }
    pub fn require_issued(&self, highwater: ExecutionTokenHighwater) -> Result<(), CodecError> {
        match &self.outcome {
            ExecutionOwnerOutcome::Anchor { anchor, .. } => {
                highwater.require_issued(anchor.fencing_token)
            }
            ExecutionOwnerOutcome::RenewedOwned { anchors }
            | ExecutionOwnerOutcome::ClaimedExpired { anchors } => {
                for a in anchors {
                    highwater.require_issued(a.fencing_token)?
                }
                Ok(())
            }
            ExecutionOwnerOutcome::Leadership { term } => term.validate(self.applied_revision),
            ExecutionOwnerOutcome::ScheduledQuality { .. }
            | ExecutionOwnerOutcome::ShuffleSealed { .. }
            | ExecutionOwnerOutcome::OwnedLeaseCapacity
            | ExecutionOwnerOutcome::YieldedOwned { .. } => Ok(()),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExecutionRelativeValue {
    Leadership(LeadershipPurpose, Option<LeadershipTerm>),
    Token(ExecutionTokenHighwater),
    Budget(ExecutionOwnerBudget),
    Protection(ExecutionProtection),
    Window(ExecutionReadWindow),
    WindowIndex(ExecutionReadWindowIndex),
    ExpiryIndex(ExecutionExpiryIndex),
    QuerySlot(super::tenant::QuerySlot),
    QualityChild(super::tenant::QualityChild),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionRelativeRecord {
    pub scope_id: Vec<u8>,
    pub revision: u64,
    pub value: ExecutionRelativeValue,
}
pub fn validate_relative_record(
    auxiliary: bool,
    relative: &[u8],
    value: &[u8],
) -> Result<ExecutionRelativeRecord, CodecError> {
    let mut c = Cursor::new(relative);
    let tag = c.u8()?;
    if c.u8()? != 1 {
        return Err(CodecError::NonCanonical);
    }
    let scope = read_frame(&mut c, 128)?;
    if tag == 45 {
        if scope != ROOT_DIRECTORY_SCOPE {
            return Err(bad());
        }
    } else {
        require_scope(&scope)?;
    }
    let (canonical, revision, value) = match (tag, auxiliary) {
        (64 | 67, false) => {
            let purpose = if tag == 64 {
                LeadershipPurpose::MaintenanceControl
            } else if c.rest.is_empty() {
                LeadershipPurpose::CoordinatorLeader
            } else {
                LeadershipPurpose::table_lookup(
                    read_frame(&mut c, 16)?
                        .try_into()
                        .map_err(|_| CodecError::Bounds)?,
                )?
            };
            let (r, term) = LeadershipTerm::decode_slot(value, purpose)?;
            (
                purpose.key(1)?,
                r,
                ExecutionRelativeValue::Leadership(purpose, term),
            )
        }
        (45, false) => {
            let (r, v) = ExecutionTokenHighwater::decode(value)?;
            (token_key(1)?, r, ExecutionRelativeValue::Token(v))
        }
        (46, false) => {
            let (r, v) = ExecutionOwnerBudget::decode(value)?;
            (budget_key(1)?, r, ExecutionRelativeValue::Budget(v))
        }
        (47, false) => {
            let execution = read_id(&mut c)?;
            let (r, v) = ExecutionProtection::decode(value)?;
            if v.execution_id != execution {
                return Err(bad());
            }
            (
                protection_key(1, &execution)?,
                r,
                ExecutionRelativeValue::Protection(v),
            )
        }
        (48, false) => {
            let read_id: [u8; 16] = read_frame(&mut c, 16)?
                .as_slice()
                .try_into()
                .map_err(|_| CodecError::NonCanonical)?;
            let (r, v) = ExecutionReadWindow::decode(value)?;
            if v.read_id != read_id {
                return Err(bad());
            }
            (
                read_window_key(1, read_id)?,
                r,
                ExecutionRelativeValue::Window(v),
            )
        }
        (49, true) => {
            let execution = read_id(&mut c)?;
            let read_id: [u8; 16] = read_frame(&mut c, 16)?
                .as_slice()
                .try_into()
                .map_err(|_| CodecError::NonCanonical)?;
            let (r, v) = ExecutionReadWindowIndex::decode(value)?;
            if v.window.execution_id != execution || v.window.read_id != read_id {
                return Err(bad());
            }
            (
                window_index_key(1, &execution, read_id)?,
                r,
                ExecutionRelativeValue::WindowIndex(v),
            )
        }
        (super::tenant::CHILD_TAG, true) => {
            let (revision, child) = super::tenant::QualityChild::decode(value)?;
            c.take(c.rest.len())?;
            (
                child.key(1)?,
                revision,
                ExecutionRelativeValue::QualityChild(child),
            )
        }
        (super::tenant::SLOT_TAG, true) => {
            let (revision, slot) = super::tenant::QuerySlot::decode(value)?;
            c.take(c.rest.len())?;
            (
                slot.key(1)?,
                revision,
                ExecutionRelativeValue::QuerySlot(slot),
            )
        }
        (EXPIRY_TAG, true) => {
            let v = ExecutionExpiryIndex::decode(value)?;
            let rest = c.rest.len();
            c.take(rest)?;
            (
                v.key(1)?,
                v.revision(),
                ExecutionRelativeValue::ExpiryIndex(v),
            )
        }
        _ => return Err(CodecError::Kind),
    };
    c.finish()?;
    if canonical.get(9..) != Some(relative) {
        return Err(CodecError::NonCanonical);
    }
    Ok(ExecutionRelativeRecord {
        scope_id: scope,
        revision,
        value,
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    fn t(v: i64) -> InstantValue {
        InstantValue {
            epoch_second: v,
            nano: 0,
        }
    }
    fn intent(owner: &str, action: ExecutionAction) -> ExecutionOwnerIntent {
        ExecutionOwnerIntent {
            operation_id: b"op".to_vec(),
            execution_id: "execution".into(),
            owner: CoordinatorFence {
                identity: coordinator::CoordinatorIdentity {
                    coordinator_id: owner.into(),
                    incarnation: "inc".into(),
                },
                generation: 1,
                token: 1,
            },
            absolute_deadline: t(100),
            action,
        }
    }
    #[test]
    fn original_execution_intent_cross_language_goldens() {
        let old = ExpectedExecution {
            owner_id: "previous".into(),
            owner_incarnation: "old".into(),
            token: 7,
            version: 3,
        };
        let own = ExpectedExecution {
            owner_id: "coordinator".into(),
            owner_incarnation: "one".into(),
            token: 7,
            version: 3,
        };
        for (name, action) in [
            (
                "acquire",
                ExecutionAction::AcquireFresh { lease_millis: 5000 },
            ),
            (
                "replace",
                ExecutionAction::ReplaceExpired {
                    old,
                    lease_millis: 5000,
                },
            ),
            (
                "limited",
                ExecutionAction::AcquireTenant {
                    lease_millis: 5000,
                    tenant_id: "租户a".into(),
                    max_concurrent_queries: 3,
                },
            ),
            (
                "quality",
                ExecutionAction::AcquireQualityRead {
                    parent_execution_id: "parent".into(),
                    parent_fencing_token: 7,
                    tenant_id: "租户a".into(),
                    lease_millis: 5000,
                },
            ),
            ("retire", ExecutionAction::Retire { old: own.clone() }),
            (
                "seal-shuffle",
                ExecutionAction::SealShuffle { old: own.clone() },
            ),
            (
                "reserve-work",
                ExecutionAction::ReserveCoordinatorWork {
                    old: own.clone(),
                    domain_id: "12345678-1234-4234-9234-123456789abc".into(),
                },
            ),
            (
                "exit-work",
                ExecutionAction::ExitCoordinatorWork {
                    old: own.clone(),
                    domain_id: "12345678-1234-4234-9234-123456789abc".into(),
                },
            ),
            ("yield", ExecutionAction::Yield { old: own }),
            ("bulk", ExecutionAction::RenewOwned { lease_millis: 5000 }),
        ] {
            let mut v = intent("coordinator", action);
            v.owner.identity.incarnation = "one".into();
            v.absolute_deadline = t(30);
            if name == "bulk" {
                v.execution_id.clear()
            }
            let actual = v
                .digest()
                .unwrap()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>();
            let expected = match name {
                "quality" => "7a6c053de17175425aeec9b0aab9d0165db0dc002d912f4800c4445a24a3481d",
                "acquire" => "af93353ad1c61fa6262be82c50d3a264532ecfe49e7d22b76ff14d84937e85bf",
                "replace" => "43bae4939ca6ece15148c08ad7967f7e6b8f8ccdce094d32a52c98019c59b888",
                "limited" => "8dda656223336918e837868c5c33120f81046eb513ee9052acc697b92e7b87d6",
                "retire" => "d83a6aab4cde8b703e52d0c7e337efbf9e2bb8770868063b9b7313f7251d02fe",
                "seal-shuffle" => "c825f5eeca2b9c3469d8ba4b162808d6558b23f0a126a8bb35bf0c6bd2ae76be",
                "reserve-work" => {
                    "6a36448d91a1af25a37084b0b0478e94de138ec6824ef13ace621208091a8c4f"
                }
                "exit-work" => "72f1dea924b403afa9a0f4eca1d74342ec56381b712ac97c37df3901d5b1d85b",
                "yield" => "70b5be1f28a4376e9bc308cf42ff62bc849af5b3078fc0cc62dff98aed0f0a32",
                "bulk" => "c7fd051a951bca50c2cef547b312b907bc6a185cf2d93d01ea99b6342a9a5d1a",
                _ => unreachable!(),
            };
            assert_eq!(actual, expected);
        }
    }
    #[test]
    fn owned_yield_claim_cross_language_goldens() {
        for (name, action) in [
            ("yield-owned", ExecutionAction::YieldOwned),
            (
                "claim-expired",
                ExecutionAction::ClaimExpired {
                    lease_millis: 5000,
                    max_batch: 3,
                },
            ),
        ] {
            let mut v = intent("coordinator", action);
            v.owner.identity.incarnation = "one".into();
            v.absolute_deadline = t(30);
            v.execution_id.clear();
            println!(
                "{name} {}",
                v.digest()
                    .unwrap()
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>()
            );
        }
    }
    #[test]
    fn shuffle_seal_preserves_scope_presence_and_only_replays_the_original_fence() {
        let old = ExpectedExecution {
            owner_id: "owner".into(),
            owner_incarnation: "inc".into(),
            token: 7,
            version: 3,
        };
        let original = intent("owner", ExecutionAction::SealShuffle { old: old.clone() });
        let body = original.encode_body().unwrap();
        assert_eq!(ExecutionOwnerIntent::decode_body(&body).unwrap(), original);
        let mut stale = original.clone();
        stale.owner.identity.incarnation = "other".into();
        assert!(stale.validate().is_err());
        let mut changed = original.clone();
        changed.action = ExecutionAction::SealShuffle {
            old: ExpectedExecution { version: 4, ..old.clone() },
        };
        let retire = intent("owner", ExecutionAction::Retire { old });
        for has_scope in [false, true] {
            let mut receipt = ExecutionOwnerReceipt {
                operation_id: original.operation_id.clone(),
                intent_sha256: original.digest().unwrap(),
                absolute_deadline: original.absolute_deadline,
                applied_revision: 12,
                owner: original.owner.clone(),
                outcome: ExecutionOwnerOutcome::ShuffleSealed { has_scope },
            };
            let raw = receipt.encode(4096).unwrap();
            let restored = ExecutionOwnerReceipt::decode(&raw, 4096, 0).unwrap();
            assert_eq!(restored, receipt);
            restored.require_replay(&original).unwrap();
            assert!(restored.require_replay(&changed).is_err());
            receipt.intent_sha256 = retire.digest().unwrap();
            assert!(receipt.require_replay(&retire).is_err());

            let (rev, features, payload) =
                decode(Kind::ExecutionOwnerReceipt, &raw, EXECUTION_OWNER_FEATURE, 4096).unwrap();
            let mut invalid = payload.to_vec();
            *invalid.last_mut().unwrap() = 2;
            let malformed = encode(Kind::ExecutionOwnerReceipt, rev, features, &invalid, 4096).unwrap();
            assert!(ExecutionOwnerReceipt::decode(&malformed, 4096, 0).is_err());
        }
    }

    #[test]
    fn quality_receipt_binds_its_parent_tenant_token_and_granted_duration() {
        let i = intent(
            "owner",
            ExecutionAction::AcquireQualityRead {
                parent_execution_id: "parent".into(),
                parent_fencing_token: 7,
                tenant_id: "tenant".into(),
                lease_millis: 5000,
            },
        );
        assert_eq!(
            ExecutionOwnerIntent::decode_body(&i.encode_body().unwrap()).unwrap(),
            i
        );
        let r = ExecutionOwnerReceipt {
            operation_id: i.operation_id.clone(),
            intent_sha256: i.digest().unwrap(),
            absolute_deadline: i.absolute_deadline,
            applied_revision: 10,
            owner: i.owner.clone(),
            outcome: ExecutionOwnerOutcome::Anchor {
                anchor: AnchorReceipt {
                    execution_id: i.execution_id.clone(),
                    owner_id: "owner".into(),
                    owner_incarnation: "inc".into(),
                    fencing_token: 8,
                    acquired_at: t(1),
                    expires_at: t(6),
                },
                anchor_version: 1,
                recovery_drain_state: 0,
                retired: false,
                coordinator_work: None,
                query_tenant: Some("tenant".into()),
                publication_revision: Some(9),
                quality_parent: Some(("parent".into(), 7)),
            },
        };
        let raw = r.encode(32768).unwrap();
        let restored = ExecutionOwnerReceipt::decode(&raw, 32768, 1).unwrap();
        assert_eq!(restored, r);
        restored.require_replay(&i).unwrap();
        for test in 0..10 {
            let mut bad = r.clone();
            let ExecutionOwnerOutcome::Anchor {
                anchor,
                query_tenant,
                quality_parent,
                publication_revision,
                ..
            } = &mut bad.outcome
            else {
                unreachable!()
            };
            match test {
                0 => *quality_parent = None,
                1 => *quality_parent = Some(("other".into(), 7)),
                2 => *query_tenant = Some("other".into()),
                3 => anchor.expires_at = t(7),
                4 => *quality_parent = Some(("parent".into(), 8)),
                5 => *query_tenant = None,
                6 => *quality_parent = Some((i.execution_id.clone(), 7)),
                7 => *publication_revision = None,
                8 => *publication_revision = Some(10),
                _ => *publication_revision = Some(u64::MAX),
            }
            if test < 4 {
                bad.encode(32768).unwrap();
                assert!(bad.require_replay(&i).is_err());
            } else {
                assert!(bad.encode(32768).is_err());
            }
        }
    }
    #[test]
    fn claim_receipt_is_exact_bounded_and_not_terminal_bulk() {
        let mut c = intent(
            "a",
            ExecutionAction::ClaimExpired {
                lease_millis: 2000,
                max_batch: 1,
            },
        );
        c.execution_id.clear();
        let route = MetaScopeRoute {
            cluster_incarnation: b"c".to_vec(),
            group_id: b"g".to_vec(),
            scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        };
        let command =
            ExecutionOwnerCommand::from_intent(&c, route, [2; 32], 1, t(10), 1, None).unwrap();
        let raw = command.encode_payload(32768).unwrap();
        assert_eq!(
            ExecutionOwnerCommand::decode_payload(&raw, 1, 32768).unwrap(),
            command
        );
        let receipt = ExecutionOwnerReceipt {
            operation_id: c.operation_id.clone(),
            intent_sha256: c.digest().unwrap(),
            absolute_deadline: c.absolute_deadline,
            applied_revision: 8,
            owner: c.owner.clone(),
            outcome: ExecutionOwnerOutcome::ClaimedExpired { anchors: vec![] },
        };
        assert!(!receipt.is_terminal_bulk());
        assert!(receipt.require_replay(&c).is_ok());
        assert_eq!(
            ExecutionOwnerReceipt::decode(&receipt.encode(32768).unwrap(), 32768, 1).unwrap(),
            receipt
        );
        let mut bad = c.clone();
        bad.execution_id = "execution".into();
        assert!(bad.digest().is_err());
        bad = c.clone();
        bad.action = ExecutionAction::ClaimExpired {
            lease_millis: 2000,
            max_batch: 0,
        };
        assert!(bad.digest().is_err());
    }
    #[test]
    fn coordinator_work_receipt_must_match_original_process_and_lifetime() {
        let grant = ExpectedExecution {
            owner_id: "coordinator".into(),
            owner_incarnation: "inc".into(),
            token: 5,
            version: 9,
        };
        let domain_id = "12345678-1234-4234-9234-123456789abc";
        let reserve = intent(
            "coordinator",
            ExecutionAction::ReserveCoordinatorWork {
                old: grant.clone(),
                domain_id: domain_id.into(),
            },
        );
        assert_eq!(
            ExecutionOwnerIntent::decode_body(&reserve.encode_body().unwrap()).unwrap(),
            reserve
        );
        let marker = CoordinatorWork {
            token: grant.token,
            domain_id: domain_id.into(),
            incarnation_id: grant.owner_incarnation.clone(),
            exited: false,
        };
        let receipt = |work| ExecutionOwnerReceipt {
            operation_id: reserve.operation_id.clone(),
            intent_sha256: reserve.digest().unwrap(),
            absolute_deadline: reserve.absolute_deadline,
            applied_revision: 20,
            owner: reserve.owner.clone(),
            outcome: ExecutionOwnerOutcome::Anchor {
                anchor: AnchorReceipt {
                    execution_id: reserve.execution_id.clone(),
                    owner_id: grant.owner_id.clone(),
                    owner_incarnation: grant.owner_incarnation.clone(),
                    fencing_token: grant.token,
                    acquired_at: t(5),
                    expires_at: t(15),
                },
                anchor_version: grant.version + 1,
                retired: false,
                recovery_drain_state: 0,
                coordinator_work: Some(work),
                quality_parent: None,
                query_tenant: Some("tenant".into()),
                publication_revision: None,
            },
        };
        let accepted = receipt(marker.clone());
        let restored =
            ExecutionOwnerReceipt::decode(&accepted.encode(32768).unwrap(), 32768, 1).unwrap();
        assert_eq!(restored, accepted);
        restored.require_replay(&reserve).unwrap();
        for (version, drain) in [(1, 0), (4, 1), (4, 2)] {
            let mut invalid = accepted.clone();
            let ExecutionOwnerOutcome::Anchor {
                anchor_version,
                recovery_drain_state,
                ..
            } = &mut invalid.outcome
            else {
                unreachable!();
            };
            *anchor_version = version;
            *recovery_drain_state = drain;
            assert!(invalid.encode(32768).is_err());
        }
        for invalid in 0..5 {
            let mut other = marker.clone();
            match invalid {
                0 => other.token += 1,
                1 => other.token -= 1,
                2 => other.incarnation_id = "different".into(),
                3 => other.domain_id = domain_id.to_uppercase(),
                _ => other.domain_id = "00000000-0000-0000-0000-000000000000".into(),
            }
            assert!(receipt(other).encode(32768).is_err());
        }
        let mut exited = marker;
        exited.exited = true;
        let exit_receipt = receipt(exited.clone());
        assert!(exit_receipt.require_replay(&reserve).is_err());
        let exit = intent(
            "coordinator",
            ExecutionAction::ExitCoordinatorWork {
                old: grant.clone(),
                domain_id: domain_id.into(),
            },
        );
        ExecutionOwnerReceipt {
            intent_sha256: exit.digest().unwrap(),
            ..exit_receipt
        }
        .require_replay(&exit)
        .unwrap();
        exited.token -= 1;
        let inherited = receipt(exited);
        inherited.encode(32768).unwrap();
        assert!(inherited.require_replay(&reserve).is_err());
        let acquire = intent(
            "coordinator",
            ExecutionAction::AcquireFresh { lease_millis: 5000 },
        );
        assert!(ExecutionOwnerReceipt {
            intent_sha256: acquire.digest().unwrap(),
            ..inherited
        }
        .require_replay(&acquire)
        .is_err());
    }
    #[test]
    fn exact_original_window_mutation_greatest_and_positive_release() {
        let empty = ExecutionProtection::empty("execution".into()).unwrap();
        let a = ExecutionReadWindow {
            read_id: [1; 16],
            execution_id: "execution".into(),
            protected_until: t(10),
        };
        let b = ExecutionReadWindow {
            read_id: [2; 16],
            execution_id: "execution".into(),
            protected_until: t(12),
        };
        let p = plan_window_mutation(
            "execution",
            &empty,
            &[],
            &WindowMutation::Grant(a.clone()),
            2,
            2,
        )
        .unwrap();
        assert_eq!(p.protection.maximum, Some(t(10)));
        let rows = vec![p.after.clone().unwrap()];
        let mut older = a.clone();
        older.protected_until = t(9);
        let q = plan_window_mutation(
            "execution",
            &p.protection,
            &rows,
            &WindowMutation::Grant(older),
            3,
            2,
        )
        .unwrap();
        assert_eq!(q.after.as_ref().unwrap().1, a);
        let rows = vec![q.after.clone().unwrap()];
        let r = plan_window_mutation(
            "execution",
            &q.protection,
            &rows,
            &WindowMutation::Grant(b.clone()),
            4,
            2,
        )
        .unwrap();
        assert_eq!(r.protection.maximum, Some(t(12)));
        let rows = vec![rows[0].clone(), r.after.clone().unwrap()];
        let q = plan_window_mutation(
            "execution",
            &r.protection,
            &rows,
            &WindowMutation::Release(b.read_id),
            5,
            2,
        )
        .unwrap();
        assert_eq!(q.protection.maximum, Some(t(10)));
        assert_eq!(q.protection.windows, 1);
        let q = plan_window_mutation(
            "execution",
            &q.protection,
            &rows[..1],
            &WindowMutation::Release(a.read_id),
            6,
            2,
        )
        .unwrap();
        assert_eq!(q.protection, empty);
        assert!(plan_window_mutation(
            "execution",
            &empty,
            &[],
            &WindowMutation::Release(a.read_id),
            7,
            2
        )
        .is_err());
    }
}

/// Canonical directed fixture, never a current provider receipt issuer.
#[cfg(test)]
pub(crate) fn fixture_bulk_capacity(
    op: Vec<u8>,
    digest: [u8; 32],
    revision: u64,
    deadline: InstantValue,
) -> state::OperationReceipt {
    state::OperationReceipt::ExecutionOwner(ExecutionOwnerReceipt {
        operation_id: op,
        intent_sha256: digest,
        applied_revision: revision,
        absolute_deadline: deadline,
        owner: CoordinatorFence {
            identity: coordinator::CoordinatorIdentity {
                coordinator_id: "owner".into(),
                incarnation: "inc".into(),
            },
            generation: 1,
            token: 1,
        },
        outcome: ExecutionOwnerOutcome::OwnedLeaseCapacity,
    })
}

#[cfg(test)]
mod global_snapshot_tokens {
    use super::*;
    #[test]
    fn current_root_and_ordinary_tokens_share_one_exact_uniqueness_relation() {
        let (initial, root) = ExecutionTokenHighwater::initial().issue().unwrap();
        let (selected, ordinary) = initial.issue().unwrap();
        let (mut set, mut wrong) = (
            std::collections::BTreeSet::new(),
            std::collections::BTreeSet::new(),
        );
        selected.require_unique_current(root, &mut set).unwrap();
        selected.require_unique_current(ordinary, &mut set).unwrap();
        assert!(selected.require_unique_current(root, &mut set).is_err());
        assert!(selected.require_unique_current(ordinary, &mut set).is_err());
        assert!(selected.require_unique_current(0, &mut wrong).is_err());
        assert!(selected
            .require_unique_current(ordinary + 1, &mut wrong)
            .is_err());
        assert!(wrong.is_empty());
        assert_eq!(set.len(), 2);
    }
}

/// Maximum committed bulk receipt payload that is serviceable by the canonical direct 8MiB response.
pub const MAX_EXECUTION_RECEIPT_PAYLOAD: usize = 1024 * 1024;
