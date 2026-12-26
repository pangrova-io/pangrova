//! Canonical bounded current/pending recovery authority versions in the same
//! original role/grant cell. No additional key, permission, or historical
//! authority. Promotion is a pure plan consumed by the actual Stage16 batch.
use crate::{
    command::{framed, opaque, read_frame, MetaScopeRoute},
    scope::recovery::release::ScopeRecoveryQualified,
    snapshot::grant::{SnapshotInstallGrant, FEATURE_SNAPSHOT_INSTALL_GRANT},
    snapshot::role::{SnapshotArchiveAdminRole, INSTALL},
    storage::{self, CodecError, Cursor, Kind, PersistedLogId},
};
use meta_common::digest::sha256 as hash;
const MAX_CELL_PAYLOAD: usize = 54 * 1024;
fn bad() -> CodecError {
    CodecError::Inconsistent
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryAttemptIdentity {
    pub pending_scope_id: Vec<u8>,
    pub created: PersistedLogId,
}
impl RecoveryAttemptIdentity {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.pending_scope_id)?;
        if self.pending_scope_id == crate::root::directory::ROOT_DIRECTORY_SCOPE
            || self.created.index == 0
        {
            return Err(bad());
        }
        framed(p, &self.pending_scope_id)?;
        self.created.append_payload(p);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            pending_scope_id: read_frame(r, 128)?,
            created: PersistedLogId::read_payload(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
/// Distinct ordinary scoped authority witness, never a recovery-floor
/// credential. Exact original activation and immutable target policy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScopedArchiveAuthority {
    pub activated: PersistedLogId,
    pub qualification_sha256: [u8; 32],
    pub policy_config_sha256: [u8; 32],
}
impl ScopedArchiveAuthority {
    pub fn from_selected(
        q: &ScopeRecoveryQualified,
        route: &crate::root::directory::ScopeRoute,
        policy: &crate::receipt::archive::retention::ArchiveRetentionPolicy,
        budget: &crate::state::ReceiptBudget,
        prior: PersistedLogId,
    ) -> Result<Self, CodecError> {
        q.require_route(route, prior)?;
        if policy.scope_id != q.route.scope_id {
            return Err(bad());
        }
        Ok(Self {
            activated: q.activated,
            qualification_sha256: hash(&q.encode()?),
            policy_config_sha256: policy.authority_config_sha256(budget)?,
        })
    }
    pub fn require_current(
        &self,
        q: &ScopeRecoveryQualified,
        route: &crate::root::directory::ScopeRoute,
        policy: &crate::receipt::archive::retention::ArchiveRetentionPolicy,
        budget: &crate::state::ReceiptBudget,
        prior: PersistedLogId,
    ) -> Result<(), CodecError> {
        if &Self::from_selected(q, route, policy, budget, prior)? != self {
            return Err(bad());
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.activated.index == 0
            || [self.qualification_sha256, self.policy_config_sha256].contains(&[0; 32])
        {
            return Err(bad());
        }
        self.activated.append_payload(p);
        p.extend(self.qualification_sha256);
        p.extend(self.policy_config_sha256);
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            activated: PersistedLogId::read_payload(r)?,
            qualification_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            policy_config_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RecoveryVersionUse {
    Ordinary,
    RootOrdinary,
    ScopedOrdinary(ScopedArchiveAuthority),
    Pending(RecoveryAttemptIdentity),
    Qualified {
        attempt: RecoveryAttemptIdentity,
        floor: PersistedLogId,
        activation: PersistedLogId,
        proof_sha256: [u8; 32],
    },
    PendingAdvance(crate::group::floor::advance::FloorAdvanceAttempt),
    QualifiedAdvance {
        attempt: crate::group::floor::advance::FloorAdvanceAttempt,
        floor: PersistedLogId,
        activation: PersistedLogId,
        proof_sha256: [u8; 32],
    },
}
impl RecoveryVersionUse {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Ordinary => p.push(1),
            Self::RootOrdinary => p.push(5),
            Self::PendingAdvance(a) => {
                p.push(6);
                a.append(p)?
            }
            Self::QualifiedAdvance {
                attempt,
                floor,
                activation,
                proof_sha256,
            } => {
                if !attempt.created.at_or_before(*floor)
                    || attempt.created.index >= floor.index
                    || !floor.at_or_before(*activation)
                    || floor.index >= activation.index
                    || *proof_sha256 == [0; 32]
                {
                    return Err(bad());
                }
                p.push(7);
                attempt.append(p)?;
                floor.append_payload(p);
                activation.append_payload(p);
                p.extend(proof_sha256);
            }
            Self::ScopedOrdinary(w) => {
                p.push(4);
                w.append(p)?
            }
            Self::Pending(a) => {
                p.push(2);
                a.append(p)?
            }
            Self::Qualified {
                attempt,
                floor,
                activation,
                proof_sha256,
            } => {
                if !attempt.created.at_or_before(*floor)
                    || attempt.created.index >= floor.index
                    || !floor.at_or_before(*activation)
                    || floor.index >= activation.index
                    || *proof_sha256 == [0; 32]
                {
                    return Err(bad());
                }
                p.push(3);
                attempt.append(p)?;
                floor.append_payload(p);
                activation.append_payload(p);
                p.extend(proof_sha256);
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = match r.u8()? {
            1 => Self::Ordinary,
            5 => Self::RootOrdinary,
            6 => Self::PendingAdvance(crate::group::floor::advance::FloorAdvanceAttempt::read(r)?),
            7 => Self::QualifiedAdvance {
                attempt: crate::group::floor::advance::FloorAdvanceAttempt::read(r)?,
                floor: PersistedLogId::read_payload(r)?,
                activation: PersistedLogId::read_payload(r)?,
                proof_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            },
            2 => Self::Pending(RecoveryAttemptIdentity::read(r)?),
            4 => Self::ScopedOrdinary(ScopedArchiveAuthority::read(r)?),
            3 => Self::Qualified {
                attempt: RecoveryAttemptIdentity::read(r)?,
                floor: PersistedLogId::read_payload(r)?,
                activation: PersistedLogId::read_payload(r)?,
                proof_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            },
            _ => return Err(CodecError::Kind),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn exact_recovery_floor(&self) -> Option<PersistedLogId> {
        match self {
            Self::Qualified { floor, .. } | Self::QualifiedAdvance { floor, .. } => Some(*floor),
            _ => None,
        }
    }
}
/// Exact original immutable role/grant version. The version hash excludes the
/// mutable cell wrapper and qualification transition only; grant containment
/// binds the immutable role bytes and the separate exact use below.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryVersion<T> {
    pub usage: RecoveryVersionUse,
    pub record: T,
}
pub trait RecoveryRecord: Clone + Eq {
    const KIND: Kind;
    fn route(&self) -> &MetaScopeRoute;
    fn encode_record(&self) -> Result<Vec<u8>, CodecError>;
    fn decode_record(raw: &[u8]) -> Result<Self, CodecError>;
    fn revision(&self) -> PersistedLogId;
    fn issued(&self) -> PersistedLogId;
    fn active(&self) -> bool;
    fn recovery_only(&self) -> bool;
    fn same_slot(&self, other: &Self) -> bool;
    fn actor_execution(&self) -> &str;
}
impl RecoveryRecord for SnapshotArchiveAdminRole {
    const KIND: Kind = Kind::SnapshotArchiveAdminRole;
    fn route(&self) -> &MetaScopeRoute {
        &self.route
    }
    fn encode_record(&self) -> Result<Vec<u8>, CodecError> {
        self.encode()
    }
    fn decode_record(r: &[u8]) -> Result<Self, CodecError> {
        Self::decode(r)
    }
    fn revision(&self) -> PersistedLogId {
        self.last_change
    }
    fn issued(&self) -> PersistedLogId {
        self.issued_at
    }
    fn active(&self) -> bool {
        self.active
    }
    fn recovery_only(&self) -> bool {
        self.capabilities == INSTALL
    }
    fn same_slot(&self, o: &Self) -> bool {
        self.route == o.route
    }
    fn actor_execution(&self) -> &str {
        &self.actor.execution_id
    }
}
impl RecoveryRecord for SnapshotInstallGrant {
    const KIND: Kind = Kind::SnapshotInstallGrant;
    fn route(&self) -> &MetaScopeRoute {
        &self.route
    }
    fn encode_record(&self) -> Result<Vec<u8>, CodecError> {
        self.encode()
    }
    fn decode_record(r: &[u8]) -> Result<Self, CodecError> {
        Self::decode(r)
    }
    fn revision(&self) -> PersistedLogId {
        self.last_change_log
    }
    fn issued(&self) -> PersistedLogId {
        self.issued_log
    }
    fn active(&self) -> bool {
        self.active
    }
    fn recovery_only(&self) -> bool {
        true
    }
    fn same_slot(&self, o: &Self) -> bool {
        self.route == o.route && self.target.node_id == o.target.node_id
    }
    fn actor_execution(&self) -> &str {
        &self.actor.execution_id
    }
}
impl<T: RecoveryRecord> RecoveryVersion<T> {
    fn validate(&self) -> Result<(), CodecError> {
        self.record.encode_record()?;
        self.usage.append(&mut Vec::new())?;
        match &self.usage {
            RecoveryVersionUse::Ordinary | RecoveryVersionUse::RootOrdinary => {
                if self.record.route().scope_id != crate::root::directory::ROOT_DIRECTORY_SCOPE {
                    return Err(bad());
                }
            }
            RecoveryVersionUse::ScopedOrdinary(w) => {
                if self.record.route().scope_id == crate::root::directory::ROOT_DIRECTORY_SCOPE
                    || self.record.actor_execution()
                        != crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID
                    || !w.activated.at_or_before(self.record.issued())
                {
                    return Err(bad());
                }
            }
            RecoveryVersionUse::Pending(a) | RecoveryVersionUse::Qualified { attempt: a, .. } => {
                if !self.record.recovery_only()
                    || !a.created.at_or_before(self.record.issued())
                    || a.created.index >= self.record.issued().index
                {
                    return Err(bad());
                }
            }
            RecoveryVersionUse::PendingAdvance(a)
            | RecoveryVersionUse::QualifiedAdvance { attempt: a, .. } => {
                if !self.record.recovery_only()
                    || !a.created.at_or_before(self.record.issued())
                    || a.created.index >= self.record.issued().index
                    || self.record.actor_execution()
                        != crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID
                {
                    return Err(bad());
                }
            }
        }
        if let RecoveryVersionUse::Qualified {
            floor, activation, ..
        }
        | RecoveryVersionUse::QualifiedAdvance {
            floor, activation, ..
        } = &self.usage
        {
            if !self.record.issued().at_or_before(*floor)
                || !self.record.revision().at_or_before(*activation)
            {
                return Err(bad());
            }
        }
        Ok(())
    }
    pub fn record_sha256(&self) -> Result<[u8; 32], CodecError> {
        self.validate()?;
        Ok(hash(&self.record.encode_record()?))
    }
    fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.usage.append(out)?;
        framed(out, &self.record.encode_record()?)?;
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let usage = RecoveryVersionUse::read(r)?;
        let record = T::decode_record(&read_frame(r, 17 * 1024)?)?;
        let v = Self { usage, record };
        v.validate()?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoverySlots<T> {
    pub revision: PersistedLogId,
    pub current: Option<RecoveryVersion<T>>,
    pub pending: Option<RecoveryVersion<T>>,
    pub ordinary: Option<RecoveryVersion<T>>,
}
pub type RecoveryRoleSlots = RecoverySlots<SnapshotArchiveAdminRole>;
pub type RecoveryGrantSlots = RecoverySlots<SnapshotInstallGrant>;
impl<T: RecoveryRecord> RecoverySlots<T> {
    fn payload(&self) -> Result<Vec<u8>, CodecError> {
        if self.revision.index == 0
            || self.current.is_none() && self.pending.is_none() && self.ordinary.is_none()
        {
            return Err(bad());
        }
        if self.current.as_ref().is_some_and(|v| {
            matches!(
                v.usage,
                RecoveryVersionUse::Pending(_)
                    | RecoveryVersionUse::PendingAdvance(_)
                    | RecoveryVersionUse::RootOrdinary
                    | RecoveryVersionUse::ScopedOrdinary(_)
            )
        }) || self.pending.as_ref().is_some_and(|v| {
            !matches!(
                v.usage,
                RecoveryVersionUse::Pending(_) | RecoveryVersionUse::PendingAdvance(_)
            )
        }) || self.ordinary.as_ref().is_some_and(|v| {
            !matches!(
                v.usage,
                RecoveryVersionUse::ScopedOrdinary(_) | RecoveryVersionUse::RootOrdinary
            )
        }) {
            return Err(bad());
        }
        if let Some(o) = &self.ordinary {
            for v in self.current.iter().chain(self.pending.iter()) {
                if !o.record.same_slot(&v.record) {
                    return Err(bad());
                }
            }
        }
        if let (Some(a), Some(b)) = (&self.current, &self.pending) {
            if !a.record.same_slot(&b.record)
                || !a.record.revision().at_or_before(b.record.issued())
                || a.record.revision().index >= b.record.issued().index
            {
                return Err(bad());
            }
        }
        let mut p = Vec::new();
        self.revision.append_payload(&mut p);
        for v in [&self.current, &self.pending, &self.ordinary] {
            match v {
                None => p.push(0),
                Some(v) => {
                    if !v.record.revision().at_or_before(self.revision) {
                        return Err(bad());
                    }
                    p.push(1);
                    v.append(&mut p)?
                }
            }
        }
        if p.len() > MAX_CELL_PAYLOAD {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        storage::encode(
            T::KIND,
            self.revision.index,
            FEATURE_SNAPSHOT_INSTALL_GRANT,
            &self.payload()?,
            MAX_CELL_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, feature, p) = storage::decode(
            T::KIND,
            bytes,
            FEATURE_SNAPSHOT_INSTALL_GRANT,
            MAX_CELL_PAYLOAD,
        )?;
        if feature != FEATURE_SNAPSHOT_INSTALL_GRANT {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let revision = PersistedLogId::read_payload(&mut r)?;
        let mut slot = || match r.u8()? {
            0 => Ok(None),
            1 => Ok(Some(RecoveryVersion::read(&mut r)?)),
            _ => Err(CodecError::Kind),
        };
        let current = slot()?;
        let pending = slot()?;
        let ordinary = slot()?;
        r.finish()?;
        let v = Self {
            revision,
            current,
            pending,
            ordinary,
        };
        if rev != revision.index || v.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn max_encoded_bytes() -> Result<usize, CodecError> {
        storage::max_encoded_envelope_bytes(MAX_CELL_PAYLOAD)
    }
    pub fn new_current(record: T, at: PersistedLogId) -> Result<Self, CodecError> {
        if record.revision() != at {
            return Err(bad());
        }
        let out = Self {
            revision: at,
            current: Some(RecoveryVersion {
                usage: RecoveryVersionUse::Ordinary,
                record,
            }),
            pending: None,
            ordinary: None,
        };
        out.payload()?;
        Ok(out)
    }
    pub fn new_pending(
        attempt: RecoveryAttemptIdentity,
        record: T,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        if record.revision() != at || !record.active() || !record.recovery_only() {
            return Err(bad());
        }
        let out = Self {
            revision: at,
            current: None,
            pending: Some(RecoveryVersion {
                usage: RecoveryVersionUse::Pending(attempt),
                record,
            }),
            ordinary: None,
        };
        out.payload()?;
        Ok(out)
    }
    pub fn replace_current(&self, record: T, at: PersistedLogId) -> Result<Self, CodecError> {
        self.payload()?;
        let old = self.current.as_ref().ok_or_else(bad)?;
        if old.usage != RecoveryVersionUse::Ordinary
            || self.pending.is_some()
            || self.ordinary.is_some()
            || !old.record.same_slot(&record)
            || !self.revision.at_or_before(at)
            || self.revision.index >= at.index
        {
            return Err(bad());
        }
        Self::new_current(record, at)
    }
    pub fn stage_pending(
        &self,
        attempt: RecoveryAttemptIdentity,
        record: T,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.payload()?;
        if !self.revision.at_or_before(at)
            || self.revision.index >= at.index
            || record.revision() != at
            || !record.active()
            || !record.recovery_only()
        {
            return Err(bad());
        }
        if let Some(old) = &self.pending {
            if old.usage != RecoveryVersionUse::Pending(attempt.clone())
                || !old.record.same_slot(&record)
            {
                return Err(bad());
            }
        }
        let out = Self {
            revision: at,
            current: self.current.clone(),
            pending: Some(RecoveryVersion {
                usage: RecoveryVersionUse::Pending(attempt),
                record,
            }),
            ordinary: self.ordinary.clone(),
        };
        out.payload()?;
        Ok(out)
    }
    pub fn scoped_ordinary(&self) -> Result<&RecoveryVersion<T>, CodecError> {
        self.payload()?;
        let v = self.ordinary.as_ref().ok_or_else(bad)?;
        if !v.record.active() || !matches!(v.usage, RecoveryVersionUse::ScopedOrdinary(_)) {
            return Err(bad());
        }
        Ok(v)
    }
    pub fn new_scoped_grant(
        witness: ScopedArchiveAuthority,
        record: T,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        if T::KIND != Kind::SnapshotInstallGrant || record.revision() != at {
            return Err(bad());
        }
        let out = Self {
            revision: at,
            current: None,
            pending: None,
            ordinary: Some(RecoveryVersion {
                usage: RecoveryVersionUse::ScopedOrdinary(witness),
                record,
            }),
        };
        out.payload()?;
        Ok(out)
    }
    pub fn replace_scoped_ordinary(
        &self,
        witness: ScopedArchiveAuthority,
        record: T,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.payload()?;
        if record.revision() != at
            || !self.revision.at_or_before(at)
            || self.revision.index >= at.index
            || match self.current.as_ref() {
                Some(v) => {
                    !matches!(
                        v.usage,
                        RecoveryVersionUse::Qualified { .. }
                            | RecoveryVersionUse::QualifiedAdvance { .. }
                    ) || !v.record.same_slot(&record)
                }
                None => T::KIND != Kind::SnapshotInstallGrant,
            }
            || self
                .ordinary
                .as_ref()
                .is_some_and(|v| !v.record.same_slot(&record))
        {
            return Err(bad());
        }
        let out = Self {
            revision: at,
            current: self.current.clone(),
            pending: self.pending.clone(),
            ordinary: Some(RecoveryVersion {
                usage: RecoveryVersionUse::ScopedOrdinary(witness),
                record,
            }),
        };
        out.payload()?;
        Ok(out)
    }
    pub fn pending_for(
        &self,
        attempt: &RecoveryAttemptIdentity,
    ) -> Result<&RecoveryVersion<T>, CodecError> {
        self.payload()?;
        let v = self.pending.as_ref().ok_or_else(bad)?;
        if v.usage != RecoveryVersionUse::Pending(attempt.clone()) || !v.record.active() {
            return Err(bad());
        }
        Ok(v)
    }
    /// Does not authorize promotion; actual Stage16 must first prove the complete
    /// same selected role/grant roster and provider floor under one raw CAS.
    pub fn promote(
        &self,
        qualified: &ScopeRecoveryQualified,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        qualified.validate()?;
        self.payload()?;
        if at != qualified.activated
            || !self.revision.at_or_before(at)
            || self.revision.index >= at.index
        {
            return Err(bad());
        }
        let attempt = RecoveryAttemptIdentity {
            pending_scope_id: qualified.route.scope_id.clone(),
            created: qualified.created,
        };
        let pending = self.pending_for(&attempt)?;
        if pending.record.route().cluster_incarnation != qualified.route.cluster_incarnation
            || pending.record.route().group_id != qualified.route.group_id
            || !pending
                .record
                .issued()
                .at_or_before(qualified.floor_applied)
        {
            return Err(bad());
        }
        let out = Self {
            revision: at,
            current: Some(RecoveryVersion {
                usage: RecoveryVersionUse::Qualified {
                    attempt,
                    floor: qualified.floor_applied,
                    activation: at,
                    proof_sha256: qualified.proof_sha256,
                },
                record: pending.record.clone(),
            }),
            pending: None,
            ordinary: self.ordinary.clone(),
        };
        out.payload()?;
        Ok(out)
    }
    /// Pending maintenance never replaces the prior qualified role/grant.
    pub fn stage_floor_pending(
        &self,
        attempt: crate::group::floor::advance::FloorAdvanceAttempt,
        record: T,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.payload()?;
        let old = self.current.as_ref().ok_or_else(bad)?;
        if !self.revision.at_or_before(at)
            || self.revision.index >= at.index
            || record.revision() != at
            || !record.active()
            || !record.recovery_only()
            || !old.record.same_slot(&record)
            || self.pending.as_ref().is_some_and(|v| {
                v.usage != RecoveryVersionUse::PendingAdvance(attempt.clone())
                    || !v.record.same_slot(&record)
            })
        {
            return Err(bad());
        }
        let out = Self {
            revision: at,
            current: self.current.clone(),
            pending: Some(RecoveryVersion {
                usage: RecoveryVersionUse::PendingAdvance(attempt),
                record,
            }),
            ordinary: self.ordinary.clone(),
        };
        out.payload()?;
        Ok(out)
    }
    /// Exact cancellation of only the selected pending maintenance version;
    /// never erase or synthesize a current qualified/ordinary version.
    pub fn cancel_floor_pending(
        &self,
        attempt: &crate::group::floor::advance::FloorAdvanceAttempt,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.payload()?;
        if !self.revision.at_or_before(at)
            || self.revision.index >= at.index
            || self.current.is_none()
            || self
                .pending
                .as_ref()
                .is_none_or(|v| v.usage != RecoveryVersionUse::PendingAdvance(attempt.clone()))
        {
            return Err(bad());
        }
        let out = Self {
            revision: at,
            current: self.current.clone(),
            pending: None,
            ordinary: self.ordinary.clone(),
        };
        out.payload()?;
        Ok(out)
    }
    pub fn pending_floor(
        &self,
        attempt: &crate::group::floor::advance::FloorAdvanceAttempt,
    ) -> Result<&RecoveryVersion<T>, CodecError> {
        self.payload()?;
        let v = self.pending.as_ref().ok_or_else(bad)?;
        if v.usage != RecoveryVersionUse::PendingAdvance(attempt.clone()) || !v.record.active() {
            return Err(bad());
        }
        Ok(v)
    }
    /// The actual one-group Release CAS must prove the selected old floor, new
    /// pending identity, complete current all-voter roster and provider proof.
    pub fn promote_floor(
        &self,
        attempt: &crate::group::floor::advance::FloorAdvanceAttempt,
        old_floor: PersistedLogId,
        new_floor: PersistedLogId,
        proof_sha256: [u8; 32],
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.payload()?;
        if !old_floor.at_or_before(new_floor)
            || old_floor.index >= new_floor.index
            || !self.revision.at_or_before(at)
            || self.revision.index >= at.index
        {
            return Err(bad());
        }
        let old = self.current.as_ref().ok_or_else(bad)?;
        let pending = self.pending_floor(attempt)?;
        if !pending.record.revision().at_or_before(new_floor) {
            return Err(bad());
        }
        let ordinary = if old.usage == RecoveryVersionUse::Ordinary {
            if old.record.route().scope_id != crate::root::directory::ROOT_DIRECTORY_SCOPE {
                return Err(bad());
            }
            self.ordinary.clone().or_else(|| {
                Some(RecoveryVersion {
                    usage: RecoveryVersionUse::RootOrdinary,
                    record: old.record.clone(),
                })
            })
        } else {
            if old.usage.exact_recovery_floor() != Some(old_floor) {
                return Err(bad());
            }
            self.ordinary.clone()
        };
        let out = Self {
            revision: at,
            current: Some(RecoveryVersion {
                usage: RecoveryVersionUse::QualifiedAdvance {
                    attempt: attempt.clone(),
                    floor: new_floor,
                    activation: at,
                    proof_sha256,
                },
                record: pending.record.clone(),
            }),
            pending: None,
            ordinary,
        };
        out.payload()?;
        Ok(out)
    }
    pub fn root_ordinary(&self) -> Result<&RecoveryVersion<T>, CodecError> {
        self.payload()?;
        let v = self.ordinary.as_ref().ok_or_else(bad)?;
        if v.usage != RecoveryVersionUse::RootOrdinary || !v.record.active() {
            return Err(bad());
        }
        Ok(v)
    }
    /// Explicit signed post-release recovery, implemented only for the root
    /// role (never a voter grant). Preserve current qualified or initial root
    /// recovery evidence and all pending custody exactly.
    pub fn emergency_root_role(&self, record: T, at: PersistedLogId) -> Result<Self, CodecError> {
        self.payload()?;
        let current = self.current.as_ref().ok_or_else(bad)?;
        if T::KIND != Kind::SnapshotArchiveAdminRole
            || current.record.route().scope_id != crate::root::directory::ROOT_DIRECTORY_SCOPE
            || !current.record.same_slot(&record)
            || !record.active()
            || record.revision() != at
            || !self.revision.at_or_before(at)
            || self.revision.index >= at.index
        {
            return Err(bad());
        }
        let out = Self {
            revision: at,
            current: self.current.clone(),
            pending: self.pending.clone(),
            ordinary: Some(RecoveryVersion {
                usage: RecoveryVersionUse::RootOrdinary,
                record,
            }),
        };
        out.payload()?;
        Ok(out)
    }
    pub fn replace_root_ordinary(&self, record: T, at: PersistedLogId) -> Result<Self, CodecError> {
        self.payload()?;
        let current = self.current.as_ref().ok_or_else(bad)?;
        if !matches!(
            current.usage,
            RecoveryVersionUse::Qualified { .. } | RecoveryVersionUse::QualifiedAdvance { .. }
        ) || current.record.route().scope_id != crate::root::directory::ROOT_DIRECTORY_SCOPE
            || !current.record.same_slot(&record)
            || self.ordinary.as_ref().is_some_and(|old| {
                old.usage != RecoveryVersionUse::RootOrdinary || !old.record.same_slot(&record)
            })
            || record.revision() != at
            || !self.revision.at_or_before(at)
            || self.revision.index >= at.index
        {
            return Err(bad());
        }
        let out = Self {
            revision: at,
            current: self.current.clone(),
            pending: self.pending.clone(),
            ordinary: Some(RecoveryVersion {
                usage: RecoveryVersionUse::RootOrdinary,
                record,
            }),
        };
        out.payload()?;
        Ok(out)
    }
    pub fn current_for_floor(
        &self,
        floor: PersistedLogId,
    ) -> Result<&RecoveryVersion<T>, CodecError> {
        self.payload()?;
        let v = self.current.as_ref().ok_or_else(bad)?;
        if !v.record.active() || v.usage.exact_recovery_floor() != Some(floor) {
            return Err(bad());
        }
        Ok(v)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{command::InstantValue, receipt::archive::transfer::ArchiveActor};
    fn id(index: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        }
    }
    fn t(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    fn route(scope: &[u8], revision: u64) -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: scope.to_vec(),
            directory_revision: revision,
            owner_epoch: 1,
            authority_epoch: 1,
        }
    }
    fn role(r: MetaScopeRoute, i: u64) -> SnapshotArchiveAdminRole {
        SnapshotArchiveAdminRole {
            route: r,
            credential_sha256: [1; 32],
            actor: ArchiveActor {
                execution_id: "root-admin".into(),
                owner_id: "owner".into(),
                owner_incarnation: "inc".into(),
                fencing_token: 2,
            },
            root_route_sha256: [2; 32],
            target_route_sha256: [3; 32],
            group_sha256: [4; 32],
            root_actor_sha256: [5; 32],
            root_membership: id(1),
            issued_at: id(i),
            last_change: id(i),
            last_intent_sha256: [6; 32],
            epoch: i,
            capabilities: INSTALL,
            issued_clock: t(1),
            expires_at: t(100),
            active: true,
        }
    }
    #[test]
    fn floor_advance_preserves_root_original_ordinary_and_old_floor_until_promotion() {
        let r = route(crate::root::directory::ROOT_DIRECTORY_SCOPE, 1);
        let mut original = role(r.clone(), 3);
        original.actor.execution_id = crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID.into();
        original.capabilities = INSTALL | crate::snapshot::role::RETENTION;
        let old = RecoveryRoleSlots::new_current(original.clone(), id(3)).unwrap();
        let attempt = crate::group::floor::advance::FloorAdvanceAttempt {
            created: id(8),
            pending_sha256: [9; 32],
        };
        let mut pending = role(r.clone(), 9);
        pending.actor.execution_id = crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID.into();
        let staged = old
            .stage_floor_pending(attempt.clone(), pending.clone(), id(9))
            .unwrap();
        assert_eq!(staged.current, old.current);
        assert!(staged.root_ordinary().is_err());
        assert!(staged
            .promote_floor(&attempt, id(6), id(8), [10; 32], id(12))
            .is_err());
        let promoted = staged
            .promote_floor(&attempt, id(6), id(10), [10; 32], id(12))
            .unwrap();
        assert_eq!(promoted.current_for_floor(id(10)).unwrap().record, pending);
        assert_eq!(promoted.root_ordinary().unwrap().record, original);
        assert!(promoted.current_for_floor(id(6)).is_err());
        let mut renewal = role(r, 13);
        renewal.actor.execution_id = crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID.into();
        renewal.capabilities = INSTALL | crate::snapshot::role::RETENTION;
        let next = promoted.replace_root_ordinary(renewal, id(13)).unwrap();
        assert_eq!(next.current, promoted.current);
        assert_eq!(
            RecoveryRoleSlots::decode(&next.encode().unwrap()).unwrap(),
            next
        );
    }
    #[test]
    fn scoped_ordinary_role_is_separate_and_does_not_replace_proven_floor() {
        let r = route(b"system/old-scope", 2);
        let attempt = RecoveryAttemptIdentity {
            pending_scope_id: r.scope_id.clone(),
            created: id(2),
        };
        let q = ScopeRecoveryQualified {
            route: r.clone(),
            created: id(2),
            activated: id(5),
            floor_applied: id(4),
            membership: id(1),
            stable_route_sha256: [7; 32],
            proof_sha256: [8; 32],
            retained_through: t(100),
            authorization_valid_through: t(90),
        };
        let mut recovery = role(r.clone(), 3);
        recovery.actor.execution_id = crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID.into();
        let old = RecoveryRoleSlots::new_pending(attempt, recovery, id(3))
            .unwrap()
            .promote(&q, id(5))
            .unwrap();
        let witness = ScopedArchiveAuthority {
            activated: id(5),
            qualification_sha256: [4; 32],
            policy_config_sha256: [5; 32],
        };
        let mut ordinary = role(r, 6);
        ordinary.actor.execution_id = crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID.into();
        ordinary.capabilities = crate::snapshot::role::RETENTION | INSTALL;
        let next = old
            .replace_scoped_ordinary(witness.clone(), ordinary.clone(), id(6))
            .unwrap();
        assert_eq!(next.current, old.current);
        assert!(next.current_for_floor(id(4)).is_ok());
        assert_eq!(next.scoped_ordinary().unwrap().record, ordinary);
        assert_eq!(
            RecoveryRoleSlots::decode(&next.encode().unwrap()).unwrap(),
            next
        );
        ordinary.active = false;
        ordinary.last_change = id(7);
        ordinary.last_intent_sha256 = [6; 32];
        let revoked = next
            .replace_scoped_ordinary(witness, ordinary, id(7))
            .unwrap();
        assert!(revoked.scoped_ordinary().is_err());
        assert_eq!(revoked.current, old.current);
        assert!(revoked.current_for_floor(id(4)).is_ok());
    }
    #[test]
    fn exact_old_floor_remains_while_new_scope_stages_and_promotes() {
        let r = route(b"system/old-scope", 2);
        let old_attempt = RecoveryAttemptIdentity {
            pending_scope_id: r.scope_id.clone(),
            created: id(2),
        };
        let old = RecoveryRoleSlots {
            revision: id(7),
            current: Some(RecoveryVersion {
                usage: RecoveryVersionUse::Qualified {
                    attempt: old_attempt,
                    floor: id(5),
                    activation: id(7),
                    proof_sha256: [7; 32],
                },
                record: role(r.clone(), 3),
            }),
            pending: None,
            ordinary: None,
        };
        let actual = RecoveryRoleSlots::decode(&old.encode().unwrap()).unwrap();
        assert_eq!(actual, old);
        let new_attempt = RecoveryAttemptIdentity {
            pending_scope_id: b"system/new-scope".to_vec(),
            created: id(8),
        };
        let mut staged = old
            .stage_pending(new_attempt.clone(), role(r.clone(), 9), id(9))
            .unwrap();
        assert_eq!(
            staged.current_for_floor(id(5)).unwrap(),
            old.current.as_ref().unwrap()
        );
        assert!(staged.current_for_floor(id(10)).is_err());
        assert_eq!(
            staged.pending_for(&new_attempt).unwrap().record.issued_at,
            id(9)
        );
        let mut wrong = new_attempt.clone();
        wrong.created = id(7);
        assert!(staged.pending_for(&wrong).is_err());
        assert!(staged
            .stage_pending(wrong, role(r.clone(), 10), id(10))
            .is_err());
        let mut illegal = role(r.clone(), 10);
        illegal.capabilities |= crate::snapshot::role::RETENTION;
        assert!(staged
            .stage_pending(new_attempt.clone(), illegal, id(10))
            .is_err());
        let proof = ScopeRecoveryQualified {
            route: route(&new_attempt.pending_scope_id, 8),
            created: id(8),
            activated: id(12),
            floor_applied: id(11),
            membership: id(1),
            stable_route_sha256: [8; 32],
            proof_sha256: [9; 32],
            retained_through: t(100),
            authorization_valid_through: t(90),
        };
        let promoted = staged.promote(&proof, id(12)).unwrap();
        assert!(promoted.pending.is_none());
        assert!(promoted.current_for_floor(id(5)).is_err());
        assert_eq!(
            promoted.current_for_floor(id(11)).unwrap().record.issued_at,
            id(9)
        );
        staged.pending.as_mut().unwrap().record.capabilities |= crate::snapshot::role::RETENTION;
        assert!(staged.encode().is_err());
    }
}
