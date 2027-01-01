//! Original durable QUEUED query journal acceptance and unique principal/key.
//! Current metadata is bounded; full original event/receipt bytes are external
//! exact immutable objects. These values never mint original provider VERIFY,
//! initial accepted event, current execution ownership or terminal evidence.
mod closure;
mod custody;
pub use custody::{QueryWriteDraft, WriteCustody, WriteFrame, WriteReferences};
mod write;
use crate::{
    command::{InstantValue, MetaScopeRoute, framed, read_frame},
    index::Hash,
    journal::provider::QueryJournalProviderPolicy,
    object::transfer::{OriginalTransferCuts, OriginalTransferPhase},
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    root::directory::EXECUTION_OWNER_SCOPE,
    source::input::FrameTransferPhase,
    source::publication::{CurrentDdlOwner, DdlExecutionOwner},
    source::query::{OriginalQueryAdmission, QueryOrigin},
    source::session::{SqlOwner, SqlProperty},
    state::generation_prefix,
    storage::{self, CodecError, Cursor, Kind, PersistedLogId},
};
pub use closure::ScheduledQualityClosure;
use sha2::{Digest, Sha256};
pub use write::{JournalWriteCommit, VerifiedWriteCommit};

pub const FEATURE_QUERY_JOURNAL: u64 = 1024;
pub const MAX_ACCEPTANCE_RECORD_BYTES: usize = 16 * 1024;
const ACCEPTANCE_TAG: u8 = 58;
const IDEMPOTENCY_TAG: u8 = 59;

fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn event_id(r: &mut Cursor<'_>) -> Result<[u8; 16], CodecError> {
    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)
}
fn flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}
fn nonzero(v: &Hash) -> Result<(), CodecError> {
    if *v == [0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}
fn text(p: &mut Vec<u8>, v: &str) -> Result<(), CodecError> {
    if v.trim().is_empty() || v.contains('\0') || v.encode_utf16().count() > 512 {
        return Err(CodecError::Bounds);
    }
    framed(p, v.as_bytes())
}
fn read_text(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let v = String::from_utf8(read_frame(r, 2048)?).map_err(|_| CodecError::Utf8)?;
    text(&mut Vec::new(), &v)?;
    Ok(v)
}
fn key(g: u64, tag: u8, values: &[&[u8]]) -> Result<Vec<u8>, CodecError> {
    let mut k = generation_prefix(g)?;
    k.extend([tag, 1]);
    framed(&mut k, EXECUTION_OWNER_SCOPE)?;
    for value in values {
        framed(&mut k, value)?;
    }
    Ok(k)
}
pub fn query_acceptance_key(g: u64, query: &str) -> Result<Vec<u8>, CodecError> {
    if crate::state::execution_owner_scope(query)? != EXECUTION_OWNER_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    key(g, ACCEPTANCE_TAG, &[query.as_bytes()])
}
/// Principal reverse index in original key digest order. Each primary still needs a tenant check.
pub fn query_idempotency_prefix(g: u64, principal: &str) -> Result<Vec<u8>, CodecError> {
    text(&mut Vec::new(), principal)?;
    key(g, IDEMPOTENCY_TAG, &[principal.as_bytes()])
}

pub fn query_idempotency_key(
    g: u64,
    principal: &str,
    idempotency: Hash,
) -> Result<Vec<u8>, CodecError> {
    text(&mut Vec::new(), principal)?;
    nonzero(&idempotency)?;
    key(g, IDEMPOTENCY_TAG, &[principal.as_bytes(), &idempotency])
}

/// Initial immutable journal event identity. The object's content hash
/// identifies the full exact bytes; the acceptance SHA independently binds
/// canonical original principal/key/request/PENDING receipt, not merely a URI.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AcceptedQueryEvent {
    pub event_id: [u8; 16],
    pub timestamp_ms: u64,
    pub frame: ImmutableObjectRef,
    pub acceptance_sha256: Hash,
}
impl AcceptedQueryEvent {
    fn append(&self, p: &mut Vec<u8>, max_event_bytes: u64) -> Result<(), CodecError> {
        if self.event_id == [0; 16] || self.timestamp_ms > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        nonzero(&self.acceptance_sha256)?;
        nonzero(&self.frame.scope_sha256)?;
        nonzero(&self.frame.content_sha256)?;
        p.extend(self.event_id);
        p.extend(self.timestamp_ms.to_be_bytes());
        self.frame.append(p, max_event_bytes)?;
        p.extend(self.acceptance_sha256);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>, max_event_bytes: u64) -> Result<Self, CodecError> {
        let v = Self {
            event_id: event_id(r)?,
            timestamp_ms: r.u64()?,
            frame: ImmutableObjectRef::read(r, max_event_bytes)?,
            acceptance_sha256: hash(r)?,
        };
        v.append(&mut Vec::new(), max_event_bytes)?;
        Ok(v)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TerminalQueryState {
    Finished = 1,
    Failed = 2,
    Cancelled = 3,
}
impl TerminalQueryState {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Finished),
            2 => Ok(Self::Failed),
            3 => Ok(Self::Cancelled),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TerminalQueryEvent {
    /// Distinct only on an adopted Shuffle read. The accepted event remains byte-identical.
    pub successor: Option<DdlExecutionOwner>,
    pub state: TerminalQueryState,
    pub event_id: [u8; 16],
    pub timestamp_ms: u64,
    pub frame: ImmutableObjectRef,
}
impl TerminalQueryEvent {
    fn append(&self, p: &mut Vec<u8>, max_event_bytes: u64) -> Result<(), CodecError> {
        if self.event_id == [0; 16] || self.timestamp_ms > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        nonzero(&self.frame.scope_sha256)?;
        nonzero(&self.frame.content_sha256)?;
        p.push(self.state as u8);
        p.extend(self.event_id);
        p.extend(self.timestamp_ms.to_be_bytes());
        self.frame.append(p, max_event_bytes)
    }
    fn read(r: &mut Cursor<'_>, max_event_bytes: u64) -> Result<Self, CodecError> {
        let v = Self {
            successor: None,
            state: TerminalQueryState::read(r)?,
            event_id: event_id(r)?,
            timestamp_ms: r.u64()?,
            frame: ImmutableObjectRef::read(r, max_event_bytes)?,
        };
        v.append(&mut Vec::new(), max_event_bytes)?;
        Ok(v)
    }
}
/// Compact original accepted event primary; historical accepted owner remains
/// immutable. Current execution authority is independently selected, not inferred.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalAcceptance {
    pub original_owner: DdlExecutionOwner,
    pub subject: SqlOwner,
    pub idempotency_key_sha256: Hash,
    pub request_fingerprint: Hash,
    pub sql_admission_sha256: Hash,
    pub assignment_statement_sha256: Option<Hash>,
    pub explicit_key: bool,
    pub retention_ms: u64,
    pub accepted: AcceptedQueryEvent,
    pub terminal: Option<TerminalQueryEvent>,
}
impl QueryJournalAcceptance {
    fn target(reference: &ImmutableObjectRef) -> ImmutableObjectTarget {
        ImmutableObjectTarget {
            provider: reference.provider,
            scope_sha256: reference.scope_sha256,
            object_key: reference.object_key.clone(),
            size_bytes: reference.size_bytes,
            content_sha256: reference.content_sha256,
        }
    }
    fn accepted_draft(&self) -> QueryJournalDraft {
        QueryJournalDraft {
            owner: self.original_owner.clone(),
            subject: self.subject.clone(),
            idempotency_key_sha256: self.idempotency_key_sha256,
            request_fingerprint: self.request_fingerprint,
            sql_admission_sha256: self.sql_admission_sha256,
            assignment_statement_sha256: self.assignment_statement_sha256,
            explicit_key: self.explicit_key,
            retention_ms: self.retention_ms,
            event_id: self.accepted.event_id,
            timestamp_ms: self.accepted.timestamp_ms,
            acceptance_sha256: self.accepted.acceptance_sha256,
            target: Self::target(&self.accepted.frame),
        }
    }
    fn successor_shape(&self, owner: &DdlExecutionOwner) -> bool {
        self.explicit_key
            && self.assignment_statement_sha256.is_none()
            && owner.execution_id == self.original_owner.execution_id
            && owner.fence > self.original_owner.fence
    }
    fn terminal_draft(&self) -> Result<QueryJournalTerminalDraft, CodecError> {
        let t = self.terminal.as_ref().ok_or(CodecError::Inconsistent)?;
        Ok(QueryJournalTerminalDraft {
            owner: t.successor.as_ref().unwrap_or(&self.original_owner).clone(),
            state: t.state,
            event_id: t.event_id,
            timestamp_ms: t.timestamp_ms,
            target: Self::target(&t.frame),
        })
    }
    fn append(&self, p: &mut Vec<u8>, max_event_bytes: u64) -> Result<(), CodecError> {
        self.original_owner.append(p)?;
        self.subject.append(p)?;
        for h in [
            &self.idempotency_key_sha256,
            &self.request_fingerprint,
            &self.sql_admission_sha256,
        ] {
            nonzero(h)?
        }
        if self.retention_ms == 0 || self.retention_ms > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.idempotency_key_sha256);
        p.extend(self.request_fingerprint);
        p.extend(self.sql_admission_sha256);
        match self.assignment_statement_sha256 {
            None => p.push(0),
            Some(sha) => {
                nonzero(&sha)?;
                p.push(1);
                p.extend(sha);
            }
        }
        p.push(u8::from(self.explicit_key));
        p.extend(self.retention_ms.to_be_bytes());
        self.accepted.append(p, max_event_bytes)?;
        match &self.terminal {
            None => p.push(0),
            Some(t) => {
                if t.event_id == self.accepted.event_id
                    || t.timestamp_ms < self.accepted.timestamp_ms
                {
                    return Err(CodecError::Inconsistent);
                }
                t.timestamp_ms
                    .checked_add(self.retention_ms)
                    .filter(|v| *v <= i64::MAX as u64)
                    .ok_or(CodecError::Bounds)?;
                match &t.successor {
                    None => p.push(1),
                    Some(owner) => {
                        if !self.successor_shape(owner) {
                            return Err(CodecError::Inconsistent);
                        }
                        p.push(2);
                        owner.append(p)?;
                    }
                }
                t.append(p, max_event_bytes)?;
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>, max_event_bytes: u64) -> Result<Self, CodecError> {
        let v = Self {
            original_owner: DdlExecutionOwner::read(r)?,
            subject: SqlOwner::read(r)?,
            idempotency_key_sha256: hash(r)?,
            request_fingerprint: hash(r)?,
            sql_admission_sha256: hash(r)?,
            assignment_statement_sha256: match r.u8()? {
                0 => None,
                1 => Some(hash(r)?),
                _ => return Err(CodecError::NonCanonical),
            },
            explicit_key: flag(r)?,
            retention_ms: r.u64()?,
            accepted: AcceptedQueryEvent::read(r, max_event_bytes)?,
            terminal: match r.u8()? {
                0 => None,
                1 => Some(TerminalQueryEvent::read(r, max_event_bytes)?),
                2 => {
                    let owner = DdlExecutionOwner::read(r)?;
                    let mut event = TerminalQueryEvent::read(r, max_event_bytes)?;
                    event.successor = Some(owner);
                    Some(event)
                }
                _ => return Err(CodecError::NonCanonical),
            },
        };
        v.append(&mut Vec::new(), max_event_bytes)?;
        Ok(v)
    }
    /// Immutable original identity commitment does not change with terminal lifecycle.
    pub fn canonical_accepted_bytes(&self, max_event_bytes: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p, max_event_bytes)?;
        Ok(p)
    }
    pub fn replay_valid_through(&self) -> Result<Option<InstantValue>, CodecError> {
        self.terminal_replay_until_ms()?
            .map(|ms| {
                let value = InstantValue {
                    epoch_second: i64::try_from(ms / 1000).map_err(|_| CodecError::Bounds)?,
                    nano: ((ms % 1000) * 1_000_000) as u32,
                };
                value.validate()?;
                Ok(value)
            })
            .transpose()
    }
    /// Exact selected immutable accepted/terminal reference, never a caller URI.
    pub fn canonical_event_reference(
        &self,
        terminal: bool,
        max: u64,
    ) -> Result<Vec<u8>, CodecError> {
        let reference = if terminal {
            &self
                .terminal
                .as_ref()
                .ok_or(CodecError::Inconsistent)?
                .frame
        } else {
            &self.accepted.frame
        };
        let mut bytes = Vec::new();
        reference.append(&mut bytes, max)?;
        Ok(bytes)
    }
    pub fn original_commitment(&self, max_event_bytes: u64) -> Result<Hash, CodecError> {
        let mut v = self.clone();
        v.terminal = None;
        let mut p = b"PANGROVA-QUERY-JOURNAL-ACCEPTANCE-V17\0".to_vec();
        v.append(&mut p, max_event_bytes)?;
        Ok(Sha256::digest(&p).into())
    }
    pub fn terminal_replay_until_ms(&self) -> Result<Option<u64>, CodecError> {
        self.terminal
            .as_ref()
            .map(|v| {
                v.timestamp_ms
                    .checked_add(self.retention_ms)
                    .filter(|t| *t <= i64::MAX as u64)
                    .ok_or(CodecError::Bounds)
            })
            .transpose()
    }
}
/// Exact current original queued event reservation, with its complete
/// immutable raw-byte target and original semantic receipt/statement identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalDraft {
    pub owner: DdlExecutionOwner,
    pub subject: SqlOwner,
    pub idempotency_key_sha256: Hash,
    pub request_fingerprint: Hash,
    pub sql_admission_sha256: Hash,
    pub assignment_statement_sha256: Option<Hash>,
    pub explicit_key: bool,
    pub retention_ms: u64,
    pub event_id: [u8; 16],
    pub timestamp_ms: u64,
    pub acceptance_sha256: Hash,
    pub target: ImmutableObjectTarget,
}
impl QueryJournalDraft {
    pub(crate) fn append(&self, p: &mut Vec<u8>, max: u64) -> Result<(), CodecError> {
        self.owner.append(p)?;
        self.subject.append(p)?;
        for h in [
            &self.idempotency_key_sha256,
            &self.request_fingerprint,
            &self.sql_admission_sha256,
            &self.acceptance_sha256,
        ] {
            nonzero(h)?
        }
        if self.event_id == [0; 16]
            || self.timestamp_ms > i64::MAX as u64
            || self.retention_ms == 0
            || self.retention_ms > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.idempotency_key_sha256);
        p.extend(self.request_fingerprint);
        p.extend(self.sql_admission_sha256);
        match self.assignment_statement_sha256 {
            None => p.push(0),
            Some(v) => {
                nonzero(&v)?;
                p.push(1);
                p.extend(v);
            }
        }
        p.push(u8::from(self.explicit_key));
        p.extend(self.retention_ms.to_be_bytes());
        p.extend(self.event_id);
        p.extend(self.timestamp_ms.to_be_bytes());
        p.extend(self.acceptance_sha256);
        self.target.append(p, max)
    }
    pub(crate) fn read(r: &mut Cursor<'_>, max: u64) -> Result<Self, CodecError> {
        let v = Self {
            owner: DdlExecutionOwner::read(r)?,
            subject: SqlOwner::read(r)?,
            idempotency_key_sha256: hash(r)?,
            request_fingerprint: hash(r)?,
            sql_admission_sha256: hash(r)?,
            assignment_statement_sha256: match r.u8()? {
                0 => None,
                1 => Some(hash(r)?),
                _ => return Err(CodecError::NonCanonical),
            },
            explicit_key: flag(r)?,
            retention_ms: r.u64()?,
            event_id: event_id(r)?,
            timestamp_ms: r.u64()?,
            acceptance_sha256: hash(r)?,
            target: ImmutableObjectTarget::read(r, max)?,
        };
        v.append(&mut Vec::new(), max)?;
        Ok(v)
    }
    pub fn commitment(&self, max: u64) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-QUERY-JOURNAL-DRAFT-V17\0".to_vec();
        self.append(&mut p, max)?;
        Ok(Sha256::digest(&p).into())
    }
    /// The draft and its original admission are immutable through every journal phase.
    /// A persisted START, if present, must fit the same interval as its live counterpart.
    fn require_admission(
        &self,
        admission: &OriginalQueryAdmission,
        started_deadline: Option<InstantValue>,
    ) -> Result<(), CodecError> {
        self.owner.require_query(&admission.query_operation_id)?;
        // Event timestamps are truncated to milliseconds. Compare their lower bound
        // to the exclusive upper limit without rounding away a sub-millisecond lease.
        let event = InstantValue {
            epoch_second: 0,
            nano: 0,
        }
        .checked_add_millis(self.timestamp_ms)?;
        if self.subject != admission.owner
            || self.sql_admission_sha256 != admission.commitment()?
            || self.request_fingerprint != admission.scoped_request_fingerprint
            || matches!(admission.origin, QueryOrigin::ScheduledCdc(run) if run.key(&self.subject.tenant) != self.idempotency_key_sha256)
            || matches!(admission.origin, QueryOrigin::ScheduledRun(run) if run.key(&self.subject.tenant) != self.idempotency_key_sha256)
            || matches!(admission.origin, QueryOrigin::ScheduledMaterialization(run) if run.key() != self.idempotency_key_sha256)
            || (!matches!(admission.origin, QueryOrigin::Session { .. })
                && self.assignment_statement_sha256.is_some())
            || self.timestamp_ms < event_millis(admission.admitted_at)?
            || event >= admission.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(deadline) = started_deadline {
            require_start_deadline(
                event.max(admission.admitted_at),
                deadline,
                admission.expires_at,
            )?;
        }
        Ok(())
    }
    pub fn require_current(
        &self,
        policy: &QueryJournalProviderPolicy,
        admission: &OriginalQueryAdmission,
        current: &CurrentDdlOwner<'_>,
        route: &MetaScopeRoute,
        clock: InstantValue,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new(), policy.maximum_event_bytes)?;
        self.require_admission(admission, None)?;
        if clock < admission.admitted_at
            || clock >= admission.expires_at
            || self.timestamp_ms > event_millis(clock)?
        {
            return Err(CodecError::Inconsistent);
        }
        current.require(&self.owner, route, clock)?;
        policy.require_target(&self.owner.execution_id, self.event_id, &self.target)
    }
    fn accepted(
        &self,
        frame: ImmutableObjectRef,
        max: u64,
    ) -> Result<QueryJournalAcceptance, CodecError> {
        self.target.require_matches(&frame, max)?;
        let v = QueryJournalAcceptance {
            original_owner: self.owner.clone(),
            subject: self.subject.clone(),
            idempotency_key_sha256: self.idempotency_key_sha256,
            request_fingerprint: self.request_fingerprint,
            sql_admission_sha256: self.sql_admission_sha256,
            assignment_statement_sha256: self.assignment_statement_sha256,
            explicit_key: self.explicit_key,
            retention_ms: self.retention_ms,
            accepted: AcceptedQueryEvent {
                event_id: self.event_id,
                timestamp_ms: self.timestamp_ms,
                frame,
                acceptance_sha256: self.acceptance_sha256,
            },
            terminal: None,
        };
        v.append(&mut Vec::new(), max)?;
        Ok(v)
    }
}
/// Original terminal event reservation remains part of the same primary pair.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalTerminalDraft {
    pub owner: DdlExecutionOwner,
    pub state: TerminalQueryState,
    pub event_id: [u8; 16],
    pub timestamp_ms: u64,
    pub target: ImmutableObjectTarget,
}
impl QueryJournalTerminalDraft {
    pub(crate) fn append(&self, p: &mut Vec<u8>, max: u64) -> Result<(), CodecError> {
        self.owner.append(p)?;
        if self.event_id == [0; 16] || self.timestamp_ms > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        p.push(self.state as u8);
        p.extend(self.event_id);
        p.extend(self.timestamp_ms.to_be_bytes());
        self.target.append(p, max)
    }
    pub(crate) fn read(r: &mut Cursor<'_>, max: u64) -> Result<Self, CodecError> {
        let v = Self {
            owner: DdlExecutionOwner::read(r)?,
            state: TerminalQueryState::read(r)?,
            event_id: event_id(r)?,
            timestamp_ms: r.u64()?,
            target: ImmutableObjectTarget::read(r, max)?,
        };
        v.append(&mut Vec::new(), max)?;
        Ok(v)
    }
    pub fn commitment(&self, max: u64) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-QUERY-JOURNAL-TERMINAL-DRAFT-V17\0".to_vec();
        self.append(&mut p, max)?;
        Ok(Sha256::digest(&p).into())
    }
    fn require_current(
        &self,
        accepted: &QueryJournalAcceptance,
        policy: &QueryJournalProviderPolicy,
        current: &CurrentDdlOwner<'_>,
        route: &MetaScopeRoute,
        clock: InstantValue,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new(), policy.maximum_event_bytes)?;
        let resumed = self.owner != accepted.original_owner;
        let anchor = current.anchor;
        if accepted.terminal.is_some()
            || anchor.retired
            || (resumed
                && (!accepted.successor_shape(&self.owner)
                    || anchor.recovery_drain_state != 1
                    || !anchor.shuffle_sealed
                    || anchor.quality_parent.is_some()
                    || anchor.coordinator_work_pending()
                    || anchor.query_tenant.as_ref() != Some(&accepted.subject.tenant)
                    || self.timestamp_ms < event_millis(anchor.anchor.acquired_at)?))
            || self.event_id == accepted.accepted.event_id
            || self.timestamp_ms < accepted.accepted.timestamp_ms
            || self.timestamp_ms > event_millis(clock)?
        {
            return Err(CodecError::Inconsistent);
        }
        current.require(&self.owner, route, clock)?;
        policy.require_target(&self.owner.execution_id, self.event_id, &self.target)
    }
}
/// Exact selected historical dedicated provider starter, with same original
/// one-shot immutable phase codec as frame/custody. No generic actor grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalProviderActor {
    pub certificate_sha256: Hash,
    pub enrollment_revision: u64,
}
impl JournalProviderActor {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        nonzero(&self.certificate_sha256)?;
        if self.enrollment_revision == 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            certificate_sha256: hash(r)?,
            enrollment_revision: r.u64()?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalTransfer {
    pub starter: Option<JournalProviderActor>,
    pub started_deadline: Option<InstantValue>,
    pub phase: FrameTransferPhase,
    pub reserved_at: PersistedLogId,
    pub cuts: OriginalTransferCuts,
    pub verified_actor: Option<JournalProviderActor>,
}
fn transfer_phase(phase: &FrameTransferPhase) -> OriginalTransferPhase {
    match phase {
        FrameTransferPhase::Reserved => OriginalTransferPhase::Reserved,
        FrameTransferPhase::Started { .. } => OriginalTransferPhase::Started,
        FrameTransferPhase::Acknowledged { .. } => OriginalTransferPhase::Acknowledged,
        FrameTransferPhase::Verified { .. } => OriginalTransferPhase::Verified,
    }
}
/// Compact durable historical proof moved from the actual verified slot on
/// commit. The accepted semantic event/ref stays in the original value once.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommittedJournalTransfer {
    pub starter: JournalProviderActor,
    pub verifier: JournalProviderActor,
    pub started_deadline: InstantValue,
    pub start_sha256: Hash,
    pub reserved_at: PersistedLogId,
    pub cuts: OriginalTransferCuts,
    pub committed_at: PersistedLogId,
}
impl CommittedJournalTransfer {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.starter.append(p)?;
        self.verifier.append(p)?;
        self.started_deadline.validate()?;
        self.started_deadline.append(p);
        nonzero(&self.start_sha256)?;
        p.extend(self.start_sha256);
        self.cuts
            .require_reservation(self.reserved_at, self.committed_at)?;
        self.reserved_at.append_payload(p);
        self.cuts.append(OriginalTransferPhase::Verified, p)?;
        let verified = self.cuts.verified_cut().ok_or(CodecError::Inconsistent)?;
        if verified.index >= self.committed_at.index || !verified.at_or_before(self.committed_at) {
            return Err(CodecError::Inconsistent);
        }
        self.committed_at.append_payload(p);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            starter: JournalProviderActor::read(r)?,
            verifier: JournalProviderActor::read(r)?,
            started_deadline: InstantValue::read(r)?,
            start_sha256: hash(r)?,
            reserved_at: PersistedLogId::read_payload(r)?,
            cuts: OriginalTransferCuts::read(OriginalTransferPhase::Verified, r)?,
            committed_at: PersistedLogId::read_payload(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    fn require_original(
        &self,
        query: &str,
        event_id: [u8; 16],
        draft_sha256: Hash,
        terminal: bool,
        target: &ImmutableObjectTarget,
        max: u64,
    ) -> Result<(), CodecError> {
        use crate::journal::command::{JournalEventSelector, QueryJournalIntent};
        let selector = JournalEventSelector {
            query_id: query.into(),
            event_id,
            draft_sha256,
        };
        let operation = QueryJournalIntent::Start {
            selector,
            actor: self.starter.clone(),
            terminal,
        }
        .operation_id()?;
        if JournalTransfer::start_commitment(
            draft_sha256,
            &operation,
            &self.starter,
            target,
            self.started_deadline,
            max,
        )? != self.start_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        self.append(&mut Vec::new())
    }
    pub fn require_at(&self, boundary: PersistedLogId) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        self.cuts.require_reservation(self.reserved_at, boundary)?;
        if !self.committed_at.at_or_before(boundary) {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

impl JournalTransfer {
    fn reserved(reserved_at: PersistedLogId) -> Self {
        Self {
            starter: None,
            started_deadline: None,
            phase: FrameTransferPhase::Reserved,
            reserved_at,
            cuts: OriginalTransferCuts::reserved(),
            verified_actor: None,
        }
    }
    fn append(
        &self,
        p: &mut Vec<u8>,
        target: &ImmutableObjectTarget,
        max: u64,
    ) -> Result<(), CodecError> {
        match (&self.starter, self.started_deadline) {
            (None, None) if self.phase == FrameTransferPhase::Reserved => p.push(0),
            (Some(a), Some(deadline)) if self.phase != FrameTransferPhase::Reserved => {
                deadline.validate()?;
                p.push(1);
                a.append(p)?;
                deadline.append(p);
            }
            _ => return Err(CodecError::Inconsistent),
        }
        self.phase.append(p, target, max)?;
        self.cuts
            .require_reservation(self.reserved_at, self.latest_cut())?;
        self.reserved_at.append_payload(p);
        self.cuts.append(transfer_phase(&self.phase), p)?;
        match (&self.phase, &self.verified_actor) {
            (FrameTransferPhase::Verified { .. }, Some(actor)) => actor.append(p),
            (FrameTransferPhase::Verified { .. }, None) | (_, Some(_)) => {
                Err(CodecError::Inconsistent)
            }
            (_, None) => Ok(()),
        }
    }
    fn read(
        r: &mut Cursor<'_>,
        target: &ImmutableObjectTarget,
        max: u64,
    ) -> Result<Self, CodecError> {
        let (starter, started_deadline) = match r.u8()? {
            0 => (None, None),
            1 => (
                Some(JournalProviderActor::read(r)?),
                Some(InstantValue::read(r)?),
            ),
            _ => return Err(CodecError::NonCanonical),
        };
        let phase = FrameTransferPhase::read(r, max)?;
        let reserved_at = PersistedLogId::read_payload(r)?;
        let cuts = OriginalTransferCuts::read(transfer_phase(&phase), r)?;
        let verified_actor = if matches!(phase, FrameTransferPhase::Verified { .. }) {
            Some(JournalProviderActor::read(r)?)
        } else {
            None
        };
        let v = Self {
            starter,
            started_deadline,
            phase,
            reserved_at,
            cuts,
            verified_actor,
        };
        v.append(&mut Vec::new(), target, max)?;
        Ok(v)
    }
    fn start(
        &self,
        draft_sha: Hash,
        operation: &[u8],
        actor: JournalProviderActor,
        target: &ImmutableObjectTarget,
        deadline: InstantValue,
        max: u64,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.append(&mut Vec::new(), target, max)?;
        let commitment =
            Self::start_commitment(draft_sha, operation, &actor, target, deadline, max)?;
        let next = Self {
            starter: Some(actor),
            started_deadline: Some(deadline),
            phase: self.phase.start(commitment)?,
            reserved_at: self.reserved_at,
            cuts: self.cuts.started(applied)?,
            verified_actor: None,
        };
        next.append(&mut Vec::new(), target, max)?;
        Ok(next)
    }
    pub fn start_commitment(
        draft_sha: Hash,
        operation: &[u8],
        actor: &JournalProviderActor,
        target: &ImmutableObjectTarget,
        deadline: InstantValue,
        max: u64,
    ) -> Result<Hash, CodecError> {
        crate::command::opaque(operation)?;
        nonzero(&draft_sha)?;
        let mut p = b"PANGROVA-QUERY-JOURNAL-START-V17\0".to_vec();
        p.extend(draft_sha);
        actor.append(&mut p)?;
        target.append(&mut p, max)?;
        framed(&mut p, operation)?;
        deadline.validate()?;
        deadline.append(&mut p);
        Ok(Sha256::digest(&p).into())
    }
    fn ack(
        &self,
        actor: &JournalProviderActor,
        start: Hash,
        revision: ImmutableObjectRef,
        target: &ImmutableObjectTarget,
        max: u64,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        if self.starter.as_ref() != Some(actor) {
            return Err(CodecError::Inconsistent);
        }
        target.require_matches(&revision, max)?;
        let next = Self {
            phase: self.phase.ack(start, revision)?,
            cuts: self.cuts.acknowledged(applied)?,
            ..self.clone()
        };
        next.append(&mut Vec::new(), target, max)?;
        Ok(next)
    }
    fn verify(
        &self,
        start: Hash,
        revision: &ImmutableObjectRef,
        target: &ImmutableObjectTarget,
        max: u64,
        actor: JournalProviderActor,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        target.require_matches(revision, max)?;
        let next = Self {
            phase: self.phase.verify(start, revision)?,
            cuts: self.cuts.verified(applied)?,
            verified_actor: Some(actor),
            ..self.clone()
        };
        next.append(&mut Vec::new(), target, max)?;
        Ok(next)
    }
    fn latest_cut(&self) -> PersistedLogId {
        self.cuts
            .verified_cut()
            .or(self.cuts.ack_cut())
            .or(self.cuts.start_cut())
            .unwrap_or(self.reserved_at)
    }
    fn require_original(
        &self,
        query: &str,
        event_id: [u8; 16],
        draft_sha256: Hash,
        terminal: bool,
        target: &ImmutableObjectTarget,
        max: u64,
        revision: u64,
    ) -> Result<(), CodecError> {
        use crate::journal::command::{JournalEventSelector, QueryJournalIntent};
        self.append(&mut Vec::new(), target, max)?;
        if self.latest_cut().index != revision {
            return Err(CodecError::Inconsistent);
        }
        if let Some(actor) = &self.starter {
            let selector = JournalEventSelector {
                query_id: query.into(),
                event_id,
                draft_sha256,
            };
            let operation = QueryJournalIntent::Start {
                selector,
                actor: actor.clone(),
                terminal,
            }
            .operation_id()?;
            let expected = Self::start_commitment(
                draft_sha256,
                &operation,
                actor,
                target,
                self.started_deadline.ok_or(CodecError::Inconsistent)?,
                max,
            )?;
            let actual = match &self.phase {
                FrameTransferPhase::Started { start_sha256 }
                | FrameTransferPhase::Acknowledged { start_sha256, .. }
                | FrameTransferPhase::Verified { start_sha256, .. } => *start_sha256,
                _ => return Err(CodecError::Inconsistent),
            };
            let latest = self
                .cuts
                .verified_cut()
                .or(self.cuts.ack_cut())
                .or(self.cuts.start_cut())
                .ok_or(CodecError::Inconsistent)?;
            if expected != actual || latest.index != revision {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
    fn committed(&self, applied: PersistedLogId) -> Result<CommittedJournalTransfer, CodecError> {
        let FrameTransferPhase::Verified { start_sha256, .. } = &self.phase else {
            return Err(CodecError::Inconsistent);
        };
        let v = CommittedJournalTransfer {
            starter: self.starter.clone().ok_or(CodecError::Inconsistent)?,
            verifier: self
                .verified_actor
                .clone()
                .ok_or(CodecError::Inconsistent)?,
            started_deadline: self.started_deadline.ok_or(CodecError::Inconsistent)?,
            start_sha256: *start_sha256,
            reserved_at: self.reserved_at,
            cuts: self.cuts,
            committed_at: applied,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    fn verified(&self) -> Result<ImmutableObjectRef, CodecError> {
        let FrameTransferPhase::Verified { revision, .. } = &self.phase else {
            return Err(CodecError::Inconsistent);
        };
        Ok(revision.clone())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PendingJournalAcceptance {
    pub draft: QueryJournalDraft,
    pub transfer: JournalTransfer,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PendingJournalTerminal {
    pub draft: QueryJournalTerminalDraft,
    pub transfer: JournalTransfer,
}
/// Sole physical journal primary record. Pending and terminal transfer never
/// create another authoritative row or turn a known ACK into an accepted event.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryJournalRecord {
    Pending(PendingJournalAcceptance),
    Closed {
        original: PendingJournalAcceptance,
        proof: ScheduledQualityClosure,
    },
    Accepted {
        value: QueryJournalAcceptance,
        accepted_transfer: CommittedJournalTransfer,
        write_commit: Option<Box<JournalWriteCommit>>,
        custody: WriteCustody,
        terminal_proof: Option<CommittedJournalTransfer>,
        terminal_transfer: Option<PendingJournalTerminal>,
    },
}
impl QueryJournalRecord {
    /// Applies only to the terminal leg. Never substitute this identity in initial acceptance.
    pub fn shuffle_successor(&self) -> Option<&DdlExecutionOwner> {
        let Self::Accepted {
            value,
            terminal_transfer,
            ..
        } = self
        else {
            return None;
        };
        if let Some(t) = terminal_transfer {
            return (t.draft.owner != value.original_owner).then_some(&t.draft.owner);
        }
        value.terminal.as_ref()?.successor.as_ref()
    }

    /// Recheck the initial event against the immutable admission selected at recovery.
    /// Terminal publication is independently authorized and can outlive that admission.
    pub fn require_original_admission(
        &self,
        admission: &OriginalQueryAdmission,
    ) -> Result<(), CodecError> {
        if self.shuffle_successor().is_some() && admission.origin != QueryOrigin::Ordinary {
            return Err(CodecError::Inconsistent);
        }
        match self {
            Self::Closed { original, proof } => {
                if admission.origin.maintenance_term().map(|t| t.0) != Some(proof.original_epoch) {
                    return Err(CodecError::Inconsistent);
                }
                original
                    .draft
                    .require_admission(admission, original.transfer.started_deadline)
            }
            Self::Pending(v) => v
                .draft
                .require_admission(admission, v.transfer.started_deadline),
            Self::Accepted {
                value,
                accepted_transfer,
                ..
            } => value
                .accepted_draft()
                .require_admission(admission, Some(accepted_transfer.started_deadline)),
        }
    }
    pub fn query_id(&self) -> &str {
        match self {
            Self::Pending(v) | Self::Closed { original: v, .. } => &v.draft.owner.execution_id,
            Self::Accepted { value, .. } => &value.original_owner.execution_id,
        }
    }
    pub fn selected_transfer(
        &self,
        terminal: bool,
        max: u64,
    ) -> Result<([u8; 16], Hash), CodecError> {
        match self {
            Self::Accepted { .. } if !terminal => {
                let draft = &self.pending_write().ok_or(CodecError::Inconsistent)?.draft;
                Ok((draft.event_id, draft.commitment(max)?))
            }
            Self::Pending(v) | Self::Closed { original: v, .. } if !terminal => {
                Ok((v.draft.event_id, v.draft.commitment(max)?))
            }
            Self::Accepted {
                terminal_transfer: Some(t),
                ..
            } if terminal => Ok((t.draft.event_id, t.draft.commitment(max)?)),
            _ => Err(CodecError::Inconsistent),
        }
    }
    /// Future mandatory action receipts retained by the one common hot ledger.
    /// No timeout or unknown physical outcome releases this reservation.
    pub fn future_receipt_count(&self) -> u64 {
        fn remaining(phase: &FrameTransferPhase) -> u64 {
            match phase {
                FrameTransferPhase::Reserved => 4,
                FrameTransferPhase::Started { .. } => 3,
                FrameTransferPhase::Acknowledged { .. } => 2,
                FrameTransferPhase::Verified { .. } => 1,
            }
        }
        match self {
            Self::Pending(v) => 5 + remaining(&v.transfer.phase),
            Self::Accepted { custody, .. } if custody.current().is_some() => {
                5 + custody
                    .current()
                    .map_or(0, |step| remaining(&step.transfer.phase))
            }
            Self::Closed { .. } => 0,
            Self::Accepted {
                value,
                terminal_transfer: None,
                ..
            } => {
                if value.terminal.is_some() {
                    0
                } else {
                    5
                }
            }
            Self::Accepted {
                terminal_transfer: Some(t),
                ..
            } => remaining(&t.transfer.phase),
        }
    }
    pub fn require_retained_at(&self, now: InstantValue) -> Result<bool, CodecError> {
        let millis = event_millis(now)?;
        Ok(match self.accepted() {
            None => true,
            Some(v) => v
                .terminal_replay_until_ms()?
                .is_none_or(|until| millis < until),
        })
    }
    pub fn selected_transfer_observation(
        &self,
        terminal: bool,
        max: u64,
    ) -> Result<JournalSelectedTransfer, CodecError> {
        use crate::journal::command::QueryJournalIntent;
        let (intent, target, transfer, original_event_acceptance_sha256) = match self {
            Self::Accepted { .. } if !terminal => {
                let step = self.pending_write().ok_or(CodecError::Inconsistent)?;
                (
                    QueryJournalIntent::ReserveWrite(step.draft.clone()),
                    &step.draft.target,
                    &step.transfer,
                    step.draft.acceptance_sha256,
                )
            }
            Self::Pending(v) | Self::Closed { original: v, .. } if !terminal => (
                QueryJournalIntent::Reserve(v.draft.clone()),
                &v.draft.target,
                &v.transfer,
                v.draft.acceptance_sha256,
            ),
            Self::Accepted {
                value,
                terminal_transfer: Some(t),
                ..
            } if terminal => (
                QueryJournalIntent::ReserveTerminal(t.draft.clone()),
                &t.draft.target,
                &t.transfer,
                value.accepted.acceptance_sha256,
            ),
            _ => return Err(CodecError::Inconsistent),
        };
        let (event_id, draft_sha256) = self.selected_transfer(terminal, max)?;
        Ok(JournalSelectedTransfer {
            event_id,
            draft_sha256,
            original_event_acceptance_sha256,
            canonical_original_reserve_body: intent.encode_body()?,
            target: target.clone(),
            starter: transfer.starter.clone(),
            started_deadline: transfer.started_deadline,
            phase: transfer.phase.clone(),
        })
    }
    /// Closure only unblocks the independent execution drain check.
    pub fn permits_retirement(&self) -> bool {
        self.terminal() || matches!(self, Self::Closed { .. })
    }
    pub fn terminal(&self) -> bool {
        matches!(self,Self::Accepted{value,..} if value.terminal.is_some())
    }
    pub fn accepted(&self) -> Option<&QueryJournalAcceptance> {
        match self {
            Self::Pending(_) | Self::Closed { .. } => None,
            Self::Accepted { value, .. } => Some(value),
        }
    }
    pub fn active_accepted(&self) -> Option<&QueryJournalAcceptance> {
        match self {
            Self::Accepted {
                value,
                terminal_transfer: None,
                ..
            } if value.terminal.is_none() => Some(value),
            _ => None,
        }
    }
    /// No future-leader phase witness in an earlier selected physical preimage.
    pub fn require_at(&self, applied: PersistedLogId) -> Result<(), CodecError> {
        if self
            .write_commit()
            .is_some_and(|write| !write.committed_at.at_or_before(applied))
        {
            return Err(CodecError::Inconsistent);
        }
        if let Self::Accepted { custody, .. } = self {
            custody.require_at(applied)?;
        }
        match self {
            Self::Closed { original, proof } => {
                if !proof.applied.at_or_before(applied) {
                    return Err(CodecError::Inconsistent);
                }
                original
                    .transfer
                    .cuts
                    .require_reservation(original.transfer.reserved_at, proof.applied)?;
            }
            Self::Pending(v) => v
                .transfer
                .cuts
                .require_reservation(v.transfer.reserved_at, applied)?,
            Self::Accepted {
                accepted_transfer,
                terminal_proof,
                terminal_transfer,
                ..
            } => {
                accepted_transfer.require_at(applied)?;
                if let Some(v) = terminal_proof {
                    v.require_at(applied)?;
                }
                if let Some(v) = terminal_transfer {
                    v.transfer
                        .cuts
                        .require_reservation(v.transfer.reserved_at, applied)?;
                    if accepted_transfer.committed_at.index >= v.transfer.reserved_at.index
                        || !accepted_transfer
                            .committed_at
                            .at_or_before(v.transfer.reserved_at)
                    {
                        return Err(CodecError::Inconsistent);
                    }
                }
            }
        }
        Ok(())
    }
    pub fn encode(&self, revision: u64, max: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        match self {
            Self::Closed { original: v, proof } => {
                let verified = v
                    .transfer
                    .cuts
                    .verified_cut()
                    .ok_or(CodecError::Inconsistent)?;
                v.transfer.verified()?;
                v.transfer.require_original(
                    self.query_id(),
                    v.draft.event_id,
                    v.draft.commitment(max)?,
                    false,
                    &v.draft.target,
                    max,
                    verified.index,
                )?;
                p.push(3);
                v.draft.append(&mut p, max)?;
                v.transfer.append(&mut p, &v.draft.target, max)?;
                proof.append(&mut p, verified, revision)?;
            }
            Self::Pending(v) => {
                v.transfer.require_original(
                    self.query_id(),
                    v.draft.event_id,
                    v.draft.commitment(max)?,
                    false,
                    &v.draft.target,
                    max,
                    revision,
                )?;
                p.push(1);
                v.draft.append(&mut p, max)?;
                v.transfer.append(&mut p, &v.draft.target, max)?;
            }
            Self::Accepted {
                value,
                accepted_transfer,
                write_commit,
                custody,
                terminal_proof,
                terminal_transfer,
            } => {
                let draft = value.accepted_draft();
                accepted_transfer.require_original(
                    self.query_id(),
                    draft.event_id,
                    draft.commitment(max)?,
                    false,
                    &draft.target,
                    max,
                )?;
                let has_write = !custody.frames().is_empty();
                if (!has_write && write_commit.is_some())
                    || (has_write && self.shuffle_successor().is_some())
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(if has_write { 4 } else { 2 });
                value.append(&mut p, max)?;
                accepted_transfer.append(&mut p)?;
                if accepted_transfer.committed_at.index > revision {
                    return Err(CodecError::Inconsistent);
                }
                match (&value.terminal, terminal_proof) {
                    (Some(_), Some(proof)) => {
                        let draft = value.terminal_draft()?;
                        proof.require_original(
                            self.query_id(),
                            draft.event_id,
                            draft.commitment(max)?,
                            true,
                            &draft.target,
                            max,
                        )?;
                        proof.append(&mut p)?;
                        if accepted_transfer.committed_at.index >= proof.reserved_at.index
                            || !accepted_transfer
                                .committed_at
                                .at_or_before(proof.reserved_at)
                            || proof.committed_at.index > revision
                        {
                            return Err(CodecError::Inconsistent);
                        }
                    }
                    (None, None) => (),
                    _ => return Err(CodecError::Inconsistent),
                }
                match terminal_transfer {
                    None => p.push(0),
                    Some(t) => {
                        if value.terminal.is_some()
                            || (t.draft.owner != value.original_owner
                                && !value.successor_shape(&t.draft.owner))
                            || t.draft.timestamp_ms < value.accepted.timestamp_ms
                            || t.draft.event_id == value.accepted.event_id
                        {
                            return Err(CodecError::Inconsistent);
                        }
                        t.transfer.require_original(
                            self.query_id(),
                            t.draft.event_id,
                            t.draft.commitment(max)?,
                            true,
                            &t.draft.target,
                            max,
                            revision,
                        )?;
                        if accepted_transfer.committed_at.index >= t.transfer.reserved_at.index
                            || !accepted_transfer
                                .committed_at
                                .at_or_before(t.transfer.reserved_at)
                        {
                            return Err(CodecError::Inconsistent);
                        }
                        p.push(1);
                        t.draft.append(&mut p, max)?;
                        t.transfer.append(&mut p, &t.draft.target, max)?;
                    }
                }
                if has_write {
                    let terminal = terminal_transfer
                        .as_ref()
                        .map(|t| (t.draft.event_id, t.draft.state))
                        .or_else(|| value.terminal.as_ref().map(|t| (t.event_id, t.state)));
                    if terminal.is_some_and(|(event, state)| {
                        write_commit.is_none()
                            || state != TerminalQueryState::Finished
                            || custody.frames().iter().any(|v| v.draft.event_id == event)
                    }) {
                        return Err(CodecError::Inconsistent);
                    }
                    custody.append(
                        &mut p,
                        max,
                        value,
                        accepted_transfer.committed_at,
                        revision,
                        write_commit.as_deref(),
                    )?;
                    p.push(u8::from(write_commit.is_some()));
                }
                if let Some(write) = write_commit {
                    let terminal = terminal_proof
                        .as_ref()
                        .map(|v| v.reserved_at)
                        .or_else(|| terminal_transfer.as_ref().map(|v| v.transfer.reserved_at));
                    write.append(
                        &mut p,
                        value,
                        accepted_transfer.committed_at,
                        terminal,
                        revision,
                    )?;
                }
            }
        }
        storage::encode(
            Kind::QueryJournalAcceptance,
            revision,
            FEATURE_QUERY_JOURNAL,
            &p,
            MAX_ACCEPTANCE_RECORD_BYTES,
        )
    }
    pub fn decode(raw: &[u8], max: u64) -> Result<(u64, Self), CodecError> {
        let (rev, f, p) = storage::decode(
            Kind::QueryJournalAcceptance,
            raw,
            FEATURE_QUERY_JOURNAL,
            MAX_ACCEPTANCE_RECORD_BYTES,
        )?;
        if f != FEATURE_QUERY_JOURNAL {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = match c.u8()? {
            1 => {
                let draft = QueryJournalDraft::read(&mut c, max)?;
                let transfer = JournalTransfer::read(&mut c, &draft.target, max)?;
                Self::Pending(PendingJournalAcceptance { draft, transfer })
            }
            3 => {
                let draft = QueryJournalDraft::read(&mut c, max)?;
                let transfer = JournalTransfer::read(&mut c, &draft.target, max)?;
                let proof = ScheduledQualityClosure::read(&mut c)?;
                Self::Closed {
                    original: PendingJournalAcceptance { draft, transfer },
                    proof,
                }
            }
            tag @ (2 | 4) => {
                let value = QueryJournalAcceptance::read(&mut c, max)?;
                let accepted_transfer = CommittedJournalTransfer::read(&mut c)?;
                let terminal_proof = if value.terminal.is_some() {
                    Some(CommittedJournalTransfer::read(&mut c)?)
                } else {
                    None
                };
                let terminal_transfer = match c.u8()? {
                    0 => None,
                    1 => {
                        let draft = QueryJournalTerminalDraft::read(&mut c, max)?;
                        let transfer = JournalTransfer::read(&mut c, &draft.target, max)?;
                        Some(PendingJournalTerminal { draft, transfer })
                    }
                    _ => return Err(CodecError::NonCanonical),
                };
                Self::Accepted {
                    value,
                    accepted_transfer,
                    custody: if tag == 4 {
                        WriteCustody::read(&mut c, max)?
                    } else {
                        WriteCustody::default()
                    },
                    write_commit: if tag == 4 && flag(&mut c)? {
                        Some(Box::new(JournalWriteCommit::read(&mut c)?))
                    } else {
                        None
                    },
                    terminal_proof,
                    terminal_transfer,
                }
            }
            _ => return Err(CodecError::Kind),
        };
        c.finish()?;
        if v.encode(rev, max)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
    pub fn reserve(
        draft: QueryJournalDraft,
        policy: &QueryJournalProviderPolicy,
        admission: &OriginalQueryAdmission,
        current: &CurrentDdlOwner<'_>,
        route: &MetaScopeRoute,
        clock: InstantValue,
        reserved_at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        draft.require_current(policy, admission, current, route, clock)?;
        OriginalTransferCuts::reserved().require_reservation(reserved_at, reserved_at)?;
        Ok(Self::Pending(PendingJournalAcceptance {
            draft,
            transfer: JournalTransfer::reserved(reserved_at),
        }))
    }
    pub fn reserve_terminal(
        &self,
        draft: QueryJournalTerminalDraft,
        policy: &QueryJournalProviderPolicy,
        current: &CurrentDdlOwner<'_>,
        route: &MetaScopeRoute,
        clock: InstantValue,
        reserved_at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let Self::Accepted {
            value,
            accepted_transfer,
            write_commit,
            custody,
            terminal_proof,
            terminal_transfer: None,
        } = self
        else {
            return Err(CodecError::Inconsistent);
        };
        if !custody.frames().is_empty()
            && (draft.owner != value.original_owner
                || write_commit.is_none()
                || draft.state != TerminalQueryState::Finished
                || custody
                    .frames()
                    .iter()
                    .any(|v| v.draft.event_id == draft.event_id))
        {
            return Err(CodecError::Inconsistent);
        }
        draft.require_current(value, policy, current, route, clock)?;
        if accepted_transfer.committed_at.index >= reserved_at.index
            || !accepted_transfer.committed_at.at_or_before(reserved_at)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self::Accepted {
            value: value.clone(),
            accepted_transfer: accepted_transfer.clone(),
            write_commit: write_commit.clone(),
            custody: custody.clone(),
            terminal_proof: terminal_proof.clone(),
            terminal_transfer: Some(PendingJournalTerminal {
                draft,
                transfer: JournalTransfer::reserved(reserved_at),
            }),
        })
    }
    fn transfer_change(
        &self,
        terminal: bool,
        max: u64,
        change: impl FnOnce(
            &JournalTransfer,
            Hash,
            &ImmutableObjectTarget,
        ) -> Result<JournalTransfer, CodecError>,
    ) -> Result<Self, CodecError> {
        match self {
            Self::Accepted { .. } if !terminal => self.change_write(|step| {
                step.transfer = change(
                    &step.transfer,
                    step.draft.commitment(max)?,
                    &step.draft.target,
                )?;
                Ok(())
            }),
            Self::Pending(v) if !terminal => Ok(Self::Pending(PendingJournalAcceptance {
                draft: v.draft.clone(),
                transfer: change(&v.transfer, v.draft.commitment(max)?, &v.draft.target)?,
            })),
            Self::Accepted {
                value,
                accepted_transfer,
                write_commit,
                custody,
                terminal_proof,
                terminal_transfer: Some(t),
            } if terminal => Ok(Self::Accepted {
                value: value.clone(),
                accepted_transfer: accepted_transfer.clone(),
                write_commit: write_commit.clone(),
                custody: custody.clone(),
                terminal_proof: terminal_proof.clone(),
                terminal_transfer: Some(PendingJournalTerminal {
                    draft: t.draft.clone(),
                    transfer: change(&t.transfer, t.draft.commitment(max)?, &t.draft.target)?,
                }),
            }),
            _ => Err(CodecError::Inconsistent),
        }
    }
    fn require_live_transfer(
        &self,
        terminal: bool,
        policy: &QueryJournalProviderPolicy,
        admission: Option<&OriginalQueryAdmission>,
        current: &CurrentDdlOwner<'_>,
        route: &MetaScopeRoute,
        clock: InstantValue,
    ) -> Result<(), CodecError> {
        match self {
            Self::Accepted { value, .. } if !terminal => {
                self.require_original_admission(admission.ok_or(CodecError::Inconsistent)?)?;
                self.pending_write()
                    .ok_or(CodecError::Inconsistent)?
                    .draft
                    .require_current(value, policy, current, route, clock)
            }
            Self::Pending(v) if !terminal => v.draft.require_current(
                policy,
                admission.ok_or(CodecError::Inconsistent)?,
                current,
                route,
                clock,
            ),
            Self::Accepted {
                value,
                terminal_transfer: Some(t),
                ..
            } if terminal => t
                .draft
                .require_current(value, policy, current, route, clock),
            _ => Err(CodecError::Inconsistent),
        }
    }
    pub fn start(
        &self,
        terminal: bool,
        operation: &[u8],
        actor: JournalProviderActor,
        policy: &QueryJournalProviderPolicy,
        admission: Option<&OriginalQueryAdmission>,
        current: &CurrentDdlOwner<'_>,
        route: &MetaScopeRoute,
        clock: InstantValue,
        deadline: InstantValue,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.require_live_transfer(terminal, policy, admission, current, route, clock)?;
        let horizon = if terminal {
            current.anchor.anchor.expires_at
        } else {
            current
                .anchor
                .anchor
                .expires_at
                .min(admission.ok_or(CodecError::Inconsistent)?.expires_at)
        };
        require_start_deadline(clock, deadline, horizon)?;
        let max = policy.maximum_event_bytes;
        let (event_id, draft_sha256) = self.selected_transfer(terminal, max)?;
        let selector = crate::journal::command::JournalEventSelector {
            query_id: self.query_id().into(),
            event_id,
            draft_sha256,
        };
        if (crate::journal::command::QueryJournalIntent::Start {
            selector,
            actor: actor.clone(),
            terminal,
        })
        .operation_id()?
        .as_slice()
            != operation
        {
            return Err(CodecError::Inconsistent);
        }
        self.transfer_change(terminal, max, |t, sha, target| {
            t.start(sha, operation, actor, target, deadline, max, applied)
        })
    }
    pub fn acknowledge(
        &self,
        terminal: bool,
        actor: &JournalProviderActor,
        start: Hash,
        revision: ImmutableObjectRef,
        max: u64,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.transfer_change(terminal, max, |t, _, target| {
            t.ack(actor, start, revision, target, max, applied)
        })
    }
    /// The selected dedicated provider independently reads and validates the full
    /// canonical original event body; exact expected draft digest and byte SHA
    /// must match before recording its verified immutable object. No raw caller
    /// assertion is authority; actual Apply requires current role/owner/policy.
    pub fn verify(
        &self,
        terminal: bool,
        start: Hash,
        revision: &ImmutableObjectRef,
        observed_draft_sha: Hash,
        policy: &QueryJournalProviderPolicy,
        admission: Option<&OriginalQueryAdmission>,
        current: &CurrentDdlOwner<'_>,
        route: &MetaScopeRoute,
        clock: InstantValue,
        actor: JournalProviderActor,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.require_live_transfer(terminal, policy, admission, current, route, clock)?;
        let max = policy.maximum_event_bytes;
        self.transfer_change(terminal, max, |t, sha, target| {
            if sha != observed_draft_sha {
                return Err(CodecError::Inconsistent);
            }
            t.verify(start, revision, target, max, actor, applied)
        })
    }
    pub fn commit(
        &self,
        policy: &QueryJournalProviderPolicy,
        admission: &OriginalQueryAdmission,
        current: &CurrentDdlOwner<'_>,
        route: &MetaScopeRoute,
        clock: InstantValue,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        if self.pending_write().is_some() {
            self.require_live_transfer(false, policy, Some(admission), current, route, clock)?;
            return self.change_write(|step| {
                policy.require_revision(
                    &step.draft.owner.execution_id,
                    step.draft.event_id,
                    &step.draft.target,
                    &step.transfer.verified()?,
                )?;
                step.transfer.committed(applied)?;
                step.committed_at = Some(applied);
                Ok(())
            });
        }
        let Self::Pending(v) = self else {
            return Err(CodecError::Inconsistent);
        };
        v.draft
            .require_current(policy, admission, current, route, clock)?;
        let exact = v.transfer.verified()?;
        policy.require_revision(
            &v.draft.owner.execution_id,
            v.draft.event_id,
            &v.draft.target,
            &exact,
        )?;
        Ok(Self::Accepted {
            value: v.draft.accepted(exact, policy.maximum_event_bytes)?,
            accepted_transfer: v.transfer.committed(applied)?,
            write_commit: None,
            custody: WriteCustody::default(),
            terminal_proof: None,
            terminal_transfer: None,
        })
    }
    pub fn commit_terminal(
        &self,
        policy: &QueryJournalProviderPolicy,
        current: &CurrentDdlOwner<'_>,
        route: &MetaScopeRoute,
        clock: InstantValue,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let Self::Accepted { value, terminal_transfer: Some(t), .. } = self else {
            return Err(CodecError::Inconsistent);
        };
        t.draft.require_current(value, policy, current, route, clock)?;
        self.publish_verified_terminal(policy, applied)
    }

    fn publish_verified_terminal(
        &self, policy: &QueryJournalProviderPolicy, applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let Self::Accepted {
            value,
            accepted_transfer,
            write_commit,
            custody,
            terminal_proof: None,
            terminal_transfer: Some(t),
        } = self
        else {
            return Err(CodecError::Inconsistent);
        };
        let exact = t.transfer.verified()?;
        policy.require_revision(
            &t.draft.owner.execution_id,
            t.draft.event_id,
            &t.draft.target,
            &exact,
        )?;
        let mut next = value.clone();
        next.terminal = Some(TerminalQueryEvent {
            successor: (t.draft.owner != value.original_owner).then(|| t.draft.owner.clone()),
            state: t.draft.state,
            event_id: t.draft.event_id,
            timestamp_ms: t.draft.timestamp_ms,
            frame: exact,
        });
        next.append(&mut Vec::new(), policy.maximum_event_bytes)?;
        Ok(Self::Accepted {
            value: next,
            accepted_transfer: accepted_transfer.clone(),
            write_commit: write_commit.clone(),
            custody: custody.clone(),
            terminal_proof: Some(t.transfer.committed(applied)?),
            terminal_transfer: None,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalSelectedTransfer {
    pub event_id: [u8; 16],
    pub draft_sha256: Hash,
    pub original_event_acceptance_sha256: Hash,
    pub canonical_original_reserve_body: Vec<u8>,
    pub target: ImmutableObjectTarget,
    pub starter: Option<JournalProviderActor>,
    pub started_deadline: Option<InstantValue>,
    pub phase: FrameTransferPhase,
}
impl JournalSelectedTransfer {
    pub fn target_bytes(&self, max: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.target.append(&mut p, max)?;
        Ok(p)
    }
    pub fn acknowledged_ref_bytes(&self, max: u64) -> Result<Option<Vec<u8>>, CodecError> {
        match &self.phase {
            FrameTransferPhase::Acknowledged { revision, .. }
            | FrameTransferPhase::Verified { revision, .. } => {
                self.target.require_matches(revision, max)?;
                let mut p = Vec::new();
                revision.append(&mut p, max)?;
                Ok(Some(p))
            }
            _ => Ok(None),
        }
    }
    pub fn start_sha256(&self) -> Option<Hash> {
        match &self.phase {
            FrameTransferPhase::Reserved => None,
            FrameTransferPhase::Started { start_sha256 }
            | FrameTransferPhase::Acknowledged { start_sha256, .. }
            | FrameTransferPhase::Verified { start_sha256, .. } => Some(*start_sha256),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JournalDisposition {
    Accepted,
    Pending,
    Closed,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalIdempotency {
    pub principal: String,
    pub idempotency_key_sha256: Hash,
    pub query_id: String,
    pub disposition: JournalDisposition,
    pub acceptance_sha256: Hash,
}
impl QueryJournalIdempotency {
    pub fn for_acceptance(
        a: &QueryJournalAcceptance,
        max_event_bytes: u64,
    ) -> Result<Self, CodecError> {
        Ok(Self {
            principal: a.subject.principal.clone(),
            idempotency_key_sha256: a.idempotency_key_sha256,
            query_id: a.original_owner.execution_id.clone(),
            disposition: JournalDisposition::Accepted,
            acceptance_sha256: a.original_commitment(max_event_bytes)?,
        })
    }
    pub fn for_record(a: &QueryJournalRecord, max: u64) -> Result<Self, CodecError> {
        match a {
            QueryJournalRecord::Accepted { value, .. } => Self::for_acceptance(value, max),
            QueryJournalRecord::Pending(v) | QueryJournalRecord::Closed { original: v, .. } => {
                Ok(Self {
                    principal: v.draft.subject.principal.clone(),
                    idempotency_key_sha256: v.draft.idempotency_key_sha256,
                    query_id: v.draft.owner.execution_id.clone(),
                    disposition: if matches!(a, QueryJournalRecord::Closed { .. }) {
                        JournalDisposition::Closed
                    } else {
                        JournalDisposition::Pending
                    },
                    acceptance_sha256: v.draft.commitment(max)?,
                })
            }
        }
    }
    pub fn encode(&self, rev: u64) -> Result<Vec<u8>, CodecError> {
        if rev == 0 || crate::state::execution_owner_scope(&self.query_id)? != EXECUTION_OWNER_SCOPE
        {
            return Err(CodecError::Bounds);
        }
        nonzero(&self.idempotency_key_sha256)?;
        nonzero(&self.acceptance_sha256)?;
        let mut p = Vec::new();
        text(&mut p, &self.principal)?;
        p.extend(self.idempotency_key_sha256);
        text(&mut p, &self.query_id)?;
        p.push(match self.disposition {
            JournalDisposition::Accepted => 0,
            JournalDisposition::Pending => 1,
            JournalDisposition::Closed => 2,
        });
        p.extend(self.acceptance_sha256);
        storage::encode(
            Kind::QueryJournalIdempotency,
            rev,
            FEATURE_QUERY_JOURNAL,
            &p,
            MAX_ACCEPTANCE_RECORD_BYTES,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, f, p) = storage::decode(
            Kind::QueryJournalIdempotency,
            bytes,
            FEATURE_QUERY_JOURNAL,
            MAX_ACCEPTANCE_RECORD_BYTES,
        )?;
        if f != FEATURE_QUERY_JOURNAL {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let v = Self {
            principal: read_text(&mut r)?,
            idempotency_key_sha256: hash(&mut r)?,
            query_id: read_text(&mut r)?,
            disposition: match r.u8()? {
                0 => JournalDisposition::Accepted,
                1 => JournalDisposition::Pending,
                2 => JournalDisposition::Closed,
                _ => return Err(CodecError::NonCanonical),
            },
            acceptance_sha256: hash(&mut r)?,
        };
        r.finish()?;
        if v.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
}
/// Worst canonical retained pair bytes, including both full physical keys and
/// values. The same bound covers pending/START/ACK and terminal record forms;
/// actual state must fit the same MAX_ACCEPTANCE_RECORD_BYTES envelope.
pub const fn max_journal_key_bytes() -> usize {
    9 + 2 + 2 + EXECUTION_OWNER_SCOPE.len() + 2 + 2048 + 2 + 32
}
pub fn maximum_journal_pair_bytes() -> Result<u64, CodecError> {
    let value = storage::max_encoded_envelope_bytes(MAX_ACCEPTANCE_RECORD_BYTES)? as u64;
    let common = (9 + 2 + 2 + EXECUTION_OWNER_SCOPE.len()) as u64;
    let primary = common + 2 + 512;
    let index = max_journal_key_bytes() as u64;
    value
        .checked_mul(2)
        .and_then(|v| v.checked_add(primary))
        .and_then(|v| v.checked_add(index))
        .ok_or(CodecError::Bounds)
}
/// Exact actual selected primary/index physical charge plus reserved mandatory
/// future terminal/ACK headroom. Private fields prevent raw caller quota claims.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JournalPairOccupancy {
    bytes: u64,
    reserved: u64,
}
impl JournalPairOccupancy {
    pub fn for_record(
        g: u64,
        primary: &QueryJournalRecord,
        primary_rev: u64,
        index: &QueryJournalIdempotency,
        index_rev: u64,
        max_event_bytes: u64,
    ) -> Result<Self, CodecError> {
        if index != &QueryJournalIdempotency::for_record(primary, max_event_bytes)? {
            return Err(CodecError::Inconsistent);
        }
        let a = primary.encode(primary_rev, max_event_bytes)?;
        let i = index.encode(index_rev)?;
        let ak = query_acceptance_key(g, primary.query_id())?;
        let ik = query_idempotency_key(g, &index.principal, index.idempotency_key_sha256)?;
        let bytes = [a.len(), i.len(), ak.len(), ik.len()]
            .into_iter()
            .try_fold(0u64, |n, v| {
                n.checked_add(v as u64).ok_or(CodecError::Bounds)
            })?;
        let remaining = maximum_journal_pair_bytes()?
            .checked_sub(bytes)
            .ok_or(CodecError::Bounds)?;
        Ok(Self {
            bytes,
            reserved: if primary.permits_retirement() {
                0
            } else {
                remaining
            },
        })
    }
    #[cfg(test)]
    fn accepted(
        g: u64,
        primary: &QueryJournalAcceptance,
        primary_rev: u64,
        index: &QueryJournalIdempotency,
        index_rev: u64,
        max: u64,
    ) -> Result<Self, CodecError> {
        Self::for_record(
            g,
            &fixture_committed_record(primary, max)?,
            primary_rev,
            index,
            index_rev,
            max,
        )
    }
    pub fn bytes(self) -> u64 {
        self.bytes
    }
    pub fn reserved(self) -> u64 {
        self.reserved
    }
}
/// Canonical snapshot row identity and physical family. The bounded
/// selected snapshot closure must additionally join the exact provider
/// qualification, primary/index revision and budget+future receipt sums.
#[derive(Debug)]
pub enum JournalRelativeValue {
    Primary(QueryJournalRecord),
    Idempotency(QueryJournalIdempotency),
    Provider(crate::journal::provider::QueryJournalProviderAuthority),
}
#[derive(Debug)]
pub struct JournalRelativeRecord {
    pub revision: u64,
    pub value: JournalRelativeValue,
}
pub fn validate_relative_record(
    auxiliary: bool,
    relative: &[u8],
    raw: &[u8],
) -> Result<JournalRelativeRecord, CodecError> {
    let mut c = Cursor::new(relative);
    let tag = c.u8()?;
    if c.u8()? != 1 {
        return Err(CodecError::NonCanonical);
    }
    if read_frame(&mut c, 128)? != EXECUTION_OWNER_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    let (key, revision, value) = match (tag, auxiliary) {
        (58, false) => {
            let id = read_text(&mut c)?;
            let (r, v) =
                QueryJournalRecord::decode(raw, crate::journal::provider::MAX_JOURNAL_EVENT_BYTES)?;
            if v.query_id() != id {
                return Err(CodecError::Inconsistent);
            }
            (
                query_acceptance_key(1, &id)?,
                r,
                JournalRelativeValue::Primary(v),
            )
        }
        (59, true) => {
            let principal = read_text(&mut c)?;
            let key_sha: Hash = read_frame(&mut c, 32)?
                .try_into()
                .map_err(|_| CodecError::Bounds)?;
            let (r, v) = QueryJournalIdempotency::decode(raw)?;
            if v.principal != principal || v.idempotency_key_sha256 != key_sha {
                return Err(CodecError::Inconsistent);
            }
            (
                query_idempotency_key(1, &principal, key_sha)?,
                r,
                JournalRelativeValue::Idempotency(v),
            )
        }
        (60, false) => {
            let (r, v) = crate::journal::provider::QueryJournalProviderAuthority::decode(raw)?;
            (
                crate::journal::provider::query_journal_provider_key(1)?,
                r,
                JournalRelativeValue::Provider(v),
            )
        }
        _ => return Err(CodecError::Kind),
    };
    c.finish()?;
    if key.get(9..) != Some(relative) {
        return Err(CodecError::NonCanonical);
    }
    Ok(JournalRelativeRecord { revision, value })
}
/// Exact current accepted journal proof assembled from selected original
/// primary/index/admission and current global execution owner in one Apply.
pub struct CurrentAcceptedSessionAssignment<'a> {
    pub accepted: &'a QueryJournalAcceptance,
    pub index: &'a QueryJournalIdempotency,
    pub admission: &'a OriginalQueryAdmission,
    pub current_owner: CurrentDdlOwner<'a>,
    pub max_event_bytes: u64,
}
impl CurrentAcceptedSessionAssignment<'_> {
    pub fn require(
        &self,
        owner: &DdlExecutionOwner,
        route: &MetaScopeRoute,
        session: [u8; 16],
        revision: u64,
        operation: &[u8],
        property: &SqlProperty,
        subject: &SqlOwner,
        clock: InstantValue,
    ) -> Result<(), CodecError> {
        require_accepted_session_assignment(
            self.accepted,
            self.index,
            self.admission,
            owner,
            &self.current_owner,
            route,
            session,
            revision,
            operation,
            property,
            subject,
            clock,
            self.max_event_bytes,
        )
    }
}
/// Read-side exact accepted ownership proof consumed within the same selected
/// command. Neither a decoded record nor a caller-supplied anchor is authority.
pub fn require_accepted_session_assignment(
    accepted: &QueryJournalAcceptance,
    index: &QueryJournalIdempotency,
    admission: &OriginalQueryAdmission,
    owner: &DdlExecutionOwner,
    current: &CurrentDdlOwner<'_>,
    route: &MetaScopeRoute,
    session: [u8; 16],
    revision: u64,
    assignment_operation: &[u8],
    property: &SqlProperty,
    subject: &SqlOwner,
    clock: InstantValue,
    max_event_bytes: u64,
) -> Result<(), CodecError> {
    accepted.append(&mut Vec::new(), max_event_bytes)?;
    if accepted.terminal.is_some()
        || &accepted.original_owner != owner
        || &accepted.subject != subject
        || index != &QueryJournalIdempotency::for_acceptance(accepted, max_event_bytes)?
        || admission.owner != *subject
        || admission.query_operation_id != assignment_operation
        || admission.origin
            != (QueryOrigin::Session {
                id: session,
                revision,
            })
        || accepted.sql_admission_sha256 != admission.commitment()?
        || accepted.request_fingerprint != admission.scoped_request_fingerprint
        || accepted.assignment_statement_sha256
            != Some(session_assignment_statement_sha256(admission, property)?)
        || clock < admission.admitted_at
        || clock >= admission.expires_at
        || accepted.accepted.timestamp_ms < event_millis(admission.admitted_at)?
        || accepted.accepted.timestamp_ms > event_millis(clock)?
    {
        return Err(CodecError::Inconsistent);
    }
    owner.require_query(&admission.query_operation_id)?;
    current.require(owner, route, clock)
}

/// The original parser's exact single durable SET statement, bound to the
/// positively frozen query admission. A qualified full-event producer must
/// verify and retain this digest; an unrelated accepted SELECT cannot mint it.
pub fn session_assignment_statement_sha256(
    admission: &OriginalQueryAdmission,
    property: &SqlProperty,
) -> Result<Hash, CodecError> {
    let mut p = b"PANGROVA-QUERY-JOURNAL-SET-STATEMENT-V17\0".to_vec();
    p.extend(admission.evidence()?.original_query_admission_sha256);
    property.append(&mut p)?;
    Ok(Sha256::digest(&p).into())
}
pub fn require_start_deadline(
    now: InstantValue,
    deadline: InstantValue,
    horizon: InstantValue,
) -> Result<(), CodecError> {
    now.validate()?;
    deadline.validate()?;
    horizon.validate()?;
    if now >= deadline || deadline > horizon {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}
fn event_millis(v: InstantValue) -> Result<u64, CodecError> {
    v.validate()?;
    let seconds = u64::try_from(v.epoch_second).map_err(|_| CodecError::Bounds)?;
    seconds
        .checked_mul(1000)
        .and_then(|s| s.checked_add(u64::from(v.nano / 1_000_000)))
        .ok_or(CodecError::Bounds)
}
#[cfg(test)]
fn fixture_committed_record(
    value: &QueryJournalAcceptance,
    max: u64,
) -> Result<QueryJournalRecord, CodecError> {
    let make = |event_id,
                draft_sha256,
                target: &ImmutableObjectTarget,
                terminal,
                start_index: u64|
     -> Result<CommittedJournalTransfer, CodecError> {
        let actor = JournalProviderActor {
            certificate_sha256: [31; 32],
            enrollment_revision: 1,
        };
        let id = |index| PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        };
        let selector = crate::journal::command::JournalEventSelector {
            query_id: value.original_owner.execution_id.clone(),
            event_id,
            draft_sha256,
        };
        let operation = crate::journal::command::QueryJournalIntent::Start {
            selector,
            actor: actor.clone(),
            terminal,
        }
        .operation_id()?;
        let started_deadline = InstantValue {
            epoch_second: 30,
            nano: 0,
        };
        let start_sha256 = JournalTransfer::start_commitment(
            draft_sha256,
            &operation,
            &actor,
            target,
            started_deadline,
            max,
        )?;
        let cuts = OriginalTransferCuts::reserved()
            .started(id(start_index))?
            .acknowledged(id(start_index + 1))?
            .verified(id(start_index + 2))?;
        Ok(CommittedJournalTransfer {
            starter: actor.clone(),
            verifier: actor,
            started_deadline,
            start_sha256,
            reserved_at: id(start_index - 1),
            cuts,
            committed_at: id(start_index + 3),
        })
    };
    let d = value.accepted_draft();
    let accepted_transfer = make(d.event_id, d.commitment(max)?, &d.target, false, 2)?;
    let terminal_proof = if value.terminal.is_some() {
        let d = value.terminal_draft()?;
        Some(make(d.event_id, d.commitment(max)?, &d.target, true, 7)?)
    } else {
        None
    };
    Ok(QueryJournalRecord::Accepted {
        value: value.clone(),
        accepted_transfer,
        write_commit: None,
        custody: WriteCustody::default(),
        terminal_proof,
        terminal_transfer: None,
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{command::AnchorReceipt, object::ObjectProvider, state::AnchorState};
    fn at(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    pub(super) fn fixture() -> (
        QueryJournalAcceptance,
        OriginalQueryAdmission,
        MetaScopeRoute,
        AnchorState,
    ) {
        let subject = SqlOwner {
            tenant: "tenant".into(),
            principal: "writer".into(),
        };
        let admission = OriginalQueryAdmission {
            owner: subject.clone(),
            query_operation_id: b"query".to_vec(),
            origin: QueryOrigin::Session {
                id: [1; 16],
                revision: 7,
            },
            admitted_at: at(10),
            expires_at: at(100),
            raw_request_fingerprint: [2; 32],
            scoped_request_fingerprint: QueryOrigin::Session {
                id: [1; 16],
                revision: 7,
            }
            .scoped_fingerprint(&subject, [2; 32]),
            effective_properties_sha256: [3; 32],
        };
        let owner = DdlExecutionOwner {
            execution_id: "query".into(),
            owner_id: "coord".into(),
            owner_incarnation: "inc".into(),
            fence: 5,
            coordinator_certificate_sha256: [4; 32],
            coordinator_enrollment_revision: 6,
        };
        let frame = ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [5; 32],
            object_key: "journal/query/event".into(),
            version_id: "version".into(),
            size_bytes: 42,
            content_sha256: [6; 32],
        };
        let accepted = QueryJournalAcceptance {
            original_owner: owner,
            subject,
            idempotency_key_sha256: [7; 32],
            request_fingerprint: admission.scoped_request_fingerprint,
            sql_admission_sha256: admission.commitment().unwrap(),
            assignment_statement_sha256: Some(
                session_assignment_statement_sha256(
                    &admission,
                    &SqlProperty::Catalog("lake".into()),
                )
                .unwrap(),
            ),
            explicit_key: true,
            retention_ms: 600_000,
            accepted: AcceptedQueryEvent {
                event_id: [8; 16],
                timestamp_ms: 11_000,
                frame,
                acceptance_sha256: [9; 32],
            },
            terminal: None,
        };
        let route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        };
        let anchor = AnchorState {
            shuffle_sealed: false,
            publication_revision: None,
            anchor: AnchorReceipt {
                execution_id: "query".into(),
                owner_id: "coord".into(),
                owner_incarnation: "inc".into(),
                fencing_token: 5,
                acquired_at: at(11),
                expires_at: at(90),
            },
            version: 1,
            recovery_drain_state: 0,
            retired: false,
            query_tenant: None,
            coordinator_work: None,
            quality_parent: None,
        };
        (accepted, admission, route, anchor)
    }

    fn restored_initial_records(value: &QueryJournalAcceptance) -> [QueryJournalRecord; 2] {
        let pending = QueryJournalRecord::Pending(PendingJournalAcceptance {
            draft: value.accepted_draft(),
            transfer: JournalTransfer::reserved(PersistedLogId {
                term: 1,
                node_id: 1,
                index: 12,
            }),
        });
        [pending, fixture_committed_record(value, 1024).unwrap()].map(|record| {
            let bytes = record.encode(12, 1024).unwrap();
            QueryJournalRecord::decode(&bytes, 1024).unwrap().1
        })
    }

    pub(super) fn ordinary() -> (QueryJournalAcceptance, OriginalQueryAdmission) {
        let (mut value, mut admission, _, _) = fixture();
        admission.origin = QueryOrigin::Ordinary;
        admission.scoped_request_fingerprint = admission
            .origin
            .scoped_fingerprint(&admission.owner, admission.raw_request_fingerprint);
        admission.effective_properties_sha256 = crate::source::session::SqlProperties(vec![])
            .commitment()
            .unwrap();
        let bytes = admission.encode(1).unwrap();
        let (_, admission) = OriginalQueryAdmission::decode(&bytes).unwrap();
        value.request_fingerprint = admission.scoped_request_fingerprint;
        value.sql_admission_sha256 = admission.commitment().unwrap();
        value.assignment_statement_sha256 = None;
        (value, admission)
    }

    #[test]
    fn scheduled_quality_binds_term_subject_and_sql_but_not_session_writes() {
        let (mut value, mut admission) = ordinary();
        let ordinary = admission.clone();
        let scheduled = |epoch, holder_generation, holder_token| QueryOrigin::ScheduledQuality {
            epoch,
            holder_generation,
            holder_token,
        };
        admission.origin = scheduled(13, 7, 9);
        admission.scoped_request_fingerprint = admission
            .origin
            .scoped_fingerprint(&admission.owner, admission.raw_request_fingerprint);
        assert_eq!(
            meta_common::hex::encode_lower(&admission.scoped_request_fingerprint),
            "76791bbcfb2509d98f969be198efd67aadf595b8273d1590821e9e55f6fe3638"
        );
        assert_eq!(
            OriginalQueryAdmission::decode(&admission.encode(1).unwrap())
                .unwrap()
                .1,
            admission
        );
        value.request_fingerprint = admission.scoped_request_fingerprint;
        value.sql_admission_sha256 = admission.commitment().unwrap();
        let records = restored_initial_records(&value);
        for record in &records {
            record.require_original_admission(&admission).unwrap();
            assert!(record.require_original_admission(&ordinary).is_err());
        }
        for origin in [
            scheduled(14, 7, 9),
            scheduled(13, 8, 9),
            scheduled(13, 7, 10),
        ] {
            let mut other = admission.clone();
            other.origin = origin;
            other.scoped_request_fingerprint =
                origin.scoped_fingerprint(&other.owner, other.raw_request_fingerprint);
            assert_ne!(
                other.scoped_request_fingerprint,
                admission.scoped_request_fingerprint
            );
            for record in &records {
                assert!(record.require_original_admission(&other).is_err());
            }
        }
        for origin in [
            scheduled(0, 7, 9),
            scheduled(-1, 7, 9),
            scheduled(13, 0, 9),
            scheduled(13, u64::MAX, 9),
            scheduled(13, 7, 0),
        ] {
            let mut invalid = admission.clone();
            invalid.origin = origin;
            invalid.scoped_request_fingerprint =
                origin.scoped_fingerprint(&invalid.owner, invalid.raw_request_fingerprint);
            assert!(invalid.commitment().is_err());
        }
        assert!(admission.evidence().is_err());
        value.assignment_statement_sha256 = fixture().0.assignment_statement_sha256;
        for record in restored_initial_records(&value) {
            assert!(record.require_original_admission(&admission).is_err());
        }
        admission.effective_properties_sha256 = [3; 32];
        assert!(admission.commitment().is_err());
    }

    #[test]
    fn ordinary_query_cannot_commit_an_assignment_statement() {
        let (_, admission) = ordinary();
        let property = SqlProperty::Catalog("lake".into());
        assert!(session_assignment_statement_sha256(&admission, &property).is_err());
    }

    #[test]
    fn restored_journal_cannot_carry_a_session_assignment_for_an_ordinary_query() {
        let (session, selected, _, _) = fixture();
        let (mut value, admission) = ordinary();
        for record in restored_initial_records(&session) {
            record.require_original_admission(&selected).unwrap();
        }
        for record in restored_initial_records(&value) {
            record.require_original_admission(&admission).unwrap();
        }
        // Rebuild the whole pair of event proofs after transplanting a real SET digest.
        value.assignment_statement_sha256 = session.assignment_statement_sha256;
        let rejected = restored_initial_records(&value)
            .map(|record| record.require_original_admission(&admission).is_err());
        assert_eq!(rejected, [true, true]);
    }

    #[test]
    fn restored_journal_initial_start_deadline_cannot_outlive_admission() {
        let (mut value, mut admission) = ordinary();
        // The committed fixture started with a deadline at 30. Reservation has no START yet.
        admission.expires_at = at(30);
        value.sql_admission_sha256 = admission.commitment().unwrap();
        for record in restored_initial_records(&value) {
            record.require_original_admission(&admission).unwrap();
        }
        admission.expires_at = at(29);
        value.sql_admission_sha256 = admission.commitment().unwrap();
        let [pending, accepted] = restored_initial_records(&value);
        pending.require_original_admission(&admission).unwrap();
        assert!(accepted.require_original_admission(&admission).is_err());
    }

    #[test]
    fn restored_journal_timestamp_respects_exclusive_expiry_at_millisecond_precision() {
        let (mut value, mut admission) = ordinary();
        admission.expires_at = at(11);
        value.sql_admission_sha256 = admission.commitment().unwrap();
        let [pending, _] = restored_initial_records(&value);
        assert!(pending.require_original_admission(&admission).is_err());
        admission.expires_at.nano = 1_000;
        value.sql_admission_sha256 = admission.commitment().unwrap();
        let [pending, _] = restored_initial_records(&value);
        pending.require_original_admission(&admission).unwrap();
    }

    #[test]
    fn accepted_primary_index_and_session_assignment_are_exact() {
        let (a, q, route, anchor) = fixture();
        let index = QueryJournalIdempotency::for_acceptance(&a, 1024).unwrap();
        let record = fixture_committed_record(&a, 1024).unwrap();
        let raw = record.encode(12, 1024).unwrap();
        assert_eq!(
            QueryJournalRecord::decode(&raw, 1024).unwrap(),
            (12, record)
        );
        assert_eq!(
            QueryJournalIdempotency::decode(&index.encode(12).unwrap()).unwrap(),
            (12, index.clone())
        );
        assert_ne!(
            query_acceptance_key(1, "query").unwrap(),
            query_idempotency_key(1, "writer", [7; 32]).unwrap()
        );
        let owner = &a.original_owner;
        let current = CurrentDdlOwner {
            identity: owner,
            anchor: &anchor,
            execution_route: &route,
        };
        let check = |a: &QueryJournalAcceptance,
                     idx: &QueryJournalIdempotency,
                     q: &OriginalQueryAdmission,
                     owner: &DdlExecutionOwner,
                     current: &CurrentDdlOwner<'_>,
                     session,
                     rev,
                     op: &[u8],
                     now| {
            require_accepted_session_assignment(
                a,
                idx,
                q,
                owner,
                current,
                &route,
                session,
                rev,
                op,
                &SqlProperty::Catalog("lake".into()),
                &q.owner,
                now,
                1024,
            )
        };
        assert!(
            check(
                &a,
                &index,
                &q,
                owner,
                &current,
                [1; 16],
                7,
                b"query",
                at(15)
            )
            .is_ok()
        );
        assert!(
            check(
                &a,
                &index,
                &q,
                owner,
                &current,
                [1; 16],
                8,
                b"query",
                at(15)
            )
            .is_err()
        );
        assert!(
            check(
                &a,
                &index,
                &q,
                owner,
                &current,
                [1; 16],
                7,
                b"other",
                at(15)
            )
            .is_err()
        );
        assert!(
            require_accepted_session_assignment(
                &a,
                &index,
                &q,
                owner,
                &current,
                &route,
                [1; 16],
                7,
                b"query",
                &SqlProperty::Catalog("changed".into()),
                &q.owner,
                at(15),
                1024
            )
            .is_err()
        );
        let mut unrelated = a.clone();
        unrelated.assignment_statement_sha256 = None;
        let unrelated_index = QueryJournalIdempotency::for_acceptance(&unrelated, 1024).unwrap();
        assert!(
            check(
                &unrelated,
                &unrelated_index,
                &q,
                owner,
                &current,
                [1; 16],
                7,
                b"query",
                at(15)
            )
            .is_err()
        );
        assert!(
            check(
                &a,
                &index,
                &q,
                owner,
                &current,
                [1; 16],
                7,
                b"query",
                at(100)
            )
            .is_err()
        );
        assert!(
            check(
                &a,
                &index,
                &q,
                owner,
                &current,
                [1; 16],
                7,
                b"query",
                at(90)
            )
            .is_err()
        );
        let mut stale = anchor.clone();
        stale.anchor.fencing_token = 6;
        let stale = CurrentDdlOwner {
            identity: owner,
            anchor: &stale,
            execution_route: &route,
        };
        assert!(check(&a, &index, &q, owner, &stale, [1; 16], 7, b"query", at(15)).is_err());
        let mut missing = index.clone();
        missing.acceptance_sha256 = [10; 32];
        assert!(
            check(
                &a,
                &missing,
                &q,
                owner,
                &current,
                [1; 16],
                7,
                b"query",
                at(15)
            )
            .is_err()
        );
        let mut other = a.clone();
        other.accepted.timestamp_ms = 16_000;
        let other_index = QueryJournalIdempotency::for_acceptance(&other, 1024).unwrap();
        assert!(
            check(
                &other,
                &other_index,
                &q,
                owner,
                &current,
                [1; 16],
                7,
                b"query",
                at(15)
            )
            .is_err()
        );
    }
    #[test]
    fn exact_initial_pair_reserves_mandatory_terminal_growth_before_admission() {
        use crate::execution::owner::ExecutionOwnerBudget;
        let (mut a, _, _, _) = fixture();
        let index = QueryJournalIdempotency::for_acceptance(&a, 1024).unwrap();
        let first = JournalPairOccupancy::accepted(1, &a, 12, &index, 12, 1024).unwrap();
        let capacity = maximum_journal_pair_bytes().unwrap();
        assert_eq!(first.bytes() + first.reserved(), capacity);
        let b = ExecutionOwnerBudget {
            max_task_windows: 0,
            max_task_window_slots: 0,
            max_task_window_credits: 0,
            task_windows: 0,
            task_window_slots: 0,
            task_window_credits: 0,
            released_task_records: 0,
            table_terms: 0,
            max_anchors: 2,
            max_protections: 2,
            max_windows: 2,
            max_windows_per_execution: 1,
            max_bytes: 1000,
            max_lease_millis: 1000,
            anchors: 0,
            protections: 0,
            windows: 0,
            bytes: 0,
            max_journal_records: 2,
            max_journal_bytes: capacity,
            max_journal_event_bytes: 1024,
            journal_records: 0,
            journal_bytes: 0,
            journal_reserved_bytes: 0,
        };
        let admitted = b.replace_journal_pair(None, Some(first)).unwrap().unwrap();
        assert_eq!(
            ExecutionOwnerBudget::decode(&admitted.encode(13).unwrap()).unwrap(),
            (13, admitted)
        );
        assert_eq!(admitted.journal_records, 2);
        assert!(
            admitted
                .replace_journal_pair(None, Some(first))
                .unwrap()
                .is_none()
        );
        let small = ExecutionOwnerBudget {
            max_journal_bytes: capacity - 1,
            ..b
        };
        assert!(small.validate().is_err());
        a.terminal = Some(TerminalQueryEvent {
            successor: None,
            state: TerminalQueryState::Finished,
            event_id: [10; 16],
            timestamp_ms: 20_000,
            frame: ImmutableObjectRef {
                object_key: "journal/query/terminal".into(),
                ..a.accepted.frame.clone()
            },
        });
        let terminal = JournalPairOccupancy::accepted(1, &a, 14, &index, 12, 1024).unwrap();
        assert!(terminal.bytes() > first.bytes());
        assert_eq!(terminal.reserved(), 0);
        let done = admitted
            .replace_journal_pair(Some(first), Some(terminal))
            .unwrap()
            .unwrap();
        assert_eq!(done.journal_records, 2);
        assert_eq!(done.journal_reserved_bytes, 0);
        assert_eq!(done.journal_bytes, terminal.bytes());
        assert_eq!(
            done.replace_journal_pair(Some(terminal), None)
                .unwrap()
                .unwrap(),
            b
        );
        assert_eq!(b.future_bytes().unwrap(), 1000 + capacity);
        assert_eq!(b.future_records().unwrap(), 16);

        // The signed record limit is 21. One execution reserves five rows,
        // released tasks retain fourteen, leaving exactly one journal pair.
        let shared = ExecutionOwnerBudget {
            max_task_windows: 1,
            max_task_window_slots: 2,
            max_task_window_credits: 1,
            max_journal_records: 4,
            max_journal_bytes: 2 * capacity,
            max_bytes: 65536,
            anchors: 1,
            protections: 1,
            bytes: 8192,
            released_task_records: 14,
            ..b
        };
        assert_eq!(shared.future_records().unwrap(), 21);
        let full = shared
            .replace_journal_pair(None, Some(first))
            .unwrap()
            .unwrap();
        assert_eq!(full.journal_reserved_bytes, first.reserved());
        assert!(
            full.replace_journal_pair(None, Some(first))
                .unwrap()
                .is_none()
        );
        assert!(
            full.replace_occupancy(0, 128, true, true)
                .unwrap()
                .is_none()
        );
        assert!(
            full.replace_window_occupancy(0, 128, false, true)
                .unwrap()
                .is_none()
        );
        assert!(
            full.apply_task_window_change(0, 512, 1, 1, 1, 0)
                .unwrap()
                .is_none()
        );
        let excess = ExecutionOwnerBudget {
            released_task_records: 15,
            ..full
        };
        assert!(excess.encode(14).is_err());
        let settled = full
            .replace_journal_pair(Some(first), Some(terminal))
            .unwrap()
            .unwrap();
        assert_eq!(settled.journal_reserved_bytes, 0);
        assert_eq!(settled.journal_bytes, terminal.bytes());
        assert_eq!(settled.released_task_records, 14);
        assert_eq!(
            settled.replace_journal_pair(Some(terminal), None).unwrap(),
            Some(shared)
        );
    }
    #[test]
    fn terminal_start_cannot_precede_initial_acceptance_commit_even_with_later_terminal_commit() {
        let (mut a, _, _, _) = fixture();
        a.terminal = Some(TerminalQueryEvent {
            successor: None,
            state: TerminalQueryState::Finished,
            event_id: [10; 16],
            timestamp_ms: 20_000,
            frame: ImmutableObjectRef {
                object_key: "journal/query/terminal".into(),
                ..a.accepted.frame.clone()
            },
        });
        let mut record = fixture_committed_record(&a, 1024).unwrap();
        assert!(record.encode(14, 1024).is_ok());
        let QueryJournalRecord::Accepted {
            terminal_proof: Some(proof),
            ..
        } = &mut record
        else {
            panic!("expected terminal proof")
        };
        let id = |index| PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        };
        proof.reserved_at = id(3);
        proof.cuts = OriginalTransferCuts::reserved()
            .started(id(4))
            .unwrap()
            .acknowledged(id(6))
            .unwrap()
            .verified(id(8))
            .unwrap();
        assert!(proof.require_at(id(14)).is_ok());
        assert!(record.encode(14, 1024).is_err());
    }
    #[test]
    fn one_original_journal_reservation_custody_verify_accept_and_terminal_chain() {
        terminal_chain(false);
    }

    #[test]
    fn sealed_shuffle_keeps_the_initial_acceptance_and_fences_every_terminal_phase() {
        terminal_chain(true);
    }

    fn terminal_chain(resumed: bool) {
        let (a, q, route, anchor) = fixture();
        let (a, q) = if resumed { ordinary() } else { (a, q) };
        let policy = QueryJournalProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [5; 32],
            key_prefix: "journal".into(),
            signer_sha256: [21; 32],
            maximum_event_bytes: 4096,
        };
        let event = [8; 16];
        let query_sha = crate::source::publication::hex(&Sha256::digest(b"query").into());
        let target = ImmutableObjectTarget {
            provider: policy.provider,
            scope_sha256: policy.scope_sha256,
            size_bytes: 42,
            content_sha256: [6; 32],
            object_key: format!(
                "journal/{}/{}/{}.json",
                query_sha,
                "08".repeat(16),
                "06".repeat(32)
            ),
        };
        let draft = QueryJournalDraft {
            owner: a.original_owner.clone(),
            subject: a.subject.clone(),
            idempotency_key_sha256: a.idempotency_key_sha256,
            request_fingerprint: a.request_fingerprint,
            sql_admission_sha256: a.sql_admission_sha256,
            assignment_statement_sha256: a.assignment_statement_sha256,
            explicit_key: true,
            retention_ms: a.retention_ms,
            event_id: event,
            timestamp_ms: 11_000,
            acceptance_sha256: a.accepted.acceptance_sha256,
            target: target.clone(),
        };
        let owner = &a.original_owner;
        let current = CurrentDdlOwner {
            identity: owner,
            anchor: &anchor,
            execution_route: &route,
        };
        let pending = QueryJournalRecord::reserve(
            draft.clone(),
            &policy,
            &q,
            &current,
            &route,
            at(15),
            PersistedLogId {
                term: 1,
                node_id: 1,
                index: 1,
            },
        )
        .unwrap();
        let pi = QueryJournalIdempotency::for_record(&pending, 4096).unwrap();
        assert_eq!(pi.disposition, JournalDisposition::Pending);
        assert!(pending.accepted().is_none());
        use crate::journal::command::{
            QueryJournalCommand, QueryJournalIntent, QueryJournalReceipt,
        };
        let (count, bytes) = QueryJournalReceipt::future_receipt_reserve(&pending, 32768).unwrap();
        assert_eq!(count, 9);
        let slot = QueryJournalReceipt::progress_storage_bytes("query", 32768).unwrap();
        assert_eq!(bytes, 9 * slot);
        let pk = query_acceptance_key(1, "query").unwrap();
        let ik = query_idempotency_key(1, &pi.principal, pi.idempotency_key_sha256).unwrap();
        assert!(
            validate_relative_record(false, &pk[9..], &pending.encode(1, 4096).unwrap()).is_ok()
        );
        assert!(
            validate_relative_record(true, &pk[9..], &pending.encode(1, 4096).unwrap()).is_err()
        );
        assert!(validate_relative_record(true, &ik[9..], &pi.encode(1).unwrap()).is_ok());
        assert!(validate_relative_record(false, &ik[9..], &pi.encode(1).unwrap()).is_err());
        let intent = QueryJournalIntent::Reserve(draft.clone());
        let mut root_route = route.clone();
        root_route.scope_id = crate::root::directory::ROOT_DIRECTORY_SCOPE.to_vec();
        let mut registry_route = route.clone();
        registry_route.scope_id = crate::coordinator::COORDINATOR_REGISTRY_SCOPE.to_vec();
        let transport = crate::source::transport::SourceTransportActor {
            certificate_sha256: owner.coordinator_certificate_sha256,
            enrollment_revision: owner.coordinator_enrollment_revision,
            enrollment_sha256: [1; 32],
            permanent_process_sha256: [2; 32],
            root_route,
            registry_route,
        };
        let cmd = QueryJournalCommand {
            route: route.clone(),
            operation_id: intent.operation_id().unwrap(),
            intent_sha256: QueryJournalCommand::intent_digest(&intent, at(20)).unwrap(),
            intent,
            absolute_deadline: at(20),
            observed_at: at(15),
            activation_version: 1,
            transport,
            archive_evidence: None,
        };
        let outer = crate::command::TypedCommand::QueryJournal(cmd.clone());
        let wire = outer.encode_payload(32768).unwrap();
        assert_eq!(&wire[..2], &36u16.to_be_bytes());
        assert_eq!(
            crate::command::TypedCommand::decode_payload(
                &wire,
                outer.required_features(),
                1,
                32768
            )
            .unwrap(),
            outer
        );
        assert!(crate::command::TypedCommand::decode_payload(&wire, 0, 1, 32768).is_err());
        let mut bad = cmd.clone();
        bad.intent_sha256[0] ^= 1;
        assert!(bad.validate().is_err());
        let mut bad = cmd;
        bad.transport.enrollment_revision += 1;
        assert!(bad.validate().is_err());

        let occupied = JournalPairOccupancy::for_record(1, &pending, 1, &pi, 1, 4096).unwrap();
        assert_eq!(
            occupied.bytes() + occupied.reserved(),
            maximum_journal_pair_bytes().unwrap()
        );
        let actor = JournalProviderActor {
            certificate_sha256: [22; 32],
            enrollment_revision: 3,
        };
        let log = |index| PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        };
        let selector = crate::journal::command::JournalEventSelector {
            query_id: draft.owner.execution_id.clone(),
            event_id: draft.event_id,
            draft_sha256: draft.commitment(4096).unwrap(),
        };
        let start_op = crate::journal::command::QueryJournalIntent::Start {
            selector,
            actor: actor.clone(),
            terminal: false,
        }
        .operation_id()
        .unwrap();
        let observed = ImmutableObjectRef {
            provider: target.provider,
            scope_sha256: target.scope_sha256,
            object_key: target.object_key.clone(),
            version_id: "v1".into(),
            size_bytes: target.size_bytes,
            content_sha256: target.content_sha256,
        };
        assert!(
            pending
                .acknowledge(false, &actor, [1; 32], observed.clone(), 4096, log(3))
                .is_err()
        );
        assert!(
            pending
                .start(
                    false,
                    &start_op,
                    actor.clone(),
                    &policy,
                    Some(&q),
                    &current,
                    &route,
                    at(15),
                    at(91),
                    log(2)
                )
                .is_err()
        );
        let started = pending
            .start(
                false,
                &start_op,
                actor.clone(),
                &policy,
                Some(&q),
                &current,
                &route,
                at(15),
                at(20),
                log(2),
            )
            .unwrap();
        assert_eq!(
            started
                .selected_transfer_observation(false, 4096)
                .unwrap()
                .started_deadline,
            Some(at(20))
        );
        assert!(started.require_at(log(1)).is_err());
        assert!(started.require_at(log(2)).is_ok());
        assert!(
            started
                .require_at(PersistedLogId {
                    term: 2,
                    node_id: 9,
                    index: 2
                })
                .is_err()
        );
        assert!(
            started
                .require_at(PersistedLogId {
                    term: 2,
                    node_id: 9,
                    index: 3
                })
                .is_ok()
        );
        assert_eq!(started.future_receipt_count(), 8);
        assert!(
            started
                .start(
                    false,
                    &start_op,
                    actor.clone(),
                    &policy,
                    Some(&q),
                    &current,
                    &route,
                    at(15),
                    at(20),
                    log(2)
                )
                .is_err()
        );
        let QueryJournalRecord::Pending(started_record) = &started else {
            panic!()
        };
        let FrameTransferPhase::Started { start_sha256 } = started_record.transfer.phase else {
            panic!()
        };
        let wrong = JournalProviderActor {
            certificate_sha256: [23; 32],
            enrollment_revision: 3,
        };
        assert!(
            started
                .acknowledge(false, &wrong, start_sha256, observed.clone(), 4096, log(3))
                .is_err()
        );
        let ack = started
            .acknowledge(false, &actor, start_sha256, observed.clone(), 4096, log(3))
            .unwrap();
        assert_eq!(ack.future_receipt_count(), 7);
        assert!(ack.accepted().is_none());
        assert!(
            ack.commit(&policy, &q, &current, &route, at(15), log(5))
                .is_err()
        );
        assert!(
            ack.verify(
                false,
                start_sha256,
                &observed,
                [99; 32],
                &policy,
                Some(&q),
                &current,
                &route,
                at(15),
                actor.clone(),
                log(4)
            )
            .is_err()
        );
        assert!(
            ack.verify(
                false,
                start_sha256,
                &observed,
                draft.commitment(4096).unwrap(),
                &policy,
                Some(&q),
                &current,
                &route,
                at(100),
                actor.clone(),
                log(4)
            )
            .is_err()
        );
        let verified = ack
            .verify(
                false,
                start_sha256,
                &observed,
                draft.commitment(4096).unwrap(),
                &policy,
                Some(&q),
                &current,
                &route,
                at(15),
                actor.clone(),
                log(4),
            )
            .unwrap();
        assert_eq!(verified.future_receipt_count(), 6);
        let accepted = verified
            .commit(&policy, &q, &current, &route, at(15), log(5))
            .unwrap();
        assert_eq!(accepted.future_receipt_count(), 5);
        let ai = QueryJournalIdempotency::for_record(&accepted, 4096).unwrap();
        assert_eq!(ai.disposition, JournalDisposition::Accepted);
        assert_ne!(ai.acceptance_sha256, pi.acceptance_sha256);
        assert_eq!(
            QueryJournalRecord::decode(&accepted.encode(5, 4096).unwrap(), 4096).unwrap(),
            (5, accepted.clone())
        );
        let terminal_target = ImmutableObjectTarget {
            object_key: format!(
                "journal/{}/{}/{}.json",
                query_sha,
                "24".repeat(16),
                "25".repeat(32)
            ),
            content_sha256: [37; 32],
            ..target
        };
        let mut signer = owner.clone();
        let mut latest = anchor.clone();
        if resumed {
            signer.fence += 1;
            signer.owner_id = "replacement".into();
            signer.owner_incarnation = "new-process".into();
            signer.coordinator_certificate_sha256 = [61; 32];
            signer.coordinator_enrollment_revision = 3;
            latest.anchor.owner_id = signer.owner_id.clone();
            latest.anchor.owner_incarnation = signer.owner_incarnation.clone();
            latest.anchor.fencing_token = signer.fence;
            latest.anchor.acquired_at = at(16);
            latest.query_tenant = Some(a.subject.tenant.clone());
            latest.recovery_drain_state = 1;
            latest.shuffle_sealed = true;
            latest.version += 2;
        }
        let terminal_draft = QueryJournalTerminalDraft {
            owner: signer.clone(),
            state: TerminalQueryState::Finished,
            event_id: [36; 16],
            timestamp_ms: 20_000,
            target: terminal_target.clone(),
        };
        let prior = current;
        let current = CurrentDdlOwner {
            identity: &signer,
            anchor: &latest,
            execution_route: &route,
        };
        if resumed {
            let mut wrong = latest.clone();
            wrong.shuffle_sealed = false;
            let unsealed = CurrentDdlOwner {
                identity: &signer,
                anchor: &wrong,
                execution_route: &route,
            };
            for bad in [&prior, &unsealed] {
                assert!(accepted.reserve_terminal(
                    terminal_draft.clone(), &policy, bad, &route, at(20), log(6)
                ).is_err());
            }
            let mut stale = terminal_draft.clone();
            stale.owner = owner.clone();
            assert!(accepted.reserve_terminal(stale, &policy, &current, &route, at(20), log(6)).is_err());
        }
        let pending = accepted
            .reserve_terminal(
                terminal_draft.clone(),
                &policy,
                &current,
                &route,
                at(20),
                log(6),
            )
            .unwrap();
        assert_eq!(pending.future_receipt_count(), 4);
        assert_eq!(pending.shuffle_successor(), resumed.then_some(&signer));
        let (_, pending) = QueryJournalRecord::decode(&pending.encode(6, 4096).unwrap(), 4096).unwrap();
        let selector = crate::journal::command::JournalEventSelector {
            query_id: terminal_draft.owner.execution_id.clone(),
            event_id: terminal_draft.event_id,
            draft_sha256: terminal_draft.commitment(4096).unwrap(),
        };
        let terminal_op = crate::journal::command::QueryJournalIntent::Start {
            selector,
            actor: actor.clone(),
            terminal: true,
        }
        .operation_id()
        .unwrap();
        let p = pending
            .start(
                true,
                &terminal_op,
                actor.clone(),
                &policy,
                None,
                &current,
                &route,
                at(20),
                at(30),
                log(7),
            )
            .unwrap();
        assert_eq!(p.future_receipt_count(), 3);
        let QueryJournalRecord::Accepted {
            terminal_transfer: Some(t),
            ..
        } = &p
        else {
            panic!()
        };
        let FrameTransferPhase::Started { start_sha256 } = t.transfer.phase else {
            panic!()
        };
        let observed = ImmutableObjectRef {
            provider: terminal_target.provider,
            scope_sha256: terminal_target.scope_sha256,
            object_key: terminal_target.object_key.clone(),
            version_id: "v2".into(),
            size_bytes: terminal_target.size_bytes,
            content_sha256: terminal_target.content_sha256,
        };
        let p = p
            .acknowledge(true, &actor, start_sha256, observed.clone(), 4096, log(8))
            .unwrap();
        assert_eq!(p.future_receipt_count(), 2);
        assert!(!p.terminal());
        let p = p
            .verify(
                true,
                start_sha256,
                &observed,
                terminal_draft.commitment(4096).unwrap(),
                &policy,
                None,
                &current,
                &route,
                at(20),
                actor.clone(),
                log(9),
            )
            .unwrap();
        assert_eq!(p.future_receipt_count(), 1);
        if resumed {
            assert!(p.commit_terminal(&policy, &prior, &route, at(20), log(10)).is_err());
            assert!(p.commit_terminal(&policy, &current, &route, latest.anchor.expires_at, log(10)).is_err());
        }
        let terminal = p
            .commit_terminal(&policy, &current, &route, at(20), log(10))
            .unwrap();
        assert!(terminal.terminal());
        let (_, restored) = QueryJournalRecord::decode(&terminal.encode(10, 4096).unwrap(), 4096).unwrap();
        assert_eq!(restored, terminal);
        assert_eq!(restored.shuffle_successor(), resumed.then_some(&signer));
        assert_eq!(&restored.accepted().unwrap().original_owner, owner);
        restored.require_original_admission(&q).unwrap();
        if resumed {
            let mut value = restored.accepted().unwrap().clone();
            let encodes = |v: &QueryJournalAcceptance| v.append(&mut Vec::new(), 4096).is_ok();
            assert!(encodes(&value));
            value.explicit_key = false;
            assert!(!encodes(&value));
            value.explicit_key = true;
            value.assignment_statement_sha256 = Some([2; 32]);
            assert!(!encodes(&value));
            value.assignment_statement_sha256 = None;
            value.terminal.as_mut().unwrap().successor = Some(owner.clone());
            assert!(!encodes(&value));
            let mut other = signer.clone();
            other.execution_id.push('x');
            value.terminal.as_mut().unwrap().successor = Some(other);
            assert!(!encodes(&value));
        }
        assert!(restored
            .reserve_terminal(terminal_draft, &policy, &current, &route, at(21), log(11))
            .is_err());
        assert_eq!(terminal.future_receipt_count(), 0);
        let ti = QueryJournalIdempotency::for_record(&terminal, 4096).unwrap();
        assert_eq!(ai, ti);
        assert_eq!(
            JournalPairOccupancy::for_record(1, &terminal, 10, &ti, 5, 4096)
                .unwrap()
                .reserved(),
            0
        );
    }
    #[test]
    fn terminal_receipt_retains_original_key_but_never_admits_new_assignment() {
        let (mut a, q, route, anchor) = fixture();
        let index = QueryJournalIdempotency::for_acceptance(&a, 1024).unwrap();
        a.terminal = Some(TerminalQueryEvent {
            successor: None,
            state: TerminalQueryState::Finished,
            event_id: [10; 16],
            timestamp_ms: 20_000,
            frame: ImmutableObjectRef {
                object_key: "journal/query/terminal".into(),
                ..a.accepted.frame.clone()
            },
        });
        assert_eq!(
            QueryJournalIdempotency::for_acceptance(&a, 1024).unwrap(),
            index
        );
        assert_eq!(a.terminal_replay_until_ms().unwrap(), Some(620_000));
        let current = CurrentDdlOwner {
            identity: &a.original_owner,
            anchor: &anchor,
            execution_route: &route,
        };
        assert!(
            require_accepted_session_assignment(
                &a,
                &index,
                &q,
                &a.original_owner,
                &current,
                &route,
                [1; 16],
                7,
                b"query",
                &SqlProperty::Catalog("lake".into()),
                &q.owner,
                at(30),
                1024
            )
            .is_err()
        );
    }
}
