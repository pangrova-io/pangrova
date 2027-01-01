//! Generation-scoped keys, execution anchors and operation receipts.
//! Snapshot restore validates each relative record before checking the full roster.
use crate::command::{
    framed, opaque, read_frame, read_text, text, AnchorReceipt, InstantValue, MetaScopeRoute,
    FEATURE_RENEW_OWNED,
};
use crate::storage::{decode, encode, CodecError, Cursor, Kind};

pub const ACTIVE_GENERATION_KEY: &[u8] = b"\x01fsm-active-generation";
pub const GENERATION_HIGH_WATER_KEY: &[u8] = b"\x01fsm-generation-high-water";
pub const LAST_APPLIED_KEY: &[u8] = b"\x01fsm-last-applied";
pub const APPLIED_MEMBERSHIP_KEY: &[u8] = b"\x01fsm-applied-membership";
pub const SNAPSHOT_SELECTION_KEY: &[u8] = b"\x01fsm-snapshot-selection";
const MAX_STATE: usize = 32768;

pub fn encode_active_generation(generation: u64) -> Result<Vec<u8>, CodecError> {
    if generation == 0 {
        return Err(CodecError::Bounds);
    }
    encode(
        Kind::ActiveGeneration,
        generation,
        0,
        &generation.to_be_bytes(),
        8,
    )
}
pub fn decode_active_generation(bytes: &[u8]) -> Result<u64, CodecError> {
    let (rev, _, p) = decode(Kind::ActiveGeneration, bytes, 0, 8)?;
    let mut c = Cursor::new(p);
    let g = c.u64()?;
    c.finish()?;
    if g == 0 || g != rev {
        return Err(CodecError::Inconsistent);
    }
    Ok(g)
}
pub fn generation_prefix(generation: u64) -> Result<Vec<u8>, CodecError> {
    if generation == 0 {
        return Err(CodecError::Bounds);
    }
    let mut k = vec![1];
    k.extend(generation.to_be_bytes());
    Ok(k)
}
pub fn generation_range(generation: u64) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    Ok((
        generation_prefix(generation)?,
        match generation.checked_add(1) {
            Some(g) => generation_prefix(g)?,
            None => vec![2],
        },
    ))
}
/// Exclusive end of the bytewise interval containing all keys with this prefix.
pub fn prefix_upper_bound(prefix: &[u8]) -> Result<Vec<u8>, CodecError> {
    let last = prefix
        .iter()
        .rposition(|byte| *byte != u8::MAX)
        .ok_or(CodecError::Bounds)?;
    let mut upper = prefix[..=last].to_vec();
    upper[last] += 1;
    Ok(upper)
}
fn relative_key(kind: u8, scope: &[u8], fields: &[&[u8]]) -> Result<Vec<u8>, CodecError> {
    opaque(scope)?;
    let mut k = vec![kind, 1]; // explicit owner-control scope, never implicit tenant.
    framed(&mut k, scope)?;
    for f in fields {
        framed(&mut k, f)?;
    }
    Ok(k)
}
fn key(generation: u64, kind: u8, scope: &[u8], fields: &[&[u8]]) -> Result<Vec<u8>, CodecError> {
    let mut k = generation_prefix(generation)?;
    k.extend(relative_key(kind, scope, fields)?);
    Ok(k)
}
pub fn route_key(g: u64, s: &[u8]) -> Result<Vec<u8>, CodecError> {
    key(g, 1, s, &[])
}
/// Original execution_id is globally unique; target business scope never
/// participates in selection of its physical anchor owner. Root recovery
/// has exactly one reserved ID; all ordinary executions have one owner.
pub fn execution_owner_scope(id: &str) -> Result<&'static [u8], CodecError> {
    identity(id, 128)?;
    Ok(if id == crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
        crate::root::directory::ROOT_DIRECTORY_SCOPE
    } else {
        crate::root::directory::EXECUTION_OWNER_SCOPE
    })
}
pub fn authoritative_anchor_key(g: u64, id: &str) -> Result<Vec<u8>, CodecError> {
    key(g, 2, execution_owner_scope(id)?, &[id.as_bytes()])
}
/// Strict explicit scope encoding for the canonical decoder only.
pub fn anchor_key(g: u64, s: &[u8], id: &str) -> Result<Vec<u8>, CodecError> {
    if s != execution_owner_scope(id)? {
        return Err(CodecError::Inconsistent);
    }
    authoritative_anchor_key(g, id)
}
pub fn owner_index_prefix(g: u64, s: &[u8], owner: &str, inc: &str) -> Result<Vec<u8>, CodecError> {
    identity(owner, 128)?;
    identity(inc, 64)?;
    key(g, 3, s, &[owner.as_bytes(), inc.as_bytes()])
}
pub fn authoritative_owner_index_key(
    g: u64,
    owner: &str,
    inc: &str,
    id: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut k = owner_index_prefix(g, execution_owner_scope(id)?, owner, inc)?;
    framed(&mut k, id.as_bytes())?;
    Ok(k)
}
pub fn owner_index_key(
    g: u64,
    s: &[u8],
    owner: &str,
    inc: &str,
    id: &str,
) -> Result<Vec<u8>, CodecError> {
    if s != execution_owner_scope(id)? {
        return Err(CodecError::Inconsistent);
    }
    authoritative_owner_index_key(g, owner, inc, id)
}
pub fn receipt_key(g: u64, s: &[u8], op: &[u8]) -> Result<Vec<u8>, CodecError> {
    opaque(op)?;
    key(g, 4, s, &[op])
}
// Exact stable scope receipt roster; a range never includes another owner's receipt.
pub fn receipt_range(g: u64, s: &[u8]) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let start = key(g, 4, s, &[])?;
    let end = prefix_upper_bound(&start)?;
    Ok((start, end))
}
pub fn archive_root_key(g: u64, s: &[u8]) -> Result<Vec<u8>, CodecError> {
    key(g, 11, s, &[])
}
pub fn archive_retention_key(g: u64, s: &[u8]) -> Result<Vec<u8>, CodecError> {
    key(g, 12, s, &[])
}
pub fn archive_transfer_key(g: u64, s: &[u8]) -> Result<Vec<u8>, CodecError> {
    key(g, 13, s, &[])
}
pub fn archive_safety_key(g: u64, s: &[u8]) -> Result<Vec<u8>, CodecError> {
    key(g, 16, s, &[])
}
pub fn clock_key(g: u64, s: &[u8]) -> Result<Vec<u8>, CodecError> {
    key(g, 5, s, &[])
}
pub fn receipt_budget_key(g: u64, s: &[u8]) -> Result<Vec<u8>, CodecError> {
    key(g, 6, s, &[])
}
fn identity(s: &str, max: usize) -> Result<(), CodecError> {
    text(s)?;
    if s.chars().count() > max || s.contains('\0') {
        return Err(CodecError::Bounds);
    }
    Ok(())
}
pub fn plus_millis(v: InstantValue, ms: i64) -> Result<InstantValue, CodecError> {
    v.validate_micros()?;
    if ms <= 0 {
        return Err(CodecError::Bounds);
    }
    v.checked_add_millis(ms as u64)
}
pub(crate) fn append_anchor(a: &AnchorReceipt, p: &mut Vec<u8>) -> Result<(), CodecError> {
    identity(&a.execution_id, 128)?;
    identity(&a.owner_id, 128)?;
    identity(&a.owner_incarnation, 64)?;
    a.acquired_at.validate_micros()?;
    a.expires_at.validate_micros()?;
    if a.fencing_token <= 0 || a.expires_at < a.acquired_at {
        return Err(CodecError::Inconsistent);
    }
    for s in [&a.execution_id, &a.owner_id, &a.owner_incarnation] {
        framed(p, s.as_bytes())?;
    }
    p.extend(a.fencing_token.to_be_bytes());
    a.acquired_at.append(p);
    a.expires_at.append(p);
    Ok(())
}
pub(crate) fn read_anchor(c: &mut Cursor<'_>) -> Result<AnchorReceipt, CodecError> {
    let a = AnchorReceipt {
        execution_id: read_text(c)?,
        owner_id: read_text(c)?,
        owner_incarnation: read_text(c)?,
        fencing_token: c.u64()? as i64,
        acquired_at: InstantValue::read(c)?,
        expires_at: InstantValue::read(c)?,
    };
    append_anchor(&a, &mut Vec::new())?;
    Ok(a)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AnchorState {
    /// Monotone admission fence. It survives renewal, takeover and retirement.
    pub shuffle_sealed: bool,
    pub anchor: AnchorReceipt,
    pub version: i64,
    pub recovery_drain_state: u8,
    pub retired: bool,
    pub query_tenant: Option<String>,
    /// Exact publication cut selected by the original foreground acquisition.
    /// Absent on earlier persisted anchors; they cannot acquire materialization reader pins.
    pub publication_revision: Option<u64>,
    pub coordinator_work: Option<crate::execution::owner::CoordinatorWork>,
    pub quality_parent: Option<(String, i64)>,
}
impl AnchorState {
    pub fn coordinator_work_pending(&self) -> bool {
        self.coordinator_work
            .as_ref()
            .is_some_and(|work| !work.exited)
    }

    pub(crate) fn payload(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        append_anchor(&self.anchor, &mut p)?;
        if self.version <= 0
            || self.recovery_drain_state > 2
            || (self.coordinator_work_pending() && self.query_tenant.is_none())
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.version.to_be_bytes());
        p.push(self.recovery_drain_state);
        p.push(u8::from(self.retired));
        if let Some(tenant) = &self.query_tenant {
            crate::execution::tenant::validate_id(tenant)?;
            p.push(1);
            framed(&mut p, tenant.as_bytes())?;
        } else {
            p.push(0);
        }
        crate::execution::owner::CoordinatorWork::append(
            self.coordinator_work.as_ref(),
            &self.anchor,
            self.version,
            self.recovery_drain_state,
            self.retired,
            &mut p,
        )?;
        match &self.quality_parent {
            None => p.push(0),
            Some((id, t)) => {
                crate::execution::owner::id(id)?;
                if *t <= 0
                    || *t >= self.anchor.fencing_token
                    || *id == self.anchor.execution_id
                    || self.query_tenant.is_none()
                    || self.coordinator_work.is_some()
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                framed(&mut p, id.as_bytes())?;
                p.extend(t.to_be_bytes());
            }
        }
        Ok(p)
    }
    /// Transitions have no synthetic applied revision. The persisted record
    /// separately checks its publication cut against the actual log index.
    pub fn validate_transition(&self) -> Result<(), CodecError> {
        self.payload()?;
        if self.publication_revision.is_some_and(|r| self.query_tenant.is_none() || r > i64::MAX as u64) {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    fn state_payload(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = self.payload()?;
        if let Some(publication) = self.publication_revision {
            if self.query_tenant.is_none() || publication >= revision || publication > i64::MAX as u64 {
                return Err(CodecError::Inconsistent);
            }
            // Optional versioned suffix belongs to persisted state only. The
            // receipt retains its existing separately framed publication field.
            p.push(if self.shuffle_sealed { 3 } else { 1 });
            p.extend(publication.to_be_bytes());
        } else if self.shuffle_sealed {
            p.push(2);
        }
        Ok(p)
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        encode(
            Kind::AnchorState,
            revision,
            FEATURE_RENEW_OWNED,
            &self.state_payload(revision)?,
            MAX_STATE,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, f, p) = decode(Kind::AnchorState, bytes, FEATURE_RENEW_OWNED, MAX_STATE)?;
        if f != FEATURE_RENEW_OWNED {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let mut v = Self::read_payload(&mut c)?;
        if !c.rest.is_empty() {
            match c.u8()? {
                1 => v.publication_revision = Some(c.u64()?),
                2 => v.shuffle_sealed = true,
                3 => {
                    v.shuffle_sealed = true;
                    v.publication_revision = Some(c.u64()?);
                }
                _ => return Err(CodecError::NonCanonical),
            }
        }
        c.finish()?;
        if v.state_payload(rev)? != p {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
    }
    pub(crate) fn read_payload(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            anchor: read_anchor(c)?,
            shuffle_sealed: false,
            version: c.u64()? as i64,
            recovery_drain_state: c.u8()?,
            retired: flag(c)?,
            query_tenant: if flag(c)? {
                Some(crate::execution::tenant::read_id(c)?)
            } else {
                None
            },
            publication_revision: None,
            coordinator_work: crate::execution::owner::CoordinatorWork::read(c)?,
            quality_parent: if flag(c)? {
                Some((read_text(c)?, c.u64()? as i64))
            } else {
                None
            },
        })
    }
}
fn flag(c: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match c.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}
pub fn encode_route(
    route: &MetaScopeRoute,
    activation: u64,
    rev: u64,
) -> Result<Vec<u8>, CodecError> {
    if activation == 0 {
        return Err(CodecError::Bounds);
    }
    let mut p = Vec::new();
    route.append(&mut p)?;
    p.extend(activation.to_be_bytes());
    encode(Kind::RouteState, rev, 0, &p, MAX_STATE)
}
pub fn decode_route(bytes: &[u8]) -> Result<(u64, MetaScopeRoute, u64), CodecError> {
    let (rev, _, p) = decode(Kind::RouteState, bytes, 0, MAX_STATE)?;
    let mut c = Cursor::new(p);
    let r = MetaScopeRoute::read(&mut c)?;
    let a = c.u64()?;
    c.finish()?;
    if a == 0 {
        return Err(CodecError::Bounds);
    }
    Ok((rev, r, a))
}
pub fn encode_clock(t: InstantValue, rev: u64) -> Result<Vec<u8>, CodecError> {
    t.validate_micros()?;
    let mut p = Vec::new();
    t.append(&mut p);
    encode(Kind::ClockFloor, rev, 0, &p, 12)
}
pub fn decode_clock(b: &[u8]) -> Result<(u64, InstantValue), CodecError> {
    let (rev, _, p) = decode(Kind::ClockFloor, b, 0, 12)?;
    let mut c = Cursor::new(p);
    let t = InstantValue::read(&mut c)?;
    c.finish()?;
    t.validate_micros()?;
    Ok((rev, t))
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OwnerIndex {
    pub token: i64,
    pub version: i64,
}
impl OwnerIndex {
    pub fn encode(self, rev: u64) -> Result<Vec<u8>, CodecError> {
        if self.token <= 0 || self.version <= 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        p.extend(self.token.to_be_bytes());
        p.extend(self.version.to_be_bytes());
        encode(Kind::OwnerIndex, rev, FEATURE_RENEW_OWNED, &p, 16)
    }
    pub fn decode(b: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, f, p) = decode(Kind::OwnerIndex, b, FEATURE_RENEW_OWNED, 16)?;
        if f != FEATURE_RENEW_OWNED {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            token: c.u64()? as i64,
            version: c.u64()? as i64,
        };
        c.finish()?;
        v.encode(rev)?;
        Ok((rev, v))
    }
}

/// One operation receipt roster and key domain, with an explicit persisted type.
/// No alternate decoder on errors and no opaque generic value admission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OperationReceipt {
    QueryJournal(crate::journal::command::QueryJournalReceipt),
    SourceAuthority(crate::source::publication::SourceAuthorityReceipt),
    RootEmergency(crate::root::emergency::RootEmergencyReceipt),
    RootGroup(crate::group::provision::RootGroupReceipt),
    Worker(crate::worker::WorkerReceipt),
    RootActor(crate::root::actor::RootActorReceipt),
    RootScope(crate::root::scope::RootScopeReceipt),
    CoordinatorMembership(crate::coordinator::CoordinatorMembershipReceipt),
    RootRecoveryAnchor(crate::root::anchor::RootRecoveryAnchorReceipt),
    ExecutionOwner(crate::execution::owner::ExecutionOwnerReceipt),
    TaskWindow(crate::task::window::TaskWindowReceipt),
}
impl OperationReceipt {
    pub fn operation_id(&self) -> Result<&[u8], CodecError> {
        match self {
            Self::QueryJournal(r) => Ok(&r.operation_id),
            Self::SourceAuthority(r) => Ok(&r.operation_id),
            Self::RootEmergency(r) => Ok(&r.operation_id),
            Self::RootGroup(r) => Ok(&r.operation_id),
            Self::Worker(r) => Ok(&r.operation_id),
            Self::RootActor(r) => Ok(&r.operation_id),
            Self::RootScope(r) => Ok(&r.operation_id),
            Self::CoordinatorMembership(r) => Ok(&r.operation_id),
            Self::RootRecoveryAnchor(r) => Ok(&r.operation_id),
            Self::ExecutionOwner(r) => Ok(&r.operation_id),
            Self::TaskWindow(r) => Ok(&r.operation_id),
        }
    }
    pub fn intent_sha256(&self) -> Result<[u8; 32], CodecError> {
        match self {
            Self::QueryJournal(r) => Ok(r.intent_sha256),
            Self::SourceAuthority(r) => Ok(r.intent_sha256),
            Self::RootEmergency(r) => Ok(r.intent_sha256),
            Self::RootGroup(r) => Ok(r.intent_sha256),
            Self::Worker(r) => Ok(r.intent_sha256),
            Self::RootActor(r) => Ok(r.intent_sha256),
            Self::RootScope(r) => Ok(r.intent_sha256),
            Self::CoordinatorMembership(r) => Ok(r.intent_sha256),
            Self::RootRecoveryAnchor(r) => Ok(r.intent_sha256),
            Self::ExecutionOwner(r) => Ok(r.intent_sha256),
            Self::TaskWindow(r) => Ok(r.intent_sha256),
        }
    }
    pub fn applied_revision(&self) -> Result<u64, CodecError> {
        match self {
            Self::QueryJournal(r) => Ok(r.applied_revision),
            Self::SourceAuthority(r) => Ok(r.applied_revision),
            Self::RootEmergency(r) => Ok(r.applied_revision),
            Self::RootGroup(r) => Ok(r.changed.index),
            Self::Worker(r) => Ok(r.applied_revision),
            Self::RootActor(r) => Ok(r.applied_revision),
            Self::RootScope(r) => Ok(r.applied_revision),
            Self::CoordinatorMembership(r) => Ok(r.applied_revision),
            Self::RootRecoveryAnchor(r) => Ok(r.applied_revision),
            Self::ExecutionOwner(r) => Ok(r.applied_revision),
            Self::TaskWindow(r) => Ok(r.applied_revision),
        }
    }
    pub fn absolute_deadline(&self) -> Result<InstantValue, CodecError> {
        let t = match self {
            Self::QueryJournal(r) => r.absolute_deadline,
            Self::SourceAuthority(r) => r.absolute_deadline,
            Self::RootEmergency(r) => r.absolute_deadline,
            Self::RootGroup(r) => r.absolute_deadline,
            Self::Worker(r) => r.absolute_deadline,
            Self::RootActor(r) => r.absolute_deadline,
            Self::RootScope(r) => r.absolute_deadline,
            Self::CoordinatorMembership(r) => r.absolute_deadline,
            Self::RootRecoveryAnchor(r) => r.absolute_deadline,
            Self::ExecutionOwner(r) => r.absolute_deadline,
            Self::TaskWindow(r) => r.absolute_deadline,
        };
        t.validate()?;
        Ok(t)
    }
    pub fn required_features(&self) -> u64 {
        match self {
            Self::QueryJournal(_) => crate::journal::acceptance::FEATURE_QUERY_JOURNAL,
            Self::SourceAuthority(r) => r.required_features(),
            Self::RootEmergency(_) | Self::RootGroup(_) => {
                crate::root::directory::FEATURE_ROOT_DIRECTORY
            }
            Self::Worker(_) => crate::worker::FEATURE_WORKER_REGISTRY,
            Self::RootActor(_) | Self::RootScope(_) | Self::RootRecoveryAnchor(_) => {
                crate::root::directory::FEATURE_ROOT_DIRECTORY
            }
            Self::CoordinatorMembership(_) => crate::coordinator::FEATURE_COORDINATOR,
            Self::ExecutionOwner(_) => crate::execution::owner::EXECUTION_OWNER_FEATURE,
            Self::TaskWindow(_) => crate::task::window::TASK_WINDOW_FEATURES,
        }
    }
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::QueryJournal(r) => r.encode(max),
            Self::SourceAuthority(r) => r.encode(max),
            Self::RootEmergency(r) => r.encode(max),
            Self::RootGroup(r) => r.encode(max),
            Self::Worker(r) => r.encode(max),
            Self::RootActor(r) => r.encode(max),
            Self::RootScope(r) => r.encode(max),
            Self::CoordinatorMembership(r) => r.encode(max),
            Self::RootRecoveryAnchor(r) => r.encode(max),
            Self::ExecutionOwner(r) => r.encode(max),
            Self::TaskWindow(r) => r.encode(max),
        }
    }
}
pub fn decode_operation_receipt(
    bytes: &[u8],
    max_receipt_payload: usize,
    max_anchors: usize,
) -> Result<OperationReceipt, CodecError> {
    let mut c = Cursor::new(bytes);
    let kind = c.u16()?;
    if kind == Kind::QueryJournalReceipt as u16 {
        Ok(OperationReceipt::QueryJournal(
            crate::journal::command::QueryJournalReceipt::decode(bytes, max_receipt_payload)?,
        ))
    } else if kind == Kind::SourceAuthorityReceipt as u16 {
        Ok(OperationReceipt::SourceAuthority(
            crate::source::publication::SourceAuthorityReceipt::decode(bytes, max_receipt_payload)?,
        ))
    } else if kind == Kind::RootEmergencyReceipt as u16 {
        Ok(OperationReceipt::RootEmergency(
            crate::root::emergency::RootEmergencyReceipt::decode(bytes, max_receipt_payload)?,
        ))
    } else if kind == Kind::RootGroupReceipt as u16 {
        Ok(OperationReceipt::RootGroup(
            crate::group::provision::RootGroupReceipt::decode(bytes, max_receipt_payload)?,
        ))
    } else if kind == Kind::WorkerReceipt as u16 {
        Ok(OperationReceipt::Worker(
            crate::worker::WorkerReceipt::decode(bytes, max_receipt_payload)?,
        ))
    } else if kind == Kind::RootActorReceipt as u16 {
        Ok(OperationReceipt::RootActor(
            crate::root::actor::RootActorReceipt::decode(bytes, max_receipt_payload)?,
        ))
    } else if kind == Kind::ExecutionOwnerReceipt as u16 {
        Ok(OperationReceipt::ExecutionOwner(
            crate::execution::owner::ExecutionOwnerReceipt::decode(
                bytes,
                max_receipt_payload,
                max_anchors,
            )?,
        ))
    } else if kind == Kind::RootRecoveryAnchorReceipt as u16 {
        Ok(OperationReceipt::RootRecoveryAnchor(
            crate::root::anchor::RootRecoveryAnchorReceipt::decode(bytes, max_receipt_payload)?,
        ))
    } else if kind == Kind::CoordinatorReceipt as u16 {
        Ok(OperationReceipt::CoordinatorMembership(
            crate::coordinator::CoordinatorMembershipReceipt::decode(bytes, max_receipt_payload)?,
        ))
    } else if kind == Kind::RootScopeReceipt as u16 {
        Ok(OperationReceipt::RootScope(
            crate::root::scope::RootScopeReceipt::decode(bytes, max_receipt_payload)?,
        ))
    } else if kind == Kind::TaskWindowReceipt as u16 {
        Ok(OperationReceipt::TaskWindow(
            crate::task::window::TaskWindowReceipt::decode(bytes, max_receipt_payload)?,
        ))
    } else {
        Err(CodecError::Kind)
    }
}
pub fn operation_receipt_storage_bytes(
    scope: &[u8],
    receipt: &OperationReceipt,
    max: usize,
) -> Result<u64, CodecError> {
    Ok(encode_scoped_receipt(scope, receipt, max)?.0)
}

fn encode_scoped_receipt(
    scope: &[u8],
    receipt: &OperationReceipt,
    max: usize,
) -> Result<(u64, Vec<u8>), CodecError> {
    crate::receipt::archive::ReceiptKind::of(receipt).require_scope(scope)?;
    let key = receipt_key(1, scope, receipt.operation_id()?)?;
    let value = receipt.encode(max)?;
    let bytes = key
        .len()
        .checked_add(value.len())
        .ok_or(CodecError::Bounds)?;
    Ok((u64::try_from(bytes).map_err(|_| CodecError::Bounds)?, value))
}

/// Durable effective policy and exact occupancy, not local memory limits.
/// Physical admission must guarantee enough capacity for these committed bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReceiptBudget {
    pub max_roster_anchors: u32,
    pub max_receipt_payload: u32,
    pub max_count: u64,
    pub max_bytes: u64,
    pub used_count: u64,
    pub used_bytes: u64,
    pub reserved_count: u64,
    pub reserved_bytes: u64,
}
impl ReceiptBudget {
    pub fn validate(self) -> Result<(), CodecError> {
        if self.max_roster_anchors == 0
            || self.max_receipt_payload < 176
            || self.max_count == 0
            || self.max_bytes == 0
            || self
                .used_count
                .checked_add(self.reserved_count)
                .is_none_or(|v| v > self.max_count)
            || self
                .used_bytes
                .checked_add(self.reserved_bytes)
                .is_none_or(|v| v > self.max_bytes)
            || (self.used_count == 0) != (self.used_bytes == 0)
            || (self.reserved_count == 0) != (self.reserved_bytes == 0)
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn encode(self, rev: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        if rev == 0 && (self.used_count != 0 || self.reserved_count != 0) {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        p.extend(self.max_roster_anchors.to_be_bytes());
        p.extend(self.max_receipt_payload.to_be_bytes());
        for v in [
            self.max_count,
            self.max_bytes,
            self.used_count,
            self.used_bytes,
            self.reserved_count,
            self.reserved_bytes,
        ] {
            p.extend(v.to_be_bytes())
        }
        encode(Kind::ReceiptBudget, rev, 0, &p, 56)
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, _, p) = decode(Kind::ReceiptBudget, bytes, 0, 56)?;
        let mut c = Cursor::new(p);
        let v = Self {
            max_roster_anchors: c.u32()?,
            max_receipt_payload: c.u32()?,
            max_count: c.u64()?,
            max_bytes: c.u64()?,
            used_count: c.u64()?,
            used_bytes: c.u64()?,
            reserved_count: c.u64()?,
            reserved_bytes: c.u64()?,
        };
        c.finish()?;
        v.validate()?;
        if rev == 0 && (v.used_count != 0 || v.reserved_count != 0) {
            return Err(CodecError::Inconsistent);
        }
        Ok((rev, v))
    }
    /// Encode once under the wire format's u32 length bound. The typed
    /// encoder validates every field before we compare the actual payload
    /// with the committed limit. Only a well-formed oversized receipt
    /// returns None. Invalid state, scope and codec failures remain errors.
    pub fn prepare_receipt(
        self,
        scope: &[u8],
        receipt: &OperationReceipt,
    ) -> Result<Option<(u64, Vec<u8>)>, CodecError> {
        self.validate()?;
        let (amount, value) = encode_scoped_receipt(scope, receipt, u32::MAX as usize)?;
        let limit = crate::storage::max_encoded_envelope_bytes(self.max_receipt_payload as usize)?;
        Ok((value.len() <= limit).then_some((amount, value)))
    }

    /// Ordinary operations with a single capacity refusal share the same
    /// payload, retained byte and count checks. Persist the returned bytes.
    pub fn admit_receipt(
        self,
        scope: &[u8],
        receipt: &OperationReceipt,
    ) -> Result<Option<(Self, Vec<u8>)>, CodecError> {
        let Some((amount, value)) = self.prepare_receipt(scope, receipt)? else {
            return Ok(None);
        };
        Ok(self.admit_encoded_bytes(amount)?.map(|next| (next, value)))
    }

    /// Ordinary receipts cannot spend future mandatory custody capacity.
    pub fn admit_encoded_bytes(self, bytes: u64) -> Result<Option<Self>, CodecError> {
        self.reserve_and_admit_encoded_bytes(bytes, 0, 0)
    }
    /// Atomically admit the initial receipt and reserve the exact bounded future
    /// action roster. No separate ledger, clock expiry, or inferred release.
    pub fn reserve_and_admit_encoded_bytes(
        self,
        bytes: u64,
        future_count: u64,
        future_bytes: u64,
    ) -> Result<Option<Self>, CodecError> {
        self.validate()?;
        if bytes == 0 || (future_count == 0) != (future_bytes == 0) {
            return Err(CodecError::Bounds);
        }
        let Some(used_count) = self.used_count.checked_add(1) else {
            return Ok(None);
        };
        let Some(used_bytes) = self.used_bytes.checked_add(bytes) else {
            return Ok(None);
        };
        let Some(reserved_count) = self.reserved_count.checked_add(future_count) else {
            return Ok(None);
        };
        let Some(reserved_bytes) = self.reserved_bytes.checked_add(future_bytes) else {
            return Ok(None);
        };
        let next = Self {
            used_count,
            used_bytes,
            reserved_count,
            reserved_bytes,
            ..self
        };
        if next.validate().is_err() {
            return Ok(None);
        }
        Ok(Some(next))
    }
    /// The selected domain must first prove that this exact current phase
    /// consumes one reserved action. A receipt cannot exceed its reserved slot.
    pub fn admit_reserved_encoded_bytes(
        self,
        bytes: u64,
        slot_bytes: u64,
    ) -> Result<Self, CodecError> {
        self.validate()?;
        if bytes == 0 || slot_bytes == 0 || bytes > slot_bytes {
            return Err(CodecError::Inconsistent);
        }
        let next = Self {
            used_count: self.used_count.checked_add(1).ok_or(CodecError::Bounds)?,
            used_bytes: self
                .used_bytes
                .checked_add(bytes)
                .ok_or(CodecError::Bounds)?,
            reserved_count: self
                .reserved_count
                .checked_sub(1)
                .ok_or(CodecError::Inconsistent)?,
            reserved_bytes: self
                .reserved_bytes
                .checked_sub(slot_bytes)
                .ok_or(CodecError::Inconsistent)?,
            ..self
        };
        next.validate()?;
        Ok(next)
    }
}

/// Validate one complete relative record before staging an inactive snapshot.
/// Cross-record invariants (all owner indexes, primaries, receipts, route,
/// clock and typed checkpoint) are additionally checked over the full roster.
#[derive(Debug)]
pub enum RelativeValue {
    QueryJournal(crate::journal::acceptance::JournalRelativeRecord),
    Route {
        binding: MetaScopeRoute,
        activation_version: u64,
    },
    Anchor(AnchorState),
    OwnerIndex {
        owner_id: String,
        owner_incarnation: String,
        execution_id: String,
        index: OwnerIndex,
    },
    Receipt(OperationReceipt),
    Clock(InstantValue),
    ReceiptBudget(ReceiptBudget),
    Worker(crate::worker::WorkerRelativeRecord),
    Watch(crate::watch::WatchRelativeRecord),
    SnapshotInstallGrant(crate::scope::recovery::slots::RecoveryGrantSlots),
    SnapshotArchiveAdminRole(crate::scope::recovery::slots::RecoveryRoleSlots),
    Coordinator(crate::coordinator::CoordinatorRelativeRecord),
    Directory(crate::root::directory::DirectoryRelativeRecord),
    SourceAuthority(crate::source::publication::SourceRelativeRecord),
    SourceScope(crate::source::policy::SourceScopeRelativeRecord),
    ExecutionOwner(crate::execution::owner::ExecutionRelativeRecord),
    RootBackup(crate::receipt::archive::backup::RootBackupTransfer),
    ArchiveRoot(crate::receipt::archive::ArchiveRoot),
    ArchiveRetention(crate::receipt::archive::retention::ArchiveRetentionPolicy),
    ArchiveTransfer(crate::receipt::archive::transfer::ArchiveTransferState),
    ArchiveSafety(crate::receipt::archive::safety::ArchiveSafetyBarrier),
    TaskWindow(crate::task::window::TaskWindowRelativeRecord),
    Shuffle(Box<crate::shuffle::record::Record>),
}
#[derive(Debug)]
pub struct ValidatedRelativeRecord {
    pub scope_id: Vec<u8>,
    pub revision: u64,
    pub required_features: u64,
    pub value: RelativeValue,
}

/// Every distinct `RelativeValue` variant, used by the accounting table test.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RelativeValueVariant {
    QueryJournal,
    Route,
    Anchor,
    OwnerIndex,
    Receipt,
    Clock,
    ReceiptBudget,
    Worker,
    Watch,
    SnapshotInstallGrant,
    SnapshotArchiveAdminRole,
    Coordinator,
    Directory,
    SourceAuthority,
    SourceScope,
    ExecutionOwner,
    RootBackup,
    ArchiveRoot,
    ArchiveRetention,
    ArchiveTransfer,
    ArchiveSafety,
    TaskWindow,
    Shuffle,
}

impl RelativeValueVariant {
    pub const ALL: [Self; 23] = [
        Self::QueryJournal,
        Self::Route,
        Self::Anchor,
        Self::OwnerIndex,
        Self::Receipt,
        Self::Clock,
        Self::ReceiptBudget,
        Self::Worker,
        Self::Watch,
        Self::SnapshotInstallGrant,
        Self::SnapshotArchiveAdminRole,
        Self::Coordinator,
        Self::Directory,
        Self::SourceAuthority,
        Self::SourceScope,
        Self::ExecutionOwner,
        Self::RootBackup,
        Self::ArchiveRoot,
        Self::ArchiveRetention,
        Self::ArchiveTransfer,
        Self::ArchiveSafety,
        Self::TaskWindow,
        Self::Shuffle,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::QueryJournal => "QueryJournal",
            Self::Route => "Route",
            Self::Anchor => "Anchor",
            Self::OwnerIndex => "OwnerIndex",
            Self::Receipt => "Receipt",
            Self::Clock => "Clock",
            Self::ReceiptBudget => "ReceiptBudget",
            Self::Worker => "Worker",
            Self::Watch => "Watch",
            Self::SnapshotInstallGrant => "SnapshotInstallGrant",
            Self::SnapshotArchiveAdminRole => "SnapshotArchiveAdminRole",
            Self::Coordinator => "Coordinator",
            Self::Directory => "Directory",
            Self::SourceAuthority => "SourceAuthority",
            Self::SourceScope => "SourceScope",
            Self::ExecutionOwner => "ExecutionOwner",
            Self::RootBackup => "RootBackup",
            Self::ArchiveRoot => "ArchiveRoot",
            Self::ArchiveRetention => "ArchiveRetention",
            Self::ArchiveTransfer => "ArchiveTransfer",
            Self::ArchiveSafety => "ArchiveSafety",
            Self::TaskWindow => "TaskWindow",
            Self::Shuffle => "Shuffle",
        }
    }
}

/// Storage/cross-check class for one snapshot relative record. Sub-variants
/// that have different accounting behavior (journal primary vs provider,
/// worker budget vs member, directory history vs recovery floor, etc.) are
/// separate classes so consumers never re-classify a record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotRecordClass {
    QueryJournalDedicated,
    QueryJournalMetadata,
    Route,
    Anchor,
    OwnerIndex,
    Receipt,
    Clock,
    ReceiptBudget,
    WorkerBudget,
    WorkerRegistration,
    WorkerLease,
    WorkerRetired,
    WatchEvent,
    WatchWatermark,
    SnapshotInstallGrant,
    SnapshotArchiveAdminRole,
    Coordinator,
    DirectoryQualified,
    DirectoryGenesisHistory,
    DirectoryRecoveryFloor,
    DirectoryOther,
    SourceAuthorityBudget,
    SourceAuthorityRecord,
    SourceScopePolicy,
    SourceScopeRecord,
    ExecutionOwned,
    ExecutionLeadership,
    ExecutionBudget,
    RootBackup,
    ArchiveRoot,
    ArchiveRetention,
    ArchiveTransfer,
    ArchiveSafety,
    TaskWindow,
    Shuffle,
}

/// How the generic future-record reservation bounds one row's value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotFutureBound {
    Actual,
    GenesisHistory,
    GroupRecoveryFloor,
    JournalProviderPolicy,
    LeadershipTerm,
    RootBackup,
    ArchiveRoot,
    ArchiveRetention,
    ArchiveTransfer,
    ArchiveSafety,
    WatchWatermark,
}

/// Specialized accounting action performed by the generation scan.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotScanRole {
    None,
    Anchor,
    QueryJournal,
    SourceAuthority,
    SourceScope,
    ReceiptBudget,
    Receipt,
    WorkerRegistration,
    WorkerLease,
    WorkerRetired,
    SnapshotInstallGrant,
    WatchEvent,
    WatchWatermark,
}

/// Full-generation cross-record closure required for one record class.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotCrossCheck {
    None,
    RouteArchive,
    SnapshotArchiveAdminRole,
    SnapshotInstallGrant,
    Anchor,
    OwnerIndex,
    Worker,
}

/// Boundary validation performed while decoding a record against a manifest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotTypedCheck {
    None,
    Watch,
    SnapshotInstallGrant,
    DirectoryGenesisHistory,
    SnapshotArchiveAdminRole,
    Route,
}

/// Feature requirement represented by the single snapshot accounting table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotFeatureRequirement {
    None,
    QueryJournal,
    ManagedSource,
    ExecutionOwner,
    ExecutionOwnerBudget,
    TaskWindow,
    Shuffle,
    SnapshotInstallGrant,
    Coordinator,
    RootDirectory,
    DirectoryRecoveryFloor,
    WatchRecord,
    WorkerRegistry,
    ReceiptRecord,
    Archive,
    ArchiveTransfer,
    RenewOwned,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SnapshotRecordPolicy {
    pub class: SnapshotRecordClass,
    pub variant: RelativeValueVariant,
    pub execution_owned: bool,
    pub source_owned: bool,
    pub generic_future_excluded: bool,
    pub future_bound: SnapshotFutureBound,
    pub scan_role: SnapshotScanRole,
    pub cross_check: SnapshotCrossCheck,
    pub typed_check: SnapshotTypedCheck,
    pub feature_requirement: SnapshotFeatureRequirement,
}

#[allow(clippy::too_many_arguments)]
const fn snapshot_policy(
    class: SnapshotRecordClass,
    variant: RelativeValueVariant,
    execution_owned: bool,
    source_owned: bool,
    generic_future_excluded: bool,
    future_bound: SnapshotFutureBound,
    scan_role: SnapshotScanRole,
    cross_check: SnapshotCrossCheck,
    typed_check: SnapshotTypedCheck,
    feature_requirement: SnapshotFeatureRequirement,
) -> SnapshotRecordPolicy {
    SnapshotRecordPolicy {
        class,
        variant,
        execution_owned,
        source_owned,
        generic_future_excluded,
        future_bound,
        scan_role,
        cross_check,
        typed_check,
        feature_requirement,
    }
}

/// Single declarative registration for every `RelativeValue` snapshot class.
/// The array order must match `SnapshotRecordClass` discriminants; the table
/// test verifies coverage and ordering.
pub const SNAPSHOT_RECORD_POLICIES: &[SnapshotRecordPolicy] = &[
    snapshot_policy(
        SnapshotRecordClass::QueryJournalDedicated,
        RelativeValueVariant::QueryJournal,
        false,
        false,
        true,
        SnapshotFutureBound::JournalProviderPolicy,
        SnapshotScanRole::QueryJournal,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::QueryJournal,
    ),
    snapshot_policy(
        SnapshotRecordClass::QueryJournalMetadata,
        RelativeValueVariant::QueryJournal,
        false,
        false,
        false,
        SnapshotFutureBound::JournalProviderPolicy,
        SnapshotScanRole::QueryJournal,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::QueryJournal,
    ),
    snapshot_policy(
        SnapshotRecordClass::Route,
        RelativeValueVariant::Route,
        false,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::RouteArchive,
        SnapshotTypedCheck::Route,
        SnapshotFeatureRequirement::None,
    ),
    snapshot_policy(
        SnapshotRecordClass::Anchor,
        RelativeValueVariant::Anchor,
        true,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::Anchor,
        SnapshotCrossCheck::Anchor,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::RenewOwned,
    ),
    snapshot_policy(
        SnapshotRecordClass::OwnerIndex,
        RelativeValueVariant::OwnerIndex,
        true,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::OwnerIndex,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::RenewOwned,
    ),
    snapshot_policy(
        SnapshotRecordClass::Receipt,
        RelativeValueVariant::Receipt,
        false,
        false,
        true,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::Receipt,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::ReceiptRecord,
    ),
    snapshot_policy(
        SnapshotRecordClass::Clock,
        RelativeValueVariant::Clock,
        false,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::None,
    ),
    snapshot_policy(
        SnapshotRecordClass::ReceiptBudget,
        RelativeValueVariant::ReceiptBudget,
        false,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::ReceiptBudget,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::None,
    ),
    snapshot_policy(
        SnapshotRecordClass::WorkerBudget,
        RelativeValueVariant::Worker,
        false,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::Worker,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::WorkerRegistry,
    ),
    snapshot_policy(
        SnapshotRecordClass::WorkerRegistration,
        RelativeValueVariant::Worker,
        false,
        false,
        true,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::WorkerRegistration,
        SnapshotCrossCheck::Worker,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::WorkerRegistry,
    ),
    snapshot_policy(
        SnapshotRecordClass::WorkerLease,
        RelativeValueVariant::Worker,
        false,
        false,
        true,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::WorkerLease,
        SnapshotCrossCheck::Worker,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::WorkerRegistry,
    ),
    snapshot_policy(
        SnapshotRecordClass::WorkerRetired,
        RelativeValueVariant::Worker,
        false,
        false,
        true,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::WorkerRetired,
        SnapshotCrossCheck::Worker,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::WorkerRegistry,
    ),
    snapshot_policy(
        SnapshotRecordClass::WatchEvent,
        RelativeValueVariant::Watch,
        false,
        false,
        true,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::WatchEvent,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::Watch,
        SnapshotFeatureRequirement::WatchRecord,
    ),
    snapshot_policy(
        SnapshotRecordClass::WatchWatermark,
        RelativeValueVariant::Watch,
        false,
        false,
        false,
        SnapshotFutureBound::WatchWatermark,
        SnapshotScanRole::WatchWatermark,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::Watch,
        SnapshotFeatureRequirement::WatchRecord,
    ),
    snapshot_policy(
        SnapshotRecordClass::SnapshotInstallGrant,
        RelativeValueVariant::SnapshotInstallGrant,
        false,
        false,
        true,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::SnapshotInstallGrant,
        SnapshotCrossCheck::SnapshotInstallGrant,
        SnapshotTypedCheck::SnapshotInstallGrant,
        SnapshotFeatureRequirement::SnapshotInstallGrant,
    ),
    snapshot_policy(
        SnapshotRecordClass::SnapshotArchiveAdminRole,
        RelativeValueVariant::SnapshotArchiveAdminRole,
        false,
        false,
        true,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::SnapshotArchiveAdminRole,
        SnapshotTypedCheck::SnapshotArchiveAdminRole,
        SnapshotFeatureRequirement::SnapshotInstallGrant,
    ),
    snapshot_policy(
        SnapshotRecordClass::Coordinator,
        RelativeValueVariant::Coordinator,
        false,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::Coordinator,
    ),
    snapshot_policy(
        SnapshotRecordClass::DirectoryQualified,
        RelativeValueVariant::Directory,
        false,
        false,
        true,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::RootDirectory,
    ),
    snapshot_policy(
        SnapshotRecordClass::DirectoryGenesisHistory,
        RelativeValueVariant::Directory,
        false,
        false,
        false,
        SnapshotFutureBound::GenesisHistory,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::DirectoryGenesisHistory,
        SnapshotFeatureRequirement::RootDirectory,
    ),
    snapshot_policy(
        SnapshotRecordClass::DirectoryRecoveryFloor,
        RelativeValueVariant::Directory,
        false,
        false,
        false,
        SnapshotFutureBound::GroupRecoveryFloor,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::DirectoryRecoveryFloor,
    ),
    snapshot_policy(
        SnapshotRecordClass::DirectoryOther,
        RelativeValueVariant::Directory,
        false,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::RootDirectory,
    ),
    snapshot_policy(
        SnapshotRecordClass::SourceAuthorityBudget,
        RelativeValueVariant::SourceAuthority,
        false,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::SourceAuthority,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::ManagedSource,
    ),
    snapshot_policy(
        SnapshotRecordClass::SourceAuthorityRecord,
        RelativeValueVariant::SourceAuthority,
        false,
        true,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::SourceAuthority,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::ManagedSource,
    ),
    snapshot_policy(
        SnapshotRecordClass::SourceScopePolicy,
        RelativeValueVariant::SourceScope,
        false,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::SourceScope,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::ManagedSource,
    ),
    snapshot_policy(
        SnapshotRecordClass::SourceScopeRecord,
        RelativeValueVariant::SourceScope,
        false,
        true,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::SourceScope,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::ManagedSource,
    ),
    snapshot_policy(
        SnapshotRecordClass::ExecutionOwned,
        RelativeValueVariant::ExecutionOwner,
        true,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::ExecutionOwner,
    ),
    snapshot_policy(
        SnapshotRecordClass::ExecutionLeadership,
        RelativeValueVariant::ExecutionOwner,
        false,
        false,
        false,
        SnapshotFutureBound::LeadershipTerm,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::ExecutionOwner,
    ),
    snapshot_policy(
        SnapshotRecordClass::ExecutionBudget,
        RelativeValueVariant::ExecutionOwner,
        false,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::ExecutionOwnerBudget,
    ),
    snapshot_policy(
        SnapshotRecordClass::RootBackup,
        RelativeValueVariant::RootBackup,
        false,
        false,
        false,
        SnapshotFutureBound::RootBackup,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::SnapshotInstallGrant,
    ),
    snapshot_policy(
        SnapshotRecordClass::ArchiveRoot,
        RelativeValueVariant::ArchiveRoot,
        false,
        false,
        false,
        SnapshotFutureBound::ArchiveRoot,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::Archive,
    ),
    snapshot_policy(
        SnapshotRecordClass::ArchiveRetention,
        RelativeValueVariant::ArchiveRetention,
        false,
        false,
        false,
        SnapshotFutureBound::ArchiveRetention,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::Archive,
    ),
    snapshot_policy(
        SnapshotRecordClass::ArchiveTransfer,
        RelativeValueVariant::ArchiveTransfer,
        false,
        false,
        false,
        SnapshotFutureBound::ArchiveTransfer,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::ArchiveTransfer,
    ),
    snapshot_policy(
        SnapshotRecordClass::ArchiveSafety,
        RelativeValueVariant::ArchiveSafety,
        false,
        false,
        false,
        SnapshotFutureBound::ArchiveSafety,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::Archive,
    ),
    snapshot_policy(
        SnapshotRecordClass::TaskWindow,
        RelativeValueVariant::TaskWindow,
        true,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::TaskWindow,
    ),
    snapshot_policy(
        SnapshotRecordClass::Shuffle,
        RelativeValueVariant::Shuffle,
        false,
        false,
        false,
        SnapshotFutureBound::Actual,
        SnapshotScanRole::None,
        SnapshotCrossCheck::None,
        SnapshotTypedCheck::None,
        SnapshotFeatureRequirement::Shuffle,
    ),
];

impl SnapshotRecordClass {
    pub const ALL: [Self; 35] = [
        Self::QueryJournalDedicated,
        Self::QueryJournalMetadata,
        Self::Route,
        Self::Anchor,
        Self::OwnerIndex,
        Self::Receipt,
        Self::Clock,
        Self::ReceiptBudget,
        Self::WorkerBudget,
        Self::WorkerRegistration,
        Self::WorkerLease,
        Self::WorkerRetired,
        Self::WatchEvent,
        Self::WatchWatermark,
        Self::SnapshotInstallGrant,
        Self::SnapshotArchiveAdminRole,
        Self::Coordinator,
        Self::DirectoryQualified,
        Self::DirectoryGenesisHistory,
        Self::DirectoryRecoveryFloor,
        Self::DirectoryOther,
        Self::SourceAuthorityBudget,
        Self::SourceAuthorityRecord,
        Self::SourceScopePolicy,
        Self::SourceScopeRecord,
        Self::ExecutionOwned,
        Self::ExecutionLeadership,
        Self::ExecutionBudget,
        Self::RootBackup,
        Self::ArchiveRoot,
        Self::ArchiveRetention,
        Self::ArchiveTransfer,
        Self::ArchiveSafety,
        Self::TaskWindow,
        Self::Shuffle,
    ];

    pub fn policy(self) -> &'static SnapshotRecordPolicy {
        &SNAPSHOT_RECORD_POLICIES[self as usize]
    }
}

impl SnapshotRecordPolicy {
    pub fn required_features(&self, value: &RelativeValue) -> Result<u64, CodecError> {
        use crate::command::FEATURE_RENEW_OWNED;
        use SnapshotFeatureRequirement::{
            Archive, ArchiveTransfer, Coordinator, DirectoryRecoveryFloor, ExecutionOwner,
            ExecutionOwnerBudget, ManagedSource, None, QueryJournal, ReceiptRecord, RenewOwned,
            RootDirectory, Shuffle, SnapshotInstallGrant, TaskWindow, WatchRecord, WorkerRegistry,
        };
        Ok(match self.feature_requirement {
            None => 0,
            QueryJournal => crate::journal::acceptance::FEATURE_QUERY_JOURNAL,
            ManagedSource => crate::managed::format::MANAGED_SOURCE_FEATURES,
            ExecutionOwner => match value {
                RelativeValue::ExecutionOwner(r) => {
                    if matches!(
                        r.value,
                        crate::execution::owner::ExecutionRelativeValue::Budget(_)
                    ) {
                        return Err(CodecError::Inconsistent);
                    }
                    crate::execution::owner::EXECUTION_OWNER_FEATURE
                }
                _ => return Err(CodecError::Inconsistent),
            },
            ExecutionOwnerBudget => match value {
                RelativeValue::ExecutionOwner(r) => match &r.value {
                    crate::execution::owner::ExecutionRelativeValue::Budget(b) => {
                        crate::execution::owner::EXECUTION_OWNER_FEATURE
                            | crate::journal::acceptance::FEATURE_QUERY_JOURNAL
                            | if b.uses_task_window() {
                                crate::task::window::FEATURE_TASK_WINDOW
                            } else {
                                0
                            }
                    }
                    _ => return Err(CodecError::Inconsistent),
                },
                _ => return Err(CodecError::Inconsistent),
            },
            TaskWindow => crate::task::window::TASK_WINDOW_FEATURES,
            Shuffle => crate::shuffle::registration::REQUIRED_FEATURES,
            SnapshotInstallGrant => crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
            Coordinator => crate::coordinator::FEATURE_COORDINATOR,
            RootDirectory => crate::root::directory::FEATURE_ROOT_DIRECTORY,
            DirectoryRecoveryFloor => {
                crate::root::directory::FEATURE_ROOT_DIRECTORY
                    | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
            }
            WatchRecord => match value {
                RelativeValue::Watch(r) => r.required_features,
                _ => return Err(CodecError::Inconsistent),
            },
            WorkerRegistry => crate::worker::FEATURE_WORKER_REGISTRY,
            ReceiptRecord => match value {
                RelativeValue::Receipt(r) => r.required_features(),
                _ => return Err(CodecError::Inconsistent),
            },
            Archive => crate::receipt::archive::retention::FEATURE_ARCHIVE,
            ArchiveTransfer => match value {
                RelativeValue::ArchiveTransfer(v) => v.required_features(),
                _ => return Err(CodecError::Inconsistent),
            },
            RenewOwned => FEATURE_RENEW_OWNED,
        })
    }

    pub fn future_value_bound(
        &self,
        value: &RelativeValue,
        actual_bytes: usize,
        supported_features: u64,
    ) -> Result<usize, CodecError> {
        use crate::storage::max_encoded_envelope_bytes;
        match self.future_bound {
            SnapshotFutureBound::Actual => Ok(actual_bytes),
            SnapshotFutureBound::LeadershipTerm => {
                crate::execution::owner::LeadershipTerm::maximum_bytes()
            }
            SnapshotFutureBound::GenesisHistory => match value {
                RelativeValue::Directory(d) => match &d.value {
                    crate::root::directory::DirectoryRelativeValue::GenesisHistory(h) => {
                        h.max_encoded_bytes()
                    }
                    _ => Err(CodecError::Inconsistent),
                },
                _ => Err(CodecError::Inconsistent),
            },
            SnapshotFutureBound::GroupRecoveryFloor => {
                crate::group::floor::GroupRecoveryFloor::max_encoded_bytes()
            }
            SnapshotFutureBound::JournalProviderPolicy => max_encoded_envelope_bytes(
                crate::journal::provider::MAX_JOURNAL_PROVIDER_POLICY_BYTES,
            ),
            SnapshotFutureBound::RootBackup => crate::receipt::archive::backup::max_encoded_bytes(),
            SnapshotFutureBound::ArchiveRoot => {
                max_encoded_envelope_bytes(crate::object::MAX_ROOT_REF_BYTES + 256)
            }
            SnapshotFutureBound::ArchiveRetention => max_encoded_envelope_bytes(512),
            SnapshotFutureBound::ArchiveTransfer => max_encoded_envelope_bytes(64 * 1024),
            SnapshotFutureBound::ArchiveSafety => max_encoded_envelope_bytes(
                if supported_features & crate::root::directory::FEATURE_ROOT_DIRECTORY != 0 {
                    crate::receipt::archive::safety::MAX_BARRIER_BYTES
                } else {
                    32 * 1024
                },
            ),
            SnapshotFutureBound::WatchWatermark => max_encoded_envelope_bytes(128),
        }
    }
}

impl RelativeValue {
    /// Exhaustive classification into the single snapshot accounting table.
    pub fn snapshot_class(&self) -> SnapshotRecordClass {
        use crate::execution::owner::ExecutionRelativeValue;
        use crate::journal::acceptance::JournalRelativeValue;
        use crate::root::directory::DirectoryRelativeValue;
        use crate::source::policy::SourceScopeRelativeValue;
        use crate::source::publication::SourceRelativeValue;
        use crate::watch::WatchRelativeValue;
        use crate::worker::WorkerRelativeValue;
        use SnapshotRecordClass as C;
        match self {
            Self::QueryJournal(r) => match &r.value {
                JournalRelativeValue::Primary(_) | JournalRelativeValue::Idempotency(_) => {
                    C::QueryJournalDedicated
                }
                JournalRelativeValue::Provider(_) => C::QueryJournalMetadata,
            },
            Self::Route { .. } => C::Route,
            Self::Anchor(_) => C::Anchor,
            Self::OwnerIndex { .. } => C::OwnerIndex,
            Self::Receipt(_) => C::Receipt,
            Self::Clock(_) => C::Clock,
            Self::ReceiptBudget(_) => C::ReceiptBudget,
            Self::Worker(r) => match &r.value {
                WorkerRelativeValue::Budget(_) => C::WorkerBudget,
                WorkerRelativeValue::Registration(_) => C::WorkerRegistration,
                WorkerRelativeValue::Lease(_) => C::WorkerLease,
                WorkerRelativeValue::Retired(_) => C::WorkerRetired,
            },
            Self::Watch(r) => match &r.value {
                WatchRelativeValue::Event(_) => C::WatchEvent,
                WatchRelativeValue::Watermark(_) => C::WatchWatermark,
            },
            Self::SnapshotInstallGrant(_) => C::SnapshotInstallGrant,
            Self::SnapshotArchiveAdminRole(_) => C::SnapshotArchiveAdminRole,
            Self::Coordinator(_) => C::Coordinator,
            Self::Directory(r) => match &r.value {
                DirectoryRelativeValue::ScopeRecoveryQualified(_) => C::DirectoryQualified,
                DirectoryRelativeValue::GenesisHistory(_) => C::DirectoryGenesisHistory,
                DirectoryRelativeValue::GroupRecoveryFloor(_) => C::DirectoryRecoveryFloor,
                _ => C::DirectoryOther,
            },
            Self::SourceAuthority(r) => match &r.value {
                SourceRelativeValue::Budget(_) => C::SourceAuthorityBudget,
                _ => C::SourceAuthorityRecord,
            },
            Self::SourceScope(r) => match &r.value {
                SourceScopeRelativeValue::Policy(_) => C::SourceScopePolicy,
                _ => C::SourceScopeRecord,
            },
            Self::ExecutionOwner(r) => match &r.value {
                ExecutionRelativeValue::Leadership(purpose, _) if purpose.table().is_some() => {
                    C::ExecutionOwned
                }
                ExecutionRelativeValue::Leadership(..) => C::ExecutionLeadership,
                ExecutionRelativeValue::Budget(_) => C::ExecutionBudget,
                _ => C::ExecutionOwned,
            },
            Self::RootBackup(_) => C::RootBackup,
            Self::ArchiveRoot(_) => C::ArchiveRoot,
            Self::ArchiveRetention(_) => C::ArchiveRetention,
            Self::ArchiveTransfer(_) => C::ArchiveTransfer,
            Self::ArchiveSafety(_) => C::ArchiveSafety,
            Self::TaskWindow(_) => C::TaskWindow,
            Self::Shuffle(_) => C::Shuffle,
        }
    }

    pub fn snapshot_policy(&self) -> &'static SnapshotRecordPolicy {
        self.snapshot_class().policy()
    }

    pub fn snapshot_required_features(&self) -> Result<u64, CodecError> {
        self.snapshot_policy().required_features(self)
    }
}

pub fn snapshot_record_policy(value: &RelativeValue) -> &'static SnapshotRecordPolicy {
    value.snapshot_policy()
}

pub fn validate_relative_record(
    auxiliary: bool,
    k: &[u8],
    value: &[u8],
    max_receipt: usize,
    max_anchors: usize,
) -> Result<ValidatedRelativeRecord, CodecError> {
    if matches!(
        k.first().copied(),
        Some(crate::shuffle::record::TAG | crate::shuffle::budget::TAG)
    ) {
        let record = crate::shuffle::record::validate_relative_record(auxiliary, k, value)?;
        let revision = record.revision;
        let value = RelativeValue::Shuffle(Box::new(record));
        return Ok(ValidatedRelativeRecord {
            scope_id: crate::root::directory::SHUFFLE_CUSTODY_SCOPE.to_vec(),
            revision,
            required_features: value.snapshot_required_features()?,
            value,
        });
    }
    if matches!(k.first(), Some(58..=60)) {
        let record = crate::journal::acceptance::validate_relative_record(auxiliary, k, value)?;
        let revision = record.revision;
        let value = RelativeValue::QueryJournal(record);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id: crate::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
            revision,
            required_features,
            value,
        });
    }
    if k.first()
        .is_some_and(|tag| crate::source::publication::SOURCE_TAGS.contains(tag))
    {
        let record =
            crate::source::publication::validate_source_relative_record(auxiliary, k, value)?;
        let scope_id = record.scope_id.clone();
        let revision = record.revision;
        let value = RelativeValue::SourceAuthority(record);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id,
            revision,
            required_features,
            value,
        });
    }
    if k.first() == Some(&51) {
        let record =
            crate::source::policy::validate_source_scope_relative_record(auxiliary, k, value)?;
        let revision = record.revision;
        let value = RelativeValue::SourceScope(record);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id: crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            revision,
            required_features,
            value,
        });
    }
    if matches!(k.first(), Some(45..=49 | 53..=54 | 64 | 66..=67)) {
        let record = crate::execution::owner::validate_relative_record(auxiliary, k, value)?;
        let scope_id = record.scope_id.clone();
        let revision = record.revision;
        let value = RelativeValue::ExecutionOwner(record);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id,
            revision,
            required_features,
            value,
        });
    }
    if matches!(k.first(), Some(61..=62)) {
        let record = crate::task::window::validate_relative_record(auxiliary, k, value)?;
        let scope_id = record.scope_id.clone();
        let revision = record.revision;
        let value = RelativeValue::TaskWindow(record);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id,
            revision,
            required_features,
            value,
        });
    }
    if k.first() == Some(&43) {
        let (revision, backup) =
            crate::receipt::archive::backup::validate_relative(auxiliary, k, value)?;
        let value = RelativeValue::RootBackup(backup);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id: crate::root::directory::ROOT_DIRECTORY_SCOPE.to_vec(),
            revision,
            required_features,
            value,
        });
    }
    if matches!(k.first(), Some(17..=20)) {
        let record = crate::coordinator::validate_coordinator_relative_record(auxiliary, k, value)?;
        let scope_id = record.scope_id.clone();
        let revision = record.revision;
        let value = RelativeValue::Coordinator(record);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id,
            revision,
            required_features,
            value,
        });
    }
    if k.first() == Some(&29) {
        let v = crate::snapshot::role::validate_relative(auxiliary, k, value)?;
        let scope_id = v
            .current
            .as_ref()
            .or(v.pending.as_ref())
            .or(v.ordinary.as_ref())
            .ok_or(CodecError::Inconsistent)?
            .record
            .route
            .scope_id
            .clone();
        let revision = v.revision.index;
        let value = RelativeValue::SnapshotArchiveAdminRole(v);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id,
            revision,
            required_features,
            value,
        });
    }
    if k.first() == Some(&27) {
        let v = crate::snapshot::grant::validate_relative(auxiliary, k, value)?;
        let scope_id = v
            .current
            .as_ref()
            .or(v.pending.as_ref())
            .or(v.ordinary.as_ref())
            .ok_or(CodecError::Inconsistent)?
            .record
            .route
            .scope_id
            .clone();
        let revision = v.revision.index;
        let value = RelativeValue::SnapshotInstallGrant(v);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id,
            revision,
            required_features,
            value,
        });
    }
    if matches!(
        k.first(),
        Some(23..=26 | 28 | 34 | 39 | 40 | 42 | 44 | 50 | 52)
    ) {
        let record =
            crate::root::directory::validate_directory_relative_record(auxiliary, k, value)?;
        let scope_id = record.scope_id.clone();
        let revision = record.revision;
        let value = RelativeValue::Directory(record);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id,
            revision,
            required_features,
            value,
        });
    }
    if matches!(k.first(), Some(21..=22)) {
        let record = crate::watch::validate_watch_relative_record(auxiliary, k, value)?;
        let scope_id = record.scope_id.clone();
        let revision = record.revision;
        let value = RelativeValue::Watch(record);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id,
            revision,
            required_features,
            value,
        });
    }
    if matches!(k.first(), Some(7..=10)) {
        let record = crate::worker::validate_worker_relative_record(auxiliary, k, value)?;
        let scope_id = record.scope_id.clone();
        let revision = record.revision;
        let value = RelativeValue::Worker(record);
        let required_features = value.snapshot_required_features()?;
        return Ok(ValidatedRelativeRecord {
            scope_id,
            revision,
            required_features,
            value,
        });
    }
    let mut c = Cursor::new(k);
    let kind = c.u8()?;
    if c.u8()? != 1 {
        return Err(CodecError::NonCanonical);
    }
    let scope = read_frame(&mut c, 128)?;
    opaque(&scope)?;
    let (canonical, revision, value) = match (kind, auxiliary) {
        (1, false) => {
            let (rev, r, a) = decode_route(value)?;
            if r.scope_id != scope {
                return Err(CodecError::Inconsistent);
            }
            (
                route_key(1, &scope)?,
                rev,
                RelativeValue::Route {
                    binding: r,
                    activation_version: a,
                },
            )
        }
        (2, false) => {
            let id = read_text(&mut c)?;
            let (rev, a) = AnchorState::decode(value)?;
            if a.anchor.execution_id != id {
                return Err(CodecError::Inconsistent);
            }
            (anchor_key(1, &scope, &id)?, rev, RelativeValue::Anchor(a))
        }
        (3, true) => {
            let owner = read_text(&mut c)?;
            let inc = read_text(&mut c)?;
            let id = read_text(&mut c)?;
            let (rev, index) = OwnerIndex::decode(value)?;
            (
                owner_index_key(1, &scope, &owner, &inc, &id)?,
                rev,
                RelativeValue::OwnerIndex {
                    owner_id: owner,
                    owner_incarnation: inc,
                    execution_id: id,
                    index,
                },
            )
        }
        (4, true) => {
            let op = read_frame(&mut c, 128)?;
            let v = decode_operation_receipt(value, max_receipt, max_anchors)?;
            crate::receipt::archive::ReceiptKind::of(&v).require_scope(&scope)?;
            let actual = v.operation_id()?;
            let rev = v.applied_revision()?;
            if actual != op.as_slice() {
                return Err(CodecError::Inconsistent);
            }
            (receipt_key(1, &scope, &op)?, rev, RelativeValue::Receipt(v))
        }
        (5, false) => {
            let (rev, t) = decode_clock(value)?;
            (clock_key(1, &scope)?, rev, RelativeValue::Clock(t))
        }
        (6, false) => {
            let (rev, b) = ReceiptBudget::decode(value)?;
            (
                receipt_budget_key(1, &scope)?,
                rev,
                RelativeValue::ReceiptBudget(b),
            )
        }
        (11, false) => {
            let limits = crate::receipt::archive::ArchiveLimits {
                max_object_bytes: 8 * 1024 * 1024,
                max_receipt_payload: max_receipt,
                max_roster_anchors: max_anchors,
                max_leaf_bytes: crate::index::MAX_LEAF_BYTES,
            };
            let (rev, r) = crate::receipt::archive::ArchiveRoot::decode(value, limits)?;
            if r.scope_id != scope {
                return Err(CodecError::Inconsistent);
            }
            (
                archive_root_key(1, &scope)?,
                rev,
                RelativeValue::ArchiveRoot(r),
            )
        }
        (12, false) => {
            let (rev, p) =
                crate::receipt::archive::retention::ArchiveRetentionPolicy::decode(value)?;
            if p.scope_id != scope {
                return Err(CodecError::Inconsistent);
            }
            (
                archive_retention_key(1, &scope)?,
                rev,
                RelativeValue::ArchiveRetention(p),
            )
        }
        (13, false) => {
            let (rev, t) = crate::receipt::archive::transfer::ArchiveTransferState::decode(
                value,
                8 * 1024 * 1024,
            )?;
            if t.scope_id != scope {
                return Err(CodecError::Inconsistent);
            }
            (
                archive_transfer_key(1, &scope)?,
                rev,
                RelativeValue::ArchiveTransfer(t),
            )
        }
        (16, false) => {
            let (rev, b) = crate::receipt::archive::safety::ArchiveSafetyBarrier::decode(
                value,
                8 * 1024 * 1024,
            )?;
            if b.scope_id != scope {
                return Err(CodecError::Inconsistent);
            }
            (
                archive_safety_key(1, &scope)?,
                rev,
                RelativeValue::ArchiveSafety(b),
            )
        }
        _ => return Err(CodecError::Kind),
    };
    c.finish()?;
    if canonical.get(9..) != Some(k) {
        return Err(CodecError::NonCanonical);
    }
    let required_features = value.snapshot_required_features()?;
    Ok(ValidatedRelativeRecord {
        scope_id: scope,
        revision,
        required_features,
        value,
    })
}

#[cfg(test)]
mod renewal_fixture;
#[cfg(test)]
pub use renewal_fixture::{
    decode_receipt, encode_receipt, plan_renew_owned, receipt_storage_bytes, stale_route_response,
    PersistedRenewalReceipt, RenewalInput, RenewalPlan,
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::{RenewOwnedCommand, RenewalRejection, TypedResponse};
    #[test]
    fn snapshot_policy_table_covers_every_relative_value_variant() {
        use std::collections::BTreeSet;
        assert_eq!(
            SnapshotRecordClass::ALL.len(),
            SNAPSHOT_RECORD_POLICIES.len()
        );
        for (i, class) in SnapshotRecordClass::ALL.iter().copied().enumerate() {
            assert_eq!(
                class as usize, i,
                "class/table order differs for {:?}",
                class
            );
            let policy = class.policy();
            assert_eq!(policy.class, class);
            assert!(RelativeValueVariant::ALL.contains(&policy.variant));
        }
        let mut covered = BTreeSet::new();
        let mut classes = BTreeSet::new();
        for policy in SNAPSHOT_RECORD_POLICIES {
            assert!(
                classes.insert(policy.class as usize),
                "duplicate policy class {:?}",
                policy.class
            );
            covered.insert(policy.variant.name());
            if policy.execution_owned {
                assert!(matches!(
                    policy.variant,
                    RelativeValueVariant::Anchor
                        | RelativeValueVariant::OwnerIndex
                        | RelativeValueVariant::ExecutionOwner
                        | RelativeValueVariant::TaskWindow
                ));
            }
            if policy.source_owned {
                assert!(matches!(
                    policy.variant,
                    RelativeValueVariant::SourceAuthority | RelativeValueVariant::SourceScope
                ));
            }
            match policy.cross_check {
                SnapshotCrossCheck::RouteArchive => {
                    assert_eq!(policy.typed_check, SnapshotTypedCheck::Route)
                }
                SnapshotCrossCheck::SnapshotInstallGrant => {
                    assert_eq!(policy.typed_check, SnapshotTypedCheck::SnapshotInstallGrant)
                }
                SnapshotCrossCheck::SnapshotArchiveAdminRole => assert_eq!(
                    policy.typed_check,
                    SnapshotTypedCheck::SnapshotArchiveAdminRole
                ),
                _ => {}
            }
        }
        assert_eq!(classes.len(), SnapshotRecordClass::ALL.len());
        assert_eq!(covered.len(), RelativeValueVariant::ALL.len());
        for variant in RelativeValueVariant::ALL {
            assert!(
                covered.contains(variant.name()),
                "missing snapshot policy for {:?}",
                variant
            );
        }
    }
    #[test]
    fn framed_receipt_range_carries_across_a_maximal_scope_suffix() {
        let scope = [1, 255, 255];
        let (start, end) = receipt_range(9, &scope).unwrap();
        let selected = receipt_key(9, &scope, &[255, 255]).unwrap();
        assert!(selected.starts_with(&start) && selected < end);
        assert!(receipt_key(9, &[2, 0, 0], &[1]).unwrap() >= end);
        assert!(receipt_key(9, &[1, 255, 254], &[1]).unwrap() < start);
    }
    #[test]
    fn prefix_upper_bound_excludes_adjacent_keys_without_wrapping() {
        assert_eq!(prefix_upper_bound(&[1, 2, 255]).unwrap(), vec![1, 3]);
        assert_eq!(prefix_upper_bound(&[1, 255, 255]).unwrap(), vec![2]);
        assert_eq!(prefix_upper_bound(&[254]).unwrap(), vec![255]);
        assert_eq!(prefix_upper_bound(&[1, 0]).unwrap(), vec![1, 1]);
        assert!(matches!(prefix_upper_bound(&[]), Err(CodecError::Bounds)));
        assert!(matches!(
            prefix_upper_bound(&[255, 255]),
            Err(CodecError::Bounds)
        ));
    }
    fn instant(s: i64) -> InstantValue {
        InstantValue {
            epoch_second: s,
            nano: 123_000,
        }
    }
    fn command() -> RenewOwnedCommand {
        let mut c = crate::command::fixture();
        c.observed_at = instant(100);
        c.intent.absolute_deadline = instant(120);
        c.intent_sha256 = c.intent.digest().unwrap();
        c
    }
    #[test]
    fn original_publication_cut_has_a_distinct_persisted_zero_and_survives_renewal() {
        let c = command();
        let (mut old, _) = anchor(&c, "query", 20);
        old.query_tenant = Some("tenant".into());
        old.version = 1;
        old.recovery_drain_state = 0;
        old.coordinator_work = None;
        old.quality_parent = None;
        old.publication_revision = None;
        let encoded = old.encode(20).unwrap();
        assert_eq!(AnchorState::decode(&encoded).unwrap().1.publication_revision, None);
        let mut acquired = old.clone();
        acquired.publication_revision = Some(0);
        let encoded = acquired.encode(20).unwrap();
        assert_eq!(AnchorState::decode(&encoded).unwrap().1, acquired);
        acquired.anchor.expires_at = instant(30);
        acquired.version += 1;
        assert_eq!(AnchorState::decode(&acquired.encode(21).unwrap()).unwrap().1.publication_revision, Some(0));
        acquired.publication_revision = Some(21);
        assert!(acquired.encode(21).is_err());
        acquired.publication_revision = Some(1);
        acquired.query_tenant = None;
        assert!(acquired.encode(21).is_err());
    }

    fn anchor(c: &RenewOwnedCommand, id: &str, expiry: i64) -> (AnchorState, OwnerIndex) {
        let a = AnchorState {
            shuffle_sealed: false,
            publication_revision: None,
            anchor: AnchorReceipt {
                execution_id: id.into(),
                owner_id: c.intent.owner_id.clone(),
                owner_incarnation: c.intent.owner_incarnation.clone(),
                fencing_token: 5,
                acquired_at: instant(1),
                expires_at: instant(expiry),
            },
            version: 3,
            recovery_drain_state: 2,
            retired: false,
            query_tenant: None,
            coordinator_work: Some(crate::execution::owner::CoordinatorWork {
                token: 4,
                domain_id: "12345678-1234-4234-9234-123456789abc".into(),
                incarnation_id: "incarnation".into(),
                exited: true,
            }),
            quality_parent: None,
        };
        (
            a,
            OwnerIndex {
                token: 5,
                version: 3,
            },
        )
    }
    #[test]
    fn pending_work_requires_a_tenant_reservation_before_recovery() {
        let (mut active, _) = anchor(&command(), "execution", 100);
        active.quality_parent = None;
        active.query_tenant = Some("tenant".into());
        active.recovery_drain_state = 0;
        let work = active.coordinator_work.as_mut().unwrap();
        work.exited = false;
        work.token = active.anchor.fencing_token;
        work.incarnation_id = active.anchor.owner_incarnation.clone();
        let encoded = active.encode(10).unwrap();
        assert_eq!(AnchorState::decode(&encoded).unwrap().1, active);
        for (version, drain, tenant) in [(1, 0, true), (3, 1, true), (3, 2, true), (3, 0, false)] {
            let mut invalid = active.clone();
            invalid.version = version;
            invalid.recovery_drain_state = drain;
            if !tenant {
                invalid.query_tenant = None;
            }
            assert_eq!(invalid.encode(10), Err(CodecError::Inconsistent));
        }
    }

    #[test]
    fn journal_enabled_execution_budget_requires_exact_snapshot_feature() {
        use crate::execution::owner::{budget_key, ExecutionOwnerBudget, EXECUTION_OWNER_FEATURE};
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
            max_bytes: 65536,
            max_lease_millis: 10000,
            anchors: 0,
            protections: 0,
            windows: 0,
            bytes: 0,
            max_journal_records: 2,
            max_journal_bytes: crate::journal::acceptance::maximum_journal_pair_bytes().unwrap(),
            max_journal_event_bytes: 1024,
            journal_records: 0,
            journal_bytes: 0,
            journal_reserved_bytes: 0,
        };
        let raw = b.encode(3).unwrap();
        // A zero retained count still occupies its canonical word. A shorter
        // payload with a valid checksum cannot omit the durable counter.
        let kind = crate::storage::Kind::ExecutionOwnerBudget;
        let features = EXECUTION_OWNER_FEATURE | crate::journal::acceptance::FEATURE_QUERY_JOURNAL;
        // The canonical budget has 24 eight-byte counters, including table_terms.
        let (_, _, payload) = crate::storage::decode(kind, &raw, features, 192).unwrap();
        assert_eq!(payload.len(), 192);
        for truncated_len in [176, 184] {
            let short =
                crate::storage::encode(kind, 3, features, &payload[..truncated_len], truncated_len)
                    .unwrap();
            assert!(ExecutionOwnerBudget::decode(&short).is_err());
        }
        let key = budget_key(1).unwrap();
        let value = validate_relative_record(false, &key[9..], &raw, 32768, 8).unwrap();
        assert_eq!(
            value.required_features,
            EXECUTION_OWNER_FEATURE | crate::journal::acceptance::FEATURE_QUERY_JOURNAL
        );
    }
    fn budget() -> ReceiptBudget {
        ReceiptBudget {
            max_roster_anchors: 10,
            max_receipt_payload: 32768,
            max_count: 10,
            max_bytes: 1_000_000,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        }
    }
    #[test]
    fn exact_receipt_limits_distinguish_capacity_from_invalid_content() {
        use crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE as SCOPE;
        use crate::source::{
            publication::{SourceAuthorityReceipt, SourceOutcome},
            session::{SqlProperties, SqlProperty},
        };
        let receipt = OperationReceipt::SourceAuthority(SourceAuthorityReceipt {
            operation_id: vec![1; 32],
            intent_sha256: [2; 32],
            applied_revision: 2,
            absolute_deadline: instant(12),
            outcome: SourceOutcome::SqlSession {
                session_id: [3; 16],
                revision: 0,
                expires_at: instant(1000),
                properties: SqlProperties(vec![SqlProperty::Catalog("a".repeat(200))]),
                assigned_property_rank: None,
                closed: false,
            },
        });
        let encoded = receipt.encode(32768).unwrap();
        let overhead = crate::storage::max_encoded_envelope_bytes(0).unwrap();
        let exact = ReceiptBudget {
            max_receipt_payload: u32::try_from(encoded.len() - overhead).unwrap(),
            max_bytes: operation_receipt_storage_bytes(SCOPE, &receipt, 32768).unwrap(),
            ..budget()
        };
        let (used, bytes) = exact.admit_receipt(SCOPE, &receipt).unwrap().unwrap();
        assert_eq!(bytes, encoded);
        assert_eq!(used.used_bytes, exact.max_bytes);
        assert_eq!(used.used_count, 1);
        let short = ReceiptBudget {
            max_receipt_payload: exact.max_receipt_payload - 1,
            ..exact
        };
        assert!(short.prepare_receipt(SCOPE, &receipt).unwrap().is_none());
        assert!(used.admit_receipt(SCOPE, &receipt).unwrap().is_none());
        assert!(short.admit_receipt(b"foreign", &receipt).is_err());
        let mut damaged = receipt;
        let OperationReceipt::SourceAuthority(r) = &mut damaged else {
            unreachable!()
        };
        r.applied_revision = 0;
        assert_eq!(
            short.admit_receipt(SCOPE, &damaged),
            Err(CodecError::Bounds)
        );
    }

    #[test]
    fn mandatory_journal_receipts_survive_exact_ordinary_capacity() {
        let b = ReceiptBudget {
            max_count: 10,
            max_bytes: 1000,
            ..budget()
        };
        let reserved = b
            .reserve_and_admit_encoded_bytes(100, 9, 900)
            .unwrap()
            .unwrap();
        assert_eq!((reserved.used_count, reserved.reserved_count), (1, 9));
        assert!(reserved.admit_encoded_bytes(1).unwrap().is_none());
        assert!(ReceiptBudget { max_count: 9, ..b }
            .reserve_and_admit_encoded_bytes(100, 9, 900)
            .unwrap()
            .is_none());
        assert!(ReceiptBudget {
            max_bytes: 999,
            ..b
        }
        .reserve_and_admit_encoded_bytes(100, 9, 900)
        .unwrap()
        .is_none());
        assert!(reserved.admit_reserved_encoded_bytes(101, 100).is_err());
        let mut current = reserved;
        for n in 1..=9 {
            current = current.admit_reserved_encoded_bytes(100, 100).unwrap();
            assert_eq!((current.used_count, current.reserved_count), (1 + n, 9 - n));
            assert!(current.admit_encoded_bytes(1).unwrap().is_none());
            assert_eq!(
                ReceiptBudget::decode(&current.encode(n + 1).unwrap()).unwrap(),
                (n + 1, current)
            );
        }
        assert!(current.admit_reserved_encoded_bytes(100, 100).is_err());
        assert!(reserved.encode(0).is_err());
    }
    fn run(
        c: &RenewOwnedCommand,
        roster: &[(AnchorState, OwnerIndex)],
        receipt: Option<&PersistedRenewalReceipt>,
        r: u64,
    ) -> Result<RenewalPlan, CodecError> {
        plan_renew_owned(
            RenewalInput {
                route: &c.route,
                activation_version: 1,
                clock_floor: instant(99),
                roster,
                existing_receipt: receipt,
                receipt_budget: &budget(),
            },
            c,
            r,
        )
    }
    #[test]
    fn exact_all_original_fields_and_receipt_replay() {
        let c = command();
        let old = vec![
            anchor(&c, "a", 99),
            anchor(&c, "b", 100),
            anchor(&c, "c", 101),
            anchor(&c, "d", 102),
        ];
        let p = run(&c, &old, None, 5).unwrap();
        assert_eq!(p.changes.len(), 2);
        assert_eq!(p.new_clock_floor, Some(c.observed_at));
        assert!(p.receipt_to_write.is_some());
        for (i, a) in p.changes.iter().enumerate() {
            let mut expect = old[i + 2].0.clone();
            expect.version += 1;
            expect.anchor.expires_at = instant(130);
            assert_eq!(*a, expect);
            let enc = a.encode(5).unwrap();
            assert_eq!(AnchorState::decode(&enc).unwrap(), (5, expect));
        }
        let enc = encode_receipt(p.receipt_to_write.as_ref().unwrap(), 32_768).unwrap();
        assert_eq!(
            decode_receipt(&enc, 32_768, 10).unwrap(),
            *p.receipt_to_write.as_ref().unwrap()
        );
        let replay = run(&c, &old, p.receipt_to_write.as_ref(), 6).unwrap();
        assert_eq!(replay.response, p.response);
        assert!(
            replay.changes.is_empty()
                && replay.receipt_to_write.is_none()
                && replay.new_clock_floor.is_none()
        );
        let mut diff = c.clone();
        diff.intent.lease_millis += 1;
        diff.intent_sha256 = diff.intent.digest().unwrap();
        let conflict = run(&diff, &old, p.receipt_to_write.as_ref(), 7).unwrap();
        assert!(matches!(
            conflict.response,
            TypedResponse::Rejected {
                reason: RenewalRejection::Conflict,
                ..
            }
        ));
        assert!(conflict.receipt_to_write.is_none());
    }
    #[test]
    fn bounded_roster_corruption_and_generation_framing() {
        let c = command();
        let mut a = anchor(&c, "a", 110);
        a.1.version += 1;
        assert!(run(&c, &[a], None, 1).is_err());
        let a = anchor(&c, "a", 110);
        assert!(run(&c, &[a.clone(), a.clone()], None, 1).is_err());
        let mut physical = vec![
            anchor(&c, "z", 110),
            anchor(&c, "aa", 110),
            anchor(&c, "执行", 110),
        ];
        physical.sort_by_key(|(a, _)| {
            authoritative_owner_index_key(
                7,
                &a.anchor.owner_id,
                &a.anchor.owner_incarnation,
                &a.anchor.execution_id,
            )
            .unwrap()
        });
        assert_eq!(physical[0].0.anchor.execution_id, "z");
        physical.sort_by(|a, b| a.0.anchor.execution_id.cmp(&b.0.anchor.execution_id));
        let plan = run(&c, &physical, None, 3).unwrap();
        assert_eq!(
            plan.changes
                .iter()
                .map(|a| a.anchor.execution_id.as_str())
                .collect::<Vec<_>>(),
            vec!["aa", "z", "执行"]
        );
        let k = authoritative_anchor_key(7, "a").unwrap();
        let b = a.0.encode(1).unwrap();
        let validated = validate_relative_record(false, &k[9..], &b, 32_768, 10).unwrap();
        assert_eq!(validated.revision, 1);
        assert_eq!(
            validated.scope_id,
            crate::root::directory::EXECUTION_OWNER_SCOPE
        );
        assert!(matches!(validated.value,RelativeValue::Anchor(ref value) if value==&a.0));
        assert!(validate_relative_record(true, &k[9..], &b, 32_768, 10).is_err());
        let k = authoritative_anchor_key(7, "b").unwrap();
        assert!(validate_relative_record(false, &k[9..], &b, 32_768, 10).is_err());
        assert!(anchor_key(7, b"foreign", "a").is_err());
        assert!(owner_index_key(
            7,
            b"foreign",
            &a.0.anchor.owner_id,
            &a.0.anchor.owner_incarnation,
            "a"
        )
        .is_err());
        assert_eq!(generation_range(u64::MAX).unwrap().1, vec![2]);
        assert!(generation_prefix(0).is_err());
        assert_eq!(
            decode_active_generation(&encode_active_generation(7).unwrap()).unwrap(),
            7
        );
    }
    #[test]
    fn durable_receipt_quota_and_no_admission() {
        let c = command();
        let a = anchor(&c, "a", 110);
        let b = ReceiptBudget {
            max_count: 1,
            ..budget()
        };
        let p = plan_renew_owned(
            RenewalInput {
                route: &c.route,
                activation_version: 1,
                clock_floor: instant(99),
                roster: &[a.clone()],
                existing_receipt: None,
                receipt_budget: &b,
            },
            &c,
            1,
        )
        .unwrap();
        let receipt = p.receipt_to_write.as_ref().unwrap();
        let next = p.new_receipt_budget.unwrap();
        assert_eq!(next.used_count, 1);
        assert_eq!(
            next.used_bytes,
            receipt_storage_bytes(&c.intent.scope_id, receipt, b.max_receipt_payload as usize)
                .unwrap()
        );
        assert_eq!(
            ReceiptBudget::decode(&next.encode(1).unwrap()).unwrap(),
            (1, next)
        );
        let replay = plan_renew_owned(
            RenewalInput {
                route: &c.route,
                activation_version: 1,
                clock_floor: instant(110),
                roster: &[],
                existing_receipt: Some(receipt),
                receipt_budget: &next,
            },
            &c,
            2,
        )
        .unwrap();
        assert_eq!(replay.response, p.response);
        assert!(replay.new_receipt_budget.is_none() && replay.receipt_to_write.is_none());
        let mut other = c.clone();
        other.intent.operation_id = b"op-b".to_vec();
        other.observed_at = instant(101);
        other.intent_sha256 = other.intent.digest().unwrap();
        let no = plan_renew_owned(
            RenewalInput {
                route: &other.route,
                activation_version: 1,
                clock_floor: instant(100),
                roster: &[a],
                existing_receipt: None,
                receipt_budget: &next,
            },
            &other,
            3,
        )
        .unwrap();
        assert!(matches!(no.response, TypedResponse::NotAdmitted { .. }));
        assert!(
            no.changes.is_empty()
                && no.receipt_to_write.is_none()
                && no.new_receipt_budget.is_none()
        );
        assert_eq!(no.new_clock_floor, Some(other.observed_at));
        for reason in [
            RenewalRejection::StaleRoute,
            RenewalRejection::WrongOwner,
            RenewalRejection::ExpiredIntent,
            RenewalRejection::Conflict,
        ] {
            let impossible = PersistedRenewalReceipt {
                response: TypedResponse::Rejected {
                    operation_id: c.intent.operation_id.clone(),
                    intent_sha256: c.intent_sha256,
                    applied_revision: 1,
                    reason,
                },
                absolute_deadline: c.intent.absolute_deadline,
            };
            assert_eq!(
                encode_receipt(&impossible, b.max_receipt_payload as usize),
                Err(CodecError::Kind)
            );
        }
        // Construct correctly checksummed but impossible persisted rejection
        // bytes, as an invalid snapshot sender could; strict decode refuses.
        for code in [0, 2, 3, 4, 255] {
            let mut raw = Vec::new();
            c.intent.absolute_deadline.append(&mut raw);
            raw.extend([2, code]);
            framed(&mut raw, &c.intent.operation_id).unwrap();
            raw.extend(c.intent_sha256);
            let wire = encode(Kind::RenewalReceipt, 1, FEATURE_RENEW_OWNED, &raw, 32768).unwrap();
            assert_eq!(decode_receipt(&wire, 32768, 10), Err(CodecError::Kind));
        }
        assert_eq!(b.admit_encoded_bytes(0), Err(CodecError::Bounds));
        assert_eq!(b.admit_encoded_bytes(next.used_bytes).unwrap(), Some(next));
        let mut wrong = receipt.clone();
        wrong.absolute_deadline.nano += 1;
        assert!(plan_renew_owned(
            RenewalInput {
                route: &c.route,
                activation_version: 1,
                clock_floor: instant(99),
                roster: &[],
                existing_receipt: Some(&wrong),
                receipt_budget: &next
            },
            &c,
            4
        )
        .is_err());
    }
    #[test]
    fn accepted_clock_and_stale_route_fail_closed() {
        let mut c = command();
        c.observed_at.nano += 1;
        assert!(run(&c, &[], None, 1).is_err());
        let c = command();
        let mut stale = c.route.clone();
        stale.owner_epoch += 1;
        let p = plan_renew_owned(
            RenewalInput {
                route: &stale,
                activation_version: 1,
                clock_floor: instant(99),
                roster: &[],
                existing_receipt: None,
                receipt_budget: &budget(),
            },
            &c,
            1,
        )
        .unwrap();
        assert!(matches!(
            p.response,
            TypedResponse::Rejected {
                reason: RenewalRejection::StaleRoute,
                ..
            }
        ));
        assert!(p.receipt_to_write.is_none());
        assert!(plan_renew_owned(
            RenewalInput {
                route: &c.route,
                activation_version: 1,
                clock_floor: instant(101),
                roster: &[],
                existing_receipt: None,
                receipt_budget: &budget()
            },
            &c,
            1
        )
        .is_err());
        let capacity = plan_renew_owned(
            RenewalInput {
                route: &c.route,
                activation_version: 1,
                clock_floor: instant(99),
                roster: &[anchor(&c, "a", 101), anchor(&c, "b", 101)],
                existing_receipt: None,
                receipt_budget: &ReceiptBudget {
                    max_roster_anchors: 1,
                    ..budget()
                },
            },
            &c,
            1,
        )
        .unwrap();
        assert_eq!(capacity.new_clock_floor, Some(c.observed_at));
        assert!(capacity.receipt_to_write.is_some());
        let mut lower = c.clone();
        lower.observed_at = instant(99);
        assert!(plan_renew_owned(
            RenewalInput {
                route: &lower.route,
                activation_version: 1,
                clock_floor: capacity.new_clock_floor.unwrap(),
                roster: &[],
                existing_receipt: None,
                receipt_budget: &budget()
            },
            &lower,
            2
        )
        .is_err());
        let empty = run(&c, &[], None, 1).unwrap();
        assert!(
            matches!(empty.response,TypedResponse::RenewOwned{anchors,..} if anchors.is_empty())
        );
    }
}
/// Exact exclusive upper bound of a framed owner prefix; no stored key alias.
pub fn owner_index_range(
    g: u64,
    s: &[u8],
    owner: &str,
    inc: &str,
) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let start = owner_index_prefix(g, s, owner, inc)?;
    let end = prefix_upper_bound(&start)?;
    Ok((start, end))
}
pub fn decode_owner_index_key(
    g: u64,
    s: &[u8],
    owner: &str,
    inc: &str,
    k: &[u8],
) -> Result<String, CodecError> {
    let prefix = owner_index_prefix(g, s, owner, inc)?;
    let tail = k
        .strip_prefix(prefix.as_slice())
        .ok_or(CodecError::Inconsistent)?;
    let mut c = Cursor::new(tail);
    let id = read_text(&mut c)?;
    c.finish()?;
    if owner_index_key(g, s, owner, inc, &id)? != k {
        return Err(CodecError::NonCanonical);
    }
    Ok(id)
}
/// Conservative canonical upper bound including v1 generation prefix, owner
/// scope tag and every length-framed Unicode identity of the longest key.
pub const fn max_state_key_bytes() -> usize {
    9 + 2 + 2 + 128 + 2 + 128 * 4 + 2 + 64 * 4 + 2 + 128 * 4
}
pub fn max_state_value_bytes() -> Result<usize, CodecError> {
    crate::storage::max_encoded_envelope_bytes(MAX_STATE)
}
/// Durable local voter placement. Normal process restart retains this storage
/// identity; transient process incarnation is authenticated independently.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupPlacementIdentity {
    pub cluster_incarnation: Vec<u8>,
    pub group_id: Vec<u8>,
    pub node_id: u64,
    pub storage_generation: u64,
}
impl GroupPlacementIdentity {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        opaque(&self.cluster_incarnation)?;
        opaque(&self.group_id)?;
        if self.storage_generation == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.cluster_incarnation)?;
        framed(&mut p, &self.group_id)?;
        p.extend(self.node_id.to_be_bytes());
        p.extend(self.storage_generation.to_be_bytes());
        encode(
            Kind::GroupPlacementIdentity,
            self.storage_generation,
            0,
            &p,
            276,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, _, p) = decode(Kind::GroupPlacementIdentity, bytes, 0, 276)?;
        let mut c = Cursor::new(p);
        let v = Self {
            cluster_incarnation: read_frame(&mut c, 128)?,
            group_id: read_frame(&mut c, 128)?,
            node_id: c.u64()?,
            storage_generation: c.u64()?,
        };
        c.finish()?;
        if rev != v.storage_generation || v.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
#[cfg(test)]
mod placement_tests {
    use super::*;
    #[test]
    fn exact_placement_identity_stable_node_and_generation() {
        let p = GroupPlacementIdentity {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            node_id: 0,
            storage_generation: 1,
        };
        let b = p.encode().unwrap();
        assert_eq!(GroupPlacementIdentity::decode(&b).unwrap(), p);
        for i in 0..4 {
            let mut q = p.clone();
            match i {
                0 => q.cluster_incarnation.push(1),
                1 => q.group_id.push(1),
                2 => q.node_id = 1,
                _ => q.storage_generation = 2,
            };
            assert_ne!(q.encode().unwrap(), b);
        }
        let mut bad = p.clone();
        bad.storage_generation = 0;
        assert!(bad.encode().is_err());
        let mut corrupt = b;
        corrupt[10] ^= 1;
        assert!(GroupPlacementIdentity::decode(&corrupt).is_err());
    }
}
pub fn split_generation_key(key: &[u8]) -> Result<(u64, &[u8]), CodecError> {
    let mut c = Cursor::new(key);
    if c.u8()? != 1 {
        return Err(CodecError::NonCanonical);
    }
    let g = c.u64()?;
    if g == 0 || c.rest.is_empty() {
        return Err(CodecError::Bounds);
    }
    Ok((g, c.rest))
}

#[cfg(test)]
mod operation_receipt_tests {
    use super::*;
    use crate::worker::{WorkerOutcome, WorkerReceipt, WorkerRejection};
    #[test]
    fn single_discriminator_common_receipt_facts() {
        let deadline = InstantValue {
            epoch_second: 200,
            nano: 1000,
        };
        let op = b"shared-op".to_vec();
        let worker = OperationReceipt::Worker(WorkerReceipt {
            identity: crate::worker::WorkerIdentity {
                worker_id: "worker".into(),
                admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
                incarnation_id: "00000000-0000-0000-0000-000000000002".into(),
            },
            operation_id: op.clone(),
            intent_sha256: [9; 32],
            applied_revision: 3,
            absolute_deadline: deadline,
            outcome: WorkerOutcome::Rejected(WorkerRejection::Fenced),
        });
        let renewal =
            crate::execution::owner::fixture_bulk_capacity(op.clone(), [8; 32], 2, deadline);
        let scope = crate::worker::WORKER_REGISTRY_SCOPE;
        let foreign = receipt_key(8, b"foreign", &op).unwrap();
        let worker_bytes = worker.encode(32768).unwrap();
        assert!(validate_relative_record(true, &foreign[9..], &worker_bytes, 32768, 10).is_err());
        assert!(operation_receipt_storage_bytes(b"foreign", &worker, 32768).is_err());
        assert!(operation_receipt_storage_bytes(scope, &renewal, 32768).is_err());
        for (scope, r) in [
            (scope, worker),
            (crate::root::directory::EXECUTION_OWNER_SCOPE, renewal),
        ] {
            let k = receipt_key(8, scope, &op).unwrap();
            let wire = r.encode(32768).unwrap();
            let got = decode_operation_receipt(&wire, 32768, 10).unwrap();
            assert_eq!(got, r);
            assert_eq!(got.operation_id().unwrap(), op);
            assert_eq!(got.absolute_deadline().unwrap(), deadline);
            let validated = validate_relative_record(true, &k[9..], &wire, 32768, 10).unwrap();
            assert_eq!(validated.required_features, r.required_features());
            assert_eq!(validated.revision, r.applied_revision().unwrap());
            assert_eq!(
                operation_receipt_storage_bytes(scope, &r, 32768).unwrap(),
                (k.len() + wire.len()) as u64
            );
            let mut bad = wire;
            bad[0] = 255;
            assert!(decode_operation_receipt(&bad, 32768, 10).is_err());
        }
    }
}
