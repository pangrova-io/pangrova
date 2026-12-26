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
    pub anchor: AnchorReceipt,
    pub version: i64,
    pub recovery_drain_state: u8,
    pub coordinator_work_token: Option<i64>,
    pub coordinator_work_identity: Option<(String, String)>,
    pub coordinator_work_exited: bool,
    pub quality_parent: Option<(String, i64)>,
}
impl AnchorState {
    fn payload(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        append_anchor(&self.anchor, &mut p)?;
        if self.version <= 0
            || self.recovery_drain_state > 2
            || self
                .coordinator_work_token
                .is_some_and(|t| t <= 0 || t > self.anchor.fencing_token)
            || (self.coordinator_work_token.is_none()
                && (self.coordinator_work_identity.is_some() || self.coordinator_work_exited))
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.version.to_be_bytes());
        p.push(self.recovery_drain_state);
        match self.coordinator_work_token {
            None => p.push(0),
            Some(t) => {
                p.push(1);
                p.extend(t.to_be_bytes());
            }
        }
        match &self.coordinator_work_identity {
            None => p.push(0),
            Some((d, i)) => {
                text(d)?;
                text(i)?;
                if d.contains('\0') || i.contains('\0') {
                    return Err(CodecError::Bounds);
                }
                p.push(1);
                framed(&mut p, d.as_bytes())?;
                framed(&mut p, i.as_bytes())?;
            }
        }
        p.push(u8::from(self.coordinator_work_exited));
        match &self.quality_parent {
            None => p.push(0),
            Some((id, t)) => {
                identity(id, 128)?;
                if *t <= 0 || *id == self.anchor.execution_id {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                framed(&mut p, id.as_bytes())?;
                p.extend(t.to_be_bytes());
            }
        }
        Ok(p)
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        encode(
            Kind::AnchorState,
            revision,
            FEATURE_RENEW_OWNED,
            &self.payload()?,
            MAX_STATE,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, f, p) = decode(Kind::AnchorState, bytes, FEATURE_RENEW_OWNED, MAX_STATE)?;
        if f != FEATURE_RENEW_OWNED {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            anchor: read_anchor(&mut c)?,
            version: c.u64()? as i64,
            recovery_drain_state: c.u8()?,
            coordinator_work_token: if flag(&mut c)? {
                Some(c.u64()? as i64)
            } else {
                None
            },
            coordinator_work_identity: if flag(&mut c)? {
                Some((read_text(&mut c)?, read_text(&mut c)?))
            } else {
                None
            },
            coordinator_work_exited: flag(&mut c)?,
            quality_parent: if flag(&mut c)? {
                Some((read_text(&mut c)?, c.u64()? as i64))
            } else {
                None
            },
        };
        c.finish()?;
        if v.payload()? != p {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, v))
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
    crate::receipt::archive::ReceiptKind::of(receipt).require_scope(scope)?;
    let key = receipt_key(1, scope, receipt.operation_id()?)?;
    let value = receipt.encode(max)?;
    u64::try_from(
        key.len()
            .checked_add(value.len())
            .ok_or(CodecError::Bounds)?,
    )
    .map_err(|_| CodecError::Bounds)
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
}
#[derive(Debug)]
pub struct ValidatedRelativeRecord {
    pub scope_id: Vec<u8>,
    pub revision: u64,
    pub required_features: u64,
    pub value: RelativeValue,
}
pub fn validate_relative_record(
    auxiliary: bool,
    k: &[u8],
    value: &[u8],
    max_receipt: usize,
    max_anchors: usize,
) -> Result<ValidatedRelativeRecord, CodecError> {
    if matches!(k.first(), Some(58..=60)) {
        let record = crate::journal::acceptance::validate_relative_record(auxiliary, k, value)?;
        return Ok(ValidatedRelativeRecord {
            scope_id: crate::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
            revision: record.revision,
            required_features: crate::journal::acceptance::FEATURE_QUERY_JOURNAL,
            value: RelativeValue::QueryJournal(record),
        });
    }
    if matches!(k.first(), Some(30..=33 | 35..=38 | 41)) {
        let record =
            crate::source::publication::validate_source_relative_record(auxiliary, k, value)?;
        return Ok(ValidatedRelativeRecord {
            scope_id: record.scope_id.clone(),
            revision: record.revision,
            required_features: crate::managed::format::MANAGED_SOURCE_FEATURES,
            value: RelativeValue::SourceAuthority(record),
        });
    }
    if k.first() == Some(&51) {
        let record =
            crate::source::policy::validate_source_scope_relative_record(auxiliary, k, value)?;
        return Ok(ValidatedRelativeRecord {
            scope_id: crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            revision: record.revision,
            required_features: crate::managed::format::MANAGED_SOURCE_FEATURES,
            value: RelativeValue::SourceScope(record),
        });
    }
    if matches!(k.first(), Some(45..=49 | 53)) {
        let record = crate::execution::owner::validate_relative_record(auxiliary, k, value)?;
        let features = crate::execution::owner::EXECUTION_OWNER_FEATURE
            | match &record.value {
                crate::execution::owner::ExecutionRelativeValue::Budget(b) => {
                    crate::journal::acceptance::FEATURE_QUERY_JOURNAL
                        | if b.uses_task_window() {
                            crate::task::window::FEATURE_TASK_WINDOW
                        } else {
                            0
                        }
                }
                _ => 0,
            };
        return Ok(ValidatedRelativeRecord {
            scope_id: record.scope_id.clone(),
            revision: record.revision,
            required_features: features,
            value: RelativeValue::ExecutionOwner(record),
        });
    }
    if matches!(k.first(), Some(61..=62)) {
        let record = crate::task::window::validate_relative_record(auxiliary, k, value)?;
        return Ok(ValidatedRelativeRecord {
            scope_id: record.scope_id.clone(),
            revision: record.revision,
            required_features: crate::task::window::TASK_WINDOW_FEATURES,
            value: RelativeValue::TaskWindow(record),
        });
    }
    if k.first() == Some(&43) {
        let (revision, value) =
            crate::receipt::archive::backup::validate_relative(auxiliary, k, value)?;
        return Ok(ValidatedRelativeRecord {
            scope_id: crate::root::directory::ROOT_DIRECTORY_SCOPE.to_vec(),
            revision,
            required_features: crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
            value: RelativeValue::RootBackup(value),
        });
    }
    if matches!(k.first(), Some(17..=20)) {
        let record = crate::coordinator::validate_coordinator_relative_record(auxiliary, k, value)?;
        return Ok(ValidatedRelativeRecord {
            scope_id: record.scope_id.clone(),
            revision: record.revision,
            required_features: crate::coordinator::FEATURE_COORDINATOR,
            value: RelativeValue::Coordinator(record),
        });
    }
    if k.first() == Some(&29) {
        let v = crate::snapshot::role::validate_relative(auxiliary, k, value)?;
        return Ok(ValidatedRelativeRecord {
            scope_id: v
                .current
                .as_ref()
                .or(v.pending.as_ref())
                .or(v.ordinary.as_ref())
                .ok_or(CodecError::Inconsistent)?
                .record
                .route
                .scope_id
                .clone(),
            revision: v.revision.index,
            required_features: crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
            value: RelativeValue::SnapshotArchiveAdminRole(v),
        });
    }
    if k.first() == Some(&27) {
        let v = crate::snapshot::grant::validate_relative(auxiliary, k, value)?;
        return Ok(ValidatedRelativeRecord {
            scope_id: v
                .current
                .as_ref()
                .or(v.pending.as_ref())
                .or(v.ordinary.as_ref())
                .ok_or(CodecError::Inconsistent)?
                .record
                .route
                .scope_id
                .clone(),
            revision: v.revision.index,
            required_features: crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
            value: RelativeValue::SnapshotInstallGrant(v),
        });
    }
    if matches!(
        k.first(),
        Some(23..=26 | 28 | 34 | 39 | 40 | 42 | 44 | 50 | 52)
    ) {
        let record =
            crate::root::directory::validate_directory_relative_record(auxiliary, k, value)?;
        return Ok(ValidatedRelativeRecord {
            scope_id: record.scope_id.clone(),
            revision: record.revision,
            required_features: crate::root::directory::FEATURE_ROOT_DIRECTORY
                | if matches!(
                    &record.value,
                    crate::root::directory::DirectoryRelativeValue::GroupRecoveryFloor(_)
                ) {
                    crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
                } else {
                    0
                },
            value: RelativeValue::Directory(record),
        });
    }
    if matches!(k.first(), Some(21..=22)) {
        let record = crate::watch::validate_watch_relative_record(auxiliary, k, value)?;
        return Ok(ValidatedRelativeRecord {
            scope_id: record.scope_id.clone(),
            revision: record.revision,
            required_features: record.required_features,
            value: RelativeValue::Watch(record),
        });
    }
    if matches!(k.first(), Some(7..=10)) {
        let record = crate::worker::validate_worker_relative_record(auxiliary, k, value)?;
        return Ok(ValidatedRelativeRecord {
            scope_id: record.scope_id.clone(),
            revision: record.revision,
            required_features: crate::worker::FEATURE_WORKER_REGISTRY,
            value: RelativeValue::Worker(record),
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
    Ok(ValidatedRelativeRecord {
        scope_id: scope,
        revision,
        required_features: match &value {
            RelativeValue::Route { .. }
            | RelativeValue::Clock(_)
            | RelativeValue::ReceiptBudget(_) => 0,
            RelativeValue::Receipt(r) => r.required_features(),
            RelativeValue::ArchiveTransfer(v) => v.required_features(),
            RelativeValue::ArchiveRoot(_)
            | RelativeValue::ArchiveRetention(_)
            | RelativeValue::ArchiveSafety(_) => {
                crate::receipt::archive::retention::FEATURE_ARCHIVE
            }
            _ => FEATURE_RENEW_OWNED,
        },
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
    fn anchor(c: &RenewOwnedCommand, id: &str, expiry: i64) -> (AnchorState, OwnerIndex) {
        let a = AnchorState {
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
            coordinator_work_token: Some(4),
            coordinator_work_identity: Some(("domain".into(), "incarnation".into())),
            coordinator_work_exited: true,
            quality_parent: Some(("parent".into(), 4)),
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
    fn journal_enabled_execution_budget_requires_exact_snapshot_feature() {
        use crate::execution::owner::{budget_key, ExecutionOwnerBudget, EXECUTION_OWNER_FEATURE};
        let b = ExecutionOwnerBudget {
            max_task_windows: 0,
            max_task_window_slots: 0,
            max_task_window_credits: 0,
            task_windows: 0,
            task_window_slots: 0,
            task_window_credits: 0,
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
