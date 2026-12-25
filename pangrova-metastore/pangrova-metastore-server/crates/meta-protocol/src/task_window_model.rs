//! V17 S28 bounded TaskWindow and scope-recovery runtime model.
//!
//! A TaskWindow binds one exact execution/window identity, issuing
//! ExecutionAnchor owner fence, execution-scope fence, immutable roster root,
//! finite quota envelope charged to the existing execution budget and expiry.
//! Only bounded root/coverage/fence/quota/manifest references live in Meta;
//! plans, results and evidence stay in immutable data frames/manifests.
//!
//! Every transition is an explicit typed command and a shared operation
//! receipt. Coverage is a bounded 64-bit bitmap with a strict contiguous
//! frontier; maximum slot, completion count or latest receipt never proves a
//! missing prior completion. Resource release requires proven worker drain or
//! terminal custody, never expiry, TTL, slot maximum or restart.
use crate::{
    command_model::{framed, opaque, read_frame, text, InstantValue, MetaScopeRoute, FEATURE_RENEW_OWNED},
    coordinator_model::{append_fence, read_fence, CoordinatorFence},
    immutable_root_ref::ImmutableObjectRef,
    receipt_archive_model::retention::ArchiveAdmissionEvidence,
    root_directory_model::{EXECUTION_OWNER_SCOPE, FEATURE_ROOT_DIRECTORY},
    state_model::{self, execution_owner_scope, AnchorState},
    storage_model::{self, CodecError, Cursor, Kind},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const FEATURE_TASK_WINDOW: u64 = 512;
pub const TASK_WINDOW_FEATURES: u64 = FEATURE_TASK_WINDOW | FEATURE_RENEW_OWNED;
pub const MAX_TASK_WINDOW_SLOTS: u32 = 64;
pub const MAX_TASK_WINDOW_ATTEMPTS: usize = 4;
pub const MAX_TASK_WINDOW_INTERVALS: usize = 64;
pub const MAX_TASK_WINDOW_INTENT_BYTES: usize = 8192;
pub const MAX_TASK_WINDOW_ROOT_PAYLOAD: usize = 8192;
pub const MAX_TASK_WINDOW_SLOT_PAYLOAD: usize = 8192;
pub const MAX_TASK_WINDOW_RECEIPT_PAYLOAD: usize = 16384;
pub const MAX_TASK_WINDOW_MANIFEST_BYTES: u64 = 16 * 1024 * 1024;
pub const MAX_TASK_WINDOW_CREDITS: u64 = 1_000_000;
pub const MAX_TASK_WINDOW_TASK_ID_CHARS: usize = 256;
const ROOT_TAG: u8 = 61;
const SLOT_TAG: u8 = 62;
const MANIFEST_REF_MAX_BYTES: usize = 4096;
const INTENT_DOMAIN: &[u8] = b"PANGROVA-META-TASK-WINDOW-INTENT-V1\0";
const REPORT_DOMAIN: &[u8] = b"PANGROVA-META-TASK-WINDOW-REPORT-V1\0";

fn bad() -> CodecError {
    CodecError::Inconsistent
}
fn hash(r: &mut Cursor<'_>) -> Result<[u8; 32], CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nz(value: &[u8; 32]) -> Result<(), CodecError> {
    if *value == [0; 32] { Err(bad()) } else { Ok(()) }
}
fn bound_text(value: &str, max_chars: usize) -> Result<(), CodecError> {
    text(value)?;
    if value.chars().count() > max_chars || value.contains('\0') { Err(CodecError::Bounds) } else { Ok(()) }
}
fn read_bound_text(r: &mut Cursor<'_>, max_chars: usize, max_bytes: usize) -> Result<String, CodecError> {
    let value = String::from_utf8(read_frame(r, max_bytes)?).map_err(|_| CodecError::Utf8)?;
    bound_text(&value, max_chars)?;
    Ok(value)
}
fn micros(t: InstantValue) -> Result<(), CodecError> {
    t.validate()?;
    if t.nano % 1000 != 0 { Err(CodecError::NonCanonical) } else { Ok(()) }
}
fn flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? { 0 => Ok(false), 1 => Ok(true), _ => Err(CodecError::NonCanonical) }
}
fn event_id(r: &mut Cursor<'_>) -> Result<[u8; 16], CodecError> {
    let id: [u8; 16] = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
    if id == [0; 16] { Err(CodecError::Bounds) } else { Ok(id) }
}
fn nonzero16(id: [u8; 16]) -> Result<(), CodecError> {
    if id == [0; 16] { Err(CodecError::Bounds) } else { Ok(()) }
}
fn sha(value: &[u8]) -> [u8; 32] {
    Sha256::digest(value).into()
}

pub fn manifest_ref_canonical_bytes(value: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
    value.validate(MAX_TASK_WINDOW_MANIFEST_BYTES)?;
    nz(&value.scope_sha256)?;
    nz(&value.content_sha256)?;
    let mut out = Vec::new();
    value.append(&mut out, MAX_TASK_WINDOW_MANIFEST_BYTES)?;
    if out.len() > MANIFEST_REF_MAX_BYTES { return Err(CodecError::Bounds); }
    Ok(out)
}
pub fn read_manifest_ref_bytes(bytes: &[u8]) -> Result<ImmutableObjectRef, CodecError> {
    if bytes.is_empty() || bytes.len() > MANIFEST_REF_MAX_BYTES { return Err(CodecError::Bounds); }
    let mut c = Cursor::new(bytes);
    let value = ImmutableObjectRef::read(&mut c, MAX_TASK_WINDOW_MANIFEST_BYTES)?;
    c.finish()?;
    nz(&value.scope_sha256)?;
    nz(&value.content_sha256)?;
    Ok(value)
}
fn write_manifest(out: &mut Vec<u8>, value: &ImmutableObjectRef) -> Result<(), CodecError> {
    let bytes = manifest_ref_canonical_bytes(value)?;
    framed(out, &bytes)?;
    Ok(())
}
fn read_manifest(r: &mut Cursor<'_>) -> Result<ImmutableObjectRef, CodecError> {
    read_manifest_ref_bytes(&read_frame(r, MANIFEST_REF_MAX_BYTES)?)
}
fn write_manifest_optional(out: &mut Vec<u8>, value: Option<&ImmutableObjectRef>) -> Result<(), CodecError> {
    match value {
        None => out.push(0),
        Some(value) => { out.push(1); write_manifest(out, value)?; }
    }
    Ok(())
}
fn read_manifest_optional(r: &mut Cursor<'_>) -> Result<Option<ImmutableObjectRef>, CodecError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(read_manifest(r)?)),
        _ => Err(CodecError::NonCanonical),
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowIdentity {
    pub execution_id: String,
    pub window_id: Vec<u8>,
    pub attempt_number: u32,
}
impl TaskWindowIdentity {
    pub fn validate(&self) -> Result<(), CodecError> {
        if execution_owner_scope(&self.execution_id)? != EXECUTION_OWNER_SCOPE { return Err(bad()); }
        opaque(&self.window_id)?;
        if self.attempt_number == 0 { return Err(CodecError::Bounds); }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, self.execution_id.as_bytes())?;
        framed(p, &self.window_id)?;
        p.extend(self.attempt_number.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            execution_id: String::from_utf8(read_frame(r, 512)?).map_err(|_| CodecError::Utf8)?,
            window_id: read_frame(r, crate::command_model::MAX_ID_BYTES)?,
            attempt_number: r.u32()?,
        };
        value.validate()?;
        Ok(value)
    }
    fn key(&self, generation: u64, tag: u8) -> Result<Vec<u8>, CodecError> {
        let mut key = state_model::generation_prefix(generation)?;
        key.extend([tag, 1]);
        framed(&mut key, EXECUTION_OWNER_SCOPE)?;
        self.append(&mut key)?;
        Ok(key)
    }
}
fn _identity_from_fields(
    execution_id: String,
    window_id: Vec<u8>,
    attempt_number: u32,
) -> Result<TaskWindowIdentity, CodecError> {
    let value = TaskWindowIdentity { execution_id, window_id, attempt_number };
    value.validate()?;
    Ok(value)
}
pub fn task_window_root_key(generation: u64, identity: &TaskWindowIdentity) -> Result<Vec<u8>, CodecError> {
    identity.key(generation, ROOT_TAG)
}
pub fn task_window_slot_key(
    generation: u64,
    identity: &TaskWindowIdentity,
    slot_index: u32,
) -> Result<Vec<u8>, CodecError> {
    if slot_index >= MAX_TASK_WINDOW_SLOTS { return Err(CodecError::Bounds); }
    let mut key = identity.key(generation, SLOT_TAG)?;
    key.extend(slot_index.to_be_bytes());
    Ok(key)
}
pub fn task_window_slots_range(
    generation: u64,
    identity: &TaskWindowIdentity,
) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let low = identity.key(generation, SLOT_TAG)?;
    let mut high = low.clone();
    let pos = high.iter().rposition(|b| *b != u8::MAX).ok_or(CodecError::Bounds)?;
    high[pos] += 1;
    high.truncate(pos + 1);
    Ok((low, high))
}

/// Exact current ExecutionAnchor fencing identity. The anchor version is not
/// part of the fence because lease renewal preserves the same token domain.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowOwnerFence {
    pub execution_id: String,
    pub owner_id: String,
    pub owner_incarnation: String,
    pub fencing_token: i64,
}
impl TaskWindowOwnerFence {
    pub fn validate(&self) -> Result<(), CodecError> {
        if execution_owner_scope(&self.execution_id)? != EXECUTION_OWNER_SCOPE { return Err(bad()); }
        bound_text(&self.owner_id, 128)?;
        bound_text(&self.owner_incarnation, 64)?;
        if self.fencing_token <= 0 { return Err(CodecError::Bounds); }
        Ok(())
    }
    pub fn from_anchor(anchor: &AnchorState) -> Result<Self, CodecError> {
        let value = Self {
            execution_id: anchor.anchor.execution_id.clone(),
            owner_id: anchor.anchor.owner_id.clone(),
            owner_incarnation: anchor.anchor.owner_incarnation.clone(),
            fencing_token: anchor.anchor.fencing_token,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn require_anchor(&self, anchor: &AnchorState) -> Result<(), CodecError> {
        self.validate()?;
        if anchor.anchor.execution_id != self.execution_id
            || anchor.anchor.owner_id != self.owner_id
            || anchor.anchor.owner_incarnation != self.owner_incarnation
            || anchor.anchor.fencing_token != self.fencing_token
        { return Err(bad()); }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, self.execution_id.as_bytes())?;
        framed(p, self.owner_id.as_bytes())?;
        framed(p, self.owner_incarnation.as_bytes())?;
        p.extend(self.fencing_token.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            execution_id: String::from_utf8(read_frame(r, 512)?).map_err(|_| CodecError::Utf8)?,
            owner_id: String::from_utf8(read_frame(r, 512)?).map_err(|_| CodecError::Utf8)?,
            owner_incarnation: String::from_utf8(read_frame(r, 256)?).map_err(|_| CodecError::Utf8)?,
            fencing_token: r.u64()? as i64,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowScopeFence {
    pub cluster_incarnation: Vec<u8>,
    pub group_id: Vec<u8>,
    pub scope_id: Vec<u8>,
    pub owner_epoch: u64,
    pub authority_epoch: u64,
}
impl TaskWindowScopeFence {
    pub fn validate(&self) -> Result<(), CodecError> {
        opaque(&self.cluster_incarnation)?;
        opaque(&self.group_id)?;
        opaque(&self.scope_id)?;
        if self.scope_id != EXECUTION_OWNER_SCOPE || self.owner_epoch == 0 || self.authority_epoch == 0 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn from_route(route: &MetaScopeRoute) -> Result<Self, CodecError> {
        route.validate()?;
        if route.scope_id != EXECUTION_OWNER_SCOPE { return Err(bad()); }
        Ok(Self {
            cluster_incarnation: route.cluster_incarnation.clone(),
            group_id: route.group_id.clone(),
            scope_id: route.scope_id.clone(),
            owner_epoch: route.owner_epoch,
            authority_epoch: route.authority_epoch,
        })
    }
    pub fn require_route(&self, route: &MetaScopeRoute) -> Result<(), CodecError> {
        self.validate()?;
        route.validate()?;
        if route.cluster_incarnation != self.cluster_incarnation
            || route.group_id != self.group_id
            || route.scope_id != self.scope_id
            || route.owner_epoch != self.owner_epoch
            || route.authority_epoch != self.authority_epoch
        { return Err(bad()); }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, &self.cluster_incarnation)?;
        framed(p, &self.group_id)?;
        framed(p, &self.scope_id)?;
        p.extend(self.owner_epoch.to_be_bytes());
        p.extend(self.authority_epoch.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            cluster_incarnation: read_frame(r, crate::command_model::MAX_ID_BYTES)?,
            group_id: read_frame(r, crate::command_model::MAX_ID_BYTES)?,
            scope_id: read_frame(r, crate::command_model::MAX_ID_BYTES)?,
            owner_epoch: r.u64()?,
            authority_epoch: r.u64()?,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowQuotaEnvelope {
    pub reserved_credits: u64,
    pub slot_count: u32,
    pub scope_fence: TaskWindowScopeFence,
}
impl TaskWindowQuotaEnvelope {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.scope_fence.validate()?;
        if self.reserved_credits == 0 || self.reserved_credits > MAX_TASK_WINDOW_CREDITS
            || self.slot_count == 0 || self.slot_count > MAX_TASK_WINDOW_SLOTS
        { return Err(CodecError::Bounds); }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        p.extend(self.reserved_credits.to_be_bytes());
        p.extend(self.slot_count.to_be_bytes());
        self.scope_fence.append(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            reserved_credits: r.u64()?,
            slot_count: r.u32()?,
            scope_fence: TaskWindowScopeFence::read(r)?,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowRosterRoot {
    pub plan_roster_sha256: [u8; 32],
    pub participant_set_sha256: [u8; 32],
    pub manifest: ImmutableObjectRef,
    pub expected_slots: u32,
}
impl TaskWindowRosterRoot {
    pub fn validate(&self) -> Result<(), CodecError> {
        nz(&self.plan_roster_sha256)?;
        nz(&self.participant_set_sha256)?;
        manifest_ref_canonical_bytes(&self.manifest)?;
        if self.expected_slots == 0 || self.expected_slots > MAX_TASK_WINDOW_SLOTS { return Err(CodecError::Bounds); }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        p.extend(self.plan_roster_sha256);
        p.extend(self.participant_set_sha256);
        write_manifest(p, &self.manifest)?;
        p.extend(self.expected_slots.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            plan_roster_sha256: hash(r)?,
            participant_set_sha256: hash(r)?,
            manifest: read_manifest(r)?,
            expected_slots: r.u32()?,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowInterval {
    pub start: u32,
    pub end: u32,
}
impl TaskWindowInterval {
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.start > self.end || self.end >= MAX_TASK_WINDOW_SLOTS { return Err(CodecError::Bounds); }
        Ok(())
    }
}

/// Bounded 64-slot coverage bitmap. The confirmed frontier is never derived
/// from a maximum ID/count: it is the strict contiguous prefix from index 0.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowCoverage {
    pub bits: u64,
}
impl TaskWindowCoverage {
    pub const EMPTY: Self = Self { bits: 0 };
    pub fn validate(&self, expected_slots: u32) -> Result<(), CodecError> {
        if expected_slots == 0 || expected_slots > MAX_TASK_WINDOW_SLOTS { return Err(CodecError::Bounds); }
        let mask = if expected_slots == 64 { u64::MAX } else { (1u64 << expected_slots) - 1 };
        if self.bits & !mask != 0 { return Err(CodecError::Bounds); }
        Ok(())
    }
    pub fn contains(&self, slot_index: u32) -> bool {
        slot_index < MAX_TASK_WINDOW_SLOTS && self.bits & (1u64 << slot_index) != 0
    }
    pub fn frontier(&self, expected_slots: u32) -> u32 {
        if expected_slots == 0 || expected_slots > MAX_TASK_WINDOW_SLOTS { return 0; }
        let mask = if expected_slots == 64 { u64::MAX } else { (1u64 << expected_slots) - 1 };
        let missing = (!self.bits) & mask;
        if missing == 0 { expected_slots } else { missing.trailing_zeros().min(expected_slots) }
    }
    pub fn is_complete(&self, expected_slots: u32) -> bool {
        self.frontier(expected_slots) == expected_slots
    }
    pub fn from_intervals(intervals: &[TaskWindowInterval]) -> Result<Self, CodecError> {
        if intervals.len() > MAX_TASK_WINDOW_INTERVALS { return Err(CodecError::Bounds); }
        let mut bits = 0u64;
        let mut previous_end: Option<u32> = None;
        for interval in intervals {
            interval.validate()?;
            if previous_end.is_some_and(|end| interval.start <= end) { return Err(CodecError::NonCanonical); }
            let len = u64::from(interval.end - interval.start + 1);
            let mask = if len == 64 { u64::MAX } else { ((1u64 << len) - 1) << interval.start };
            bits |= mask;
            previous_end = Some(interval.end);
        }
        Ok(Self { bits })
    }
    pub fn union_checked(&self, other: Self) -> Result<Self, CodecError> {
        if self.bits & other.bits != 0 { return Err(bad()); }
        Ok(Self { bits: self.bits | other.bits })
    }
    pub fn intervals(&self, expected_slots: u32) -> Result<Vec<TaskWindowInterval>, CodecError> {
        self.validate(expected_slots)?;
        let mut out = Vec::new();
        let mut index = 0u32;
        while index < expected_slots {
            if !self.contains(index) { index += 1; continue; }
            let start = index;
            while index + 1 < expected_slots && self.contains(index + 1) { index += 1; }
            out.push(TaskWindowInterval { start, end: index });
            index += 1;
        }
        Ok(out)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowState { Open = 1, Complete = 2, Cancelled = 3 }
impl TaskWindowState {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? { 1 => Ok(Self::Open), 2 => Ok(Self::Complete), 3 => Ok(Self::Cancelled), _ => Err(CodecError::Kind) }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowSinkContract { ExternalWrites = 1, PureIdempotent = 2 }
impl TaskWindowSinkContract {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? { 1 => Ok(Self::ExternalWrites), 2 => Ok(Self::PureIdempotent), _ => Err(CodecError::Kind) }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowAttemptState { Reserved = 1, Dispatched = 2, Completed = 3, Cancelled = 4, Superseded = 5, Unknown = 6 }
impl TaskWindowAttemptState {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Reserved), 2 => Ok(Self::Dispatched), 3 => Ok(Self::Completed),
            4 => Ok(Self::Cancelled), 5 => Ok(Self::Superseded), 6 => Ok(Self::Unknown),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowOutcome { Finished = 1, Failed = 2, Cancelled = 3, Unknown = 4 }
impl TaskWindowOutcome {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? { 1 => Ok(Self::Finished), 2 => Ok(Self::Failed), 3 => Ok(Self::Cancelled), 4 => Ok(Self::Unknown), _ => Err(CodecError::Kind) }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowDrainState { Active = 1, Draining = 2, Drained = 3 }
impl TaskWindowDrainState {
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? { 1 => Ok(Self::Active), 2 => Ok(Self::Draining), 3 => Ok(Self::Drained), _ => Err(CodecError::Kind) }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowDispatch {
    pub worker_incarnation_sha256: [u8; 32],
    pub task_id: String,
    pub plan_roster_sha256: [u8; 32],
    pub request_checksum: [u8; 32],
}
impl TaskWindowDispatch {
    fn validate(&self) -> Result<(), CodecError> {
        nz(&self.worker_incarnation_sha256)?;
        bound_text(&self.task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
        nz(&self.plan_roster_sha256)?;
        nz(&self.request_checksum)?;
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        p.extend(self.worker_incarnation_sha256);
        framed(p, self.task_id.as_bytes())?;
        p.extend(self.plan_roster_sha256);
        p.extend(self.request_checksum);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            worker_incarnation_sha256: hash(r)?,
            task_id: read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?,
            plan_roster_sha256: hash(r)?,
            request_checksum: hash(r)?,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowAttemptTerminal {
    pub outcome: TaskWindowOutcome,
    pub drain_state: TaskWindowDrainState,
    pub winning_attempt_number: Option<u32>,
    pub coverage: TaskWindowCoverage,
    pub output_manifest: Option<ImmutableObjectRef>,
    pub report_sha256: [u8; 32],
}
impl TaskWindowAttemptTerminal {
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.outcome != TaskWindowOutcome::Cancelled && self.report_sha256 == [0; 32] {
            return Err(bad());
        }
        if let Some(manifest) = &self.output_manifest {
            if self.outcome == TaskWindowOutcome::Cancelled || self.outcome == TaskWindowOutcome::Unknown {
                return Err(bad());
            }
            manifest_ref_canonical_bytes(manifest)?;
        }
        if self.coverage.bits != 0 && self.outcome != TaskWindowOutcome::Finished { return Err(bad()); }
        match self.outcome {
            TaskWindowOutcome::Finished => {
                if self.winning_attempt_number.is_none() || self.output_manifest.is_none() || self.coverage.bits == 0 {
                    return Err(bad());
                }
            }
            TaskWindowOutcome::Failed | TaskWindowOutcome::Cancelled | TaskWindowOutcome::Unknown => {
                if self.winning_attempt_number.is_some() || self.coverage.bits != 0 { return Err(bad()); }
            }
        }
        Ok(())
    }
    fn append_body(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.outcome as u8);
        p.push(self.drain_state as u8);
        match self.winning_attempt_number { None => p.push(0), Some(number) => { p.push(1); p.extend(number.to_be_bytes()); } }
        p.extend(self.coverage.bits.to_be_bytes());
        write_manifest_optional(p, self.output_manifest.as_ref())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.append_body(p)?;
        p.extend(self.report_sha256);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            outcome: TaskWindowOutcome::read(r)?,
            drain_state: TaskWindowDrainState::read(r)?,
            winning_attempt_number: match r.u8()? {
                0 => None,
                1 => Some(r.u32()?),
                _ => return Err(CodecError::NonCanonical),
            },
            coverage: TaskWindowCoverage { bits: r.u64()? },
            output_manifest: read_manifest_optional(r)?,
            report_sha256: hash(r)?,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowAttempt {
    pub attempt_number: u32,
    pub attempt_id: [u8; 16],
    pub credit_cost: u64,
    pub state: TaskWindowAttemptState,
    pub credit_released: bool,
    pub supersedes: Option<(u32, [u8; 16])>,
    pub dispatch: Option<TaskWindowDispatch>,
    pub terminal: Option<TaskWindowAttemptTerminal>,
}
impl TaskWindowAttempt {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.attempt_number == 0 || self.credit_cost == 0 || self.credit_cost > MAX_TASK_WINDOW_CREDITS { return Err(CodecError::Bounds); }
        nonzero16(self.attempt_id)?;
        p.extend(self.attempt_number.to_be_bytes());
        p.extend(self.attempt_id);
        p.extend(self.credit_cost.to_be_bytes());
        p.push(self.state as u8);
        p.push(u8::from(self.credit_released));
        match self.supersedes {
            None => p.push(0),
            Some((number, id)) => { p.push(1); p.extend(number.to_be_bytes()); nonzero16(id)?; p.extend(id); }
        }
        match &self.dispatch { None => p.push(0), Some(value) => { p.push(1); value.append(p)?; } }
        match &self.terminal { None => p.push(0), Some(value) => { p.push(1); value.append(p)?; } }
        self.validate_shape()?;
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            attempt_number: r.u32()?,
            attempt_id: event_id(r)?,
            credit_cost: r.u64()?,
            state: TaskWindowAttemptState::read(r)?,
            credit_released: flag(r)?,
            supersedes: match r.u8()? {
                0 => None,
                1 => Some((r.u32()?, event_id(r)?)),
                _ => return Err(CodecError::NonCanonical),
            },
            dispatch: match r.u8()? { 0 => None, 1 => Some(TaskWindowDispatch::read(r)?), _ => return Err(CodecError::NonCanonical) },
            terminal: match r.u8()? { 0 => None, 1 => Some(TaskWindowAttemptTerminal::read(r)?), _ => return Err(CodecError::NonCanonical) },
        };
        value.append(&mut Vec::new())?;
        Ok(value)
    }
    fn validate_shape(&self) -> Result<(), CodecError> {
        if self.attempt_number == 0 || self.credit_cost == 0 || self.credit_cost > MAX_TASK_WINDOW_CREDITS { return Err(CodecError::Bounds); }
        nonzero16(self.attempt_id)?;
        if let Some((number, id)) = self.supersedes {
            if number == 0 || number >= self.attempt_number { return Err(bad()); }
            nonzero16(id)?;
        }
        match self.state {
            TaskWindowAttemptState::Reserved => {
                if self.dispatch.is_some() || self.terminal.is_some() || self.credit_released { return Err(bad()); }
            }
            TaskWindowAttemptState::Dispatched => {
                if self.dispatch.is_none() || self.terminal.is_some() || self.credit_released { return Err(bad()); }
            }
            TaskWindowAttemptState::Completed => {
                let terminal = self.terminal.as_ref().ok_or_else(bad)?;
                let dispatch = self.dispatch.as_ref().ok_or_else(bad)?;
                if terminal.outcome == TaskWindowOutcome::Unknown { return Err(bad()); }
                if terminal.outcome == TaskWindowOutcome::Finished {
                    if terminal.winning_attempt_number != Some(self.attempt_number) || terminal.coverage.bits == 0 {
                        return Err(bad());
                    }
                } else if terminal.winning_attempt_number.is_some() || terminal.coverage.bits != 0 {
                    return Err(bad());
                }
                if (terminal.drain_state == TaskWindowDrainState::Drained) != self.credit_released { return Err(bad()); }
                nz(&dispatch.request_checksum)?;
            }
            TaskWindowAttemptState::Cancelled => {
                let terminal = self.terminal.as_ref().ok_or_else(bad)?;
                if terminal.outcome != TaskWindowOutcome::Cancelled
                    || terminal.drain_state != TaskWindowDrainState::Drained
                    || terminal.winning_attempt_number.is_some()
                    || terminal.coverage.bits != 0
                    || terminal.output_manifest.is_some()
                    || !self.credit_released
                { return Err(bad()); }
            }
            TaskWindowAttemptState::Superseded => {
                match (&self.dispatch, self.credit_released, &self.terminal) {
                    (None, true, None) => {}
                    (Some(_), false, None) => {}
                    (Some(_), true, Some(terminal)) => {
                        terminal.validate()?;
                        if terminal.outcome != TaskWindowOutcome::Cancelled
                            || terminal.drain_state != TaskWindowDrainState::Drained
                        { return Err(bad()); }
                    }
                    _ => return Err(bad()),
                }
            }
            TaskWindowAttemptState::Unknown => {
                let terminal = self.terminal.as_ref().ok_or_else(bad)?;
                if self.dispatch.is_none()
                    || terminal.outcome != TaskWindowOutcome::Unknown
                    || terminal.winning_attempt_number.is_some()
                    || terminal.coverage.bits != 0
                    || terminal.output_manifest.is_some()
                    || self.credit_released
                { return Err(bad()); }
            }
        }
        Ok(())
    }
    pub fn is_custody(&self) -> bool {
        self.credit_released
            && matches!(
                self.state,
                TaskWindowAttemptState::Completed
                    | TaskWindowAttemptState::Cancelled
                    | TaskWindowAttemptState::Superseded
            )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowSlot {
    pub identity: TaskWindowIdentity,
    pub slot_index: u32,
    pub task_id: String,
    pub sink: TaskWindowSinkContract,
    pub roster_entry_sha256: [u8; 32],
    pub attempts: Vec<TaskWindowAttempt>,
}
impl TaskWindowSlot {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.identity.validate()?;
        if self.slot_index >= MAX_TASK_WINDOW_SLOTS { return Err(CodecError::Bounds); }
        bound_text(&self.task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
        nz(&self.roster_entry_sha256)?;
        if self.attempts.is_empty() || self.attempts.len() > MAX_TASK_WINDOW_ATTEMPTS { return Err(CodecError::Bounds); }
        let mut ids = std::collections::BTreeSet::new();
        let mut prior_terminal = false;
        for (position, attempt) in self.attempts.iter().enumerate() {
            attempt.validate_shape()?;
            if attempt.attempt_number != (position as u32) + 1 { return Err(CodecError::NonCanonical); }
            if !ids.insert(attempt.attempt_id) { return Err(bad()); }
            if position == 0 {
                if attempt.supersedes.is_some() { return Err(bad()); }
            } else {
                let prior = &self.attempts[position - 1];
                if attempt.supersedes != Some((prior.attempt_number, prior.attempt_id)) { return Err(bad()); }
                if prior.state != TaskWindowAttemptState::Superseded {
                    if position != self.attempts.len() { return Err(bad()); }
                    return Err(bad());
                }
            }
            if prior_terminal { return Err(bad()); }
            match attempt.state {
                TaskWindowAttemptState::Completed
                | TaskWindowAttemptState::Cancelled
                | TaskWindowAttemptState::Unknown => {
                    if position + 1 != self.attempts.len() { return Err(bad()); }
                    prior_terminal = true;
                }
                _ => {}
            }
            if attempt.state == TaskWindowAttemptState::Completed {
                let terminal = attempt.terminal.as_ref().ok_or_else(bad)?;
                terminal.coverage.validate(MAX_TASK_WINDOW_SLOTS)?;
                if terminal.outcome == TaskWindowOutcome::Finished && !terminal.coverage.contains(self.slot_index) {
                    return Err(bad());
                }
                if let Some(dispatch) = &attempt.dispatch {
                    if dispatch.task_id != self.task_id { return Err(bad()); }
                }
            }
            if let Some(dispatch) = &attempt.dispatch {
                if dispatch.task_id != self.task_id { return Err(bad()); }
            }
        }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.identity.append(p)?;
        p.extend(self.slot_index.to_be_bytes());
        framed(p, self.task_id.as_bytes())?;
        p.push(self.sink as u8);
        p.extend(self.roster_entry_sha256);
        p.push(u8::try_from(self.attempts.len()).map_err(|_| CodecError::Bounds)?);
        for attempt in &self.attempts { attempt.append(p)?; }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let identity = TaskWindowIdentity::read(r)?;
        let slot_index = r.u32()?;
        let task_id = read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?;
        let sink = TaskWindowSinkContract::read(r)?;
        let roster_entry_sha256 = hash(r)?;
        let count = usize::from(r.u8()?);
        if count == 0 || count > MAX_TASK_WINDOW_ATTEMPTS { return Err(CodecError::Bounds); }
        let mut attempts = Vec::with_capacity(count);
        for _ in 0..count { attempts.push(TaskWindowAttempt::read(r)?); }
        let value = Self { identity, slot_index, task_id, sink, roster_entry_sha256, attempts };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowRoot {
    pub identity: TaskWindowIdentity,
    pub owner_fence: TaskWindowOwnerFence,
    pub quota: TaskWindowQuotaEnvelope,
    pub roster: TaskWindowRosterRoot,
    pub expiry: InstantValue,
    pub state: TaskWindowState,
    pub coverage: TaskWindowCoverage,
    pub confirmed_frontier: u32,
    pub slots_reserved: u32,
    pub credits_used: u64,
    pub released: bool,
    pub opened_revision: u64,
}
impl TaskWindowRoot {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.identity.validate()?;
        self.owner_fence.validate()?;
        self.quota.validate()?;
        self.roster.validate()?;
        micros(self.expiry)?;
        if self.owner_fence.execution_id != self.identity.execution_id { return Err(bad()); }
        if self.roster.expected_slots > self.quota.slot_count { return Err(CodecError::Bounds); }
        self.coverage.validate(self.roster.expected_slots)?;
        let frontier = self.coverage.frontier(self.roster.expected_slots);
        if self.confirmed_frontier != frontier { return Err(bad()); }
        match self.state {
            TaskWindowState::Open => {
                if frontier >= self.roster.expected_slots || self.released { return Err(bad()); }
            }
            TaskWindowState::Complete => {
                if frontier != self.roster.expected_slots { return Err(bad()); }
            }
            TaskWindowState::Cancelled => {}
        }
        if self.opened_revision == 0
            || self.slots_reserved > self.roster.expected_slots
            || self.credits_used > self.quota.reserved_credits
            || self.released && self.state == TaskWindowState::Open
            || self.released && self.credits_used != 0
        { return Err(bad()); }
        Ok(())
    }
    pub fn validate_with_slots(&self, slots: &[TaskWindowSlot]) -> Result<(), CodecError> {
        self.validate()?;
        if slots.len() as u32 != self.slots_reserved { return Err(bad()); }
        let mut indices = std::collections::BTreeSet::new();
        let mut union = TaskWindowCoverage::EMPTY;
        let mut credits = 0u64;
        let mut all_custody = true;
        for slot in slots {
            slot.validate()?;
            if slot.identity != self.identity || !indices.insert(slot.slot_index) { return Err(bad()); }
            if slot.slot_index >= self.roster.expected_slots { return Err(bad()); }
            for attempt in &slot.attempts {
                if !attempt.credit_released {
                    credits = credits.checked_add(attempt.credit_cost).ok_or(CodecError::Bounds)?;
                }
                if !attempt.is_custody() { all_custody = false; }
                if attempt.state == TaskWindowAttemptState::Completed {
                    let terminal = attempt.terminal.as_ref().ok_or_else(bad)?;
                    union = union.union_checked(terminal.coverage)?;
                }
                if attempt.terminal.as_ref().is_some_and(|t| t.outcome == TaskWindowOutcome::Unknown) {
                    all_custody = false;
                }
            }
        }
        if credits != self.credits_used || union != self.coverage { return Err(bad()); }
        let expected_release = match self.state {
            TaskWindowState::Open => false,
            TaskWindowState::Complete | TaskWindowState::Cancelled => all_custody,
        };
        if self.released != expected_release { return Err(bad()); }
        if self.state == TaskWindowState::Cancelled && !all_custody { return Err(bad()); }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        self.identity.append(p)?;
        self.owner_fence.append(p)?;
        self.quota.append(p)?;
        self.roster.append(p)?;
        self.expiry.append(p);
        p.push(self.state as u8);
        p.extend(self.coverage.bits.to_be_bytes());
        p.extend(self.confirmed_frontier.to_be_bytes());
        p.extend(self.slots_reserved.to_be_bytes());
        p.extend(self.credits_used.to_be_bytes());
        p.push(u8::from(self.released));
        p.extend(self.opened_revision.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            identity: TaskWindowIdentity::read(r)?,
            owner_fence: TaskWindowOwnerFence::read(r)?,
            quota: TaskWindowQuotaEnvelope::read(r)?,
            roster: TaskWindowRosterRoot::read(r)?,
            expiry: InstantValue::read(r)?,
            state: TaskWindowState::read(r)?,
            coverage: TaskWindowCoverage { bits: r.u64()? },
            confirmed_frontier: r.u32()?,
            slots_reserved: r.u32()?,
            credits_used: r.u64()?,
            released: flag(r)?,
            opened_revision: r.u64()?,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 || self.opened_revision > revision { return Err(CodecError::Bounds); }
        let mut payload = Vec::new();
        self.append(&mut payload)?;
        storage_model::encode(Kind::TaskWindowRoot, revision, TASK_WINDOW_FEATURES, &payload, MAX_TASK_WINDOW_ROOT_PAYLOAD)
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, payload) = storage_model::decode(Kind::TaskWindowRoot, raw, TASK_WINDOW_FEATURES, MAX_TASK_WINDOW_ROOT_PAYLOAD)?;
        if features != TASK_WINDOW_FEATURES { return Err(CodecError::Feature); }
        let mut cursor = Cursor::new(payload);
        let value = Self::read(&mut cursor)?;
        cursor.finish()?;
        if revision == 0 || value.opened_revision > revision || value.encode(revision)? != raw { return Err(CodecError::NonCanonical); }
        Ok((revision, value))
    }
    pub fn max_encoded_bytes() -> Result<usize, CodecError> {
        storage_model::max_encoded_envelope_bytes(MAX_TASK_WINDOW_ROOT_PAYLOAD)
    }
}
impl TaskWindowSlot {
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 { return Err(CodecError::Bounds); }
        let mut payload = Vec::new();
        self.append(&mut payload)?;
        storage_model::encode(Kind::TaskWindowSlot, revision, TASK_WINDOW_FEATURES, &payload, MAX_TASK_WINDOW_SLOT_PAYLOAD)
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, payload) = storage_model::decode(Kind::TaskWindowSlot, raw, TASK_WINDOW_FEATURES, MAX_TASK_WINDOW_SLOT_PAYLOAD)?;
        if features != TASK_WINDOW_FEATURES { return Err(CodecError::Feature); }
        let mut cursor = Cursor::new(payload);
        let value = Self::read(&mut cursor)?;
        cursor.finish()?;
        if revision == 0 || value.encode(revision)? != raw { return Err(CodecError::NonCanonical); }
        Ok((revision, value))
    }
    pub fn max_encoded_bytes() -> Result<usize, CodecError> {
        storage_model::max_encoded_envelope_bytes(MAX_TASK_WINDOW_SLOT_PAYLOAD)
    }
}

/// Canonical task report commitment accepted by completion. It binds the
/// exact attempt/request and every terminal field without embedding the full
/// plan/output report in Raft.
pub fn completion_report_digest(
    identity: &TaskWindowIdentity,
    slot_index: u32,
    attempt_number: u32,
    attempt_id: [u8; 16],
    request_checksum: [u8; 32],
    task_id: &str,
    terminal: &TaskWindowAttemptTerminal,
) -> Result<[u8; 32], CodecError> {
    identity.validate()?;
    if slot_index >= MAX_TASK_WINDOW_SLOTS || attempt_number == 0 { return Err(CodecError::Bounds); }
    nonzero16(attempt_id)?;
    nz(&request_checksum)?;
    bound_text(task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
    terminal.validate()?;
    let mut p = REPORT_DOMAIN.to_vec();
    identity.append(&mut p)?;
    p.extend(slot_index.to_be_bytes());
    p.extend(attempt_number.to_be_bytes());
    p.extend(attempt_id);
    p.extend(request_checksum);
    framed(&mut p, task_id.as_bytes())?;
    terminal.append_body(&mut p)?;
    Ok(sha(&p))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskWindowRelativeValue {
    Root(TaskWindowRoot),
    Slot { identity: TaskWindowIdentity, slot_index: u32, slot: TaskWindowSlot },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowRelativeRecord {
    pub scope_id: Vec<u8>,
    pub revision: u64,
    pub value: TaskWindowRelativeValue,
}
pub fn validate_relative_record(auxiliary: bool, relative: &[u8], value: &[u8]) -> Result<TaskWindowRelativeRecord, CodecError> {
    if auxiliary { return Err(CodecError::Kind); }
    let mut cursor = Cursor::new(relative);
    let tag = cursor.u8()?;
    if cursor.u8()? != 1 { return Err(CodecError::NonCanonical); }
    let scope = read_frame(&mut cursor, crate::command_model::MAX_ID_BYTES)?;
    if scope != EXECUTION_OWNER_SCOPE { return Err(bad()); }
    let identity = TaskWindowIdentity::read(&mut cursor)?;
    let (revision, canonical, value) = match tag {
        ROOT_TAG => {
            let (revision, root) = TaskWindowRoot::decode(value)?;
            if root.identity != identity { return Err(bad()); }
            (revision, task_window_root_key(1, &identity)?, TaskWindowRelativeValue::Root(root))
        }
        SLOT_TAG => {
            let slot_index = cursor.u32()?;
            let (revision, slot) = TaskWindowSlot::decode(value)?;
            if slot.identity != identity || slot.slot_index != slot_index { return Err(bad()); }
            (revision, task_window_slot_key(1, &identity, slot_index)?, TaskWindowRelativeValue::Slot { identity, slot_index, slot })
        }
        _ => return Err(CodecError::Kind),
    };
    cursor.finish()?;
    if canonical.get(9..) != Some(relative) { return Err(CodecError::NonCanonical); }
    Ok(TaskWindowRelativeRecord { scope_id: scope, revision, value })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskWindowAction {
    Open {
        owner_fence: TaskWindowOwnerFence,
        scope_fence: TaskWindowScopeFence,
        reserved_credits: u64,
        slot_count: u32,
        plan_roster_sha256: [u8; 32],
        participant_set_sha256: [u8; 32],
        roster_manifest: ImmutableObjectRef,
        expected_slots: u32,
        expires_at: InstantValue,
    },
    Reserve {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        task_id: String,
        sink: TaskWindowSinkContract,
        roster_entry_sha256: [u8; 32],
        credit_cost: u64,
        attempt_id: [u8; 16],
    },
    Dispatch {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        worker_incarnation_sha256: [u8; 32],
        task_id: String,
        plan_roster_sha256: [u8; 32],
        request_checksum: [u8; 32],
    },
    Complete {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        request_checksum: [u8; 32],
        outcome: TaskWindowOutcome,
        coverage: Vec<TaskWindowInterval>,
        drain_state: TaskWindowDrainState,
        winning_attempt_number: Option<u32>,
        output_manifest: Option<ImmutableObjectRef>,
        report_sha256: [u8; 32],
    },
    Cancel {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        request_checksum: [u8; 32],
        cancel_window: bool,
        proven_drain: bool,
        drain_proof_sha256: Option<[u8; 32]>,
    },
    Replace {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        superseded_attempt_number: u32,
        superseded_attempt_id: [u8; 16],
        new_attempt_number: u32,
        new_attempt_id: [u8; 16],
        credit_cost: u64,
    },
}
impl TaskWindowAction {
    pub fn tag(&self) -> u8 {
        match self {
            Self::Open { .. } => 1, Self::Reserve { .. } => 2, Self::Dispatch { .. } => 3,
            Self::Complete { .. } => 4, Self::Cancel { .. } => 5, Self::Replace { .. } => 6,
        }
    }
    pub fn owner_fence(&self) -> &TaskWindowOwnerFence {
        match self {
            Self::Open { owner_fence, .. }
            | Self::Reserve { owner_fence, .. }
            | Self::Dispatch { owner_fence, .. }
            | Self::Complete { owner_fence, .. }
            | Self::Cancel { owner_fence, .. }
            | Self::Replace { owner_fence, .. } => owner_fence,
        }
    }
    pub fn validate(&self, identity: &TaskWindowIdentity) -> Result<(), CodecError> {
        identity.validate()?;
        let owner = self.owner_fence();
        owner.validate()?;
        if owner.execution_id != identity.execution_id { return Err(bad()); }
        match self {
            Self::Open {
                scope_fence, reserved_credits, slot_count, plan_roster_sha256, participant_set_sha256,
                roster_manifest, expected_slots, expires_at, ..
            } => {
                scope_fence.validate()?;
                if *reserved_credits == 0 || *reserved_credits > MAX_TASK_WINDOW_CREDITS
                    || *slot_count == 0 || *slot_count > MAX_TASK_WINDOW_SLOTS
                    || *expected_slots == 0 || *expected_slots > *slot_count
                { return Err(CodecError::Bounds); }
                nz(plan_roster_sha256)?; nz(participant_set_sha256)?;
                manifest_ref_canonical_bytes(roster_manifest)?;
                micros(*expires_at)?;
            }
            Self::Reserve { slot_index, task_id, roster_entry_sha256, credit_cost, attempt_id, .. } => {
                if *slot_index >= MAX_TASK_WINDOW_SLOTS || *credit_cost == 0 || *credit_cost > MAX_TASK_WINDOW_CREDITS { return Err(CodecError::Bounds); }
                bound_text(task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
                nz(roster_entry_sha256)?; nonzero16(*attempt_id)?;
            }
            Self::Dispatch {
                slot_index, attempt_number, attempt_id, worker_incarnation_sha256, task_id,
                plan_roster_sha256, request_checksum, ..
            } => {
                if *slot_index >= MAX_TASK_WINDOW_SLOTS || *attempt_number == 0 { return Err(CodecError::Bounds); }
                nonzero16(*attempt_id)?; nz(worker_incarnation_sha256)?;
                bound_text(task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
                nz(plan_roster_sha256)?; nz(request_checksum)?;
            }
            Self::Complete {
                slot_index, attempt_number, attempt_id, request_checksum, outcome,
                coverage, winning_attempt_number, output_manifest, report_sha256, ..
            } => {
                if *slot_index >= MAX_TASK_WINDOW_SLOTS || *attempt_number == 0 { return Err(CodecError::Bounds); }
                nonzero16(*attempt_id)?; nz(request_checksum)?; nz(report_sha256)?;
                let bits = TaskWindowCoverage::from_intervals(coverage)?;
                match outcome {
                    TaskWindowOutcome::Finished => {
                        if !bits.contains(*slot_index) || bits.bits == 0 || winning_attempt_number.is_none() || output_manifest.is_none() { return Err(bad()); }
                        manifest_ref_canonical_bytes(output_manifest.as_ref().ok_or_else(bad)?)?;
                    }
                    TaskWindowOutcome::Failed => {
                        if bits.bits != 0 || winning_attempt_number.is_some() { return Err(bad()); }
                        if let Some(manifest) = output_manifest { manifest_ref_canonical_bytes(manifest)?; }
                    }
                    TaskWindowOutcome::Cancelled | TaskWindowOutcome::Unknown => {
                        if bits.bits != 0 || winning_attempt_number.is_some() || output_manifest.is_some() { return Err(bad()); }
                    }
                }
            }
            Self::Cancel { slot_index, attempt_number, attempt_id, proven_drain, drain_proof_sha256, .. } => {
                if *slot_index >= MAX_TASK_WINDOW_SLOTS || *attempt_number == 0 { return Err(CodecError::Bounds); }
                nonzero16(*attempt_id)?;
                if *proven_drain != drain_proof_sha256.is_some() { return Err(bad()); }
                if let Some(proof) = drain_proof_sha256 { nz(proof)?; }
            }
            Self::Replace {
                slot_index, superseded_attempt_number, superseded_attempt_id,
                new_attempt_number, new_attempt_id, credit_cost, ..
            } => {
                if *slot_index >= MAX_TASK_WINDOW_SLOTS || *superseded_attempt_number == 0
                    || *new_attempt_number != superseded_attempt_number.checked_add(1).ok_or(CodecError::Bounds)?
                    || *credit_cost == 0 || *credit_cost > MAX_TASK_WINDOW_CREDITS
                { return Err(CodecError::Bounds); }
                nonzero16(*superseded_attempt_id)?; nonzero16(*new_attempt_id)?;
                if superseded_attempt_id == new_attempt_id { return Err(bad()); }
            }
        }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(self.tag());
        match self {
            Self::Open {
                owner_fence, scope_fence, reserved_credits, slot_count, plan_roster_sha256,
                participant_set_sha256, roster_manifest, expected_slots, expires_at,
            } => {
                owner_fence.append(p)?; scope_fence.append(p)?;
                p.extend(reserved_credits.to_be_bytes()); p.extend(slot_count.to_be_bytes());
                p.extend(plan_roster_sha256); p.extend(participant_set_sha256);
                write_manifest(p, roster_manifest)?;
                p.extend(expected_slots.to_be_bytes()); expires_at.append(p);
            }
            Self::Reserve { owner_fence, slot_index, task_id, sink, roster_entry_sha256, credit_cost, attempt_id } => {
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes());
                framed(p, task_id.as_bytes())?;
                p.push(*sink as u8);
                p.extend(roster_entry_sha256);
                p.extend(credit_cost.to_be_bytes());
                p.extend(attempt_id);
            }
            Self::Dispatch {
                owner_fence, slot_index, attempt_number, attempt_id, worker_incarnation_sha256,
                task_id, plan_roster_sha256, request_checksum,
            } => {
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes()); p.extend(attempt_number.to_be_bytes());
                p.extend(attempt_id); p.extend(worker_incarnation_sha256);
                framed(p, task_id.as_bytes())?;
                p.extend(plan_roster_sha256); p.extend(request_checksum);
            }
            Self::Complete {
                owner_fence, slot_index, attempt_number, attempt_id, request_checksum, outcome,
                coverage, drain_state, winning_attempt_number, output_manifest, report_sha256,
            } => {
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes()); p.extend(attempt_number.to_be_bytes());
                p.extend(attempt_id); p.extend(request_checksum);
                p.push(*outcome as u8);
                p.push(u8::try_from(coverage.len()).map_err(|_| CodecError::Bounds)?);
                for interval in coverage {
                    p.extend(interval.start.to_be_bytes());
                    p.extend(interval.end.to_be_bytes());
                }
                p.push(*drain_state as u8);
                match winning_attempt_number { None => p.push(0), Some(number) => { p.push(1); p.extend(number.to_be_bytes()); } }
                write_manifest_optional(p, output_manifest.as_ref())?;
                p.extend(report_sha256);
            }
            Self::Cancel {
                owner_fence, slot_index, attempt_number, attempt_id, request_checksum,
                cancel_window, proven_drain, drain_proof_sha256,
            } => {
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes()); p.extend(attempt_number.to_be_bytes());
                p.extend(attempt_id); p.extend(request_checksum);
                p.push(u8::from(*cancel_window)); p.push(u8::from(*proven_drain));
                match drain_proof_sha256 { None => p.push(0), Some(value) => { p.push(1); p.extend(value); } }
            }
            Self::Replace {
                owner_fence, slot_index, superseded_attempt_number, superseded_attempt_id,
                new_attempt_number, new_attempt_id, credit_cost,
            } => {
                owner_fence.append(p)?;
                p.extend(slot_index.to_be_bytes());
                p.extend(superseded_attempt_number.to_be_bytes()); p.extend(superseded_attempt_id);
                p.extend(new_attempt_number.to_be_bytes()); p.extend(new_attempt_id);
                p.extend(credit_cost.to_be_bytes());
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>, identity: &TaskWindowIdentity) -> Result<Self, CodecError> {
        let tag = r.u8()?;
        let owner_fence = TaskWindowOwnerFence::read(r)?;
        let value = match tag {
            1 => Self::Open {
                owner_fence,
                scope_fence: TaskWindowScopeFence::read(r)?,
                reserved_credits: r.u64()?,
                slot_count: r.u32()?,
                plan_roster_sha256: hash(r)?,
                participant_set_sha256: hash(r)?,
                roster_manifest: read_manifest(r)?,
                expected_slots: r.u32()?,
                expires_at: InstantValue::read(r)?,
            },
            2 => Self::Reserve {
                owner_fence,
                slot_index: r.u32()?,
                task_id: read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?,
                sink: TaskWindowSinkContract::read(r)?,
                roster_entry_sha256: hash(r)?,
                credit_cost: r.u64()?,
                attempt_id: event_id(r)?,
            },
            3 => Self::Dispatch {
                owner_fence,
                slot_index: r.u32()?,
                attempt_number: r.u32()?,
                attempt_id: event_id(r)?,
                worker_incarnation_sha256: hash(r)?,
                task_id: read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?,
                plan_roster_sha256: hash(r)?,
                request_checksum: hash(r)?,
            },
            4 => {
                let slot_index = r.u32()?;
                let attempt_number = r.u32()?;
                let attempt_id = event_id(r)?;
                let request_checksum = hash(r)?;
                let outcome = TaskWindowOutcome::read(r)?;
                let count = usize::from(r.u8()?);
                if count > MAX_TASK_WINDOW_INTERVALS { return Err(CodecError::Bounds); }
                let mut coverage = Vec::with_capacity(count);
                for _ in 0..count {
                    coverage.push(TaskWindowInterval { start: r.u32()?, end: r.u32()? });
                }
                let drain_state = TaskWindowDrainState::read(r)?;
                let winning_attempt_number = match r.u8()? {
                    0 => None,
                    1 => Some(r.u32()?),
                    _ => return Err(CodecError::NonCanonical),
                };
                let output_manifest = read_manifest_optional(r)?;
                let report_sha256 = hash(r)?;
                Self::Complete {
                    owner_fence, slot_index, attempt_number, attempt_id, request_checksum, outcome,
                    coverage, drain_state, winning_attempt_number, output_manifest, report_sha256,
                }
            }
            5 => {
                let slot_index = r.u32()?;
                let attempt_number = r.u32()?;
                let attempt_id = event_id(r)?;
                let request_checksum = hash(r)?;
                let cancel_window = flag(r)?;
                let proven_drain = flag(r)?;
                let drain_proof_sha256 = match r.u8()? {
                    0 => None,
                    1 => Some(hash(r)?),
                    _ => return Err(CodecError::NonCanonical),
                };
                Self::Cancel {
                    owner_fence, slot_index, attempt_number, attempt_id, request_checksum,
                    cancel_window, proven_drain, drain_proof_sha256,
                }
            }
            6 => Self::Replace {
                owner_fence,
                slot_index: r.u32()?,
                superseded_attempt_number: r.u32()?,
                superseded_attempt_id: event_id(r)?,
                new_attempt_number: r.u32()?,
                new_attempt_id: event_id(r)?,
                credit_cost: r.u64()?,
            },
            _ => return Err(CodecError::Kind),
        };
        value.validate(identity)?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowIntent {
    pub operation_id: Vec<u8>,
    pub identity: TaskWindowIdentity,
    pub owner: CoordinatorFence,
    pub absolute_deadline: InstantValue,
    pub action: TaskWindowAction,
}
impl TaskWindowIntent {
    pub const MAX_CANONICAL_BODY_BYTES: usize = MAX_TASK_WINDOW_INTENT_BYTES;
    pub fn validate(&self) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        self.identity.validate()?;
        append_fence(&self.owner, &mut Vec::new())?;
        micros(self.absolute_deadline)?;
        self.action.validate(&self.identity)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, &self.operation_id)?;
        self.identity.append(p)?;
        append_fence(&self.owner, p)?;
        self.absolute_deadline.append(p);
        self.action.append(p)
    }
    fn read_body(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.is_empty() || raw.len() > Self::MAX_CANONICAL_BODY_BYTES { return Err(CodecError::Bounds); }
        let mut cursor = Cursor::new(raw);
        let operation_id = read_frame(&mut cursor, crate::command_model::MAX_ID_BYTES)?;
        let identity = TaskWindowIdentity::read(&mut cursor)?;
        let owner = read_fence(&mut cursor)?;
        let absolute_deadline = InstantValue::read(&mut cursor)?;
        let action = TaskWindowAction::read(&mut cursor, &identity)?;
        cursor.finish()?;
        let value = Self { operation_id, identity, owner, absolute_deadline, action };
        value.validate()?;
        if value.encode_body()? != raw { return Err(CodecError::NonCanonical); }
        Ok(value)
    }
    pub fn encode_body(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        self.append(&mut out)?;
        if out.len() > Self::MAX_CANONICAL_BODY_BYTES { return Err(CodecError::Bounds); }
        Ok(out)
    }
    pub fn decode_body(raw: &[u8]) -> Result<Self, CodecError> {
        Self::read_body(raw)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        let mut p = INTENT_DOMAIN.to_vec();
        p.extend(self.encode_body()?);
        Ok(sha(&p))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowCommand {
    pub route: MetaScopeRoute,
    pub canonical_intent: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub certificate_sha256: [u8; 32],
    pub enrollment_revision: u64,
    pub observed_at: InstantValue,
    pub activation_version: u64,
    pub archive_evidence: Option<ArchiveAdmissionEvidence>,
}
impl TaskWindowCommand {
    pub const REQUIRED_FEATURES: u64 =
        FEATURE_ROOT_DIRECTORY | crate::receipt_archive_model::retention::FEATURE_ARCHIVE
            | FEATURE_RENEW_OWNED | crate::coordinator_model::FEATURE_COORDINATOR | FEATURE_TASK_WINDOW;
    pub fn from_intent(
        intent: &TaskWindowIntent,
        route: MetaScopeRoute,
        certificate_sha256: [u8; 32],
        enrollment_revision: u64,
        observed_at: InstantValue,
        activation_version: u64,
        archive_evidence: Option<ArchiveAdmissionEvidence>,
    ) -> Result<Self, CodecError> {
        let canonical_intent = intent.encode_body()?;
        let value = Self {
            route,
            canonical_intent,
            intent_sha256: intent.digest()?,
            certificate_sha256,
            enrollment_revision,
            observed_at,
            activation_version,
            archive_evidence,
        };
        value.intent()?;
        Ok(value)
    }
    pub fn intent(&self) -> Result<TaskWindowIntent, CodecError> {
        let intent = TaskWindowIntent::decode_body(&self.canonical_intent)?;
        self.route.validate()?;
        if self.route.scope_id != EXECUTION_OWNER_SCOPE
            || self.certificate_sha256 == [0; 32]
            || self.enrollment_revision == 0
            || self.activation_version == 0
            || micros(self.observed_at).is_err()
            || self.observed_at >= intent.absolute_deadline
            || intent.digest()? != self.intent_sha256
        { return Err(bad()); }
        Ok(intent)
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        let intent = self.intent()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        framed(&mut p, &intent.encode_body()?)?;
        p.extend(self.intent_sha256);
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        self.observed_at.append(&mut p);
        ArchiveAdmissionEvidence::append_optional(self.archive_evidence.as_ref(), &mut p, max)?;
        if p.len() > max { return Err(CodecError::Bounds); }
        Ok(p)
    }
    pub fn decode_payload(raw: &[u8], activation_version: u64, max: usize) -> Result<Self, CodecError> {
        if raw.len() > max { return Err(CodecError::Bounds); }
        let mut cursor = Cursor::new(raw);
        let route = MetaScopeRoute::read(&mut cursor)?;
        let canonical_intent = read_frame(&mut cursor, TaskWindowIntent::MAX_CANONICAL_BODY_BYTES)?;
        let intent_sha256 = hash(&mut cursor)?;
        let certificate_sha256 = hash(&mut cursor)?;
        let enrollment_revision = cursor.u64()?;
        let observed_at = InstantValue::read(&mut cursor)?;
        let archive_evidence = ArchiveAdmissionEvidence::read_optional(&mut cursor, max)?;
        cursor.finish()?;
        let value = Self {
            route, canonical_intent, intent_sha256, certificate_sha256, enrollment_revision,
            observed_at, activation_version, archive_evidence,
        };
        value.intent()?;
        Ok(value)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowRejection {
    PermissionDenied = 1,
    StaleRoute = 2,
    StaleOwnerFence = 3,
    StaleScopeFence = 4,
    ClockRegression = 5,
    Conflict = 6,
    Capacity = 7,
    DrainUnproven = 8,
    UnknownOutcome = 9,
    WindowClosed = 10,
    Expired = 11,
    ArchiveUnavailable = 12,
    StaleAttempt = 13,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TaskWindowReceiptOutcome {
    Opened {
        owner_fence: TaskWindowOwnerFence,
        scope_fence: TaskWindowScopeFence,
        reserved_credits: u64,
        slot_count: u32,
        plan_roster_sha256: [u8; 32],
        participant_set_sha256: [u8; 32],
        roster_manifest: Vec<u8>,
        expected_slots: u32,
        expires_at: InstantValue,
    },
    Reserved {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        task_id: String,
        sink: TaskWindowSinkContract,
        attempt_number: u32,
        attempt_id: [u8; 16],
        roster_entry_sha256: [u8; 32],
        credit_cost: u64,
    },
    Dispatched {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        worker_incarnation_sha256: [u8; 32],
        task_id: String,
        plan_roster_sha256: [u8; 32],
        request_checksum: [u8; 32],
    },
    Completed {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        request_checksum: [u8; 32],
        outcome: TaskWindowOutcome,
        drain_state: TaskWindowDrainState,
        winning_attempt_number: Option<u32>,
        coverage: TaskWindowCoverage,
        output_manifest: Vec<u8>,
        report_sha256: [u8; 32],
    },
    Cancelled {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        attempt_number: u32,
        attempt_id: [u8; 16],
        request_checksum: [u8; 32],
        cancel_window: bool,
        proven_drain: bool,
    },
    Replaced {
        owner_fence: TaskWindowOwnerFence,
        slot_index: u32,
        superseded_attempt_number: u32,
        superseded_attempt_id: [u8; 16],
        new_attempt_number: u32,
        new_attempt_id: [u8; 16],
        credit_cost: u64,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TaskWindowReceipt {
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub absolute_deadline: InstantValue,
    pub applied_revision: u64,
    pub owner: CoordinatorFence,
    pub identity: TaskWindowIdentity,
    pub state: TaskWindowState,
    pub coverage: TaskWindowCoverage,
    pub confirmed_frontier: u32,
    pub released: bool,
    pub credits_used: u64,
    pub slots_reserved: u32,
    pub outcome: TaskWindowReceiptOutcome,
}
impl TaskWindowReceipt {
    fn validate(&self) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        nz(&self.intent_sha256)?;
        micros(self.absolute_deadline)?;
        append_fence(&self.owner, &mut Vec::new())?;
        self.identity.validate()?;
        if self.applied_revision == 0 || self.confirmed_frontier > MAX_TASK_WINDOW_SLOTS
            || self.slots_reserved > MAX_TASK_WINDOW_SLOTS
        { return Err(CodecError::Bounds); }
        self.coverage.validate(MAX_TASK_WINDOW_SLOTS)?;
        match &self.outcome {
            TaskWindowReceiptOutcome::Opened {
                owner_fence, scope_fence, reserved_credits, slot_count, plan_roster_sha256,
                participant_set_sha256, roster_manifest, expected_slots, expires_at,
            } => {
                if owner_fence.execution_id != self.identity.execution_id { return Err(bad()); }
                owner_fence.validate()?; scope_fence.validate()?;
                if *reserved_credits == 0 || *slot_count == 0 || *slot_count > MAX_TASK_WINDOW_SLOTS
                    || *expected_slots == 0 || *expected_slots > *slot_count
                { return Err(CodecError::Bounds); }
                nz(plan_roster_sha256)?; nz(participant_set_sha256)?;
                read_manifest_ref_bytes(roster_manifest)?; micros(*expires_at)?;
            }
            TaskWindowReceiptOutcome::Reserved {
                owner_fence, slot_index, task_id, attempt_number, attempt_id,
                roster_entry_sha256, credit_cost, ..
            } => {
                if owner_fence.execution_id != self.identity.execution_id || *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *attempt_number == 0 || *credit_cost == 0
                { return Err(CodecError::Bounds); }
                owner_fence.validate()?;
                bound_text(task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
                nonzero16(*attempt_id)?; nz(roster_entry_sha256)?;
            }
            TaskWindowReceiptOutcome::Dispatched {
                owner_fence, slot_index, attempt_number, attempt_id, worker_incarnation_sha256,
                task_id, plan_roster_sha256, request_checksum,
            } => {
                if owner_fence.execution_id != self.identity.execution_id || *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *attempt_number == 0
                { return Err(CodecError::Bounds); }
                owner_fence.validate()?; nonzero16(*attempt_id)?;
                nz(worker_incarnation_sha256)?; bound_text(task_id, MAX_TASK_WINDOW_TASK_ID_CHARS)?;
                nz(plan_roster_sha256)?; nz(request_checksum)?;
            }
            TaskWindowReceiptOutcome::Completed {
                owner_fence, slot_index, attempt_number, attempt_id, request_checksum, outcome,
                winning_attempt_number, coverage, output_manifest, report_sha256, ..
            } => {
                if owner_fence.execution_id != self.identity.execution_id || *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *attempt_number == 0
                { return Err(CodecError::Bounds); }
                owner_fence.validate()?; nonzero16(*attempt_id)?; nz(request_checksum)?; nz(report_sha256)?;
                if !coverage.contains(*slot_index) && *outcome == TaskWindowOutcome::Finished { return Err(bad()); }
                if !output_manifest.is_empty() { read_manifest_ref_bytes(output_manifest)?; }
                if *outcome == TaskWindowOutcome::Finished
                    && (winning_attempt_number.is_none() || output_manifest.is_empty() || coverage.bits == 0)
                { return Err(bad()); }
                if *outcome != TaskWindowOutcome::Finished
                    && (winning_attempt_number.is_some() || coverage.bits != 0)
                { return Err(bad()); }
                if *outcome == TaskWindowOutcome::Cancelled || *outcome == TaskWindowOutcome::Unknown {
                    if !output_manifest.is_empty() { return Err(bad()); }
                }
            }
            TaskWindowReceiptOutcome::Cancelled {
                owner_fence, slot_index, attempt_number, attempt_id, ..
            } => {
                if owner_fence.execution_id != self.identity.execution_id || *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *attempt_number == 0
                { return Err(CodecError::Bounds); }
                owner_fence.validate()?; nonzero16(*attempt_id)?;
            }
            TaskWindowReceiptOutcome::Replaced {
                owner_fence, slot_index, superseded_attempt_number, superseded_attempt_id,
                new_attempt_number, new_attempt_id, credit_cost,
            } => {
                if owner_fence.execution_id != self.identity.execution_id || *slot_index >= MAX_TASK_WINDOW_SLOTS
                    || *superseded_attempt_number == 0
                    || *new_attempt_number != superseded_attempt_number.checked_add(1).ok_or(CodecError::Bounds)?
                    || *credit_cost == 0
                { return Err(CodecError::Bounds); }
                owner_fence.validate()?; nonzero16(*superseded_attempt_id)?; nonzero16(*new_attempt_id)?;
            }
        }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(p);
        append_fence(&self.owner, p)?;
        self.identity.append(p)?;
        p.push(self.state as u8);
        p.extend(self.coverage.bits.to_be_bytes());
        p.extend(self.confirmed_frontier.to_be_bytes());
        p.push(u8::from(self.released));
        p.extend(self.credits_used.to_be_bytes());
        p.extend(self.slots_reserved.to_be_bytes());
        match &self.outcome {
            TaskWindowReceiptOutcome::Opened {
                owner_fence, scope_fence, reserved_credits, slot_count, plan_roster_sha256,
                participant_set_sha256, roster_manifest, expected_slots, expires_at,
            } => {
                p.push(1);
                owner_fence.append(p)?; scope_fence.append(p)?;
                p.extend(reserved_credits.to_be_bytes()); p.extend(slot_count.to_be_bytes());
                p.extend(plan_roster_sha256); p.extend(participant_set_sha256);
                framed(p, roster_manifest)?;
                p.extend(expected_slots.to_be_bytes()); expires_at.append(p);
            }
            TaskWindowReceiptOutcome::Reserved {
                owner_fence, slot_index, task_id, sink, attempt_number, attempt_id,
                roster_entry_sha256, credit_cost,
            } => {
                p.push(2);
                owner_fence.append(p)?; p.extend(slot_index.to_be_bytes());
                framed(p, task_id.as_bytes())?; p.push(*sink as u8);
                p.extend(attempt_number.to_be_bytes()); p.extend(attempt_id);
                p.extend(roster_entry_sha256); p.extend(credit_cost.to_be_bytes());
            }
            TaskWindowReceiptOutcome::Dispatched {
                owner_fence, slot_index, attempt_number, attempt_id, worker_incarnation_sha256,
                task_id, plan_roster_sha256, request_checksum,
            } => {
                p.push(3);
                owner_fence.append(p)?; p.extend(slot_index.to_be_bytes());
                p.extend(attempt_number.to_be_bytes()); p.extend(attempt_id);
                p.extend(worker_incarnation_sha256); framed(p, task_id.as_bytes())?;
                p.extend(plan_roster_sha256); p.extend(request_checksum);
            }
            TaskWindowReceiptOutcome::Completed {
                owner_fence, slot_index, attempt_number, attempt_id, request_checksum, outcome,
                drain_state, winning_attempt_number, coverage, output_manifest, report_sha256,
            } => {
                p.push(4);
                owner_fence.append(p)?; p.extend(slot_index.to_be_bytes());
                p.extend(attempt_number.to_be_bytes()); p.extend(attempt_id);
                p.extend(request_checksum); p.push(*outcome as u8); p.push(*drain_state as u8);
                match winning_attempt_number { None => p.push(0), Some(number) => { p.push(1); p.extend(number.to_be_bytes()); } }
                p.extend(coverage.bits.to_be_bytes());
                framed(p, output_manifest)?;
                p.extend(report_sha256);
            }
            TaskWindowReceiptOutcome::Cancelled {
                owner_fence, slot_index, attempt_number, attempt_id, request_checksum,
                cancel_window, proven_drain,
            } => {
                p.push(5);
                owner_fence.append(p)?; p.extend(slot_index.to_be_bytes());
                p.extend(attempt_number.to_be_bytes()); p.extend(attempt_id);
                p.extend(request_checksum);
                p.push(u8::from(*cancel_window)); p.push(u8::from(*proven_drain));
            }
            TaskWindowReceiptOutcome::Replaced {
                owner_fence, slot_index, superseded_attempt_number, superseded_attempt_id,
                new_attempt_number, new_attempt_id, credit_cost,
            } => {
                p.push(6);
                owner_fence.append(p)?; p.extend(slot_index.to_be_bytes());
                p.extend(superseded_attempt_number.to_be_bytes()); p.extend(superseded_attempt_id);
                p.extend(new_attempt_number.to_be_bytes()); p.extend(new_attempt_id);
                p.extend(credit_cost.to_be_bytes());
            }
        }
        Ok(())
    }
    fn read_payload(r: &mut Cursor<'_>, applied_revision: u64) -> Result<Self, CodecError> {
        let operation_id = read_frame(r, crate::command_model::MAX_ID_BYTES)?;
        let intent_sha256 = hash(r)?;
        let absolute_deadline = InstantValue::read(r)?;
        let owner = read_fence(r)?;
        let identity = TaskWindowIdentity::read(r)?;
        let state = TaskWindowState::read(r)?;
        let coverage = TaskWindowCoverage { bits: r.u64()? };
        let confirmed_frontier = r.u32()?;
        let released = flag(r)?;
        let credits_used = r.u64()?;
        let slots_reserved = r.u32()?;
        let outcome = match r.u8()? {
            1 => TaskWindowReceiptOutcome::Opened {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                scope_fence: TaskWindowScopeFence::read(r)?,
                reserved_credits: r.u64()?,
                slot_count: r.u32()?,
                plan_roster_sha256: hash(r)?,
                participant_set_sha256: hash(r)?,
                roster_manifest: read_frame(r, MANIFEST_REF_MAX_BYTES)?,
                expected_slots: r.u32()?,
                expires_at: InstantValue::read(r)?,
            },
            2 => TaskWindowReceiptOutcome::Reserved {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                slot_index: r.u32()?,
                task_id: read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?,
                sink: TaskWindowSinkContract::read(r)?,
                attempt_number: r.u32()?,
                attempt_id: event_id(r)?,
                roster_entry_sha256: hash(r)?,
                credit_cost: r.u64()?,
            },
            3 => TaskWindowReceiptOutcome::Dispatched {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                slot_index: r.u32()?,
                attempt_number: r.u32()?,
                attempt_id: event_id(r)?,
                worker_incarnation_sha256: hash(r)?,
                task_id: read_bound_text(r, MAX_TASK_WINDOW_TASK_ID_CHARS, 1024)?,
                plan_roster_sha256: hash(r)?,
                request_checksum: hash(r)?,
            },
            4 => TaskWindowReceiptOutcome::Completed {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                slot_index: r.u32()?,
                attempt_number: r.u32()?,
                attempt_id: event_id(r)?,
                request_checksum: hash(r)?,
                outcome: TaskWindowOutcome::read(r)?,
                drain_state: TaskWindowDrainState::read(r)?,
                winning_attempt_number: match r.u8()? { 0 => None, 1 => Some(r.u32()?), _ => return Err(CodecError::NonCanonical) },
                coverage: TaskWindowCoverage { bits: r.u64()? },
                output_manifest: read_frame(r, MANIFEST_REF_MAX_BYTES)?,
                report_sha256: hash(r)?,
            },
            5 => TaskWindowReceiptOutcome::Cancelled {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                slot_index: r.u32()?,
                attempt_number: r.u32()?,
                attempt_id: event_id(r)?,
                request_checksum: hash(r)?,
                cancel_window: flag(r)?,
                proven_drain: flag(r)?,
            },
            6 => TaskWindowReceiptOutcome::Replaced {
                owner_fence: TaskWindowOwnerFence::read(r)?,
                slot_index: r.u32()?,
                superseded_attempt_number: r.u32()?,
                superseded_attempt_id: event_id(r)?,
                new_attempt_number: r.u32()?,
                new_attempt_id: event_id(r)?,
                credit_cost: r.u64()?,
            },
            _ => return Err(CodecError::Kind),
        };
        let value = Self {
            operation_id, intent_sha256, absolute_deadline, applied_revision, owner, identity,
            state, coverage, confirmed_frontier, released, credits_used, slots_reserved, outcome,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        let mut payload = Vec::new();
        self.append(&mut payload)?;
        storage_model::encode(Kind::TaskWindowReceipt, self.applied_revision, FEATURE_TASK_WINDOW, &payload, max)
    }
    pub fn decode(raw: &[u8], max: usize) -> Result<Self, CodecError> {
        let (revision, features, payload) = storage_model::decode(Kind::TaskWindowReceipt, raw, FEATURE_TASK_WINDOW, max)?;
        if features != FEATURE_TASK_WINDOW || revision == 0 { return Err(CodecError::Feature); }
        let mut cursor = Cursor::new(payload);
        let value = Self::read_payload(&mut cursor, revision)?;
        cursor.finish()?;
        if value.encode(max)? != raw { return Err(CodecError::NonCanonical); }
        Ok(value)
    }
    pub fn require_replay(&self, intent: &TaskWindowIntent) -> Result<(), CodecError> {
        self.validate()?;
        if self.operation_id != intent.operation_id
            || self.intent_sha256 != intent.digest()?
            || self.absolute_deadline != intent.absolute_deadline
            || self.owner != intent.owner
            || self.identity != intent.identity
        { return Err(bad()); }
        match (&self.outcome, &intent.action) {
            (TaskWindowReceiptOutcome::Opened {
                owner_fence, scope_fence, reserved_credits, slot_count, plan_roster_sha256,
                participant_set_sha256, roster_manifest, expected_slots, expires_at,
            }, TaskWindowAction::Open {
                owner_fence: action_owner, scope_fence: action_scope, reserved_credits: action_credits,
                slot_count: action_slots, plan_roster_sha256: action_plan,
                participant_set_sha256: action_participants, roster_manifest: action_manifest,
                expected_slots: action_expected, expires_at: action_expiry,
            }) if owner_fence == action_owner && scope_fence == action_scope
                && reserved_credits == action_credits && slot_count == action_slots
                && plan_roster_sha256 == action_plan && participant_set_sha256 == action_participants
                && roster_manifest == &manifest_ref_canonical_bytes(action_manifest)?
                && expected_slots == action_expected && expires_at == action_expiry => Ok(()),
            (TaskWindowReceiptOutcome::Reserved {
                owner_fence, slot_index, task_id, sink, attempt_number, attempt_id,
                roster_entry_sha256, credit_cost,
            }, TaskWindowAction::Reserve {
                owner_fence: action_owner, slot_index: action_slot, task_id: action_task,
                sink: action_sink, roster_entry_sha256: action_entry, credit_cost: action_credit,
                attempt_id: action_id,
            }) if owner_fence == action_owner && slot_index == action_slot && task_id == action_task
                && sink == action_sink && attempt_number == &1 && attempt_id == action_id
                && roster_entry_sha256 == action_entry && credit_cost == action_credit => Ok(()),
            (TaskWindowReceiptOutcome::Dispatched {
                owner_fence, slot_index, attempt_number, attempt_id, worker_incarnation_sha256,
                task_id, plan_roster_sha256, request_checksum,
            }, TaskWindowAction::Dispatch {
                owner_fence: action_owner, slot_index: action_slot, attempt_number: action_number,
                attempt_id: action_id, worker_incarnation_sha256: action_worker, task_id: action_task,
                plan_roster_sha256: action_plan, request_checksum: action_request,
            }) if owner_fence == action_owner && slot_index == action_slot
                && attempt_number == action_number && attempt_id == action_id
                && worker_incarnation_sha256 == action_worker && task_id == action_task
                && plan_roster_sha256 == action_plan && request_checksum == action_request => Ok(()),
            (TaskWindowReceiptOutcome::Completed {
                owner_fence, slot_index, attempt_number, attempt_id, request_checksum, outcome,
                drain_state, winning_attempt_number, coverage, output_manifest, report_sha256,
            }, TaskWindowAction::Complete {
                owner_fence: action_owner, slot_index: action_slot, attempt_number: action_number,
                attempt_id: action_id, request_checksum: action_request, outcome: action_outcome,
                coverage: action_coverage, drain_state: action_drain,
                winning_attempt_number: action_winning, output_manifest: action_output,
                report_sha256: action_report,
            }) if owner_fence == action_owner && slot_index == action_slot
                && attempt_number == action_number && attempt_id == action_id
                && request_checksum == action_request && outcome == action_outcome
                && drain_state == action_drain && winning_attempt_number == action_winning
                && coverage == &TaskWindowCoverage::from_intervals(action_coverage)?
                && output_manifest == &action_output.as_ref().map(manifest_ref_canonical_bytes).transpose()?.unwrap_or_default()
                && report_sha256 == action_report => Ok(()),
            (TaskWindowReceiptOutcome::Cancelled {
                owner_fence, slot_index, attempt_number, attempt_id, request_checksum,
                cancel_window, proven_drain,
            }, TaskWindowAction::Cancel {
                owner_fence: action_owner, slot_index: action_slot, attempt_number: action_number,
                attempt_id: action_id, request_checksum: action_request,
                cancel_window: action_window, proven_drain: action_drain, ..
            }) if owner_fence == action_owner && slot_index == action_slot
                && attempt_number == action_number && attempt_id == action_id
                && request_checksum == action_request && cancel_window == action_window
                && proven_drain == action_drain => Ok(()),
            (TaskWindowReceiptOutcome::Replaced {
                owner_fence, slot_index, superseded_attempt_number, superseded_attempt_id,
                new_attempt_number, new_attempt_id, credit_cost,
            }, TaskWindowAction::Replace {
                owner_fence: action_owner, slot_index: action_slot,
                superseded_attempt_number: action_old_number, superseded_attempt_id: action_old_id,
                new_attempt_number: action_new_number, new_attempt_id: action_new_id,
                credit_cost: action_credit,
            }) if owner_fence == action_owner && slot_index == action_slot
                && superseded_attempt_number == action_old_number
                && superseded_attempt_id == action_old_id
                && new_attempt_number == action_new_number && new_attempt_id == action_new_id
                && credit_cost == action_credit => Ok(()),
            _ => Err(bad()),
        }
    }
}

/// Read-side bounded state for one selected window. Full plans/outputs are not
/// present; slot attempts are compact typed state only.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskWindowSnapshot {
    pub root: TaskWindowRoot,
    pub slots: Vec<TaskWindowSlot>,
    pub root_revision: u64,
}
impl TaskWindowSnapshot {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.root.validate_with_slots(&self.slots)?;
        if self.root_revision == 0 || self.root_revision < self.root.opened_revision { return Err(bad()); }
        for slot in &self.slots {
            if slot.identity != self.root.identity { return Err(bad()); }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        coordinator_model::{CoordinatorIdentity, CoordinatorFence},
        immutable_root_ref::ObjectProvider,
    };

    fn instant(second: i64) -> InstantValue { InstantValue { epoch_second: second, nano: 0 } }
    fn route() -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 7,
            authority_epoch: 2,
        }
    }
    fn owner_fence() -> TaskWindowOwnerFence {
        TaskWindowOwnerFence {
            execution_id: "execution-a".into(),
            owner_id: "coordinator-a".into(),
            owner_incarnation: "coord-inc".into(),
            fencing_token: 9,
        }
    }
    fn manifest(key: &str) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [4; 32],
            object_key: key.into(),
            version_id: "v1".into(),
            size_bytes: 64,
            content_sha256: [5; 32],
        }
    }
    fn identity() -> TaskWindowIdentity {
        TaskWindowIdentity { execution_id: "execution-a".into(), window_id: b"window-a".to_vec(), attempt_number: 2 }
    }
    fn coordinator() -> CoordinatorFence {
        CoordinatorFence {
            identity: CoordinatorIdentity { coordinator_id: "coordinator-a".into(), incarnation: "coord-inc".into() },
            generation: 1,
            token: 3,
        }
    }
    fn open_intent(op: &[u8]) -> TaskWindowIntent {
        TaskWindowIntent {
            operation_id: op.to_vec(),
            identity: identity(),
            owner: coordinator(),
            absolute_deadline: instant(100),
            action: TaskWindowAction::Open {
                owner_fence: owner_fence(),
                scope_fence: TaskWindowScopeFence::from_route(&route()).unwrap(),
                reserved_credits: 8,
                slot_count: 4,
                plan_roster_sha256: [1; 32],
                participant_set_sha256: [2; 32],
                roster_manifest: manifest("task-window/roster"),
                expected_slots: 4,
                expires_at: instant(60),
            },
        }
    }
    fn root() -> TaskWindowRoot {
        let roster = TaskWindowRosterRoot {
            plan_roster_sha256: [1; 32],
            participant_set_sha256: [2; 32],
            manifest: manifest("task-window/roster"),
            expected_slots: 4,
        };
        let quota = TaskWindowQuotaEnvelope {
            reserved_credits: 8,
            slot_count: 4,
            scope_fence: TaskWindowScopeFence::from_route(&route()).unwrap(),
        };
        TaskWindowRoot {
            identity: identity(),
            owner_fence: owner_fence(),
            quota,
            roster,
            expiry: instant(60),
            state: TaskWindowState::Open,
            coverage: TaskWindowCoverage::EMPTY,
            confirmed_frontier: 0,
            slots_reserved: 0,
            credits_used: 0,
            released: false,
            opened_revision: 3,
        }
    }
    fn attempt(number: u32, id: u8, cost: u64) -> TaskWindowAttempt {
        TaskWindowAttempt {
            attempt_number: number,
            attempt_id: [id; 16],
            credit_cost: cost,
            state: TaskWindowAttemptState::Reserved,
            credit_released: false,
            supersedes: if number == 1 { None } else { Some((number - 1, [id - 1; 16])) },
            dispatch: None,
            terminal: None,
        }
    }
    fn dispatched(mut value: TaskWindowAttempt) -> TaskWindowAttempt {
        let task_id = "task-0";
        value.state = TaskWindowAttemptState::Dispatched;
        value.dispatch = Some(TaskWindowDispatch {
            worker_incarnation_sha256: [7; 32],
            task_id: task_id.into(),
            plan_roster_sha256: [1; 32],
            request_checksum: [8; 32],
        });
        value
    }
    fn slot() -> TaskWindowSlot {
        TaskWindowSlot {
            identity: identity(),
            slot_index: 0,
            task_id: "task-0".into(),
            sink: TaskWindowSinkContract::ExternalWrites,
            roster_entry_sha256: [3; 32],
            attempts: vec![attempt(1, 1, 1)],
        }
    }

    #[test]
    fn coverage_interval_bitmap_and_no_skip_frontier() {
        let intervals = vec![
            TaskWindowInterval { start: 0, end: 0 },
            TaskWindowInterval { start: 2, end: 3 },
            TaskWindowInterval { start: 5, end: 5 },
        ];
        let coverage = TaskWindowCoverage::from_intervals(&intervals).unwrap();
        assert_eq!(coverage.bits, 0b101101);
        assert_eq!(coverage.frontier(6), 1);
        assert!(!coverage.is_complete(6));
        assert_eq!(coverage.intervals(6).unwrap(), intervals);
        let completed = TaskWindowCoverage::from_intervals(&[
            TaskWindowInterval { start: 0, end: 2 }, TaskWindowInterval { start: 3, end: 5 },
        ]).unwrap();
        assert_eq!(completed.frontier(6), 6);
        assert!(completed.is_complete(6));
        assert!(completed.validate(6).is_ok());
        assert!(completed.validate(5).is_err());
        // Overlapping or duplicate intervals are rejected, never merged silently.
        assert_eq!(TaskWindowCoverage::from_intervals(&[
            TaskWindowInterval { start: 0, end: 2 }, TaskWindowInterval { start: 2, end: 3 },
        ]), Err(CodecError::NonCanonical));
        assert_eq!(TaskWindowCoverage::from_intervals(&[
            TaskWindowInterval { start: 2, end: 1 },
        ]), Err(CodecError::Bounds));
        // A maximum index/count/latest receipt never proves coverage of index 0.
        let hole = TaskWindowCoverage::from_intervals(&[TaskWindowInterval { start: 1, end: 63 }]).unwrap();
        assert_eq!(hole.frontier(64), 0);
        assert!(!hole.is_complete(64));
        assert!(TaskWindowCoverage { bits: u64::MAX }.union_checked(TaskWindowCoverage::EMPTY).is_ok());
        assert!(TaskWindowCoverage { bits: 1 }.union_checked(TaskWindowCoverage { bits: 1 }).is_err());
    }

    #[test]
    fn exact_identity_key_fences_and_roster_domain_separation() {
        let id = identity();
        assert!(id.validate().is_ok());
        assert!(task_window_root_key(4, &id).unwrap().starts_with(&state_model::generation_prefix(4).unwrap()));
        assert_ne!(task_window_root_key(4, &id).unwrap(), task_window_root_key(4, &TaskWindowIdentity { window_id: b"window-b".to_vec(), ..id.clone() }).unwrap());
        assert_ne!(task_window_root_key(4, &id).unwrap(), task_window_slot_key(4, &id, 0).unwrap());
        assert!(task_window_slot_key(4, &id, MAX_TASK_WINDOW_SLOTS).is_err());
        let mut wrong_execution = identity(); wrong_execution.execution_id = "execution-b".into();
        let mut open = open_intent(b"op-open");
        if let TaskWindowAction::Open { owner_fence, .. } = &mut open.action { owner_fence.execution_id = "execution-b".into(); }
        assert!(open.validate().is_err());
        // Execution-scope fence and roster plan/participant roots are distinct domains.
        let scope = TaskWindowScopeFence::from_route(&route()).unwrap();
        let mut wrong_scope = scope.clone(); wrong_scope.authority_epoch += 1;
        assert!(wrong_scope.require_route(&route()).is_err());
        let mut wrong_scope_route = route(); wrong_scope_route.owner_epoch += 1;
        assert!(scope.require_route(&wrong_scope_route).is_err());
        let root_a = root(); let mut roster_b = root_a.roster.clone();
        roster_b.plan_roster_sha256 = [9; 32];
        roster_b.participant_set_sha256 = root_a.roster.plan_roster_sha256;
        let mut root_b = root_a.clone(); root_b.roster = roster_b;
        root_a.validate().unwrap(); root_b.validate().unwrap();
        assert_ne!(root_a.encode(3).unwrap(), root_b.encode(3).unwrap());
        // A root window identity is never accepted as a TaskWindow execution.
        let mut root_scope = identity(); root_scope.execution_id = crate::root_recovery_anchor::ROOT_RECOVERY_EXECUTION_ID.into();
        assert!(root_scope.validate().is_err());
    }

    #[test]
    fn canonical_root_slot_relative_and_receipt_round_trip_reject_corruption() {
        let value = root();
        let open = open_intent(b"op-open");
        assert!(open.validate().is_ok());
        assert_eq!(TaskWindowIntent::decode_body(&open.encode_body().unwrap()).unwrap(), open);
        let receipt = TaskWindowReceipt {
            operation_id: b"op-open".to_vec(),
            intent_sha256: open.digest().unwrap(),
            absolute_deadline: instant(100),
            applied_revision: 3,
            owner: coordinator(),
            identity: identity(),
            state: TaskWindowState::Open,
            coverage: TaskWindowCoverage::EMPTY,
            confirmed_frontier: 0,
            released: false,
            credits_used: 0,
            slots_reserved: 0,
            outcome: TaskWindowReceiptOutcome::Opened {
                owner_fence: owner_fence(),
                scope_fence: value.quota.scope_fence.clone(),
                reserved_credits: 8,
                slot_count: 4,
                plan_roster_sha256: [1; 32],
                participant_set_sha256: [2; 32],
                roster_manifest: manifest_ref_canonical_bytes(&manifest("task-window/roster")).unwrap(),
                expected_slots: 4,
                expires_at: instant(60),
            },
        };
        receipt.require_replay(&open).unwrap();
        let encoded_receipt = receipt.encode(16384).unwrap();
        assert_eq!(TaskWindowReceipt::decode(&encoded_receipt, 16384).unwrap(), receipt);
        let mut corrupted = encoded_receipt.clone();
        let last = corrupted.len() - 40;
        corrupted[last] ^= 1;
        assert!(TaskWindowReceipt::decode(&corrupted, 16384).is_err());
        let raw_root = value.encode(3).unwrap();
        assert_eq!(TaskWindowRoot::decode(&raw_root).unwrap(), (3, value.clone()));
        let relative = task_window_root_key(1, &identity()).unwrap();
        let record = validate_relative_record(false, &relative[9..], &raw_root).unwrap();
        assert_eq!(record.revision, 3);
        assert!(validate_relative_record(true, &relative[9..], &raw_root).is_err());
        let wrong_key = task_window_root_key(1, &TaskWindowIdentity { window_id: b"other".to_vec(), ..identity() }).unwrap();
        assert!(validate_relative_record(false, &wrong_key[9..], &raw_root).is_err());
        // Wrong revision or trailing bytes are non-canonical.
        let mut extra = raw_root.clone(); extra.push(0);
        assert!(TaskWindowRoot::decode(&extra).is_err());
        let slot = slot();
        let raw_slot = slot.encode(3).unwrap();
        assert_eq!(TaskWindowSlot::decode(&raw_slot).unwrap(), (3, slot.clone()));
        let slot_key = task_window_slot_key(1, &identity(), 0).unwrap();
        assert!(validate_relative_record(false, &slot_key[9..], &raw_slot).is_ok());
        let wrong_slot_key = task_window_slot_key(1, &identity(), 1).unwrap();
        assert!(validate_relative_record(false, &wrong_slot_key[9..], &raw_slot).is_err());
        // Feature gate is exact for persisted values and receipts.
        let mut bad_feature = raw_root.clone();
        bad_feature[12] = 0xff;
        assert!(TaskWindowRoot::decode(&bad_feature).is_err());
        let mut bad_receipt_feature = encoded_receipt;
        bad_receipt_feature[12] = 0xff;
        assert!(TaskWindowReceipt::decode(&bad_receipt_feature, 16384).is_err());
    }

    #[test]
    fn command_and_intent_bounds_and_dispatch_binding() {
        let intent = open_intent(b"op-open");
        let command = TaskWindowCommand::from_intent(&intent, route(), [6; 32], 1, instant(20), 1, None).unwrap();
        let payload = command.encode_payload(32768).unwrap();
        assert_eq!(TaskWindowCommand::decode_payload(&payload, 1, 32768).unwrap(), command);
        assert!(TaskWindowCommand::decode_payload(&payload, 0, 32768).is_err());
        assert!(TaskWindowCommand::decode_payload(&payload, 1, 8).is_err());
        let mut oversized = open_intent(b"op-open");
        if let TaskWindowAction::Open { roster_manifest, .. } = &mut oversized.action {
            roster_manifest.object_key = "a/".repeat(600);
        }
        assert!(oversized.encode_body().is_err());
        let mut mismatch = command.clone();
        mismatch.intent_sha256[0] ^= 1;
        assert!(mismatch.intent().is_err());
        // Dispatch binds exact task identity/plan-roster digest/request checksum.
        let dispatch = TaskWindowIntent {
            operation_id: b"op-dispatch".to_vec(),
            identity: identity(),
            owner: coordinator(),
            absolute_deadline: instant(100),
            action: TaskWindowAction::Dispatch {
                owner_fence: owner_fence(),
                slot_index: 0,
                attempt_number: 1,
                attempt_id: [1; 16],
                worker_incarnation_sha256: [7; 32],
                task_id: "task-0".into(),
                plan_roster_sha256: [1; 32],
                request_checksum: [8; 32],
            },
        };
        dispatch.validate().unwrap();
        let mut wrong_plan = dispatch.clone();
        if let TaskWindowAction::Dispatch { plan_roster_sha256, .. } = &mut wrong_plan.action { *plan_roster_sha256 = [9; 32]; }
        assert_ne!(wrong_plan.digest().unwrap(), dispatch.digest().unwrap());
        // Completion report digest binds exact attempt/request/terminal fields.
        let terminal = TaskWindowAttemptTerminal {
            outcome: TaskWindowOutcome::Finished,
            drain_state: TaskWindowDrainState::Drained,
            winning_attempt_number: Some(1),
            coverage: TaskWindowCoverage { bits: 1 },
            output_manifest: Some(manifest("task-window/output-0")),
            report_sha256: [11; 32],
        };
        let first = completion_report_digest(&identity(), 0, 1, [1; 16], [8; 32], "task-0", &terminal).unwrap();
        let mut changed = terminal.clone(); changed.coverage.bits = 2;
        assert_ne!(completion_report_digest(&identity(), 0, 1, [1; 16], [8; 32], "task-0", &changed).unwrap(), first);
        assert_ne!(completion_report_digest(&identity(), 1, 1, [1; 16], [8; 32], "task-0", &terminal).unwrap(), first);
        assert_ne!(completion_report_digest(&identity(), 0, 1, [2; 16], [8; 32], "task-0", &terminal).unwrap(), first);
    }

    #[test]
    fn slot_attempt_replacement_and_root_closure_matrix() {
        let base_slot = slot();
        base_slot.validate().unwrap();
        // Replacement requires new contiguous attempt and explicit supersession.
        let mut replacement = base_slot.clone();
        replacement.attempts[0].state = TaskWindowAttemptState::Superseded;
        replacement.attempts[0].credit_released = true;
        let mut next = attempt(2, 2, 1);
        replacement.attempts.push(next.clone());
        replacement.validate().unwrap();
        next.supersedes = Some((1, [9; 16]));
        replacement.attempts[1] = next;
        assert!(replacement.validate().is_err());
        // Completed slot with drained custody contributes coverage and releases credit.
        let mut completed = base_slot.clone();
        let mut finished = dispatched(attempt(1, 1, 1));
        let terminal = TaskWindowAttemptTerminal {
            outcome: TaskWindowOutcome::Finished,
            drain_state: TaskWindowDrainState::Drained,
            winning_attempt_number: Some(1),
            coverage: TaskWindowCoverage { bits: 1 },
            output_manifest: Some(manifest("task-window/output-0")),
            report_sha256: [11; 32],
        };
        finished.state = TaskWindowAttemptState::Completed;
        finished.credit_released = true;
        finished.terminal = Some(terminal);
        completed.attempts = vec![finished.clone()];
        completed.validate().unwrap();
        let mut window = root();
        window.coverage = TaskWindowCoverage { bits: 1 };
        window.confirmed_frontier = 1;
        window.slots_reserved = 1;
        window.credits_used = 0;
        window.state = TaskWindowState::Open;
        window.validate_with_slots(std::slice::from_ref(&completed)).unwrap();
        // Completion of all 4 slots is required for Complete; a gap keeps it Open.
        let mut full = window.clone();
        full.state = TaskWindowState::Complete;
        full.roster.expected_slots = 1;
        full.quota.slot_count = 1;
        full.coverage = TaskWindowCoverage { bits: 1 };
        full.confirmed_frontier = 1;
        full.credits_used = 0;
        full.released = true;
        full.validate_with_slots(std::slice::from_ref(&completed)).unwrap();
        let mut unproven = finished.clone();
        unproven.credit_released = false;
        if let Some(t) = &mut unproven.terminal { t.drain_state = TaskWindowDrainState::Draining; }
        let mut held = completed.clone(); held.attempts = vec![unproven];
        let mut not_released = full.clone(); not_released.released = false; not_released.credits_used = 1;
        not_released.validate_with_slots(std::slice::from_ref(&held)).unwrap();
        let mut wrong_release = full.clone(); wrong_release.released = true;
        assert!(wrong_release.validate_with_slots(std::slice::from_ref(&held)).is_err());
        // Unknown external write never proves completion/custody/replacement.
        let mut unknown = dispatched(attempt(1, 1, 1));
        unknown.state = TaskWindowAttemptState::Unknown;
        unknown.credit_released = false;
        unknown.terminal = Some(TaskWindowAttemptTerminal {
            outcome: TaskWindowOutcome::Unknown,
            drain_state: TaskWindowDrainState::Drained,
            winning_attempt_number: None,
            coverage: TaskWindowCoverage::EMPTY,
            output_manifest: None,
            report_sha256: [12; 32],
        });
        let mut unknown_slot = base_slot.clone(); unknown_slot.slot_index = 0; unknown_slot.attempts = vec![unknown];
        unknown_slot.validate().unwrap();
        let mut unknown_root = root();
        unknown_root.slots_reserved = 1; unknown_root.credits_used = 1;
        unknown_root.validate_with_slots(std::slice::from_ref(&unknown_slot)).unwrap();
    }
}
