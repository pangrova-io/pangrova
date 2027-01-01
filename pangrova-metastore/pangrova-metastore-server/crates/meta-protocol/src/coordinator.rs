//! V17 S26 exact Coordinator membership semantics. A coordinator registry
//! lease is neither the singleton control lease nor an ExecutionAnchor fence.
//! Pure transitions consume trusted current samples and exact actor/owner
//! evidence from the eventual single system group, not a database fallback.
pub mod cache;

use crate::command::{framed, opaque, read_frame, read_text, text, InstantValue, MetaScopeRoute};
use crate::storage::{decode, encode, CodecError, Cursor, Kind};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const COORDINATOR_REGISTRY_SCOPE: &[u8] = b"system/coordinator-registry/v1";
const STATIC_DOMAIN: &[u8] = b"PANGROVA-META-COORDINATOR-REGISTRATION-V1\0";
fn valid_text(value: &str, max_chars: usize) -> Result<(), CodecError> {
    text(value)?;
    if value.chars().count() > max_chars || value.contains('\0') {
        return Err(CodecError::Bounds);
    }
    Ok(())
}
fn millis(t: InstantValue) -> Result<i64, CodecError> {
    t.validate_micros()?;
    t.epoch_second
        .checked_mul(1000)
        .and_then(|v| v.checked_add(i64::from(t.nano / 1_000_000)))
        .ok_or(CodecError::Bounds)
}
fn extend(now: InstantValue, ttl: i64, max: i64) -> Result<InstantValue, CodecError> {
    now.validate_micros()?;
    if ttl <= 0 || max <= 0 || ttl > max {
        return Err(CodecError::Bounds);
    }
    now.checked_add_millis(ttl as u64)
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CoordinatorIdentity {
    pub coordinator_id: String,
    pub incarnation: String,
}
impl CoordinatorIdentity {
    fn validate(&self) -> Result<(), CodecError> {
        valid_text(&self.coordinator_id, 128)?;
        valid_text(&self.incarnation, 64)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CoordinatorRegistration {
    pub identity: CoordinatorIdentity,
    pub host: String,
    pub http_port: u16,
    /// Actual original V3 optional capability description; descriptive only,
    /// never a proof of service-role authorization or native capability.
    pub capabilities: Option<String>,
}
impl CoordinatorRegistration {
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        self.identity.validate()?;
        valid_text(&self.host, 256)?;
        if self.http_port == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = STATIC_DOMAIN.to_vec();
        for s in [
            &self.identity.coordinator_id,
            &self.identity.incarnation,
            &self.host,
        ] {
            framed(&mut p, s.as_bytes())?;
        }
        p.extend(self.http_port.to_be_bytes());
        if let Some(c) = &self.capabilities {
            valid_text(c, 4096)?;
            p.push(1);
            framed(&mut p, c.as_bytes())?;
        } else {
            p.push(0);
        }
        Ok(Sha256::digest(p).into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CoordinatorFence {
    pub identity: CoordinatorIdentity,
    pub generation: u64,
    pub token: i64,
}
impl CoordinatorFence {
    fn validate(&self) -> Result<(), CodecError> {
        self.identity.validate()?;
        if self.generation == 0 || self.token <= 0 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CoordinatorLifecycle {
    Registered,
    Ready,
    Draining,
    Retired,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ControlRole {
    Leader,
    Standby,
    Stopped,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OperationalStatus {
    Online,
    Draining,
    Offline,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CoordinatorInvalidationMark {
    Empty,
    Position(crate::watch::WatchPosition),
}
impl CoordinatorInvalidationMark {
    pub(crate) fn validate(self) -> Result<(), CodecError> {
        if let Self::Position(p) = self {
            if p.sequence == 0 || p.sequence > i64::MAX as u64 || p.log.index == 0 {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
    pub fn sequence(self) -> i64 {
        match self {
            Self::Empty => 0,
            Self::Position(p) => p.sequence as i64,
        }
    }
    pub fn position(self) -> Option<crate::watch::WatchPosition> {
        match self {
            Self::Empty => None,
            Self::Position(p) => Some(p),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CoordinatorMember {
    pub registration: CoordinatorRegistration,
    pub fence: CoordinatorFence,
    pub lifecycle: CoordinatorLifecycle,
    pub registered_at_ms: i64,
    pub last_heartbeat_ms: i64,
    pub expires_at: InstantValue,
    pub version: i64,
    pub registration_revision: u64,
    /// V3 stored original poller watermark. Re-registration preserves it.
    /// New incarnation must prove a current cache baseline before using it.
    pub invalidation_mark: Option<CoordinatorInvalidationMark>,
    pub invalidation_qualified: bool,
}
impl CoordinatorMember {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.registration.digest()?;
        self.fence.validate()?;
        self.expires_at.validate_micros()?;
        if self.fence.identity != self.registration.identity
            || self.version <= 0
            || self.registration_revision == 0
            || self.last_heartbeat_ms < self.registered_at_ms
            || self
                .invalidation_mark
                .is_some_and(|v| v.validate().is_err())
            || (self.invalidation_qualified && self.invalidation_mark.is_none())
            || (self.lifecycle == CoordinatorLifecycle::Ready && !self.invalidation_qualified)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn invalidation_watermark(&self) -> Option<i64> {
        self.invalidation_mark
            .map(CoordinatorInvalidationMark::sequence)
    }
    pub fn watch_position(&self) -> Option<crate::watch::WatchPosition> {
        self.invalidation_mark
            .and_then(CoordinatorInvalidationMark::position)
    }
    pub fn operational_status(&self) -> OperationalStatus {
        match self.lifecycle {
            CoordinatorLifecycle::Draining => OperationalStatus::Draining,
            CoordinatorLifecycle::Retired => OperationalStatus::Offline,
            _ => OperationalStatus::Online,
        }
    }
    fn bump(&mut self) -> Result<(), CodecError> {
        self.version = self.version.checked_add(1).ok_or(CodecError::Bounds)?;
        Ok(())
    }
    fn lease_live(&self, now: InstantValue) -> bool {
        self.lifecycle != CoordinatorLifecycle::Retired && now < self.expires_at
    }
    fn exact_live(&self, expected: &CoordinatorFence, now: InstantValue) -> Result<(), CodecError> {
        self.validate()?;
        expected.validate()?;
        now.validate_micros()?;
        if self.fence != *expected || !self.lease_live(now) || millis(now)? < self.last_heartbeat_ms
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
/// Actual current original singleton lease observation. This type alone
/// grants nothing; it must originate from the same pinned authorized state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlLoopObservation {
    pub holder: CoordinatorIdentity,
    pub epoch: i64,
    pub expires_at: InstantValue,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoordinatorSnapshot {
    pub coordinator_id: String,
    pub host: String,
    pub http_port: u16,
    pub role: ControlRole,
    pub epoch: i64,
    pub last_heartbeat_ms: i64,
    pub registered_at_ms: i64,
    pub last_processed_invalidation_id: i64,
    pub incarnation: String,
    pub status: OperationalStatus,
    pub capabilities: Option<String>,
    pub version: i64,
}
pub fn project_snapshot(
    member: &CoordinatorMember,
    control: Option<&ControlLoopObservation>,
    now: InstantValue,
) -> Result<CoordinatorSnapshot, CodecError> {
    member.validate()?;
    now.validate_micros()?;
    let (role, epoch) = if member.lifecycle == CoordinatorLifecycle::Retired {
        (ControlRole::Stopped, 0)
    } else {
        match control {
            Some(c) => {
                c.holder.validate()?;
                c.expires_at.validate_micros()?;
                if c.epoch <= 0 {
                    return Err(CodecError::Inconsistent);
                }
                (
                    if c.holder == member.fence.identity
                        && c.expires_at > now
                        && member.expires_at > now
                    {
                        ControlRole::Leader
                    } else {
                        ControlRole::Standby
                    },
                    c.epoch,
                )
            }
            None => (ControlRole::Standby, 0),
        }
    };
    Ok(CoordinatorSnapshot {
        coordinator_id: member.registration.identity.coordinator_id.clone(),
        host: member.registration.host.clone(),
        http_port: member.registration.http_port,
        role,
        epoch,
        last_heartbeat_ms: member.last_heartbeat_ms,
        registered_at_ms: member.registered_at_ms,
        last_processed_invalidation_id: member.invalidation_watermark().unwrap_or(-1),
        incarnation: member.registration.identity.incarnation.clone(),
        status: member.operational_status(),
        capabilities: member.registration.capabilities.clone(),
        version: member.version,
    })
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoordinatorPolicy {
    pub max_lease_ms: i64,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegistrationPlan {
    pub member: CoordinatorMember,
    pub displaced: Option<CoordinatorFence>,
}
/// One globally unique coordinator_id in the canonical system registry scope.
/// The caller must prove complete exact current/retired identity roster and
/// authenticated admission; prior_identity_seen cannot be a cache.
pub fn register(
    route: &MetaScopeRoute,
    current: Option<&CoordinatorMember>,
    expected: Option<&CoordinatorFence>,
    registration: CoordinatorRegistration,
    prior_identity_seen: bool,
    now: InstantValue,
    ttl: i64,
    policy: CoordinatorPolicy,
    applied_revision: u64,
) -> Result<RegistrationPlan, CodecError> {
    route.validate()?;
    if route.scope_id != COORDINATOR_REGISTRY_SCOPE || applied_revision == 0 {
        return Err(CodecError::Inconsistent);
    }
    registration.digest()?;
    let expiry = extend(now, ttl, policy.max_lease_ms)?;
    let ms = millis(now)?;
    let plan = match current {
        None => {
            if expected.is_some() || prior_identity_seen {
                return Err(CodecError::Inconsistent);
            }
            let fence = CoordinatorFence {
                identity: registration.identity.clone(),
                generation: 1,
                token: 1,
            };
            RegistrationPlan {
                member: CoordinatorMember {
                    registration,
                    fence,
                    lifecycle: CoordinatorLifecycle::Registered,
                    registered_at_ms: ms,
                    last_heartbeat_ms: ms,
                    expires_at: expiry,
                    version: 1,
                    registration_revision: applied_revision,
                    invalidation_mark: None,
                    invalidation_qualified: false,
                },
                displaced: None,
            }
        }
        Some(old) => {
            old.validate()?;
            if expected != Some(&old.fence)
                || old.fence.identity.coordinator_id != registration.identity.coordinator_id
                || ms < old.last_heartbeat_ms
                || applied_revision <= old.registration_revision
            {
                return Err(CodecError::Inconsistent);
            }
            if old.fence.identity == registration.identity {
                old.exact_live(&old.fence, now)?;
                let mut member = old.clone();
                if member.registration != registration {
                    if member.lifecycle == CoordinatorLifecycle::Draining {
                        return Err(CodecError::Inconsistent);
                    }
                    if member.lifecycle == CoordinatorLifecycle::Ready {
                        member.lifecycle = CoordinatorLifecycle::Registered;
                    }
                    member.invalidation_qualified = false;
                    member.registration_revision = applied_revision;
                }
                member.registration = registration;
                member.last_heartbeat_ms = ms;
                member.expires_at = expiry;
                member.bump()?;
                RegistrationPlan {
                    member,
                    displaced: None,
                }
            } else {
                // Enrollment can expose a live fence. Renewal preserves that fence, so
                // decide succession against the lease selected at apply.
                if prior_identity_seen || old.lease_live(now) {
                    return Err(CodecError::Inconsistent);
                }
                let fence = CoordinatorFence {
                    identity: registration.identity.clone(),
                    generation: old
                        .fence
                        .generation
                        .checked_add(1)
                        .ok_or(CodecError::Bounds)?,
                    token: old.fence.token.checked_add(1).ok_or(CodecError::Bounds)?,
                };
                RegistrationPlan {
                    member: CoordinatorMember {
                        registration,
                        fence,
                        lifecycle: CoordinatorLifecycle::Registered,
                        registered_at_ms: ms,
                        last_heartbeat_ms: ms,
                        expires_at: expiry,
                        version: old.version.checked_add(1).ok_or(CodecError::Bounds)?,
                        registration_revision: applied_revision,
                        invalidation_mark: old.invalidation_mark,
                        invalidation_qualified: false,
                    },
                    displaced: Some(old.fence.clone()),
                }
            }
        }
    };
    plan.member.validate()?;
    Ok(plan)
}
pub fn renew(
    current: &CoordinatorMember,
    expected: &CoordinatorFence,
    now: InstantValue,
    ttl: i64,
    policy: CoordinatorPolicy,
) -> Result<CoordinatorMember, CodecError> {
    current.exact_live(expected, now)?;
    let mut next = current.clone();
    next.last_heartbeat_ms = millis(now)?;
    next.expires_at = extend(now, ttl, policy.max_lease_ms)?;
    next.bump()?;
    next.validate()?;
    Ok(next)
}
/// Proof supplied only by actual verified cache/readiness owner. A newly
/// registered incarnation needs a current exact baseline, not a stale
/// watermark from its replaced process.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedInvalidationBaseline {
    pub fence: CoordinatorFence,
    pub registration_sha256: [u8; 32],
    pub registration_revision: u64,
    pub position: CoordinatorInvalidationMark,
    pub baseline_applied_revision: u64,
}
pub fn mark_ready(
    current: &CoordinatorMember,
    expected: &CoordinatorFence,
    now: InstantValue,
    baseline: &VerifiedInvalidationBaseline,
) -> Result<CoordinatorMember, CodecError> {
    current.exact_live(expected, now)?;
    if !matches!(
        current.lifecycle,
        CoordinatorLifecycle::Registered | CoordinatorLifecycle::Ready
    ) || baseline.fence != *expected
        || baseline.registration_sha256 != current.registration.digest()?
        || baseline.registration_revision != current.registration_revision
        || baseline.position.validate().is_err()
        || baseline
            .position
            .position()
            .is_some_and(|p| p.log.index > baseline.baseline_applied_revision)
        || baseline.baseline_applied_revision < current.registration_revision
        || current.invalidation_mark.is_some_and(|w| {
            baseline.position.sequence() < w.sequence()
                || (baseline.position.sequence() == w.sequence() && baseline.position != w)
        })
    {
        return Err(CodecError::Inconsistent);
    }
    let mut next = current.clone();
    next.lifecycle = CoordinatorLifecycle::Ready;
    next.invalidation_mark = Some(baseline.position);
    next.invalidation_qualified = true;
    next.bump()?;
    next.validate()?;
    Ok(next)
}
pub fn update_invalidation(
    current: &CoordinatorMember,
    expected: &CoordinatorFence,
    now: InstantValue,
    processed: CoordinatorInvalidationMark,
) -> Result<CoordinatorMember, CodecError> {
    current.exact_live(expected, now)?;
    if !current.invalidation_qualified
        || processed.validate().is_err()
        || current.invalidation_mark.is_some_and(|w| {
            processed.sequence() < w.sequence()
                || (processed.sequence() == w.sequence() && processed != w)
                || match (w.position(), processed.position()) {
                    (Some(old), Some(new)) => !old.log.at_or_before(new.log),
                    (Some(_), None) => true,
                    _ => false,
                }
        })
    {
        return Err(CodecError::Inconsistent);
    }
    let mut next = current.clone();
    next.invalidation_mark = Some(processed);
    next.bump()?;
    next.validate()?;
    Ok(next)
}
pub fn begin_drain(
    current: &CoordinatorMember,
    expected: &CoordinatorFence,
    now: InstantValue,
) -> Result<CoordinatorMember, CodecError> {
    current.exact_live(expected, now)?;
    if !matches!(
        current.lifecycle,
        CoordinatorLifecycle::Registered | CoordinatorLifecycle::Ready
    ) {
        return Err(CodecError::Inconsistent);
    }
    let mut next = current.clone();
    next.lifecycle = CoordinatorLifecycle::Draining;
    next.bump()?;
    Ok(next)
}
/// Terminal membership only, never evidence that query/task/provider work
/// physically exited. Original drain evidence remains independently required.
pub fn unregister(
    current: &CoordinatorMember,
    expected: &CoordinatorFence,
    now: InstantValue,
) -> Result<CoordinatorMember, CodecError> {
    current.exact_live(expected, now)?;
    if current.lifecycle != CoordinatorLifecycle::Draining {
        return Err(CodecError::Inconsistent);
    }
    let mut next = current.clone();
    next.lifecycle = CoordinatorLifecycle::Retired;
    next.invalidation_qualified = false;
    next.bump()?;
    Ok(next)
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoordinatorPurpose {
    NewQuery,
    ExistingExecutionRead,
    SingletonControl,
}
/// Exact actor evidence derived from authenticated service role and current
/// membership by the future actual admission owner. It is not a bearer grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedCoordinatorActor {
    pub fence: CoordinatorFence,
    pub membership_route: MetaScopeRoute,
    pub authorized_route: MetaScopeRoute,
}
pub fn check_actor(
    current: &CoordinatorMember,
    actor: &VerifiedCoordinatorActor,
    membership_route: &MetaScopeRoute,
    route: &MetaScopeRoute,
    now: InstantValue,
    purpose: CoordinatorPurpose,
    control: Option<&ControlLoopObservation>,
) -> Result<(), CodecError> {
    route.validate()?;
    membership_route.validate()?;
    current.exact_live(&actor.fence, now)?;
    if membership_route.scope_id != COORDINATOR_REGISTRY_SCOPE
        || membership_route.cluster_incarnation != route.cluster_incarnation
        || &actor.membership_route != membership_route
        || &actor.authorized_route != route
    {
        return Err(CodecError::Inconsistent);
    }
    let allowed = match purpose {
        CoordinatorPurpose::NewQuery => {
            current.lifecycle == CoordinatorLifecycle::Ready && current.invalidation_qualified
        }
        CoordinatorPurpose::ExistingExecutionRead => {
            matches!(
                current.lifecycle,
                CoordinatorLifecycle::Ready | CoordinatorLifecycle::Draining
            ) && current.invalidation_qualified
        }
        CoordinatorPurpose::SingletonControl => {
            current.lifecycle == CoordinatorLifecycle::Ready
                && current.invalidation_qualified
                && project_snapshot(current, control, now)?.role == ControlRole::Leader
        }
    };
    if !allowed {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}

/// Domain bit and sole singleton-registry canonical record format. The root
/// authorizer must supply the actual enrolled certificate, never caller bytes.
pub const FEATURE_COORDINATOR: u64 = 4;
pub const MAX_COORDINATOR_RECORD_PAYLOAD: usize = 16384;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoordinatorEnrollment {
    pub cluster_incarnation: Vec<u8>,
    pub authority_epoch: u64,
    pub enrollment_revision: u64,
    pub certificate_sha256: [u8; 32],
}
impl CoordinatorEnrollment {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.cluster_incarnation)?;
        if self.authority_epoch == 0
            || self.enrollment_revision == 0
            || self.certificate_sha256 == [0; 32]
        {
            return Err(CodecError::Bounds);
        }
        framed(p, &self.cluster_incarnation)?;
        p.extend(self.authority_epoch.to_be_bytes());
        p.extend(self.enrollment_revision.to_be_bytes());
        p.extend(self.certificate_sha256);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            cluster_incarnation: read_frame(r, 128)?,
            authority_epoch: r.u64()?,
            enrollment_revision: r.u64()?,
            certificate_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_current_credential(
        &self,
        route: &MetaScopeRoute,
        observed_certificate_sha256: [u8; 32],
    ) -> Result<(), CodecError> {
        route.validate()?;
        self.append(&mut Vec::new())?;
        if route.scope_id != COORDINATOR_REGISTRY_SCOPE
            || route.cluster_incarnation != self.cluster_incarnation
            || route.authority_epoch != self.authority_epoch
            || observed_certificate_sha256 != self.certificate_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
fn append_identity(v: &CoordinatorIdentity, p: &mut Vec<u8>) -> Result<(), CodecError> {
    v.validate()?;
    framed(p, v.coordinator_id.as_bytes())?;
    framed(p, v.incarnation.as_bytes())
}
fn read_identity(r: &mut Cursor<'_>) -> Result<CoordinatorIdentity, CodecError> {
    let v = CoordinatorIdentity {
        coordinator_id: read_text(r)?,
        incarnation: read_text(r)?,
    };
    v.validate()?;
    Ok(v)
}
pub(crate) fn append_fence(v: &CoordinatorFence, p: &mut Vec<u8>) -> Result<(), CodecError> {
    v.validate()?;
    append_identity(&v.identity, p)?;
    p.extend(v.generation.to_be_bytes());
    p.extend(v.token.to_be_bytes());
    Ok(())
}
pub(crate) fn read_fence(r: &mut Cursor<'_>) -> Result<CoordinatorFence, CodecError> {
    let v = CoordinatorFence {
        identity: read_identity(r)?,
        generation: r.u64()?,
        token: r.u64()? as i64,
    };
    v.validate()?;
    Ok(v)
}
fn bool_byte(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}
fn append_registration(v: &CoordinatorRegistration, p: &mut Vec<u8>) -> Result<(), CodecError> {
    v.digest()?;
    append_identity(&v.identity, p)?;
    framed(p, v.host.as_bytes())?;
    p.extend(v.http_port.to_be_bytes());
    match &v.capabilities {
        None => p.push(0),
        Some(c) => {
            p.push(1);
            framed(p, c.as_bytes())?;
        }
    }
    Ok(())
}
fn read_registration(r: &mut Cursor<'_>) -> Result<CoordinatorRegistration, CodecError> {
    let v = CoordinatorRegistration {
        identity: read_identity(r)?,
        host: read_text(r)?,
        http_port: r.u16()?,
        capabilities: if bool_byte(r)? {
            Some(read_text(r)?)
        } else {
            None
        },
    };
    v.digest()?;
    Ok(v)
}
fn append_member(v: &CoordinatorMember, p: &mut Vec<u8>) -> Result<(), CodecError> {
    v.validate()?;
    append_registration(&v.registration, p)?;
    append_fence(&v.fence, p)?;
    p.push(match v.lifecycle {
        CoordinatorLifecycle::Registered => 1,
        CoordinatorLifecycle::Ready => 2,
        CoordinatorLifecycle::Draining => 3,
        CoordinatorLifecycle::Retired => 4,
    });
    p.extend(v.registered_at_ms.to_be_bytes());
    p.extend(v.last_heartbeat_ms.to_be_bytes());
    v.expires_at.append(p);
    p.extend(v.version.to_be_bytes());
    p.extend(v.registration_revision.to_be_bytes());
    match v.invalidation_mark {
        None => p.push(0),
        Some(CoordinatorInvalidationMark::Empty) => p.push(1),
        Some(CoordinatorInvalidationMark::Position(w)) => {
            p.push(2);
            p.extend(w.sequence.to_be_bytes());
            w.log.append_payload(p);
        }
    }
    p.push(u8::from(v.invalidation_qualified));
    Ok(())
}
fn read_member(r: &mut Cursor<'_>) -> Result<CoordinatorMember, CodecError> {
    let registration = read_registration(r)?;
    let fence = read_fence(r)?;
    let lifecycle = match r.u8()? {
        1 => CoordinatorLifecycle::Registered,
        2 => CoordinatorLifecycle::Ready,
        3 => CoordinatorLifecycle::Draining,
        4 => CoordinatorLifecycle::Retired,
        _ => return Err(CodecError::NonCanonical),
    };
    let v = CoordinatorMember {
        registration,
        fence,
        lifecycle,
        registered_at_ms: r.u64()? as i64,
        last_heartbeat_ms: r.u64()? as i64,
        expires_at: InstantValue::read(r)?,
        version: r.u64()? as i64,
        registration_revision: r.u64()?,
        invalidation_mark: match r.u8()? {
            0 => None,
            1 => Some(CoordinatorInvalidationMark::Empty),
            2 => Some(CoordinatorInvalidationMark::Position(
                crate::watch::WatchPosition {
                    sequence: r.u64()?,
                    log: crate::storage::PersistedLogId::read_payload(r)?,
                },
            )),
            _ => return Err(CodecError::NonCanonical),
        },
        invalidation_qualified: bool_byte(r)?,
    };
    v.validate()?;
    Ok(v)
}
/// One persisted coordinator row; no second registry or credential cache.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoordinatorMembershipCell {
    pub member: CoordinatorMember,
    pub enrollment: CoordinatorEnrollment,
}
impl CoordinatorMembershipCell {
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0
            || self.member.registration_revision > revision
            || self
                .member
                .watch_position()
                .is_some_and(|p| p.log.index > revision)
            || millis(self.member.expires_at)? <= self.member.last_heartbeat_ms
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        append_member(&self.member, &mut p)?;
        self.enrollment.append(&mut p)?;
        encode(
            Kind::CoordinatorMember,
            revision,
            FEATURE_COORDINATOR,
            &p,
            MAX_COORDINATOR_RECORD_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, p) = decode(
            Kind::CoordinatorMember,
            bytes,
            FEATURE_COORDINATOR,
            MAX_COORDINATOR_RECORD_PAYLOAD,
        )?;
        if features != FEATURE_COORDINATOR {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let cell = Self {
            member: read_member(&mut r)?,
            enrollment: CoordinatorEnrollment::read(&mut r)?,
        };
        r.finish()?;
        if cell.encode(revision)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, cell))
    }
    pub fn require_clock_floor(&self, floor: InstantValue) -> Result<(), CodecError> {
        self.member.validate()?;
        if millis(floor)? < self.member.last_heartbeat_ms {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
/// Retired process identity remains a durable high-water tombstone. It is
/// not evidence of physical work drain.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetiredCoordinatorIdentity {
    pub fence: CoordinatorFence,
    pub certificate_sha256: [u8; 32],
    pub retired_revision: u64,
}
impl RetiredCoordinatorIdentity {
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.retired_revision == 0 || self.certificate_sha256 == [0; 32] {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        append_fence(&self.fence, &mut p)?;
        p.extend(self.certificate_sha256);
        p.extend(self.retired_revision.to_be_bytes());
        encode(
            Kind::CoordinatorRetiredIdentity,
            self.retired_revision,
            FEATURE_COORDINATOR,
            &p,
            1024,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, features, p) = decode(
            Kind::CoordinatorRetiredIdentity,
            bytes,
            FEATURE_COORDINATOR,
            1024,
        )?;
        if features != FEATURE_COORDINATOR {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let v = Self {
            fence: read_fence(&mut r)?,
            certificate_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            retired_revision: r.u64()?,
        };
        r.finish()?;
        if v.retired_revision != rev || v.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
pub fn member_key(generation: u64, coordinator_id: &str) -> Result<Vec<u8>, CodecError> {
    valid_text(coordinator_id, 128)?;
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([17, 1]);
    framed(&mut k, COORDINATOR_REGISTRY_SCOPE)?;
    framed(&mut k, coordinator_id.as_bytes())?;
    Ok(k)
}
pub fn retired_key(generation: u64, identity: &CoordinatorIdentity) -> Result<Vec<u8>, CodecError> {
    identity.validate()?;
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([18, 1]);
    framed(&mut k, COORDINATOR_REGISTRY_SCOPE)?;
    append_identity(identity, &mut k)?;
    Ok(k)
}

/// Exact credential-to-process index within the same singleton registry.
/// Retired fingerprints remain non-reusable; no age-based cleanup.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoordinatorCredentialIndex {
    pub certificate_sha256: [u8; 32],
    pub fence: CoordinatorFence,
    pub retired: bool,
}
impl CoordinatorCredentialIndex {
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if self.certificate_sha256 == [0; 32] || revision == 0 {
            return Err(CodecError::Bounds);
        }
        let mut p = self.certificate_sha256.to_vec();
        append_fence(&self.fence, &mut p)?;
        p.push(u8::from(self.retired));
        encode(
            Kind::CoordinatorCredentialIndex,
            revision,
            FEATURE_COORDINATOR,
            &p,
            1024,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = decode(
            Kind::CoordinatorCredentialIndex,
            bytes,
            FEATURE_COORDINATOR,
            1024,
        )?;
        if features != FEATURE_COORDINATOR {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let value = Self {
            certificate_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            fence: read_fence(&mut c)?,
            retired: bool_byte(&mut c)?,
        };
        c.finish()?;
        if value.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, value))
    }
    pub fn require_current(
        &self,
        cell: &CoordinatorMembershipCell,
        route: &MetaScopeRoute,
        observed: [u8; 32],
    ) -> Result<(), CodecError> {
        cell.enrollment
            .require_current_credential(route, observed)?;
        if self.retired
            || self.certificate_sha256 != observed
            || self.fence != cell.member.fence
            || cell.member.lifecycle == CoordinatorLifecycle::Retired
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
pub fn credential_key(
    generation: u64,
    certificate_sha256: [u8; 32],
) -> Result<Vec<u8>, CodecError> {
    if certificate_sha256 == [0; 32] {
        return Err(CodecError::Bounds);
    }
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([20, 1]);
    framed(&mut k, COORDINATOR_REGISTRY_SCOPE)?;
    framed(&mut k, &certificate_sha256)?;
    Ok(k)
}

/// Committed deterministic limits and exact physical occupancy for the one
/// registry scope. Voter-local bounds qualify capability, not outcomes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoordinatorRegistryBudget {
    pub max_lease_ms: i64,
    pub max_members: u64,
    pub max_retired: u64,
    pub max_credentials: u64,
    pub max_bytes: u64,
    pub members: u64,
    pub retired: u64,
    pub credentials: u64,
    pub bytes: u64,
}
impl CoordinatorRegistryBudget {
    pub fn validate(&self) -> Result<(), CodecError> {
        if self.max_lease_ms <= 0
            || [
                self.max_members,
                self.max_retired,
                self.max_credentials,
                self.max_bytes,
            ]
            .contains(&0)
            || self.members > self.max_members
            || self.retired > self.max_retired
            || self.credentials > self.max_credentials
            || self.bytes > self.max_bytes
            || self.credentials < self.members
            || self.credentials < self.retired
            || self.credentials
                > self
                    .members
                    .checked_add(self.retired)
                    .ok_or(CodecError::Bounds)?
            || ((self.members == 0 && self.retired == 0 && self.credentials == 0)
                != (self.bytes == 0))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        if revision == 0 && self.bytes != 0 {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::with_capacity(72);
        for value in [
            self.max_lease_ms as u64,
            self.max_members,
            self.max_retired,
            self.max_credentials,
            self.max_bytes,
            self.members,
            self.retired,
            self.credentials,
            self.bytes,
        ] {
            p.extend(value.to_be_bytes())
        }
        encode(
            Kind::CoordinatorRegistryBudget,
            revision,
            FEATURE_COORDINATOR,
            &p,
            72,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (rev, features, p) = decode(
            Kind::CoordinatorRegistryBudget,
            bytes,
            FEATURE_COORDINATOR,
            72,
        )?;
        if features != FEATURE_COORDINATOR {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let value = Self {
            max_lease_ms: c.u64()? as i64,
            max_members: c.u64()?,
            max_retired: c.u64()?,
            max_credentials: c.u64()?,
            max_bytes: c.u64()?,
            members: c.u64()?,
            retired: c.u64()?,
            credentials: c.u64()?,
            bytes: c.u64()?,
        };
        c.finish()?;
        if value.encode(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((rev, value))
    }
}
pub fn registry_budget_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([19, 1]);
    framed(&mut k, COORDINATOR_REGISTRY_SCOPE)?;
    Ok(k)
}
#[derive(Debug, Eq, PartialEq)]
pub enum CoordinatorRelativeValue {
    Member(CoordinatorMembershipCell),
    Retired(RetiredCoordinatorIdentity),
    Budget(CoordinatorRegistryBudget),
    Credential(CoordinatorCredentialIndex),
}
#[derive(Debug, Eq, PartialEq)]
pub struct CoordinatorRelativeRecord {
    pub revision: u64,
    pub scope_id: Vec<u8>,
    pub value: CoordinatorRelativeValue,
}
pub fn validate_coordinator_relative_record(
    auxiliary: bool,
    k: &[u8],
    bytes: &[u8],
) -> Result<CoordinatorRelativeRecord, CodecError> {
    let mut r = Cursor::new(k);
    let kind = r.u8()?;
    if r.u8()? != 1 {
        return Err(CodecError::Schema);
    }
    let scope = read_frame(&mut r, 128)?;
    if scope != COORDINATOR_REGISTRY_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    match (kind, auxiliary) {
        (17, false) => {
            let id = read_text(&mut r)?;
            r.finish()?;
            let (rev, cell) = CoordinatorMembershipCell::decode(bytes)?;
            if cell.member.fence.identity.coordinator_id != id {
                return Err(CodecError::Inconsistent);
            }
            Ok(CoordinatorRelativeRecord {
                revision: rev,
                scope_id: scope,
                value: CoordinatorRelativeValue::Member(cell),
            })
        }
        (18, true) => {
            let id = read_identity(&mut r)?;
            r.finish()?;
            let v = RetiredCoordinatorIdentity::decode(bytes)?;
            if v.fence.identity != id {
                return Err(CodecError::Inconsistent);
            }
            Ok(CoordinatorRelativeRecord {
                revision: v.retired_revision,
                scope_id: scope,
                value: CoordinatorRelativeValue::Retired(v),
            })
        }
        (19, false) => {
            r.finish()?;
            let (rev, v) = CoordinatorRegistryBudget::decode(bytes)?;
            Ok(CoordinatorRelativeRecord {
                revision: rev,
                scope_id: scope,
                value: CoordinatorRelativeValue::Budget(v),
            })
        }
        (20, true) => {
            let hash = read_frame(&mut r, 32)?;
            r.finish()?;
            let (rev, v) = CoordinatorCredentialIndex::decode(bytes)?;
            if hash != v.certificate_sha256 {
                return Err(CodecError::Inconsistent);
            }
            Ok(CoordinatorRelativeRecord {
                revision: rev,
                scope_id: scope,
                value: CoordinatorRelativeValue::Credential(v),
            })
        }
        _ => Err(CodecError::Kind),
    }
}
/// The original hard coordinator membership command identity. The actual
/// root actor certificate and enrollment revision are accepted only after
/// authentication and rechecked in Apply against the same selected group.
/// A registry lease never confers the singleton control-loop lease.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CoordinatorMembershipAction {
    Register {
        registration: CoordinatorRegistration,
        expected: Option<CoordinatorFence>,
        lease_millis: i64,
    },
    Renew {
        expected: CoordinatorFence,
        lease_millis: i64,
    },
    BeginDrain {
        expected: CoordinatorFence,
    },
    Retire {
        expected: CoordinatorFence,
    },
    MarkReady {
        expected: CoordinatorFence,
        baseline: crate::coordinator::cache::CoordinatorCacheBaseline,
    },
    CommitInvalidation {
        expected: CoordinatorFence,
        progress: crate::coordinator::cache::CoordinatorInvalidationProgress,
    },
}
impl CoordinatorMembershipAction {
    pub fn actor(&self) -> &CoordinatorIdentity {
        match self {
            Self::Register { registration, .. } => &registration.identity,
            Self::Renew { expected, .. }
            | Self::BeginDrain { expected }
            | Self::Retire { expected }
            | Self::MarkReady { expected, .. }
            | Self::CommitInvalidation { expected, .. } => &expected.identity,
        }
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Register {
                registration,
                expected,
                lease_millis,
            } => {
                if *lease_millis <= 0
                    || expected.as_ref().is_some_and(|f| {
                        f.identity.coordinator_id != registration.identity.coordinator_id
                    })
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                append_registration(registration, p)?;
                match expected {
                    None => p.push(0),
                    Some(f) => {
                        p.push(1);
                        append_fence(f, p)?
                    }
                }
                p.extend(lease_millis.to_be_bytes());
            }
            Self::Renew {
                expected,
                lease_millis,
            } => {
                if *lease_millis <= 0 {
                    return Err(CodecError::Bounds);
                }
                p.push(2);
                append_fence(expected, p)?;
                p.extend(lease_millis.to_be_bytes());
            }
            Self::BeginDrain { expected } => {
                p.push(3);
                append_fence(expected, p)?;
            }
            Self::Retire { expected } => {
                p.push(4);
                append_fence(expected, p)?;
            }
            Self::MarkReady { expected, baseline } => {
                p.push(5);
                append_fence(expected, p)?;
                baseline.append(p)?;
            }
            Self::CommitInvalidation { expected, progress } => {
                p.push(6);
                append_fence(expected, p)?;
                progress.append(p)?;
            }
        }
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = match c.u8()? {
            1 => Self::Register {
                registration: read_registration(c)?,
                expected: if bool_byte(c)? {
                    Some(read_fence(c)?)
                } else {
                    None
                },
                lease_millis: c.u64()? as i64,
            },
            2 => Self::Renew {
                expected: read_fence(c)?,
                lease_millis: c.u64()? as i64,
            },
            3 => Self::BeginDrain {
                expected: read_fence(c)?,
            },
            4 => Self::Retire {
                expected: read_fence(c)?,
            },
            5 => Self::MarkReady {
                expected: read_fence(c)?,
                baseline: crate::coordinator::cache::CoordinatorCacheBaseline::read(c)?,
            },
            6 => Self::CommitInvalidation {
                expected: read_fence(c)?,
                progress: crate::coordinator::cache::CoordinatorInvalidationProgress::read(c)?,
            },
            _ => return Err(CodecError::Kind),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoordinatorMembershipIntent {
    pub operation_id: Vec<u8>,
    pub certificate_sha256: [u8; 32],
    pub enrollment_revision: u64,
    pub absolute_deadline: InstantValue,
    pub action: CoordinatorMembershipAction,
}
impl CoordinatorMembershipIntent {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        if self.certificate_sha256 == [0; 32] || self.enrollment_revision == 0 {
            return Err(CodecError::Bounds);
        }
        framed(p, &self.operation_id)?;
        p.extend(self.certificate_sha256);
        p.extend(self.enrollment_revision.to_be_bytes());
        self.absolute_deadline.append(p);
        self.action.append(p)
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            operation_id: read_frame(c, 128)?,
            certificate_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            enrollment_revision: c.u64()?,
            absolute_deadline: InstantValue::read(c)?,
            action: CoordinatorMembershipAction::read(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        let mut p = b"PANGROVA-META-COORDINATOR-MEMBERSHIP-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CoordinatorMembershipCommand {
    pub route: MetaScopeRoute,
    pub canonical_intent: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub observed_at: InstantValue,
    pub activation_version: u64,
    pub archive_evidence: Option<crate::receipt::archive::retention::ArchiveAdmissionEvidence>,
}
impl CoordinatorMembershipCommand {
    pub const REQUIRED_FEATURES: u64 = FEATURE_COORDINATOR
        | crate::receipt::archive::retention::FEATURE_ARCHIVE
        | crate::root::directory::FEATURE_ROOT_DIRECTORY;
    pub fn from_intent(
        intent: &CoordinatorMembershipIntent,
        route: MetaScopeRoute,
        observed_at: InstantValue,
        activation_version: u64,
        archive_evidence: Option<crate::receipt::archive::retention::ArchiveAdmissionEvidence>,
    ) -> Result<Self, CodecError> {
        let mut canonical_intent = Vec::new();
        intent.append(&mut canonical_intent)?;
        let v = Self {
            route,
            canonical_intent,
            intent_sha256: intent.digest()?,
            observed_at,
            activation_version,
            archive_evidence,
        };
        v.intent()?;
        Ok(v)
    }
    pub fn intent(&self) -> Result<CoordinatorMembershipIntent, CodecError> {
        let mut c = Cursor::new(&self.canonical_intent);
        let v = CoordinatorMembershipIntent::read(&mut c)?;
        c.finish()?;
        let mut exact = Vec::new();
        v.append(&mut exact)?;
        self.route.validate()?;
        self.observed_at.validate_micros()?;
        if self.route.scope_id != COORDINATOR_REGISTRY_SCOPE
            || self.activation_version == 0
            || self.observed_at >= v.absolute_deadline
            || exact != self.canonical_intent
            || v.digest()? != self.intent_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.intent()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        framed(&mut p, &self.canonical_intent)?;
        p.extend(self.intent_sha256);
        self.observed_at.append(&mut p);
        crate::receipt::archive::retention::ArchiveAdmissionEvidence::append_optional(
            self.archive_evidence.as_ref(),
            &mut p,
            max,
        )?;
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
            canonical_intent: read_frame(&mut c, MAX_COORDINATOR_RECORD_PAYLOAD)?,
            intent_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            observed_at: InstantValue::read(&mut c)?,
            archive_evidence:
                crate::receipt::archive::retention::ArchiveAdmissionEvidence::read_optional(
                    &mut c, max,
                )?,
            activation_version,
        };
        c.finish()?;
        v.intent()?;
        Ok(v)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CoordinatorMembershipRejection {
    PermissionDenied,
    StaleRoute,
    ClockRegression,
    Conflict,
    Fenced,
    InvalidTransition,
    Capacity,
    BaselineSuperseded,
}
/// Immutable exact membership receipt. Full static digest and revision are
/// distinct from registration payload and current lease state. This receipt
/// records the original result, never an assertion of present liveness.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CoordinatorMembershipReceipt {
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub absolute_deadline: InstantValue,
    pub applied_revision: u64,
    pub fence: CoordinatorFence,
    pub lifecycle: CoordinatorLifecycle,
    pub static_sha256: [u8; 32],
    pub static_revision: u64,
    pub expires_at: InstantValue,
    pub member_version: i64,
}
impl CoordinatorMembershipReceipt {
    pub fn from_member(
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
        absolute_deadline: InstantValue,
        applied_revision: u64,
        member: &CoordinatorMember,
    ) -> Result<Self, CodecError> {
        let v = Self {
            operation_id,
            intent_sha256,
            absolute_deadline,
            applied_revision,
            fence: member.fence.clone(),
            lifecycle: member.lifecycle,
            static_sha256: member.registration.digest()?,
            static_revision: member.registration_revision,
            expires_at: member.expires_at,
            member_version: member.version,
        };
        v.encode(1024)?;
        Ok(v)
    }
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        self.expires_at.validate_micros()?;
        if self.applied_revision == 0
            || self.static_revision == 0
            || self.static_revision > self.applied_revision
            || self.member_version <= 0
            || [self.intent_sha256, self.static_sha256].contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(&mut p);
        append_fence(&self.fence, &mut p)?;
        p.push(match self.lifecycle {
            CoordinatorLifecycle::Registered => 1,
            CoordinatorLifecycle::Ready => 2,
            CoordinatorLifecycle::Draining => 3,
            CoordinatorLifecycle::Retired => 4,
        });
        p.extend(self.static_sha256);
        p.extend(self.static_revision.to_be_bytes());
        self.expires_at.append(&mut p);
        p.extend(self.member_version.to_be_bytes());
        encode(
            Kind::CoordinatorReceipt,
            self.applied_revision,
            FEATURE_COORDINATOR,
            &p,
            max,
        )
    }
    pub fn decode(bytes: &[u8], max: usize) -> Result<Self, CodecError> {
        let (rev, f, p) = decode(Kind::CoordinatorReceipt, bytes, FEATURE_COORDINATOR, max)?;
        if f != FEATURE_COORDINATOR {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            operation_id: read_frame(&mut c, 128)?,
            intent_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            absolute_deadline: InstantValue::read(&mut c)?,
            applied_revision: rev,
            fence: read_fence(&mut c)?,
            lifecycle: match c.u8()? {
                1 => CoordinatorLifecycle::Registered,
                2 => CoordinatorLifecycle::Ready,
                3 => CoordinatorLifecycle::Draining,
                4 => CoordinatorLifecycle::Retired,
                _ => return Err(CodecError::NonCanonical),
            },
            static_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            static_revision: c.u64()?,
            expires_at: InstantValue::read(&mut c)?,
            member_version: c.u64()? as i64,
        };
        c.finish()?;
        if v.encode(max)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn t(s: i64) -> InstantValue {
        InstantValue {
            epoch_second: s,
            nano: 0,
        }
    }
    fn route(scope: &[u8]) -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"system-group".to_vec(),
            scope_id: scope.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 9,
        }
    }
    fn reg(id: &str, inc: &str) -> CoordinatorRegistration {
        CoordinatorRegistration {
            identity: CoordinatorIdentity {
                coordinator_id: id.into(),
                incarnation: inc.into(),
            },
            host: "host".into(),
            http_port: 8080,
            capabilities: None,
        }
    }
    fn policy() -> CoordinatorPolicy {
        CoordinatorPolicy {
            max_lease_ms: 60_000,
        }
    }
    fn ready(id: &str, inc: &str) -> CoordinatorMember {
        let r = register(
            &route(COORDINATOR_REGISTRY_SCOPE),
            None,
            None,
            reg(id, inc),
            false,
            t(1),
            30_000,
            policy(),
            1,
        )
        .unwrap()
        .member;
        let b = VerifiedInvalidationBaseline {
            fence: r.fence.clone(),
            registration_sha256: r.registration.digest().unwrap(),
            registration_revision: r.registration_revision,
            position: CoordinatorInvalidationMark::Position(crate::watch::WatchPosition {
                sequence: 5,
                log: crate::storage::PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 5,
                },
            }),
            baseline_applied_revision: 6,
        };
        mark_ready(&r, &r.fence, t(2), &b).unwrap()
    }
    #[test]
    fn two_active_queries_singleton_role_separate() {
        let a = ready("a", "i1");
        let b = ready("b", "i2");
        let control = ControlLoopObservation {
            holder: a.fence.identity.clone(),
            epoch: 7,
            expires_at: t(20),
        };
        let r = route(b"original-owner-scope");
        for m in [&a, &b] {
            let actor = VerifiedCoordinatorActor {
                fence: m.fence.clone(),
                membership_route: route(COORDINATOR_REGISTRY_SCOPE),
                authorized_route: r.clone(),
            };
            assert!(check_actor(
                m,
                &actor,
                &route(COORDINATOR_REGISTRY_SCOPE),
                &r,
                t(3),
                CoordinatorPurpose::NewQuery,
                Some(&control)
            )
            .is_ok());
            assert!(check_actor(
                m,
                &actor,
                &route(COORDINATOR_REGISTRY_SCOPE),
                &r,
                t(3),
                CoordinatorPurpose::ExistingExecutionRead,
                Some(&control)
            )
            .is_ok());
            assert_eq!(
                check_actor(
                    m,
                    &actor,
                    &route(COORDINATOR_REGISTRY_SCOPE),
                    &r,
                    t(3),
                    CoordinatorPurpose::SingletonControl,
                    Some(&control)
                )
                .is_ok(),
                m == &a
            );
        }
        assert_eq!(
            project_snapshot(&a, Some(&control), t(3)).unwrap().role,
            ControlRole::Leader
        );
        assert_eq!(
            project_snapshot(&b, Some(&control), t(3)).unwrap().role,
            ControlRole::Standby
        );
    }
    #[test]
    fn replacement_must_observe_the_current_lease_even_when_the_fence_is_unchanged() {
        let route = route(COORDINATOR_REGISTRY_SCOPE);
        let registered = register(
            &route,
            None,
            None,
            reg("a", "i1"),
            false,
            t(1),
            30_000,
            policy(),
            1,
        )
        .unwrap()
        .member;
        let active = ready("a", "i1");
        let draining = begin_drain(&active, &active.fence, t(3)).unwrap();
        for old in [registered, active, draining] {
            let replace = |expected: &CoordinatorFence, current: &CoordinatorMember, now| {
                register(
                    &route,
                    Some(current),
                    Some(expected),
                    reg("a", "i2"),
                    false,
                    now,
                    30_000,
                    policy(),
                    10,
                )
            };
            assert!(replace(&old.fence, &old, t(4)).is_err());
            let renewed = renew(&old, &old.fence, t(5), 30_000, policy()).unwrap();
            assert_eq!(renewed.fence, old.fence);
            assert!(old.expires_at < renewed.expires_at);
            assert!(replace(&old.fence, &renewed, old.expires_at).is_err());
            let mut stale = old.fence.clone();
            stale.token += 1;
            assert!(replace(&stale, &renewed, renewed.expires_at).is_err());
            let next = replace(&old.fence, &renewed, renewed.expires_at).unwrap();
            assert_eq!(next.displaced, Some(old.fence));
            assert_eq!(next.member.lifecycle, CoordinatorLifecycle::Registered);
            assert_eq!(next.member.version, renewed.version + 1);
            assert!(!next.member.invalidation_qualified);
        }
    }

    #[test]
    fn replacement_preserves_watermark_not_readiness() {
        let old = ready("a", "i1");
        let old = update_invalidation(
            &old,
            &old.fence,
            t(3),
            CoordinatorInvalidationMark::Position(crate::watch::WatchPosition {
                sequence: 12,
                log: crate::storage::PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 12,
                },
            }),
        )
        .unwrap();
        let draining = begin_drain(&old, &old.fence, t(3)).unwrap();
        let old = unregister(&draining, &draining.fence, t(3)).unwrap();
        assert!(t(4) < old.expires_at);
        let p = register(
            &route(COORDINATOR_REGISTRY_SCOPE),
            Some(&old),
            Some(&old.fence),
            reg("a", "i2"),
            false,
            t(4),
            30_000,
            policy(),
            4,
        )
        .unwrap();
        assert_eq!(p.displaced, Some(old.fence.clone()));
        assert_eq!(p.member.invalidation_watermark(), Some(12));
        assert!(!p.member.invalidation_qualified);
        let r = route(b"query-scope");
        let stale = VerifiedCoordinatorActor {
            fence: old.fence.clone(),
            membership_route: route(COORDINATOR_REGISTRY_SCOPE),
            authorized_route: r.clone(),
        };
        assert!(check_actor(
            &p.member,
            &stale,
            &route(COORDINATOR_REGISTRY_SCOPE),
            &r,
            t(5),
            CoordinatorPurpose::NewQuery,
            None
        )
        .is_err());
        let wrong = VerifiedInvalidationBaseline {
            fence: p.member.fence.clone(),
            registration_sha256: p.member.registration.digest().unwrap(),
            registration_revision: p.member.registration_revision,
            position: CoordinatorInvalidationMark::Position(crate::watch::WatchPosition {
                sequence: 11,
                log: crate::storage::PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 11,
                },
            }),
            baseline_applied_revision: 20,
        };
        assert!(mark_ready(&p.member, &p.member.fence, t(5), &wrong).is_err());
        // A previously used incarnation remains fenced after the successor expires.
        for now in [t(5), p.member.expires_at] {
            assert!(register(
                &route(COORDINATOR_REGISTRY_SCOPE),
                Some(&p.member),
                Some(&p.member.fence),
                reg("a", "i1"),
                true,
                now,
                30_000,
                policy(),
                5
            )
            .is_err());
        }
    }
    #[test]
    fn drain_retire_and_expiry_not_physical_exit() {
        let m = ready("a", "i1");
        let drain = begin_drain(&m, &m.fence, t(3)).unwrap();
        let r = route(b"query-scope");
        let actor = VerifiedCoordinatorActor {
            fence: drain.fence.clone(),
            membership_route: route(COORDINATOR_REGISTRY_SCOPE),
            authorized_route: r.clone(),
        };
        assert!(check_actor(
            &drain,
            &actor,
            &route(COORDINATOR_REGISTRY_SCOPE),
            &r,
            t(4),
            CoordinatorPurpose::NewQuery,
            None
        )
        .is_err());
        assert!(check_actor(
            &drain,
            &actor,
            &route(COORDINATOR_REGISTRY_SCOPE),
            &r,
            t(4),
            CoordinatorPurpose::ExistingExecutionRead,
            None
        )
        .is_ok());
        let retired = unregister(&drain, &drain.fence, t(4)).unwrap();
        assert_eq!(retired.operational_status(), OperationalStatus::Offline);
        assert_eq!(
            project_snapshot(&retired, None, t(5)).unwrap().role,
            ControlRole::Stopped
        );
        assert!(renew(&retired, &retired.fence, t(5), 30_000, policy()).is_err());
        assert!(renew(&m, &m.fence, t(31), 30_000, policy()).is_err());
        assert!(check_actor(
            &retired,
            &actor,
            &route(COORDINATOR_REGISTRY_SCOPE),
            &r,
            t(5),
            CoordinatorPurpose::ExistingExecutionRead,
            None
        )
        .is_err());
    }
    #[test]
    fn no_other_registry_scope_or_wrong_epoch_or_watermark_regression() {
        assert!(register(
            &route(b"wrong"),
            None,
            None,
            reg("a", "i1"),
            false,
            t(1),
            30_000,
            policy(),
            1
        )
        .is_err());
        let m = ready("a", "i1");
        let r = route(b"scope");
        let mut a = VerifiedCoordinatorActor {
            fence: m.fence.clone(),
            membership_route: route(COORDINATOR_REGISTRY_SCOPE),
            authorized_route: r.clone(),
        };
        a.authorized_route.authority_epoch = 8;
        assert!(check_actor(
            &m,
            &a,
            &route(COORDINATOR_REGISTRY_SCOPE),
            &r,
            t(3),
            CoordinatorPurpose::NewQuery,
            None
        )
        .is_err());
        a.authorized_route = r.clone();
        a.authorized_route.scope_id = b"other".to_vec();
        assert!(check_actor(
            &m,
            &a,
            &route(COORDINATOR_REGISTRY_SCOPE),
            &r,
            t(3),
            CoordinatorPurpose::ExistingExecutionRead,
            None
        )
        .is_err());
        let member_route = route(COORDINATOR_REGISTRY_SCOPE);
        for wrong in [
            MetaScopeRoute {
                cluster_incarnation: b"foreign".to_vec(),
                ..r.clone()
            },
            MetaScopeRoute {
                group_id: b"wrong-group".to_vec(),
                ..r.clone()
            },
            MetaScopeRoute {
                owner_epoch: r.owner_epoch + 1,
                ..r.clone()
            },
            MetaScopeRoute {
                directory_revision: r.directory_revision + 1,
                ..r.clone()
            },
        ] {
            a.authorized_route = wrong;
            assert!(check_actor(
                &m,
                &a,
                &member_route,
                &r,
                t(3),
                CoordinatorPurpose::NewQuery,
                None
            )
            .is_err());
        }
        a.authorized_route = r.clone();
        for wrong in [
            MetaScopeRoute {
                cluster_incarnation: b"foreign".to_vec(),
                ..member_route.clone()
            },
            MetaScopeRoute {
                group_id: b"wrong-group".to_vec(),
                ..member_route.clone()
            },
            MetaScopeRoute {
                owner_epoch: member_route.owner_epoch + 1,
                ..member_route.clone()
            },
            MetaScopeRoute {
                directory_revision: member_route.directory_revision + 1,
                ..member_route.clone()
            },
            MetaScopeRoute {
                authority_epoch: member_route.authority_epoch + 1,
                ..member_route.clone()
            },
        ] {
            a.membership_route = wrong;
            assert!(check_actor(
                &m,
                &a,
                &member_route,
                &r,
                t(3),
                CoordinatorPurpose::NewQuery,
                None
            )
            .is_err());
        }
        a.membership_route = member_route.clone();
        let foreign = MetaScopeRoute {
            cluster_incarnation: b"foreign".to_vec(),
            ..r.clone()
        };
        a.authorized_route = foreign.clone();
        assert!(check_actor(
            &m,
            &a,
            &member_route,
            &foreign,
            t(3),
            CoordinatorPurpose::NewQuery,
            None
        )
        .is_err());
        assert!(update_invalidation(
            &m,
            &m.fence,
            t(3),
            CoordinatorInvalidationMark::Position(crate::watch::WatchPosition {
                sequence: 4,
                log: crate::storage::PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 4
                }
            })
        )
        .is_err());
        assert!(renew(&m, &m.fence, t(0), 30_000, policy()).is_err());
    }
    #[test]
    fn same_process_static_aba_cannot_reuse_old_readiness_proof() {
        let a = ready("a", "i1");
        let old = VerifiedInvalidationBaseline {
            fence: a.fence.clone(),
            registration_sha256: a.registration.digest().unwrap(),
            registration_revision: a.registration_revision,
            position: CoordinatorInvalidationMark::Position(crate::watch::WatchPosition {
                sequence: 5,
                log: crate::storage::PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 5,
                },
            }),
            baseline_applied_revision: 6,
        };
        let r = route(COORDINATOR_REGISTRY_SCOPE);
        let mut changed = a.registration.clone();
        changed.host = "other-host".into();
        let b = register(
            &r,
            Some(&a),
            Some(&a.fence),
            changed,
            false,
            t(3),
            30_000,
            policy(),
            7,
        )
        .unwrap()
        .member;
        let restored = register(
            &r,
            Some(&b),
            Some(&b.fence),
            a.registration.clone(),
            false,
            t(4),
            30_000,
            policy(),
            8,
        )
        .unwrap()
        .member;
        assert_eq!(restored.fence, a.fence);
        assert_eq!(
            restored.registration.digest().unwrap(),
            old.registration_sha256
        );
        assert_eq!(restored.registration_revision, 8);
        assert!(!restored.invalidation_qualified);
        assert!(mark_ready(&restored, &restored.fence, t(5), &old).is_err());
        let stale = VerifiedInvalidationBaseline {
            registration_revision: 8,
            ..old.clone()
        };
        assert!(mark_ready(&restored, &restored.fence, t(5), &stale).is_err());
        let fresh = VerifiedInvalidationBaseline {
            registration_revision: 8,
            baseline_applied_revision: 8,
            ..old
        };
        let current = mark_ready(&restored, &restored.fence, t(5), &fresh).unwrap();
        assert!(current.invalidation_qualified);
        assert_eq!(
            renew(&current, &current.fence, t(6), 30_000, policy())
                .unwrap()
                .registration_revision,
            8
        );
    }

    #[test]
    fn actual_persisted_coordinator_cell_scope_credential_and_clock() {
        let member = ready("a", "i1");
        let cell = CoordinatorMembershipCell {
            member: member.clone(),
            enrollment: CoordinatorEnrollment {
                cluster_incarnation: b"cluster".to_vec(),
                authority_epoch: 9,
                enrollment_revision: 5,
                certificate_sha256: [3; 32],
            },
        };
        let bytes = cell.encode(8).unwrap();
        assert_eq!(
            CoordinatorMembershipCell::decode(&bytes).unwrap(),
            (8, cell.clone())
        );
        assert!(cell
            .enrollment
            .require_current_credential(&route(COORDINATOR_REGISTRY_SCOPE), [3; 32])
            .is_ok());
        assert!(cell
            .enrollment
            .require_current_credential(&route(COORDINATOR_REGISTRY_SCOPE), [4; 32])
            .is_err());
        let bad = MetaScopeRoute {
            cluster_incarnation: b"other".to_vec(),
            ..route(COORDINATOR_REGISTRY_SCOPE)
        };
        assert!(cell
            .enrollment
            .require_current_credential(&bad, [3; 32])
            .is_err());
        assert!(cell.require_clock_floor(t(2)).is_ok());
        assert!(cell.require_clock_floor(t(0)).is_err());
        assert!(cell.encode(0).is_err());
        let key = member_key(1, "a").unwrap();
        assert_eq!(
            validate_coordinator_relative_record(false, &key[9..], &bytes)
                .unwrap()
                .revision,
            8
        );
        let wrong = member_key(1, "other").unwrap();
        assert!(validate_coordinator_relative_record(false, &wrong[9..], &bytes).is_err());
        let mut tampered = bytes.clone();
        tampered[30] ^= 1;
        assert!(CoordinatorMembershipCell::decode(&tampered).is_err());
        let retired = RetiredCoordinatorIdentity {
            fence: member.fence.clone(),
            certificate_sha256: [3; 32],
            retired_revision: 9,
        };
        let tombstone = retired.encode().unwrap();
        let key = retired_key(1, &member.fence.identity).unwrap();
        assert_eq!(
            validate_coordinator_relative_record(true, &key[9..], &tombstone)
                .unwrap()
                .revision,
            9
        );
        assert!(validate_coordinator_relative_record(false, &key[9..], &tombstone).is_err());
    }

    #[test]
    fn actual_credential_index_exact_current_and_retired_nonreuse() {
        let member = ready("a", "i1");
        let cell = CoordinatorMembershipCell {
            member: member.clone(),
            enrollment: CoordinatorEnrollment {
                cluster_incarnation: b"cluster".to_vec(),
                authority_epoch: 9,
                enrollment_revision: 5,
                certificate_sha256: [3; 32],
            },
        };
        let index = CoordinatorCredentialIndex {
            certificate_sha256: [3; 32],
            fence: member.fence,
            retired: false,
        };
        let bytes = index.encode(8).unwrap();
        assert_eq!(
            CoordinatorCredentialIndex::decode(&bytes).unwrap(),
            (8, index.clone())
        );
        let k = credential_key(1, [3; 32]).unwrap();
        assert_eq!(
            validate_coordinator_relative_record(true, &k[9..], &bytes)
                .unwrap()
                .revision,
            8
        );
        assert!(index
            .require_current(&cell, &route(COORDINATOR_REGISTRY_SCOPE), [3; 32])
            .is_ok());
        assert!(CoordinatorCredentialIndex {
            retired: true,
            ..index.clone()
        }
        .require_current(&cell, &route(COORDINATOR_REGISTRY_SCOPE), [3; 32])
        .is_err());
        assert!(index
            .require_current(&cell, &route(COORDINATOR_REGISTRY_SCOPE), [4; 32])
            .is_err());
    }

    #[test]
    fn deterministic_coordinator_budget_explicit_empty_and_exact_occupancy() {
        let b = CoordinatorRegistryBudget {
            max_lease_ms: 60_000,
            max_members: 32,
            max_retired: 64,
            max_credentials: 96,
            max_bytes: 1_000_000,
            members: 0,
            retired: 0,
            credentials: 0,
            bytes: 0,
        };
        let empty = b.encode(0).unwrap();
        let key = registry_budget_key(1).unwrap();
        assert!(
            matches!(validate_coordinator_relative_record(false,&key[9..],&empty).unwrap().value,CoordinatorRelativeValue::Budget(v) if v==b)
        );
        let occupied = CoordinatorRegistryBudget {
            members: 1,
            credentials: 1,
            bytes: 1000,
            ..b.clone()
        };
        assert!(occupied.encode(0).is_err());
        assert_eq!(
            CoordinatorRegistryBudget::decode(&occupied.encode(3).unwrap())
                .unwrap()
                .1,
            occupied
        );
        assert!(CoordinatorRegistryBudget {
            credentials: 0,
            ..occupied
        }
        .encode(3)
        .is_err());
    }
}

#[cfg(test)]
mod membership_command_tests {
    use super::*;
    use crate::{
        command::TypedCommand,
        state::{decode_operation_receipt, operation_receipt_storage_bytes, OperationReceipt},
    };
    fn instant(second: i64) -> InstantValue {
        InstantValue {
            epoch_second: second,
            nano: 0,
        }
    }
    fn route() -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: COORDINATOR_REGISTRY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 10,
            authority_epoch: 1,
        }
    }
    fn registration(inc: &str) -> CoordinatorRegistration {
        CoordinatorRegistration {
            identity: CoordinatorIdentity {
                coordinator_id: "coordinator".into(),
                incarnation: inc.into(),
            },
            host: "host".into(),
            http_port: 8080,
            capabilities: None,
        }
    }
    fn intent(action: CoordinatorMembershipAction) -> CoordinatorMembershipIntent {
        CoordinatorMembershipIntent {
            operation_id: b"operation".to_vec(),
            certificate_sha256: [1; 32],
            enrollment_revision: 11,
            absolute_deadline: instant(30),
            action,
        }
    }
    #[test]
    fn membership_command_exact_scope_and_four_action_tags() {
        let route = route();
        let registration = registration("one");
        let first = register(
            &route,
            None,
            None,
            registration.clone(),
            false,
            instant(10),
            5000,
            CoordinatorPolicy {
                max_lease_ms: 10000,
            },
            12,
        )
        .unwrap()
        .member;
        for action in [
            CoordinatorMembershipAction::Register {
                registration,
                expected: None,
                lease_millis: 5000,
            },
            CoordinatorMembershipAction::Renew {
                expected: first.fence.clone(),
                lease_millis: 5000,
            },
            CoordinatorMembershipAction::BeginDrain {
                expected: first.fence.clone(),
            },
            CoordinatorMembershipAction::Retire {
                expected: first.fence.clone(),
            },
        ] {
            let i = intent(action);
            let c =
                CoordinatorMembershipCommand::from_intent(&i, route.clone(), instant(12), 1, None)
                    .unwrap();
            let outer = TypedCommand::CoordinatorMembership(c.clone());
            let bytes = outer.encode_payload(65536).unwrap();
            assert_eq!(&bytes[..2], &15u16.to_be_bytes());
            assert_eq!(
                TypedCommand::decode_payload(&bytes, outer.required_features(), 1, 65536).unwrap(),
                outer
            );
            assert!(TypedCommand::decode_payload(&bytes, FEATURE_COORDINATOR, 1, 65536).is_err());
            let mut bad = c.clone();
            bad.route.scope_id = b"wrong".to_vec();
            assert!(bad.intent().is_err());
            let mut bad = c;
            bad.observed_at = i.absolute_deadline;
            assert!(bad.intent().is_err());
        }
    }
    #[test]
    fn exact_coordinator_receipt_immutable_and_foreign_scope_rejected() {
        let route = route();
        let member = register(
            &route,
            None,
            None,
            registration("one"),
            false,
            instant(10),
            5000,
            CoordinatorPolicy {
                max_lease_ms: 10000,
            },
            12,
        )
        .unwrap()
        .member;
        let receipt = CoordinatorMembershipReceipt::from_member(
            b"operation".to_vec(),
            [3; 32],
            instant(30),
            12,
            &member,
        )
        .unwrap();
        let original = OperationReceipt::CoordinatorMembership(receipt.clone());
        assert_eq!(
            decode_operation_receipt(&original.encode(4096).unwrap(), 4096, 8).unwrap(),
            original
        );
        assert!(
            operation_receipt_storage_bytes(COORDINATOR_REGISTRY_SCOPE, &original, 4096).is_ok()
        );
        assert!(operation_receipt_storage_bytes(
            crate::worker::WORKER_REGISTRY_SCOPE,
            &original,
            4096
        )
        .is_err());
        let next = renew(
            &member,
            &member.fence,
            instant(11),
            5000,
            CoordinatorPolicy {
                max_lease_ms: 10000,
            },
        )
        .unwrap();
        assert!(next.expires_at > receipt.expires_at);
        assert_eq!(receipt.static_revision, next.registration_revision);
        let mut invalid = receipt;
        invalid.static_revision = 13;
        assert!(invalid.encode(4096).is_err());
    }
    #[test]
    fn replacement_requires_exact_prior_fence_and_new_identity() {
        let route = route();
        let first = register(
            &route,
            None,
            None,
            registration("one"),
            false,
            instant(10),
            5000,
            CoordinatorPolicy {
                max_lease_ms: 10000,
            },
            12,
        )
        .unwrap()
        .member;
        let bad = CoordinatorMembershipAction::Register {
            registration: CoordinatorRegistration {
                identity: CoordinatorIdentity {
                    coordinator_id: "other".into(),
                    incarnation: "two".into(),
                },
                host: "host".into(),
                http_port: 8080,
                capabilities: None,
            },
            expected: Some(first.fence.clone()),
            lease_millis: 5000,
        };
        assert!(intent(bad).digest().is_err());
        let plan = register(
            &route,
            Some(&first),
            Some(&first.fence),
            registration("two"),
            false,
            first.expires_at,
            5000,
            CoordinatorPolicy {
                max_lease_ms: 10000,
            },
            13,
        )
        .unwrap();
        assert_eq!(plan.displaced, Some(first.fence));
        assert_eq!(plan.member.fence.generation, 2);
        assert_eq!(plan.member.lifecycle, CoordinatorLifecycle::Registered);
        assert!(!plan.member.invalidation_qualified);
    }
}
