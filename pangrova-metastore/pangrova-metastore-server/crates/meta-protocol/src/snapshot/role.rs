//! Exact same-group original snapshot/archive admin role. Root certificate
//! enrollment is authentication, not target-scope permission. This role is
//! materialized only by an original current authenticated Administrator whose
//! actual root and target directory facts are co-located in the selected group.
//! Cross-group delegation requires a separately proven original protocol.
use crate::scope::recovery::slots::{RecoveryAttemptIdentity, ScopedArchiveAuthority};
use crate::{
    command::{framed, opaque, read_frame, InstantValue, MetaScopeRoute},
    receipt::archive::transfer::ArchiveActor,
    root::directory::{
        GroupDescriptor, RootActorEnrollment, RootActorRole, RouteState, ScopeRoute,
        ROOT_DIRECTORY_SCOPE,
    },
    snapshot::grant::{SnapshotInstallGrant, FEATURE_SNAPSHOT_INSTALL_GRANT},
    state::{generation_prefix, AnchorState, GroupPlacementIdentity},
    storage::{self, CodecError, Cursor, Kind, PersistedLogId},
};
use meta_common::digest::sha256 as digest;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
const MAX_PAYLOAD: usize = 16 * 1024;
pub fn max_encoded_bytes() -> Result<usize, CodecError> {
    storage::max_encoded_envelope_bytes(MAX_PAYLOAD)
}
pub const INSTALL: u8 = 1;
pub const RETENTION: u8 = 2;
fn hash(r: &mut Cursor<'_>) -> Result<[u8; 32], CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn flag(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotArchiveAdminRole {
    pub route: MetaScopeRoute,
    pub credential_sha256: [u8; 32],
    pub actor: ArchiveActor,
    pub root_route_sha256: [u8; 32],
    pub target_route_sha256: [u8; 32],
    pub group_sha256: [u8; 32],
    pub root_actor_sha256: [u8; 32],
    pub root_membership: PersistedLogId,
    pub issued_at: PersistedLogId,
    pub last_change: PersistedLogId,
    pub last_intent_sha256: [u8; 32],
    pub epoch: u64,
    pub capabilities: u8,
    pub issued_clock: InstantValue,
    pub expires_at: InstantValue,
    pub active: bool,
}
impl SnapshotArchiveAdminRole {
    fn payload(&self) -> Result<Vec<u8>, CodecError> {
        self.route.validate()?;
        self.issued_clock.validate()?;
        self.expires_at.validate()?;
        if self.epoch == 0
            || self.issued_at.index == 0
            || !self.root_membership.at_or_before(self.issued_at)
            || !self.issued_at.at_or_before(self.last_change)
            || self.active && self.issued_at != self.last_change
            || self.capabilities == 0
            || self.capabilities & !(INSTALL | RETENTION) != 0
            || self.issued_clock.nano % 1000 != 0
            || self.expires_at.nano % 1000 != 0
            || self.expires_at <= self.issued_clock
            || [
                self.credential_sha256,
                self.root_route_sha256,
                self.target_route_sha256,
                self.group_sha256,
                self.root_actor_sha256,
                self.last_intent_sha256,
            ]
            .contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        p.extend(self.credential_sha256);
        self.actor.append(&mut p)?;
        for h in [
            self.root_route_sha256,
            self.target_route_sha256,
            self.group_sha256,
            self.root_actor_sha256,
        ] {
            p.extend(h)
        }
        self.root_membership.append_payload(&mut p);
        self.issued_at.append_payload(&mut p);
        self.last_change.append_payload(&mut p);
        p.extend(self.last_intent_sha256);
        p.extend(self.epoch.to_be_bytes());
        p.push(self.capabilities);
        self.issued_clock.append(&mut p);
        self.expires_at.append(&mut p);
        p.push(u8::from(self.active));
        if p.len() > MAX_PAYLOAD {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        storage::encode(
            Kind::SnapshotArchiveAdminRole,
            self.last_change.index,
            FEATURE_SNAPSHOT_INSTALL_GRANT,
            &self.payload()?,
            MAX_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, features, p) = storage::decode(
            Kind::SnapshotArchiveAdminRole,
            bytes,
            FEATURE_SNAPSHOT_INSTALL_GRANT,
            MAX_PAYLOAD,
        )?;
        if features != FEATURE_SNAPSHOT_INSTALL_GRANT {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let v = Self {
            route: MetaScopeRoute::read(&mut r)?,
            credential_sha256: hash(&mut r)?,
            actor: ArchiveActor::read(&mut r)?,
            root_route_sha256: hash(&mut r)?,
            target_route_sha256: hash(&mut r)?,
            group_sha256: hash(&mut r)?,
            root_actor_sha256: hash(&mut r)?,
            root_membership: PersistedLogId::read_payload(&mut r)?,
            issued_at: PersistedLogId::read_payload(&mut r)?,
            last_change: PersistedLogId::read_payload(&mut r)?,
            last_intent_sha256: hash(&mut r)?,
            epoch: r.u64()?,
            capabilities: r.u8()?,
            issued_clock: InstantValue::read(&mut r)?,
            expires_at: InstantValue::read(&mut r)?,
            active: flag(&mut r)?,
        };
        r.finish()?;
        if rev != v.last_change.index || v.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn require_current(
        &self,
        facts: &RootAdminFacts,
        route: &MetaScopeRoute,
        actor: &ArchiveActor,
        anchor: &AnchorState,
        credential: [u8; 32],
        cap: u8,
        prior: PersistedLogId,
        clock_floor: InstantValue,
        now: InstantValue,
    ) -> Result<(), CodecError> {
        self.payload()?;
        facts.require(route, credential, prior)?;
        self.require_role_fields(
            facts,
            route,
            actor,
            anchor,
            credential,
            cap,
            prior,
            clock_floor,
            now,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn require_role_fields(
        &self,
        facts: &RootAdminFacts,
        route: &MetaScopeRoute,
        actor: &ArchiveActor,
        anchor: &AnchorState,
        credential: [u8; 32],
        cap: u8,
        prior: PersistedLogId,
        clock_floor: InstantValue,
        now: InstantValue,
    ) -> Result<(), CodecError> {
        now.validate()?;
        clock_floor.validate()?;
        if !self.active
            || self.capabilities & cap != cap
            || cap == 0
            || self.route != *route
            || self.actor != *actor
            || self.credential_sha256 != credential
            || self.root_route_sha256 != facts.root_sha
            || self.target_route_sha256 != facts.target_sha
            || self.group_sha256 != facts.group_sha
            || self.root_actor_sha256 != facts.actor_sha
            || self.root_membership != facts.group.membership_log_id
            || !self.last_change.at_or_before(prior)
            || self.issued_clock > clock_floor
            || now.nano % 1000 != 0
            || now < clock_floor
            || now >= self.expires_at
            || self.expires_at > anchor.anchor.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        if facts.actor.logical_id != actor.owner_id
            || facts.actor.process_incarnation != actor.owner_incarnation
        {
            return Err(CodecError::Inconsistent);
        }
        actor.require_current(anchor, now)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn require_scoped_current(
        &self,
        facts: &RootAdminFacts,
        route: &MetaScopeRoute,
        actor: &ArchiveActor,
        anchor: &AnchorState,
        credential: [u8; 32],
        cap: u8,
        prior: PersistedLogId,
        clock_floor: InstantValue,
        now: InstantValue,
        witness: &ScopedArchiveAuthority,
        q: &crate::scope::recovery::release::ScopeRecoveryQualified,
        policy: &crate::receipt::archive::retention::ArchiveRetentionPolicy,
        budget: &crate::state::ReceiptBudget,
    ) -> Result<(), CodecError> {
        self.payload()?;
        facts.require_scoped(route, credential, prior, witness, q, policy, budget)?;
        if actor.execution_id != crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
            return Err(CodecError::Inconsistent);
        }
        self.require_role_fields(
            facts,
            route,
            actor,
            anchor,
            credential,
            cap,
            prior,
            clock_floor,
            now,
        )
    }
}
pub fn role_key(generation: u64, scope: &[u8]) -> Result<Vec<u8>, CodecError> {
    opaque(scope)?;
    let mut k = generation_prefix(generation)?;
    k.extend([29, 1]);
    framed(&mut k, scope)?;
    Ok(k)
}
pub fn validate_relative(
    aux: bool,
    k: &[u8],
    v: &[u8],
) -> Result<crate::scope::recovery::slots::RecoveryRoleSlots, CodecError> {
    if aux {
        return Err(CodecError::Kind);
    }
    let cell = crate::scope::recovery::slots::RecoveryRoleSlots::decode(v)?;
    let role = &cell
        .current
        .as_ref()
        .or(cell.pending.as_ref())
        .ok_or(CodecError::Inconsistent)?
        .record;
    if role_key(1, &role.route.scope_id)?.get(9..) != Some(k) {
        return Err(CodecError::Inconsistent);
    }
    Ok(cell)
}
/// Decoded from exact current original root directory typed records in one
/// pinned group. No external root read can construct a same-group mutation.
pub struct RootAdminFacts {
    pub root: ScopeRoute,
    pub target: ScopeRoute,
    pub group: GroupDescriptor,
    pub actor: RootActorEnrollment,
    pub root_sha: [u8; 32],
    pub target_sha: [u8; 32],
    pub group_sha: [u8; 32],
    pub actor_sha: [u8; 32],
}
impl RootAdminFacts {
    pub fn from_original(
        root: &[u8],
        target: &[u8],
        group: &[u8],
        actor: &[u8],
        prior: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let root_value = ScopeRoute::decode(root)?;
        let target_value = ScopeRoute::decode(target)?;
        let (group_id, g) = GroupDescriptor::decode(group)?;
        let (actor_id, a) = RootActorEnrollment::decode(actor)?;
        if root_value.directory_revision > prior.index
            || target_value.directory_revision > prior.index
            || actor_id > prior.index
            || group_id > prior.index
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self {
            root_sha: digest(root),
            target_sha: digest(target),
            group_sha: digest(group),
            actor_sha: digest(actor),
            root: root_value,
            target: target_value,
            group: g,
            actor: a,
        })
    }
    pub fn require(
        &self,
        route: &MetaScopeRoute,
        credential: [u8; 32],
        prior: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.require_authority(route, credential, prior, &route.scope_id)
    }
    fn require_authority(
        &self,
        route: &MetaScopeRoute,
        credential: [u8; 32],
        prior: PersistedLogId,
        required_scope: &[u8],
    ) -> Result<(), CodecError> {
        route.validate()?;
        self.group.validate()?;
        if self.root.stable_scope_id != ROOT_DIRECTORY_SCOPE
            || self.root.state != RouteState::Active
            || self.target.state != RouteState::Active
            || !self.root.permits_ordinary(&self.root.binding()?)?
            || !self.target.permits_ordinary(&self.target.binding()?)?
            || self.root.home_group_id != route.group_id
            || self.target.binding()? != *route
            || self.group.group_id != route.group_id
            || self.group.cluster_incarnation != route.cluster_incarnation
            || self.root.cluster_incarnation != route.cluster_incarnation
            || !self.group.membership_log_id.at_or_before(prior)
            || self.group.capability_set
                & (FEATURE_SNAPSHOT_INSTALL_GRANT | crate::root::directory::FEATURE_ROOT_DIRECTORY)
                != (FEATURE_SNAPSHOT_INSTALL_GRANT | crate::root::directory::FEATURE_ROOT_DIRECTORY)
            || !self.actor.active
            || self.actor.role != RootActorRole::Administrator
            || self.actor.cluster_incarnation != route.cluster_incarnation
            || self.actor.root_authority_epoch != self.root.authority_epoch
            || self.actor.certificate_sha256 != credential
            || self
                .actor
                .allowed_scopes
                .binary_search_by(|s| s.as_slice().cmp(required_scope))
                .is_err()
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_scoped(
        &self,
        route: &MetaScopeRoute,
        credential: [u8; 32],
        prior: PersistedLogId,
        witness: &ScopedArchiveAuthority,
        q: &crate::scope::recovery::release::ScopeRecoveryQualified,
        policy: &crate::receipt::archive::retention::ArchiveRetentionPolicy,
        budget: &crate::state::ReceiptBudget,
    ) -> Result<(), CodecError> {
        if route.scope_id == ROOT_DIRECTORY_SCOPE {
            return Err(CodecError::Inconsistent);
        }
        self.require_authority(route, credential, prior, ROOT_DIRECTORY_SCOPE)?;
        witness.require_current(q, &self.target, policy, budget, prior)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RoleAction {
    IssueFloorAdvance {
        attempt: crate::group::floor::advance::FloorAdvanceAttempt,
        actor: ArchiveActor,
        expires_at: InstantValue,
    },
    Issue {
        actor: ArchiveActor,
        capabilities: u8,
        expires_at: InstantValue,
    },
    IssueRecovery {
        attempt: RecoveryAttemptIdentity,
        actor: ArchiveActor,
        expires_at: InstantValue,
    },
    IssueScopedArchive {
        actor: ArchiveActor,
        capabilities: u8,
        expires_at: InstantValue,
        witness: ScopedArchiveAuthority,
        expected_policy_sha256: [u8; 32],
    },
    RevokeScopedArchive {
        witness: ScopedArchiveAuthority,
    },
    Revoke,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GrantAction {
    IssueFloorAdvance {
        attempt: crate::group::floor::advance::FloorAdvanceAttempt,
        maximum_target: PersistedLogId,
        expires_at: InstantValue,
    },
    Issue {
        maximum_target: PersistedLogId,
        expires_at: InstantValue,
    },
    IssueRecovery {
        attempt: RecoveryAttemptIdentity,
        maximum_target: PersistedLogId,
        expires_at: InstantValue,
    },
    IssueScopedArchive {
        maximum_target: PersistedLogId,
        expires_at: InstantValue,
        witness: ScopedArchiveAuthority,
    },
    RevokeScopedArchive {
        witness: ScopedArchiveAuthority,
    },
    Revoke,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RoleIntent {
    pub route: MetaScopeRoute,
    pub issuer_credential: [u8; 32],
    pub expected_role: Option<[u8; 32]>,
    pub deadline: InstantValue,
    pub action: RoleAction,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GrantIntent {
    pub route: MetaScopeRoute,
    pub target: GroupPlacementIdentity,
    pub actor: ArchiveActor,
    pub credential: [u8; 32],
    pub expected_role: [u8; 32],
    pub expected_grant: Option<[u8; 32]>,
    pub deadline: InstantValue,
    pub action: GrantAction,
}
fn opt(p: &mut Vec<u8>, v: Option<[u8; 32]>) {
    match v {
        None => p.push(0),
        Some(v) => {
            p.push(1);
            p.extend(v)
        }
    }
}
fn read_opt(r: &mut Cursor<'_>) -> Result<Option<[u8; 32]>, CodecError> {
    if flag(r)? {
        Ok(Some(hash(r)?))
    } else {
        Ok(None)
    }
}
fn deadline(valid: InstantValue, observed: InstantValue) -> Result<(), CodecError> {
    valid.validate()?;
    observed.validate()?;
    if observed.nano % 1000 != 0 || observed >= valid {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}
impl RoleIntent {
    fn bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        if self.issuer_credential == [0; 32] {
            return Err(CodecError::Bounds);
        }
        p.extend(self.issuer_credential);
        opt(&mut p, self.expected_role);
        self.deadline.append(&mut p);
        match &self.action {
            RoleAction::IssueFloorAdvance {
                attempt,
                actor,
                expires_at,
            } => {
                p.push(6);
                attempt.append(&mut p)?;
                actor.append(&mut p)?;
                expires_at.validate()?;
                expires_at.append(&mut p)
            }
            RoleAction::Issue {
                actor,
                capabilities,
                expires_at,
            } => {
                if *capabilities == 0 || *capabilities & !(INSTALL | RETENTION) != 0 {
                    return Err(CodecError::Bounds);
                }
                expires_at.validate()?;
                p.push(1);
                actor.append(&mut p)?;
                p.push(*capabilities);
                expires_at.append(&mut p)
            }
            RoleAction::IssueRecovery {
                attempt,
                actor,
                expires_at,
            } => {
                p.push(3);
                attempt.append(&mut p)?;
                actor.append(&mut p)?;
                expires_at.validate()?;
                expires_at.append(&mut p)
            }
            RoleAction::IssueScopedArchive {
                actor,
                capabilities,
                expires_at,
                witness,
                expected_policy_sha256,
            } => {
                if *capabilities == 0
                    || *capabilities & !(INSTALL | RETENTION) != 0
                    || *expected_policy_sha256 == [0; 32]
                    || self.route.scope_id == ROOT_DIRECTORY_SCOPE
                    || actor.execution_id != crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID
                {
                    return Err(CodecError::Bounds);
                }
                expires_at.validate()?;
                p.push(4);
                actor.append(&mut p)?;
                p.push(*capabilities);
                expires_at.append(&mut p);
                witness.append(&mut p)?;
                p.extend(expected_policy_sha256)
            }
            RoleAction::RevokeScopedArchive { witness } => {
                if self.route.scope_id == ROOT_DIRECTORY_SCOPE {
                    return Err(CodecError::Bounds);
                }
                p.push(5);
                witness.append(&mut p)?
            }
            RoleAction::Revoke => p.push(2),
        }
        Ok(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let route = MetaScopeRoute::read(r)?;
        let issuer_credential = hash(r)?;
        let expected_role = read_opt(r)?;
        let deadline = InstantValue::read(r)?;
        let action = match r.u8()? {
            6 => RoleAction::IssueFloorAdvance {
                attempt: crate::group::floor::advance::FloorAdvanceAttempt::read(r)?,
                actor: ArchiveActor::read(r)?,
                expires_at: InstantValue::read(r)?,
            },
            1 => RoleAction::Issue {
                actor: ArchiveActor::read(r)?,
                capabilities: r.u8()?,
                expires_at: InstantValue::read(r)?,
            },
            2 => RoleAction::Revoke,
            3 => RoleAction::IssueRecovery {
                attempt: RecoveryAttemptIdentity::read(r)?,
                actor: ArchiveActor::read(r)?,
                expires_at: InstantValue::read(r)?,
            },
            4 => RoleAction::IssueScopedArchive {
                actor: ArchiveActor::read(r)?,
                capabilities: r.u8()?,
                expires_at: InstantValue::read(r)?,
                witness: ScopedArchiveAuthority::read(r)?,
                expected_policy_sha256: hash(r)?,
            },
            5 => RoleAction::RevokeScopedArchive {
                witness: ScopedArchiveAuthority::read(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            route,
            issuer_credential,
            expected_role,
            deadline,
            action,
        })
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        let mut h = Sha256::new();
        h.update(b"PANGROVA-SNAPSHOT-ADMIN-ROLE-INTENT-V1\0");
        h.update(self.bytes()?);
        Ok(h.finalize().into())
    }
}
impl GrantIntent {
    fn bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        if self.target.cluster_incarnation != self.route.cluster_incarnation
            || self.target.group_id != self.route.group_id
            || self.credential == [0; 32]
            || self.expected_role == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        framed(&mut p, &self.target.encode()?)?;
        self.actor.append(&mut p)?;
        p.extend(self.credential);
        p.extend(self.expected_role);
        opt(&mut p, self.expected_grant);
        self.deadline.append(&mut p);
        match &self.action {
            GrantAction::IssueFloorAdvance {
                attempt,
                maximum_target,
                expires_at,
            } => {
                p.push(6);
                attempt.append(&mut p)?;
                maximum_target.append_payload(&mut p);
                expires_at.validate()?;
                expires_at.append(&mut p)
            }
            GrantAction::Issue {
                maximum_target,
                expires_at,
            } => {
                expires_at.validate()?;
                p.push(1);
                maximum_target.append_payload(&mut p);
                expires_at.append(&mut p)
            }
            GrantAction::IssueRecovery {
                attempt,
                maximum_target,
                expires_at,
            } => {
                p.push(3);
                attempt.append(&mut p)?;
                maximum_target.append_payload(&mut p);
                expires_at.validate()?;
                expires_at.append(&mut p)
            }
            GrantAction::IssueScopedArchive {
                maximum_target,
                expires_at,
                witness,
            } => {
                if self.route.scope_id == ROOT_DIRECTORY_SCOPE
                    || self.actor.execution_id != crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID
                {
                    return Err(CodecError::Bounds);
                }
                expires_at.validate()?;
                p.push(4);
                maximum_target.append_payload(&mut p);
                expires_at.append(&mut p);
                witness.append(&mut p)?
            }
            GrantAction::RevokeScopedArchive { witness } => {
                if self.route.scope_id == ROOT_DIRECTORY_SCOPE {
                    return Err(CodecError::Bounds);
                }
                p.push(5);
                witness.append(&mut p)?
            }
            GrantAction::Revoke => p.push(2),
        }
        Ok(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let route = MetaScopeRoute::read(r)?;
        let target = GroupPlacementIdentity::decode(&read_frame(r, 512)?)?;
        let actor = ArchiveActor::read(r)?;
        let credential = hash(r)?;
        let expected_role = hash(r)?;
        let expected_grant = read_opt(r)?;
        let deadline = InstantValue::read(r)?;
        let action = match r.u8()? {
            6 => GrantAction::IssueFloorAdvance {
                attempt: crate::group::floor::advance::FloorAdvanceAttempt::read(r)?,
                maximum_target: PersistedLogId::read_payload(r)?,
                expires_at: InstantValue::read(r)?,
            },
            1 => GrantAction::Issue {
                maximum_target: PersistedLogId::read_payload(r)?,
                expires_at: InstantValue::read(r)?,
            },
            2 => GrantAction::Revoke,
            3 => GrantAction::IssueRecovery {
                attempt: RecoveryAttemptIdentity::read(r)?,
                maximum_target: PersistedLogId::read_payload(r)?,
                expires_at: InstantValue::read(r)?,
            },
            4 => GrantAction::IssueScopedArchive {
                maximum_target: PersistedLogId::read_payload(r)?,
                expires_at: InstantValue::read(r)?,
                witness: ScopedArchiveAuthority::read(r)?,
            },
            5 => GrantAction::RevokeScopedArchive {
                witness: ScopedArchiveAuthority::read(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            route,
            target,
            actor,
            credential,
            expected_role,
            expected_grant,
            deadline,
            action,
        })
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        let mut h = Sha256::new();
        h.update(b"PANGROVA-SNAPSHOT-INSTALL-GRANT-INTENT-V1\0");
        h.update(self.bytes()?);
        Ok(h.finalize().into())
    }
}
macro_rules! command {
    ($name:ident,$intent:ident) => {
        #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
        pub struct $name {
            pub activation_version: u64,
            payload: Vec<u8>,
        }
        impl $name {
            pub fn new(
                intent: $intent,
                observed_at: InstantValue,
                activation_version: u64,
            ) -> Result<Self, CodecError> {
                deadline(intent.deadline, observed_at)?;
                if activation_version == 0 {
                    return Err(CodecError::Bounds);
                }
                let mut payload = intent.bytes()?;
                observed_at.append(&mut payload);
                if payload.len() > MAX_PAYLOAD {
                    return Err(CodecError::Bounds);
                }
                Ok(Self {
                    activation_version,
                    payload,
                })
            }
            pub fn details(&self) -> Result<($intent, InstantValue), CodecError> {
                if self.payload.len() > MAX_PAYLOAD {
                    return Err(CodecError::Bounds);
                }
                let mut r = Cursor::new(&self.payload);
                let i = $intent::read(&mut r)?;
                let t = InstantValue::read(&mut r)?;
                r.finish()?;
                if Self::new(i.clone(), t, self.activation_version)? != *self {
                    return Err(CodecError::NonCanonical);
                }
                Ok((i, t))
            }
            pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
                self.details()?;
                if self.payload.len() > max {
                    return Err(CodecError::Bounds);
                }
                Ok(self.payload.clone())
            }
            pub fn decode_payload(
                p: &[u8],
                activation_version: u64,
                max: usize,
            ) -> Result<Self, CodecError> {
                if p.len() > max || p.len() > MAX_PAYLOAD {
                    return Err(CodecError::Bounds);
                }
                let v = Self {
                    activation_version,
                    payload: p.to_vec(),
                };
                v.details()?;
                Ok(v)
            }
        }
    };
}
command!(ScopedAdminRoleCommand, RoleIntent);
command!(GrantSnapshotInstallCommand, GrantIntent);
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum AdminOutcome {
    Updated {
        record_revision: u64,
        record_sha256: [u8; 32],
    },
    Replay {
        record_revision: u64,
        record_sha256: [u8; 32],
    },
    Denied,
}
#[derive(Clone, Debug)]
pub enum Change<T> {
    Write(T),
    Replay(T),
    Denied,
}
pub fn plan_role(
    facts: &RootAdminFacts,
    intent: &RoleIntent,
    prior_role: Option<&SnapshotArchiveAdminRole>,
    current_sha: Option<[u8; 32]>,
    anchor: Option<&AnchorState>,
    prior: PersistedLogId,
    applied: PersistedLogId,
    clock_floor: InstantValue,
    now: InstantValue,
) -> Result<Change<SnapshotArchiveAdminRole>, CodecError> {
    deadline(intent.deadline, now)?;
    facts.require(&intent.route, intent.issuer_credential, prior)?;
    if prior.index.checked_add(1) != Some(applied.index)
        || !prior.at_or_before(applied)
        || now < clock_floor
    {
        return Ok(Change::Denied);
    }
    let intent_sha = intent.digest()?;
    if let Some(old) = prior_role {
        if old.last_intent_sha256 == intent_sha {
            return Ok(Change::Replay(old.clone()));
        }
    }
    if current_sha != intent.expected_role {
        return Ok(Change::Denied);
    }
    let next_epoch = prior_role
        .map_or(Some(1), |r| r.epoch.checked_add(1))
        .ok_or(CodecError::Bounds)?;
    match &intent.action {
        RoleAction::Issue {
            actor,
            capabilities,
            expires_at,
        } => {
            let a = anchor.ok_or(CodecError::Inconsistent)?;
            actor.require_current(a, now)?;
            if facts.actor.logical_id != actor.owner_id
                || facts.actor.process_incarnation != actor.owner_incarnation
                || *expires_at <= now
                || *expires_at > a.anchor.expires_at
            {
                return Ok(Change::Denied);
            }
            let role = SnapshotArchiveAdminRole {
                route: intent.route.clone(),
                credential_sha256: intent.issuer_credential,
                actor: actor.clone(),
                root_route_sha256: facts.root_sha,
                target_route_sha256: facts.target_sha,
                group_sha256: facts.group_sha,
                root_actor_sha256: facts.actor_sha,
                root_membership: facts.group.membership_log_id,
                issued_at: applied,
                last_change: applied,
                last_intent_sha256: intent_sha,
                epoch: next_epoch,
                capabilities: *capabilities,
                issued_clock: now,
                expires_at: *expires_at,
                active: true,
            };
            role.encode()?;
            Ok(Change::Write(role))
        }
        RoleAction::IssueFloorAdvance { .. }
        | RoleAction::IssueRecovery { .. }
        | RoleAction::IssueScopedArchive { .. }
        | RoleAction::RevokeScopedArchive { .. } => Ok(Change::Denied),
        RoleAction::Revoke => {
            let Some(old) = prior_role else {
                return Ok(Change::Denied);
            };
            if !old.active {
                return Ok(Change::Denied);
            }
            let mut next = old.clone();
            next.active = false;
            next.last_change = applied;
            next.last_intent_sha256 = intent_sha;
            next.epoch = next_epoch;
            next.encode()?;
            Ok(Change::Write(next))
        }
    }
}
pub fn plan_grant(
    facts: &RootAdminFacts,
    role: &SnapshotArchiveAdminRole,
    role_sha: [u8; 32],
    intent: &GrantIntent,
    anchor: &AnchorState,
    prior_grant: Option<&SnapshotInstallGrant>,
    current_sha: Option<[u8; 32]>,
    prior: PersistedLogId,
    applied: PersistedLogId,
    clock_floor: InstantValue,
    now: InstantValue,
) -> Result<Change<SnapshotInstallGrant>, CodecError> {
    deadline(intent.deadline, now)?;
    role.require_current(
        facts,
        &intent.route,
        &intent.actor,
        anchor,
        intent.credential,
        INSTALL,
        prior,
        clock_floor,
        now,
    )?;
    if role_sha != intent.expected_role
        || prior.index.checked_add(1) != Some(applied.index)
        || !prior.at_or_before(applied)
    {
        return Ok(Change::Denied);
    }
    if !facts
        .group
        .replica_nodes
        .iter()
        .any(|n| n.placement == intent.target)
    {
        return Ok(Change::Denied);
    }
    let intent_sha = intent.digest()?;
    if let Some(old) = prior_grant {
        if old.last_intent_sha256 == intent_sha {
            return Ok(Change::Replay(old.clone()));
        }
    }
    if current_sha != intent.expected_grant {
        return Ok(Change::Denied);
    }
    match intent.action {
        GrantAction::Issue {
            maximum_target,
            expires_at,
        } => {
            if !applied.at_or_before(maximum_target)
                || expires_at <= now
                || expires_at > role.expires_at
                || expires_at > anchor.anchor.expires_at
            {
                return Ok(Change::Denied);
            }
            let g = SnapshotInstallGrant {
                route: intent.route.clone(),
                target: intent.target.clone(),
                actor: intent.actor.clone(),
                credential_sha256: intent.credential,
                original_authority_sha256: role_sha,
                issued_log: applied,
                maximum_target_log: maximum_target,
                last_change_log: applied,
                last_intent_sha256: intent_sha,
                active: true,
                issued_clock: now,
                expires_at,
            };
            g.encode()?;
            Ok(Change::Write(g))
        }
        GrantAction::IssueFloorAdvance { .. }
        | GrantAction::IssueRecovery { .. }
        | GrantAction::IssueScopedArchive { .. }
        | GrantAction::RevokeScopedArchive { .. } => Ok(Change::Denied),
        GrantAction::Revoke => {
            let Some(old) = prior_grant else {
                return Ok(Change::Denied);
            };
            if !old.active {
                return Ok(Change::Denied);
            }
            let mut g = old.clone();
            g.active = false;
            g.last_change_log = applied;
            g.last_intent_sha256 = intent_sha;
            g.encode()?;
            Ok(Change::Write(g))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::{AnchorReceipt, TypedCommand},
        root::directory::{CoverageRange, ReplicaNode, FEATURE_ROOT_DIRECTORY},
    };
    fn t(s: i64) -> InstantValue {
        InstantValue {
            epoch_second: s,
            nano: 0,
        }
    }
    fn id(index: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        }
    }
    fn fixture() -> (
        RootAdminFacts,
        MetaScopeRoute,
        GroupPlacementIdentity,
        ArchiveActor,
        AnchorState,
    ) {
        let route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        };
        let root = ScopeRoute {
            cluster_incarnation: route.cluster_incarnation.clone(),
            stable_scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            parent_id: None,
            coverage: CoverageRange::SingletonSystem,
            home_group_id: route.group_id.clone(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
            state: RouteState::Active,
            transfer_id: None,
        };
        let target_route = root.clone();
        let target = GroupPlacementIdentity {
            cluster_incarnation: route.cluster_incarnation.clone(),
            group_id: route.group_id.clone(),
            node_id: 1,
            storage_generation: 1,
        };
        let group = GroupDescriptor {
            cluster_incarnation: route.cluster_incarnation.clone(),
            group_id: route.group_id.clone(),
            replica_nodes: vec![ReplicaNode {
                placement: target.clone(),
                voter: true,
                failure_domain: "rack-a".into(),
                peer_endpoint: "node:1234".into(),
                peer_certificate_sha256: [5; 32],
                process_incarnation: b"peer".to_vec(),
            }],
            voter_configs: vec![vec![1]],
            membership_log_id: id(1),
            minimum_distinct_voter_domains: 1,
            capability_set: FEATURE_ROOT_DIRECTORY | FEATURE_SNAPSHOT_INSTALL_GRANT,
        };
        let enrollment = RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: route.cluster_incarnation.clone(),
            certificate_sha256: [7; 32],
            role: RootActorRole::Administrator,
            logical_id: "owner".into(),
            process_incarnation: "inc".into(),
            worker_admission_domain_id: None,
            root_authority_epoch: 1,
            registry_authority_epoch: 1,
            active: true,
            allowed_scopes: vec![route.scope_id.clone()],
        };
        let facts = RootAdminFacts::from_original(
            &root.encode().unwrap(),
            &target_route.encode().unwrap(),
            &group.encode(1).unwrap(),
            &enrollment.encode(1).unwrap(),
            id(2),
        )
        .unwrap();
        let actor = ArchiveActor {
            execution_id: crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID.into(),
            owner_id: "owner".into(),
            owner_incarnation: "inc".into(),
            fencing_token: 4,
        };
        let anchor = AnchorState {
            anchor: AnchorReceipt {
                execution_id: actor.execution_id.clone(),
                owner_id: actor.owner_id.clone(),
                owner_incarnation: actor.owner_incarnation.clone(),
                fencing_token: 4,
                acquired_at: t(1),
                expires_at: t(100),
            },
            version: 1,
            recovery_drain_state: 0,
            retired: false,
            query_tenant: None,
            coordinator_work_token: None,
            coordinator_work_identity: None,
            coordinator_work_exited: false,
            quality_parent: None,
        };
        (facts, route, target, actor, anchor)
    }
    #[test]
    fn co_located_root_current_role_grant_and_revocation_order() {
        let (facts, route, target, actor, anchor) = fixture();
        let issue = RoleIntent {
            route: route.clone(),
            issuer_credential: [7; 32],
            expected_role: None,
            deadline: t(20),
            action: RoleAction::Issue {
                actor: actor.clone(),
                capabilities: INSTALL | RETENTION,
                expires_at: t(90),
            },
        };
        let command = TypedCommand::SnapshotArchiveAdminRole(
            ScopedAdminRoleCommand::new(issue.clone(), t(3), 1).unwrap(),
        );
        let wire = command.encode_payload(32768).unwrap();
        assert_eq!(
            TypedCommand::decode_payload(
                &wire,
                crate::root::directory::FEATURE_ROOT_DIRECTORY | FEATURE_SNAPSHOT_INSTALL_GRANT,
                1,
                32768
            )
            .unwrap(),
            command
        );
        let Change::Write(role) = plan_role(
            &facts,
            &issue,
            None,
            None,
            Some(&anchor),
            id(2),
            id(3),
            t(2),
            t(3),
        )
        .unwrap() else {
            panic!()
        };
        let raw = role.encode().unwrap();
        assert_eq!(SnapshotArchiveAdminRole::decode(&raw).unwrap(), role);
        let slots =
            crate::scope::recovery::slots::RecoveryRoleSlots::new_current(role.clone(), id(3))
                .unwrap();
        let key = role_key(1, &route.scope_id).unwrap();
        assert_eq!(
            validate_relative(false, &key[9..], &slots.encode().unwrap()).unwrap(),
            slots
        );
        let mut foreign = role.clone();
        foreign.route.scope_id = b"scope".to_vec();
        assert!(
            crate::scope::recovery::slots::RecoveryRoleSlots::new_current(foreign, id(3)).is_err()
        );
        let sha = digest(&raw);
        assert!(matches!(
            plan_role(
                &facts,
                &issue,
                Some(&role),
                Some(sha),
                Some(&anchor),
                id(3),
                id(4),
                t(3),
                t(4)
            )
            .unwrap(),
            Change::Replay(_)
        ));
        let grant = GrantIntent {
            route: route.clone(),
            target,
            actor: actor.clone(),
            credential: [7; 32],
            expected_role: sha,
            expected_grant: None,
            deadline: t(20),
            action: GrantAction::Issue {
                maximum_target: id(9),
                expires_at: t(70),
            },
        };
        let command = TypedCommand::SnapshotInstallGrant(
            GrantSnapshotInstallCommand::new(grant.clone(), t(4), 1).unwrap(),
        );
        let wire = command.encode_payload(32768).unwrap();
        assert_eq!(
            TypedCommand::decode_payload(
                &wire,
                crate::root::directory::FEATURE_ROOT_DIRECTORY | FEATURE_SNAPSHOT_INSTALL_GRANT,
                1,
                32768
            )
            .unwrap(),
            command
        );
        let Change::Write(issued) = plan_grant(
            &facts,
            &role,
            sha,
            &grant,
            &anchor,
            None,
            None,
            id(3),
            id(4),
            t(3),
            t(4),
        )
        .unwrap() else {
            panic!()
        };
        assert_eq!(issued.original_authority_sha256, sha);
        assert!(issued.active);
        let gs = digest(&issued.encode().unwrap());
        assert!(matches!(
            plan_grant(
                &facts,
                &role,
                sha,
                &grant,
                &anchor,
                Some(&issued),
                Some(gs),
                id(4),
                id(5),
                t(4),
                t(5)
            )
            .unwrap(),
            Change::Replay(_)
        ));
        let revoke = RoleIntent {
            expected_role: Some(sha),
            action: RoleAction::Revoke,
            ..issue
        };
        let Change::Write(revoked) = plan_role(
            &facts,
            &revoke,
            Some(&role),
            Some(sha),
            None,
            id(4),
            id(5),
            t(4),
            t(5),
        )
        .unwrap() else {
            panic!()
        };
        assert!(!revoked.active);
        assert_eq!(revoked.epoch, 2);
        assert_ne!(
            digest(&revoked.encode().unwrap()),
            issued.original_authority_sha256
        );
        assert!(plan_grant(
            &facts,
            &revoked,
            digest(&revoked.encode().unwrap()),
            &grant,
            &anchor,
            Some(&issued),
            Some(gs),
            id(5),
            id(6),
            t(5),
            t(6)
        )
        .is_err());
        let revocation = GrantIntent {
            expected_grant: Some(gs),
            action: GrantAction::Revoke,
            ..grant
        };
        let Change::Write(tombstone) = plan_grant(
            &facts,
            &role,
            sha,
            &revocation,
            &anchor,
            Some(&issued),
            Some(gs),
            id(4),
            id(5),
            t(4),
            t(5),
        )
        .unwrap() else {
            panic!()
        };
        assert!(!tombstone.active);
        assert_eq!(tombstone.issued_log, id(4));
        assert_eq!(tombstone.last_change_log, id(5));
    }
    #[test]
    fn root_actor_revocation_group_mismatch_and_expired_escrow_are_not_authority() {
        let (mut f, route, _, actor, anchor) = fixture();
        let intent = RoleIntent {
            route: route.clone(),
            issuer_credential: [7; 32],
            expected_role: None,
            deadline: t(4),
            action: RoleAction::Issue {
                actor,
                capabilities: INSTALL,
                expires_at: t(90),
            },
        };
        assert!(plan_role(
            &f,
            &intent,
            None,
            None,
            Some(&anchor),
            id(2),
            id(3),
            t(2),
            t(4)
        )
        .is_err());
        f.actor.active = false;
        assert!(plan_role(
            &f,
            &intent,
            None,
            None,
            Some(&anchor),
            id(2),
            id(3),
            t(2),
            t(3)
        )
        .is_err());
        f.actor.active = true;
        f.root.home_group_id = b"remote-root".to_vec();
        assert!(plan_role(
            &f,
            &intent,
            None,
            None,
            Some(&anchor),
            id(2),
            id(3),
            t(2),
            t(3)
        )
        .is_err());
    }
}
/// The restricted root-admin recovery delegation is independent of ordinary
/// target authorization. Its only capability is INSTALL for the exact pending
/// attempt checked by the selected scope recovery owner. Target identity hash
/// includes the complete stable singleton route, never just a scope string.
impl SnapshotArchiveAdminRole {
    pub fn require_floor_maintenance_role(
        &self,
        facts: &RootAdminFacts,
        anchor: &AnchorState,
        prior: PersistedLogId,
        clock_floor: InstantValue,
        now: InstantValue,
    ) -> Result<(), CodecError> {
        if self.capabilities != INSTALL {
            return Err(CodecError::Inconsistent);
        }
        if self.route.scope_id == ROOT_DIRECTORY_SCOPE {
            self.require_current(
                facts,
                &self.route,
                &self.actor,
                anchor,
                self.credential_sha256,
                INSTALL,
                prior,
                clock_floor,
                now,
            )
        } else {
            self.require_pending_recovery(facts, anchor, prior, clock_floor, now)
        }
    }
    pub fn require_pending_recovery(
        &self,
        facts: &RootAdminFacts,
        anchor: &AnchorState,
        prior: PersistedLogId,
        clock_floor: InstantValue,
        now: InstantValue,
    ) -> Result<(), CodecError> {
        self.payload()?;
        now.validate()?;
        clock_floor.validate()?;
        facts.group.validate()?;
        if !self.active
            || self.capabilities != INSTALL
            || self.route.scope_id == ROOT_DIRECTORY_SCOPE
            || facts.target.binding()? != self.route
            || facts.root.stable_scope_id != ROOT_DIRECTORY_SCOPE
            || !facts.root.permits_ordinary(&facts.root.binding()?)?
            || facts.root.home_group_id != self.route.group_id
            || facts.target.home_group_id != self.route.group_id
            || facts.group.group_id != self.route.group_id
            || facts.group.cluster_incarnation != self.route.cluster_incarnation
            || facts.root.cluster_incarnation != self.route.cluster_incarnation
            || facts.target.cluster_incarnation != self.route.cluster_incarnation
            || facts.actor.cluster_incarnation != self.route.cluster_incarnation
            || !facts.actor.active
            || facts.actor.role != RootActorRole::Administrator
            || facts.actor.root_authority_epoch != facts.root.authority_epoch
            || facts.actor.registry_authority_epoch != facts.root.authority_epoch
            || facts.group.capability_set
                & (FEATURE_SNAPSHOT_INSTALL_GRANT | crate::root::directory::FEATURE_ROOT_DIRECTORY)
                != (FEATURE_SNAPSHOT_INSTALL_GRANT | crate::root::directory::FEATURE_ROOT_DIRECTORY)
            || facts
                .actor
                .allowed_scopes
                .binary_search(&ROOT_DIRECTORY_SCOPE.to_vec())
                .is_err()
            || facts.actor.certificate_sha256 != self.credential_sha256
            || facts.actor.logical_id != self.actor.owner_id
            || facts.actor.process_incarnation != self.actor.owner_incarnation
        {
            return Err(CodecError::Inconsistent);
        }
        if self.root_route_sha256 != facts.root_sha
            || self.target_route_sha256
                != crate::scope::recovery::release::ScopeRecoveryQualified::stable_route_sha256(
                    &facts.target,
                )?
            || self.group_sha256 != facts.group_sha
            || self.root_actor_sha256 != facts.actor_sha
            || self.root_membership != facts.group.membership_log_id
            || !self.root_membership.at_or_before(prior)
            || !self.last_change.at_or_before(prior)
            || self.issued_clock > clock_floor
            || now.nano % 1000 != 0
            || now < clock_floor
            || now >= self.expires_at
            || self.expires_at > anchor.anchor.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        if self.actor.execution_id != crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
            return Err(CodecError::Inconsistent);
        }
        self.actor.require_current(anchor, now)
    }
}
