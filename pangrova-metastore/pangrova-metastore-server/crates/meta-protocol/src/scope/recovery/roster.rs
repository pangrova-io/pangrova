//! Canonical bounded same-group recovery grant roster for one actual pending
//! scope activation. No caller-derived authority. The current selected state
//! independently supplies every exact route, role and original voter grant.
use crate::{
    command::{framed, InstantValue, MetaScopeRoute},
    root::directory::{GroupDescriptor, ScopeRoute, ROOT_DIRECTORY_SCOPE},
    root::scope::ScopeRecoveryPending,
    state::GroupPlacementIdentity,
    storage::{CodecError, Cursor, PersistedLogId},
};
use meta_common::digest::sha256 as hash;
pub const MAX_RECOVERY_SCOPES: usize = 64;
pub const MAX_RECOVERY_VOTERS: usize = 32;

fn bad() -> CodecError {
    CodecError::Inconsistent
}
/// Stable recovery identity excludes precisely Provisioning→Active state;
/// all other route, parent, coverage, epochs and home group are encoded.
pub fn recovery_route_identity(route: &ScopeRoute) -> Result<[u8; 32], CodecError> {
    crate::scope::recovery::release::ScopeRecoveryQualified::stable_route_sha256(route)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryPurpose {
    pub pending_scope_id: Vec<u8>,
    pub pending_created: PersistedLogId,
    pub pending_sha256: [u8; 32],
    pub group_sha256: [u8; 32],
    pub roster_sha256: [u8; 32],
}
impl RecoveryPurpose {
    pub fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        crate::command::opaque(&self.pending_scope_id)?;
        if self.pending_scope_id == ROOT_DIRECTORY_SCOPE
            || self.pending_created.index == 0
            || [self.pending_sha256, self.group_sha256, self.roster_sha256].contains(&[0; 32])
        {
            return Err(bad());
        }
        framed(p, &self.pending_scope_id)?;
        self.pending_created.append_payload(p);
        p.extend(self.pending_sha256);
        p.extend(self.group_sha256);
        p.extend(self.roster_sha256);
        Ok(())
    }
    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            pending_scope_id: crate::command::read_frame(c, 128)?,
            pending_created: PersistedLogId::read_payload(c)?,
            pending_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            group_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            roster_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
/// One actual stored grant per exact voter in this exact scope. Digest is the
/// complete immutable canonical grant envelope, not a bearer permission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryGrantFact {
    pub target: GroupPlacementIdentity,
    pub issued: PersistedLogId,
    pub grant_sha256: [u8; 32],
    pub expires: InstantValue,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryScopeFact {
    pub route: MetaScopeRoute,
    pub route_identity_sha256: [u8; 32],
    pub role_sha256: [u8; 32],
    pub role_issued: PersistedLogId,
    pub role_expires: InstantValue,
    pub grants: Vec<RecoveryGrantFact>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryVoterFact {
    pub target: GroupPlacementIdentity,
    pub grant_roster_sha256: [u8; 32],
    pub expires: InstantValue,
}
/// Compact original scope roster commitments only; no per-version copy in
/// the state machine. The actual scope role/grant rows are the sole source.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryRoster {
    pub purpose: RecoveryPurpose,
    pub membership: PersistedLogId,
    pub captured: PersistedLogId,
    pub voters: Vec<RecoveryVoterFact>,
    pub minimum_expiry: InstantValue,
}
impl RecoveryRoster {
    pub fn from_selected(
        pending: &ScopeRecoveryPending,
        pending_raw: &[u8],
        group: &GroupDescriptor,
        group_raw: &[u8],
        captured: PersistedLogId,
        scopes: &[RecoveryScopeFact],
    ) -> Result<Self, CodecError> {
        pending.validate()?;
        group.validate()?;
        let pending_sha256 = hash(pending_raw);
        let group_sha256 = hash(group_raw);
        if crate::group::floor::advance::GroupRecoveryPending::decode(pending_raw)?
            != crate::group::floor::advance::GroupRecoveryPending::ScopeProvision(pending.clone())
            || GroupDescriptor::decode(group_raw)?.1 != *group
            || pending.group_descriptor_sha256 != group_sha256
            || pending.membership != group.membership_log_id
            || pending.route.group_id != group.group_id
            || pending.route.cluster_incarnation != group.cluster_incarnation
            || !pending.created.at_or_before(captured)
            || !group.membership_log_id.at_or_before(captured)
            || scopes.is_empty()
            || scopes.len() > MAX_RECOVERY_SCOPES
            || scopes
                .windows(2)
                .any(|w| w[0].route.scope_id >= w[1].route.scope_id)
        {
            return Err(bad());
        }
        let (roster_sha256, voters, minimum_expiry) = compute_roster(
            group,
            pending_sha256,
            group_sha256,
            captured,
            pending.created,
            Some(&pending.route),
            scopes,
            b"PANGROVA-META-GROUP-RECOVERY-ROSTER-V1\0",
            b"PANGROVA-META-VOTER-RECOVERY-GRANTS-V1\0",
        )?;
        Ok(Self {
            purpose: RecoveryPurpose {
                pending_scope_id: pending.route.scope_id.clone(),
                pending_created: pending.created,
                pending_sha256,
                group_sha256,
                roster_sha256,
            },
            membership: group.membership_log_id,
            captured,
            voters,
            minimum_expiry,
        })
    }
}
/// Same bounded canonical all-voter grant roster algorithm. A provisioning
/// attempt only requires freshly issued grants for its new scope (existing
/// root retains original grant); a maintenance attempt mandates every scope,
/// including root, use an exact freshly selected pending role and grant.
#[allow(clippy::too_many_arguments)]
fn compute_roster(
    group: &GroupDescriptor,
    pending_sha256: [u8; 32],
    group_sha256: [u8; 32],
    captured: PersistedLogId,
    created: PersistedLogId,
    required_target: Option<&MetaScopeRoute>,
    scopes: &[RecoveryScopeFact],
    roster_domain: &[u8],
    voter_domain: &[u8],
) -> Result<([u8; 32], Vec<RecoveryVoterFact>, InstantValue), CodecError> {
    if scopes.is_empty()
        || scopes.len() > MAX_RECOVERY_SCOPES
        || scopes
            .windows(2)
            .any(|w| w[0].route.scope_id >= w[1].route.scope_id)
        || !created.at_or_before(captured)
        || created.index >= captured.index
        || !group.membership_log_id.at_or_before(captured)
    {
        return Err(bad());
    }
    let voters: Vec<_> = group.replica_nodes.iter().filter(|n| n.voter).collect();
    if voters.is_empty() || voters.len() > MAX_RECOVERY_VOTERS {
        return Err(bad());
    }
    let mut all = roster_domain.to_vec();
    all.extend(pending_sha256);
    all.extend(group_sha256);
    group.membership_log_id.append_payload(&mut all);
    captured.append_payload(&mut all);
    all.extend(
        u16::try_from(scopes.len())
            .map_err(|_| CodecError::Bounds)?
            .to_be_bytes(),
    );
    let mut voter_bytes: Vec<Vec<u8>> = voters
        .iter()
        .map(|v| {
            let mut p = voter_domain.to_vec();
            p.extend(pending_sha256);
            p.extend(group_sha256);
            p.extend(v.placement.node_id.to_be_bytes());
            p.extend(v.placement.storage_generation.to_be_bytes());
            captured.append_payload(&mut p);
            p
        })
        .collect();
    let mut expiry = vec![None; voters.len()];
    let mut root = false;
    let mut target = false;
    for scope in scopes {
        scope.route.validate()?;
        scope.role_expires.validate()?;
        if scope.route.cluster_incarnation != group.cluster_incarnation
            || scope.route.group_id != group.group_id
            || scope.route_identity_sha256 == [0; 32]
            || scope.role_sha256 == [0; 32]
            || scope.role_issued.index == 0
            || !scope.role_issued.at_or_before(captured)
            || scope.grants.len() != voters.len()
        {
            return Err(bad());
        }
        if scope.route.scope_id == ROOT_DIRECTORY_SCOPE {
            root = true;
        }
        if required_target.is_none_or(|route| scope.route == *route) {
            target = true;
            if !created.at_or_before(scope.role_issued) || scope.role_issued.index <= created.index
            {
                return Err(bad());
            }
        }
        let mut entry = Vec::new();
        scope.route.append(&mut entry)?;
        entry.extend(scope.route_identity_sha256);
        entry.extend(scope.role_sha256);
        scope.role_issued.append_payload(&mut entry);
        scope.role_expires.append(&mut entry);
        all.extend(&entry);
        for ((i, grant), voter) in scope.grants.iter().enumerate().zip(&voters) {
            grant.expires.validate()?;
            if grant.target != voter.placement
                || grant.grant_sha256 == [0; 32]
                || !scope.role_issued.at_or_before(grant.issued)
                || !grant.issued.at_or_before(captured)
                || grant.issued.index <= scope.role_issued.index
                || grant.expires > scope.role_expires
            {
                return Err(bad());
            }
            let mut raw = Vec::new();
            framed(&mut raw, &grant.target.encode()?)?;
            grant.issued.append_payload(&mut raw);
            raw.extend(grant.grant_sha256);
            grant.expires.append(&mut raw);
            all.extend(&raw);
            voter_bytes[i].extend(&entry);
            voter_bytes[i].extend(&raw);
            let old: Option<InstantValue> = expiry[i];
            expiry[i] = Some(old.map_or(grant.expires, |v| v.min(grant.expires)));
        }
    }
    if !root || !target {
        return Err(bad());
    }
    let mut facts = Vec::with_capacity(voters.len());
    for ((voter, bytes), expiry) in voters.into_iter().zip(voter_bytes).zip(expiry) {
        facts.push(RecoveryVoterFact {
            target: voter.placement.clone(),
            grant_roster_sha256: hash(&bytes),
            expires: expiry.ok_or_else(bad)?,
        });
    }
    let minimum_expiry = facts.iter().map(|v| v.expires).min().ok_or_else(bad)?;
    Ok((hash(&all), facts, minimum_expiry))
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FloorAdvanceRoster {
    pub purpose: crate::group::floor::advance::FloorAdvancePurpose,
    pub membership: PersistedLogId,
    pub captured: PersistedLogId,
    pub voters: Vec<RecoveryVoterFact>,
    pub minimum_expiry: InstantValue,
}
impl FloorAdvanceRoster {
    pub fn from_selected(
        pending: &crate::group::floor::advance::FloorAdvancePending,
        pending_raw: &[u8],
        group: &GroupDescriptor,
        group_raw: &[u8],
        captured: PersistedLogId,
        scopes: &[RecoveryScopeFact],
    ) -> Result<Self, CodecError> {
        use crate::group::floor::advance::{FloorAdvancePurpose, GroupRecoveryPending};
        group.validate()?;
        let pending_sha256 = hash(pending_raw);
        let group_sha256 = hash(group_raw);
        if GroupRecoveryPending::decode(pending_raw)?
            != GroupRecoveryPending::FloorAdvance(pending.clone())
            || GroupDescriptor::decode(group_raw)?.1 != *group
            || pending.group_descriptor_sha256 != group_sha256
            || pending.membership != group.membership_log_id
            || pending.route.group_id != group.group_id
            || pending.route.cluster_incarnation != group.cluster_incarnation
        {
            return Err(bad());
        }
        let (roster_sha256, voters, minimum_expiry) = compute_roster(
            group,
            pending_sha256,
            group_sha256,
            captured,
            pending.created,
            None,
            scopes,
            b"PANGROVA-META-GROUP-FLOOR-ADVANCE-ROSTER-V1\0",
            b"PANGROVA-META-VOTER-FLOOR-ADVANCE-GRANTS-V1\0",
        )?;
        Ok(Self {
            purpose: FloorAdvancePurpose {
                created: pending.created,
                prior: pending.prior.clone(),
                pending_sha256,
                group_sha256,
                roster_sha256,
            },
            membership: group.membership_log_id,
            captured,
            voters,
            minimum_expiry,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::InstantValue,
        root::directory::{CoverageRange, ReplicaNode, RouteState},
    };
    fn id(index: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        }
    }
    fn t(v: i64) -> InstantValue {
        InstantValue {
            epoch_second: v,
            nano: 0,
        }
    }
    #[test]
    fn pending_scope_roster_binds_every_exact_voter_grant_and_stable_route() {
        let placement = GroupPlacementIdentity {
            cluster_incarnation: b"c".to_vec(),
            group_id: b"g".to_vec(),
            node_id: 1,
            storage_generation: 1,
        };
        let group = GroupDescriptor {
            cluster_incarnation: b"c".to_vec(),
            group_id: b"g".to_vec(),
            replica_nodes: vec![ReplicaNode {
                placement: placement.clone(),
                voter: true,
                failure_domain: "zone".into(),
                peer_endpoint: "node:1234".into(),
                peer_certificate_sha256: [5; 32],
                process_incarnation: b"inc".to_vec(),
            }],
            voter_configs: vec![vec![1]],
            membership_log_id: id(1),
            minimum_distinct_voter_domains: 1,
            capability_set: 1,
        };
        let raw = group.encode(1).unwrap();
        let scope = ScopeRoute {
            cluster_incarnation: b"c".to_vec(),
            stable_scope_id: b"system/test-scope".to_vec(),
            parent_id: None,
            coverage: CoverageRange::SingletonSystem,
            home_group_id: b"g".to_vec(),
            owner_epoch: 1,
            directory_revision: 4,
            authority_epoch: 1,
            state: RouteState::Provisioning,
            transfer_id: None,
        };
        let mut active = scope.clone();
        active.state = RouteState::Active;
        assert_eq!(
            recovery_route_identity(&scope).unwrap(),
            recovery_route_identity(&active).unwrap()
        );
        active.owner_epoch = 2;
        assert_ne!(
            recovery_route_identity(&scope).unwrap(),
            recovery_route_identity(&active).unwrap()
        );
        let pending = ScopeRecoveryPending {
            route: scope.binding().unwrap(),
            created: id(4),
            membership: id(1),
            group_descriptor_sha256: hash(&raw),
        };
        let pending_raw =
            crate::group::floor::advance::GroupRecoveryPending::ScopeProvision(pending.clone())
                .encode()
                .unwrap();
        let root = MetaScopeRoute {
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            directory_revision: 1,
            ..pending.route.clone()
        };
        let scope_fact = |route: MetaScopeRoute, role: u64, gs: u8| RecoveryScopeFact {
            route,
            route_identity_sha256: [1; 32],
            role_sha256: [2; 32],
            role_issued: id(role),
            role_expires: t(100),
            grants: vec![RecoveryGrantFact {
                target: placement.clone(),
                issued: id(role + 1),
                grant_sha256: [gs; 32],
                expires: t(90),
            }],
        };
        let mut scopes = vec![
            scope_fact(root, 2, 3),
            scope_fact(pending.route.clone(), 5, 4),
        ];
        scopes.sort_by(|a, b| a.route.scope_id.cmp(&b.route.scope_id));
        let before =
            RecoveryRoster::from_selected(&pending, &pending_raw, &group, &raw, id(7), &scopes)
                .unwrap();
        assert_eq!(before.minimum_expiry, t(90));
        let mut missing = scopes.clone();
        missing.pop();
        assert!(RecoveryRoster::from_selected(
            &pending,
            &pending_raw,
            &group,
            &raw,
            id(7),
            &missing
        )
        .is_err());
        scopes[0].grants[0].grant_sha256 = [7; 32];
        let changed =
            RecoveryRoster::from_selected(&pending, &pending_raw, &group, &raw, id(7), &scopes)
                .unwrap();
        assert_ne!(before.purpose.roster_sha256, changed.purpose.roster_sha256);
        assert_ne!(
            before.voters[0].grant_roster_sha256,
            changed.voters[0].grant_roster_sha256
        );
    }
}
/// Conservative source-derived worst physical Stage16 compare+mutation
/// budget. The same admission runs before every new scope is provisioned and
/// before the actual release batch is constructed; no silent local cap.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ActivationBatchBounds {
    pub entries: usize,
    pub key_bytes: usize,
    pub value_bytes: usize,
    pub total_bytes: usize,
}
pub fn activation_batch_bounds(
    scopes: usize,
    voters: usize,
    membership_payload: usize,
) -> Result<ActivationBatchBounds, CodecError> {
    if scopes < 2
        || scopes > MAX_RECOVERY_SCOPES
        || voters == 0
        || voters > MAX_RECOVERY_VOTERS
        || membership_payload == 0
    {
        return Err(CodecError::Bounds);
    }
    let add = |a: usize, b: usize| a.checked_add(b).ok_or(CodecError::Bounds);
    let mul = |a: usize, b: usize| a.checked_mul(b).ok_or(CodecError::Bounds);
    let envelope = crate::storage::max_encoded_envelope_bytes;
    let key_bytes =
        crate::state::max_state_key_bytes().max(9 + 2 + 2 + ROOT_DIRECTORY_SCOPE.len() + 2 + 1024);
    let role = crate::scope::recovery::slots::RecoveryRoleSlots::max_encoded_bytes()?;
    let grant = crate::scope::recovery::slots::RecoveryGrantSlots::max_encoded_bytes()?;
    let backup = crate::receipt::archive::backup::max_encoded_bytes()?;
    let floor = crate::group::floor::GroupRecoveryFloor::max_encoded_bytes()?;
    let membership = envelope(membership_payload)?;
    let group = crate::root::directory::max_group_encoded_bytes()?;
    let directory_scope = crate::root::directory::scope_descriptor_max_encoded_bytes()?;
    let actor = crate::root::directory::max_encoded_actor_bytes()?;
    let process = crate::root::directory::max_encoded_actor_process_bytes()?;
    let qualification =
        crate::scope::recovery::release::ScopeRecoveryQualified::max_encoded_bytes()?;
    let anchor = crate::state::max_state_value_bytes()?;
    let owner = envelope(16)?;
    let clock = envelope(12)?;
    let route = envelope(3 * (2 + 128) + 24 + 8)?;
    let retention = envelope(512)?;
    // Outer selected generation/applied/membership: 3 compares + 2 puts.
    // Stage16 root marker+12 original rows+absent qualified compare; 5 writes.
    // Per scope worst: old qualification, directory+physical route, clock,
    // retention, actor+process, anchor+owner index, role compare+put and one
    // grant compare+put/voter. Same-key dedup makes actual charge lower.
    let entries = add(24, mul(scopes, add(11, mul(2, voters)?)?)?)?;
    // Fixed large original rows are counted explicitly, remaining small
    // original hard/state cells conservatively bounded by canonical 8KiB each.
    let fixed = add(
        add(add(backup, mul(2, floor)?)?, group)?,
        add(
            mul(2, membership)?,
            add(envelope(64 * 1024)?, mul(24, envelope(8192)?)?)?,
        )?,
    )?;
    let per = [
        qualification,
        directory_scope,
        route,
        clock,
        retention,
        actor,
        process,
        anchor,
        owner,
        mul(2, role)?,
        mul(mul(2, voters)?, grant)?,
    ]
    .into_iter()
    .try_fold(0usize, add)?;
    let total_bytes = add(add(fixed, mul(scopes, per)?)?, mul(entries, key_bytes)?)?;
    Ok(ActivationBatchBounds {
        entries,
        key_bytes,
        value_bytes: backup
            .max(floor)
            .max(group)
            .max(membership)
            .max(role)
            .max(grant),
        total_bytes,
    })
}
