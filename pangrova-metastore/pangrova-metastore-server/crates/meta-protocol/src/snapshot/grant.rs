//! The original co-located scoped snapshot-install role grant. This record
//! is accepted only through the original authenticated admin/backup issuer;
//! it is never minted by snapshot receiver or a provider proof. The durable
//! grant predates an allowed snapshot interval, avoiding a circular digest
//! of a snapshot containing the grant itself.
use crate::{
    command::{framed, opaque, read_frame, InstantValue, MetaScopeRoute},
    receipt::archive::transfer::ArchiveActor,
    state::{generation_prefix, AnchorState, GroupPlacementIdentity},
    storage::{self, CodecError, Cursor, Kind, PersistedLogId},
};
pub const FEATURE_SNAPSHOT_INSTALL_GRANT: u64 = 128;
const MAX_PAYLOAD: usize = 16 * 1024;
pub const MAX_SCOPE_GRANT_SLOTS: usize = 32;
pub fn max_encoded_bytes() -> Result<usize, CodecError> {
    storage::max_encoded_envelope_bytes(MAX_PAYLOAD)
}
/// Exact shared future physical recovery roster: one scoped role plus the
/// bounded permanent original stable-node grant slots, including full keys
/// and maximum canonical envelopes. Root provisioning and snapshot closure
/// use this single calculation; no local policy or another counter ledger.
pub fn scope_recovery_capacity(scope: &[u8]) -> Result<(u64, u64), CodecError> {
    let slots = u64::try_from(MAX_SCOPE_GRANT_SLOTS).map_err(|_| CodecError::Bounds)?;
    let role = crate::snapshot::role::role_key(1, scope)?
        .len()
        .checked_add(crate::scope::recovery::slots::RecoveryRoleSlots::max_encoded_bytes()?)
        .ok_or(CodecError::Bounds)?;
    let grant = grant_key(1, scope, 0)?
        .len()
        .checked_add(crate::scope::recovery::slots::RecoveryGrantSlots::max_encoded_bytes()?)
        .ok_or(CodecError::Bounds)?;
    let bytes = u64::try_from(role)
        .map_err(|_| CodecError::Bounds)?
        .checked_add(
            u64::try_from(grant)
                .map_err(|_| CodecError::Bounds)?
                .checked_mul(slots)
                .ok_or(CodecError::Bounds)?,
        )
        .ok_or(CodecError::Bounds)?;
    Ok((slots.checked_add(1).ok_or(CodecError::Bounds)?, bytes))
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotInstallGrant {
    pub route: MetaScopeRoute,
    pub target: GroupPlacementIdentity,
    pub actor: ArchiveActor,
    pub credential_sha256: [u8; 32],
    pub original_authority_sha256: [u8; 32],
    pub issued_log: PersistedLogId,
    pub maximum_target_log: PersistedLogId,
    pub last_change_log: PersistedLogId,
    pub last_intent_sha256: [u8; 32],
    pub active: bool,
    pub issued_clock: InstantValue,
    pub expires_at: InstantValue,
}
impl SnapshotInstallGrant {
    fn payload(&self) -> Result<Vec<u8>, CodecError> {
        self.route.validate()?;
        self.issued_clock.validate()?;
        self.expires_at.validate()?;
        if self.route.cluster_incarnation != self.target.cluster_incarnation
            || self.route.group_id != self.target.group_id
            || self.issued_log.index == 0
            || !self.issued_log.at_or_before(self.maximum_target_log)
            || !self.issued_log.at_or_before(self.last_change_log)
            || self.active && self.issued_log != self.last_change_log
            || self.last_intent_sha256 == [0; 32]
            || self.issued_clock.nano % 1000 != 0
            || self.expires_at.nano % 1000 != 0
            || self.expires_at <= self.issued_clock
            || self.credential_sha256 == [0; 32]
            || self.original_authority_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        framed(&mut p, &self.target.encode()?)?;
        self.actor.append(&mut p)?;
        p.extend(self.credential_sha256);
        p.extend(self.original_authority_sha256);
        self.issued_log.append_payload(&mut p);
        self.maximum_target_log.append_payload(&mut p);
        self.last_change_log.append_payload(&mut p);
        p.extend(self.last_intent_sha256);
        p.push(u8::from(self.active));
        self.issued_clock.append(&mut p);
        self.expires_at.append(&mut p);
        if p.len() > MAX_PAYLOAD {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        storage::encode(
            Kind::SnapshotInstallGrant,
            self.last_change_log.index,
            FEATURE_SNAPSHOT_INSTALL_GRANT,
            &self.payload()?,
            MAX_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, features, p) = storage::decode(
            Kind::SnapshotInstallGrant,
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
            target: GroupPlacementIdentity::decode(&read_frame(&mut r, 512)?)?,
            actor: ArchiveActor::read(&mut r)?,
            credential_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            original_authority_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            issued_log: PersistedLogId::read_payload(&mut r)?,
            maximum_target_log: PersistedLogId::read_payload(&mut r)?,
            last_change_log: PersistedLogId::read_payload(&mut r)?,
            last_intent_sha256: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            active: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::NonCanonical),
            },
            issued_clock: InstantValue::read(&mut r)?,
            expires_at: InstantValue::read(&mut r)?,
        };
        r.finish()?;
        if rev != v.last_change_log.index || v.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    /// The one selector owner reads current exact original grant, route, actor
    /// and clock from the same prior selected generation and compares their raw
    /// preimages in the final atomic batch. No cross-group read is sufficient.
    pub fn require_current(
        &self,
        route: &MetaScopeRoute,
        target: &GroupPlacementIdentity,
        actor: &ArchiveActor,
        credential: [u8; 32],
        anchor: &AnchorState,
        prior: PersistedLogId,
        incoming: PersistedLogId,
        clock_floor: InstantValue,
        now: InstantValue,
    ) -> Result<(), CodecError> {
        self.payload()?;
        clock_floor.validate()?;
        now.validate()?;
        if !self.active
            || &self.route != route
            || &self.target != target
            || &self.actor != actor
            || self.credential_sha256 != credential
            || !self.issued_log.at_or_before(prior)
            || !self.issued_log.at_or_before(incoming)
            || !incoming.at_or_before(self.maximum_target_log)
            || self.issued_clock > clock_floor
            || now.nano % 1000 != 0
            || now < clock_floor
            || now >= self.expires_at
            || self.expires_at > anchor.anchor.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        self.actor.require_current(anchor, now)
    }
}
/// One stable node slot per original scope; replacement storage generation
/// is a value fence, never an additional old active authority/key.
pub fn grant_key(generation: u64, scope: &[u8], node_id: u64) -> Result<Vec<u8>, CodecError> {
    opaque(scope)?;
    let mut k = generation_prefix(generation)?;
    k.extend([27, 1]);
    framed(&mut k, scope)?;
    framed(&mut k, &node_id.to_be_bytes())?;
    Ok(k)
}
pub fn grant_range(generation: u64, scope: &[u8]) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    opaque(scope)?;
    let mut start = generation_prefix(generation)?;
    start.extend([27, 1]);
    framed(&mut start, scope)?;
    let end = crate::state::prefix_upper_bound(&start)?;
    Ok((start, end))
}
pub fn validate_relative(
    auxiliary: bool,
    key: &[u8],
    value: &[u8],
) -> Result<crate::scope::recovery::slots::RecoveryGrantSlots, CodecError> {
    if auxiliary {
        return Err(CodecError::Kind);
    }
    let mut r = Cursor::new(key);
    if r.u8()? != 27 || r.u8()? != 1 {
        return Err(CodecError::Kind);
    }
    let scope = read_frame(&mut r, 128)?;
    let node = u64::from_be_bytes(
        read_frame(&mut r, 8)?
            .try_into()
            .map_err(|_| CodecError::NonCanonical)?,
    );
    r.finish()?;
    let cell = crate::scope::recovery::slots::RecoveryGrantSlots::decode(value)?;
    let grant = &cell
        .current
        .as_ref()
        .or(cell.pending.as_ref())
        .or(cell.ordinary.as_ref())
        .ok_or(CodecError::Inconsistent)?
        .record;
    if grant.route.scope_id != scope
        || grant.target.node_id != node
        || grant_key(1, &scope, node)?.get(9..) != Some(key)
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(cell)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::AnchorReceipt;
    fn t(s: i64) -> InstantValue {
        InstantValue {
            epoch_second: s,
            nano: 0,
        }
    }
    fn log(i: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index: i,
        }
    }
    fn fixture() -> (SnapshotInstallGrant, AnchorState) {
        let route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: b"scope".to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        };
        let target = GroupPlacementIdentity {
            cluster_incarnation: route.cluster_incarnation.clone(),
            group_id: route.group_id.clone(),
            node_id: 2,
            storage_generation: 1,
        };
        let actor = ArchiveActor {
            execution_id: "archive".into(),
            owner_id: "owner".into(),
            owner_incarnation: "inc".into(),
            fencing_token: 9,
        };
        let anchor = AnchorState {
            anchor: AnchorReceipt {
                execution_id: actor.execution_id.clone(),
                owner_id: actor.owner_id.clone(),
                owner_incarnation: actor.owner_incarnation.clone(),
                fencing_token: 9,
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
        (
            SnapshotInstallGrant {
                route,
                target,
                actor,
                credential_sha256: [7; 32],
                original_authority_sha256: [8; 32],
                issued_log: log(2),
                maximum_target_log: log(9),
                last_change_log: log(2),
                last_intent_sha256: [6; 32],
                active: true,
                issued_clock: t(2),
                expires_at: t(80),
            },
            anchor,
        )
    }
    #[test]
    fn exact_grant_binding_full_log_interval_actor_credential_and_expiry() {
        let (g, a) = fixture();
        let raw = g.encode().unwrap();
        assert_eq!(SnapshotInstallGrant::decode(&raw).unwrap(), g);
        let key = grant_key(7, &g.route.scope_id, g.target.node_id).unwrap();
        assert!(
            crate::scope::recovery::slots::RecoveryGrantSlots::new_current(g.clone(), log(2))
                .is_err()
        );
        let mut scoped = g.clone();
        scoped.actor.execution_id = crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID.into();
        let cell = crate::scope::recovery::slots::RecoveryGrantSlots::new_scoped_grant(
            crate::scope::recovery::slots::ScopedArchiveAuthority {
                activated: log(1),
                qualification_sha256: [2; 32],
                policy_config_sha256: [3; 32],
            },
            scoped,
            log(2),
        )
        .unwrap();
        let cell_raw = cell.encode().unwrap();
        assert_eq!(
            validate_relative(false, &key[9..], &cell_raw).unwrap(),
            cell
        );
        assert!(validate_relative(false, &key[9..], &raw).is_err());
        assert!(validate_relative(true, &key[9..], &cell_raw).is_err());
        let check = |prior, incoming, now| {
            g.require_current(
                &g.route,
                &g.target,
                &g.actor,
                [7; 32],
                &a,
                prior,
                incoming,
                t(2),
                now,
            )
        };
        assert!(check(log(2), log(3), t(3)).is_ok());
        assert!(check(log(1), log(3), t(3)).is_err());
        assert!(check(log(2), log(10), t(3)).is_err());
        assert!(check(log(2), log(3), t(80)).is_err());
        assert!(check(
            PersistedLogId {
                term: 1,
                node_id: 2,
                index: 2
            },
            log(3),
            t(3)
        )
        .is_err());
        assert!(check(
            log(2),
            PersistedLogId {
                term: 1,
                node_id: 2,
                index: 9
            },
            t(3)
        )
        .is_err());
        let mut target = g.target.clone();
        target.storage_generation += 1;
        assert!(g
            .require_current(
                &g.route,
                &target,
                &g.actor,
                [7; 32],
                &a,
                log(2),
                log(3),
                t(2),
                t(3)
            )
            .is_err());
        assert!(g
            .require_current(
                &g.route,
                &g.target,
                &g.actor,
                [8; 32],
                &a,
                log(2),
                log(3),
                t(2),
                t(3)
            )
            .is_err());
        let mut stale = a.clone();
        stale.anchor.fencing_token += 1;
        assert!(g
            .require_current(
                &g.route,
                &g.target,
                &g.actor,
                [7; 32],
                &stale,
                log(2),
                log(3),
                t(2),
                t(3)
            )
            .is_err());
    }
}

#[cfg(test)]
mod capacity_tests {
    use super::*;
    #[test]
    fn full_permanent_recovery_slot_capacity_is_canonical() {
        let scope = b"scope";
        let (n, bytes) = scope_recovery_capacity(scope).unwrap();
        assert_eq!(n, 33);
        let role = (crate::snapshot::role::role_key(2, scope).unwrap().len()
            + crate::scope::recovery::slots::RecoveryRoleSlots::max_encoded_bytes().unwrap())
            as u64;
        let grant = (grant_key(2, scope, u64::MAX).unwrap().len()
            + crate::scope::recovery::slots::RecoveryGrantSlots::max_encoded_bytes().unwrap())
            as u64;
        assert_eq!(bytes, role + 32 * grant);
        assert!(scope_recovery_capacity(b"").is_err());
    }
}
