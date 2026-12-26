//! Read-only proof of the exact current co-located scope roster. Directory
//! group count is not a local scope count. This module does not change any
//! admission/route, grant permission, or authorize snapshot publication;
//! callers must retain the original selected role/grant/backup CAS.
use crate::{
    command::MetaScopeRoute,
    root::directory::{DirectoryBudget, RouteState, ScopeRoute, ROOT_DIRECTORY_SCOPE},
    root::genesis::RootGenesisCommitment,
    root::scope::ScopeRecoveryPending,
    scope::recovery::release::ScopeRecoveryQualified,
    scope::recovery::roster::MAX_RECOVERY_SCOPES,
    storage::{CodecError, PersistedLogId},
};
pub struct LocalScopeRoster<'a> {
    root: &'a MetaScopeRoute,
    applied: PersistedLogId,
    expected: usize,
    pending: Option<&'a ScopeRecoveryPending>,
    seen: usize,
    prior_key: Option<Vec<u8>>,
    seen_root: bool,
    seen_pending: bool,
    released: bool,
}
impl<'a> LocalScopeRoster<'a> {
    /// Initial root remains strictly one group/one scope. Only an actual
    /// committed release permits qualification of a later co-located roster.
    /// This preflight never authorizes any remote scope or infers absence.
    pub fn begin(
        directory: &DirectoryBudget,
        marker: &RootGenesisCommitment,
        root: &'a MetaScopeRoute,
        applied: PersistedLogId,
        pending: Option<&'a ScopeRecoveryPending>,
    ) -> Result<Self, CodecError> {
        directory.validate()?;
        marker.encode()?;
        root.validate()?;
        if root.scope_id != ROOT_DIRECTORY_SCOPE
            || root.directory_revision > applied.index
            || directory.groups == 0
            || directory.transfers != 0
            || marker
                .ready
                .as_ref()
                .is_none_or(|r| !r.ready_at.at_or_before(applied))
        {
            return Err(CodecError::Inconsistent);
        }
        let released = match marker.retention_released.as_ref() {
            None => false,
            Some(r) if r.released_at.at_or_before(applied) => true,
            _ => return Err(CodecError::Inconsistent),
        };
        let expected = usize::try_from(directory.scopes).map_err(|_| CodecError::Bounds)?;
        if expected == 0
            || expected > MAX_RECOVERY_SCOPES
            || (!released && (directory.groups != 1 || expected != 1 || pending.is_some()))
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(p) = pending {
            if !released
                || expected < 2
                || !p.created.at_or_before(applied)
                || p.route.group_id != root.group_id
                || p.route.cluster_incarnation != root.cluster_incarnation
                || p.route.scope_id == ROOT_DIRECTORY_SCOPE
            {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(Self {
            root,
            applied,
            expected,
            pending,
            seen: 0,
            prior_key: None,
            seen_root: false,
            seen_pending: false,
            released,
        })
    }
    /// Every actual row must be supplied in canonical ordered scope-key order,
    /// and point to this same physical group. The caller validates raw key,
    /// full membership and the pending record's exact current group witness.
    pub fn observe(
        &mut self,
        route: &ScopeRoute,
        qualified: Option<&ScopeRecoveryQualified>,
    ) -> Result<(), CodecError> {
        let binding = route.binding()?;
        let canonical_key = crate::root::directory::scope_key(1, &binding.scope_id)?;
        if self.seen >= self.expected
            || route.directory_revision > self.applied.index
            || binding.group_id != self.root.group_id
            || binding.cluster_incarnation != self.root.cluster_incarnation
            || route.transfer_id.is_some()
            || self.prior_key.as_ref().is_some_and(|p| p >= &canonical_key)
        {
            return Err(CodecError::Inconsistent);
        }
        if binding.scope_id == ROOT_DIRECTORY_SCOPE {
            if self.seen_root
                || binding != *self.root
                || route.state != RouteState::Active
                || route.parent_id.is_some()
                || qualified.is_some()
            {
                return Err(CodecError::Inconsistent);
            }
            self.seen_root = true;
        } else {
            if !self.released {
                return Err(CodecError::Inconsistent);
            }
            match self.pending {
                Some(p) if p.route.scope_id == binding.scope_id => {
                    if self.seen_pending
                        || p.route != binding
                        || route.state != RouteState::Provisioning
                        || qualified.is_some()
                    {
                        return Err(CodecError::Inconsistent);
                    }
                    self.seen_pending = true;
                }
                _ => {
                    if route.state != RouteState::Active {
                        return Err(CodecError::Inconsistent);
                    }
                    qualified
                        .ok_or(CodecError::Inconsistent)?
                        .require_route(route, self.applied)?;
                }
            }
        }
        self.seen += 1;
        self.prior_key = Some(canonical_key);
        Ok(())
    }
    pub fn finish(self) -> Result<(), CodecError> {
        if self.seen != self.expected
            || !self.seen_root
            || self.seen_pending != self.pending.is_some()
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::InstantValue,
        root::directory::CoverageRange,
        root::genesis::{RootGenesisReadyMark, RootGenesisRetentionRelease},
    };
    fn id(index: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        }
    }
    fn marker(released: bool) -> RootGenesisCommitment {
        RootGenesisCommitment {
            operator_signer_sha256: [1; 32],
            signed_manifest_sha256: [2; 32],
            root_genesis_sha256: [3; 32],
            initial_membership_sha256: [4; 32],
            unreleased_max_log_entries: 128,
            unreleased_max_log_bytes: 1000000,
            committed_at: Some(id(1)),
            ready: Some(RootGenesisReadyMark {
                proof_sha256: [5; 32],
                ready_at: id(2),
            }),
            retention_released: released.then_some(RootGenesisRetentionRelease {
                proof_sha256: [6; 32],
                released_at: id(3),
            }),
        }
    }
    fn budget(groups: u64, scopes: u64) -> DirectoryBudget {
        DirectoryBudget {
            max_groups: 4,
            max_scopes: 8,
            max_transfers: 1,
            max_actors: 4,
            max_bytes: 1000000,
            groups,
            scopes,
            transfers: 0,
            actors: 1,
            bytes: 1000,
            reserved_group_bytes: 0,
        }
    }
    fn route(scope: &[u8], state: RouteState, rev: u64) -> ScopeRoute {
        ScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            stable_scope_id: scope.to_vec(),
            parent_id: None,
            coverage: CoverageRange::SingletonSystem,
            home_group_id: b"root".to_vec(),
            owner_epoch: 1,
            directory_revision: rev,
            authority_epoch: 1,
            state,
            transfer_id: None,
        }
    }
    #[test]
    fn exact_current_root_roster_is_not_global_group_count() {
        let root = route(ROOT_DIRECTORY_SCOPE, RouteState::Active, 1);
        let binding = root.binding().unwrap();
        assert!(
            LocalScopeRoster::begin(&budget(2, 1), &marker(false), &binding, id(2), None).is_err()
        );
        let mut initial =
            LocalScopeRoster::begin(&budget(1, 1), &marker(false), &binding, id(2), None).unwrap();
        initial.observe(&root, None).unwrap();
        initial.finish().unwrap();
        let active = route(
            crate::coordinator::COORDINATOR_REGISTRY_SCOPE,
            RouteState::Active,
            4,
        );
        let q = ScopeRecoveryQualified {
            route: active.binding().unwrap(),
            created: id(4),
            activated: id(8),
            floor_applied: id(6),
            membership: id(1),
            stable_route_sha256: ScopeRecoveryQualified::stable_route_sha256(&active).unwrap(),
            proof_sha256: [7; 32],
            retained_through: InstantValue {
                epoch_second: 100,
                nano: 0,
            },
            authorization_valid_through: InstantValue {
                epoch_second: 90,
                nano: 0,
            },
        };
        let mut rows = vec![(&root, None), (&active, Some(&q))];
        rows.sort_by_key(|(r, _)| {
            crate::root::directory::scope_key(1, &r.stable_scope_id).unwrap()
        });
        let mut roster =
            LocalScopeRoster::begin(&budget(2, 2), &marker(true), &binding, id(9), None).unwrap();
        for (r, q) in &rows {
            roster.observe(r, *q).unwrap()
        }
        roster.finish().unwrap();
        let mut missing =
            LocalScopeRoster::begin(&budget(2, 2), &marker(true), &binding, id(9), None).unwrap();
        missing.observe(&root, None).unwrap();
        assert!(missing.finish().is_err());
        let mut foreign = active.clone();
        foreign.home_group_id = b"remote".to_vec();
        let mut wrong =
            LocalScopeRoster::begin(&budget(2, 2), &marker(true), &binding, id(9), None).unwrap();
        assert!(wrong.observe(&foreign, Some(&q)).is_err());
        let mut absent =
            LocalScopeRoster::begin(&budget(2, 2), &marker(true), &binding, id(9), None).unwrap();
        assert!(absent.observe(&active, None).is_err());
        let mut stale =
            LocalScopeRoster::begin(&budget(2, 2), &marker(true), &binding, id(7), None).unwrap();
        assert!(stale.observe(&active, Some(&q)).is_err());
        let pending_route = route(
            crate::worker::WORKER_REGISTRY_SCOPE,
            RouteState::Provisioning,
            9,
        );
        let pending = ScopeRecoveryPending {
            route: pending_route.binding().unwrap(),
            created: id(9),
            membership: id(1),
            group_descriptor_sha256: [10; 32],
        };
        let mut pending_rows = vec![(&root, None), (&active, Some(&q)), (&pending_route, None)];
        pending_rows.sort_by_key(|(r, _)| {
            crate::root::directory::scope_key(1, &r.stable_scope_id).unwrap()
        });
        let mut correct = LocalScopeRoster::begin(
            &budget(2, 3),
            &marker(true),
            &binding,
            id(10),
            Some(&pending),
        )
        .unwrap();
        for (r, q) in &pending_rows {
            correct.observe(r, *q).unwrap()
        }
        correct.finish().unwrap();
        let mut wrong = LocalScopeRoster::begin(
            &budget(2, 3),
            &marker(true),
            &binding,
            id(10),
            Some(&pending),
        )
        .unwrap();
        let mut changed = pending_route.clone();
        changed.directory_revision = 10;
        assert!(wrong.observe(&changed, None).is_err());
    }
}
