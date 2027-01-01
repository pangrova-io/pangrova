//! A single pinned root view supplies the process enrollment, both active
//! routes and their clock floors. A shuffle identity does not permit an
//! independent read of the execution owner.
use super::*;
use meta_protocol::{
    root::{
        directory::{
            self, RootActorEnrollment, RootActorProcess, RootActorRole, ScopeRoute,
            ROOT_DIRECTORY_SCOPE,
        },
        genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    },
    shuffle::registration::REQUIRED_FEATURES,
    storage::{MembershipLimits, PersistedStoredMembership},
};

impl Selection<'_, '_, '_> {
    pub(super) fn authorize(
        &mut self,
        auth: &Authority,
        certificate: Digest,
        limits: MembershipLimits,
        coordinator: Option<&Owner>,
    ) -> Plan<(u64, InstantValue)> {
        if auth.validate().is_err() || self.at.validate_micros().is_err() || certificate == [0; 32]
        {
            return Ok(Err(Refusal::Permission));
        }
        if self.at >= auth.deadline {
            return Ok(Err(Refusal::Expired));
        }
        let horizon = if let Some(v) = coordinator {
            match self.coordinator(auth, certificate, v, limits)? {
                Ok(t) => t,
                Err(r) => return Ok(Err(r)),
            }
        } else {
            auth.deadline
        };
        let Some(marker) = self.capture(Family::HardState, ROOT_GENESIS_KEY)? else {
            return Ok(Err(Refusal::StaleRoute));
        };
        let genesis = RootGenesisCommitment::decode(&marker).map_err(err)?;
        if genesis
            .retention_released
            .as_ref()
            .is_none_or(|v| !v.released_at.at_or_before(self.before))
        {
            return Ok(Err(Refusal::StaleRoute));
        }
        let mut root_epoch = 0;
        let mut activation = 0;
        for (scope, requested) in [
            (ROOT_DIRECTORY_SCOPE, None),
            (auth.custody.scope_id.as_slice(), Some(&auth.custody)),
            (auth.execution.scope_id.as_slice(), Some(&auth.execution)),
        ] {
            let Some(raw) = self.get(directory::scope_key(self.g, scope))? else {
                return Ok(Err(Refusal::StaleRoute));
            };
            let route = ScopeRoute::decode(&raw).map_err(err)?;
            prior(route.directory_revision, self.before.index)?;
            let physical_key = state::route_key(self.g, scope);
            let Some(raw) = self.get(physical_key)? else {
                return Ok(Err(Refusal::StaleRoute));
            };
            let (rev, selected, version) = state::decode_route(&raw).map_err(err)?;
            prior(rev, self.before.index)?;
            // execution::authorize above already pinned the same execution
            // qualification in this batch. Adding that strict compare twice
            // invalidates the batch before a Coordinator can publish proof.
            let execution_qualified =
                coordinator.is_some() && scope == auth.execution.scope_id.as_slice();
            if selected.scope_id != scope
                || selected.cluster_incarnation != auth.custody.cluster_incarnation
                || selected.group_id != auth.custody.group_id
                || requested.is_some_and(|v| *v != selected)
                || !route.permits_ordinary(&selected).map_err(err)?
                || (!execution_qualified
                    && !crate::root::admin::scope_qualified(
                        self.view,
                        self.g,
                        &route,
                        self.before,
                        self.batch,
                    )?)
            {
                return Ok(Err(Refusal::StaleRoute));
            }
            if scope == ROOT_DIRECTORY_SCOPE {
                root_epoch = selected.authority_epoch;
            }
            if scope == auth.custody.scope_id {
                activation = version;
            }
            let Some(raw) = self.get(state::clock_key(self.g, scope))? else {
                return Ok(Err(Refusal::StaleRoute));
            };
            let (cut, floor) = state::decode_clock(&raw).map_err(err)?;
            prior(cut, self.before.index)?;
            if self.at < floor {
                return Ok(Err(Refusal::ClockRegression));
            }
        }
        let Some(raw) = self.get(directory::group_key(self.g, &auth.custody.group_id))? else {
            return Ok(Err(Refusal::StaleRoute));
        };
        let (rev, group) = directory::GroupDescriptor::decode(&raw).map_err(err)?;
        prior(rev, self.before.index)?;
        let member_raw = need(self.view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?;
        let membership = PersistedStoredMembership::decode(&member_raw, limits).map_err(err)?;
        if group.group_id != auth.custody.group_id
            || group.cluster_incarnation != auth.custody.cluster_incarnation
            || group.capability_set & REQUIRED_FEATURES != REQUIRED_FEATURES
            || group
                .require_current_membership(&membership, self.before)
                .is_err()
        {
            return Ok(Err(Refusal::StaleRoute));
        }
        if coordinator.is_some() {
            return Ok(Ok((activation, horizon)));
        }
        let Some(raw) = self.get(directory::actor_enrollment_key(self.g, certificate))? else {
            return Ok(Err(Refusal::Permission));
        };
        let (rev, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
        prior(rev, self.before.index)?;
        if actor.certificate_sha256 != certificate {
            return Err(err("shuffle actor key mismatch"));
        }
        if !actor.active
            || actor.role != RootActorRole::Shuffle
            || rev != auth.enrollment
            || actor.logical_id != auth.actor
            || actor.process_incarnation != auth.process
            || actor.cluster_incarnation != auth.custody.cluster_incarnation
            || actor.root_authority_epoch != root_epoch
            || actor.registry_authority_epoch != auth.custody.authority_epoch
            || actor.allowed_scopes.as_slice() != [auth.custody.scope_id.clone()]
        {
            return Ok(Err(Refusal::Permission));
        }
        let process = RootActorProcess::for_actor(&actor).map_err(err)?;
        let raw = self
            .get(process.key(self.g))?
            .ok_or_else(|| err("missing shuffle process"))?;
        let (cut, indexed) = RootActorProcess::decode(&raw).map_err(err)?;
        prior(cut, self.before.index)?;
        if indexed != process {
            return Err(err("shuffle process key mismatch"));
        }
        Ok(Ok((activation, horizon)))
    }
}
