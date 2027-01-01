// SPDX-License-Identifier: Apache-2.0
//! Commit-time selection for source writes made under a global or per-table term.
//! Every read uses Selected::get. The source writer compares these preimages
//! together with the business rows, receipt and applied index in its AtomicBatch.
use super::*;
use meta_protocol::{
    command::InstantValue,
    coordinator::CoordinatorFence,
    execution::owner::{LeadershipPurpose, LeadershipTerm},
    root::directory::EXECUTION_OWNER_SCOPE,
};

pub(super) struct SelectedLeadership {
    pub holder: CoordinatorFence,
    pub valid_through: InstantValue,
}

impl Selected<'_, '_> {
    /// Select only the requested role, even when one process holds both slots.
    /// A matched term is necessary but never sufficient for a domain action.
    pub(super) fn leadership(
        &mut self,
        target: &MetaScopeRoute,
        purpose: LeadershipPurpose,
        epoch: i64,
        now: InstantValue,
    ) -> io::Result<Option<SelectedLeadership>> {
        if epoch <= 0 || now.validate_micros().is_err() {
            return Ok(None);
        }
        let Some((execution, _)) = self.active_route(EXECUTION_OWNER_SCOPE)? else {
            return Ok(None);
        };
        if execution.group_id != target.group_id
            || execution.cluster_incarnation != target.cluster_incarnation
            || !self.current_scope_clock(EXECUTION_OWNER_SCOPE, now)?
        {
            return Ok(None);
        }
        let Some(raw) = self.get(purpose.key(self.generation).map_err(err)?)? else {
            return Ok(None);
        };
        let (revision, term) = LeadershipTerm::decode_slot(&raw, purpose).map_err(err)?;
        prior(revision, self.previous)?;
        let Some(term) = term else {
            return Ok(None);
        };
        // A table lookup key omits its attempt, so decoding only proves the table ID.
        // The command must supply the exact granting attempt as well as the epoch.
        if term.purpose != purpose {
            return Ok(None);
        }
        let identity = &term.holder.identity;
        let key =
            coordinator::member_key(self.generation, &identity.coordinator_id).map_err(err)?;
        let Some(raw) = self.get(key)? else {
            return Ok(None);
        };
        let (revision, current) = CoordinatorMembershipCell::decode(&raw).map_err(err)?;
        prior(revision, self.previous)?;
        if !term.held_by(&current.member.fence, epoch, now) {
            return Ok(None);
        }
        // Readiness, registration clock, credential, enrollment and incarnation
        // must still match. A newer registration cannot inherit the old term.
        let Some(ready) = self.coordinator_lease(
            current.enrollment.certificate_sha256,
            Some((
                current.enrollment.enrollment_revision,
                &identity.coordinator_id,
                &identity.incarnation,
            )),
            target,
            now,
            CoordinatorPurpose::NewQuery,
        )?
        else {
            return Ok(None);
        };
        Ok(Some(SelectedLeadership {
            holder: term.holder,
            valid_through: term.expires_at.min(ready),
        }))
    }

    pub(super) fn current_scope_clock(
        &mut self,
        scope: &[u8],
        now: InstantValue,
    ) -> io::Result<bool> {
        let Some(raw) = self.get(state::clock_key(self.generation, scope).map_err(err)?)? else {
            return Ok(false);
        };
        let (rev, clock) = state::decode_clock(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        Ok(now >= clock)
    }
}
