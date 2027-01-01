//! Deterministic decisions over coordinator registry records.
//! Callers pin the records and verify the scope, committed clock floor and revisions.
//! This module never reads a database or samples a clock.
pub(crate) mod membership;

use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::{
        check_actor, CoordinatorCredentialIndex, CoordinatorMembershipCell, CoordinatorPurpose,
        VerifiedCoordinatorActor,
    },
    root::directory::RootActorEnrollment,
};

/// Records selected by an authority read or the deterministic apply path.
/// A registration is evidence to check, never a reusable authorization grant.
pub struct CoordinatorLeaseEvidence<'a> {
    pub enrollment: &'a RootActorEnrollment,
    pub enrollment_revision: u64,
    pub registry: &'a MetaScopeRoute,
    pub member: &'a CoordinatorMembershipCell,
    pub credential: &'a CoordinatorCredentialIndex,
}

impl CoordinatorLeaseEvidence<'_> {
    /// Return the exclusive lease boundary for this target and operation.
    pub fn authorized_until(
        &self,
        target: &MetaScopeRoute,
        observed: InstantValue,
        purpose: CoordinatorPurpose,
    ) -> Option<InstantValue> {
        let identity = &self.member.member.fence.identity;
        if self.member.enrollment.enrollment_revision != self.enrollment_revision
            || identity.coordinator_id != self.enrollment.logical_id
            || identity.incarnation != self.enrollment.process_incarnation
        {
            return None;
        }
        self.credential
            .require_current(
                self.member,
                self.registry,
                self.enrollment.certificate_sha256,
            )
            .ok()?;
        let actor = VerifiedCoordinatorActor {
            fence: self.credential.fence.clone(),
            membership_route: self.registry.clone(),
            authorized_route: target.clone(),
        };
        check_actor(
            &self.member.member,
            &actor,
            self.registry,
            target,
            observed,
            purpose,
            None,
        )
        .ok()?;
        Some(self.member.member.expires_at)
    }
}
