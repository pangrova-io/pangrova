//! Recovery version closure checks for grant/role provenance.
use super::super::{err, ioerr, SnapshotOwner};
use meta_protocol::{
    receipt::archive::retention::ArchiveRetentionPolicy,
    scope::recovery::slots::RecoveryVersionUse,
    snapshot::SnapshotManifest,
    state::{self, ReceiptBudget},
};
use meta_storage::{Family, ReadView};
use std::io;

impl SnapshotOwner {
    pub(super) fn recovery_version_closure(
        &self,
        view: &ReadView<'_>,
        g: u64,
        manifest: &SnapshotManifest,
        route: &meta_protocol::command::MetaScopeRoute,
        usage: &RecoveryVersionUse,
    ) -> io::Result<()> {
        use meta_protocol::{
            group::floor::advance::{FloorAdvanceAttempt, GroupRecoveryPending},
            group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
            root::directory::{self, RouteState, ScopeRoute},
            root::scope::scope_recovery_pending_key,
            scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
        };
        let prior = manifest
            .last_applied
            .ok_or_else(|| err("recovery version missing full applied boundary"))?;
        match usage {
            RecoveryVersionUse::Ordinary | RecoveryVersionUse::RootOrdinary => {
                if route.scope_id != directory::ROOT_DIRECTORY_SCOPE {
                    return Err(err(
                        "ordinary root role/grant cannot authorize a non-root scope",
                    ));
                }
                Ok(())
            }
            RecoveryVersionUse::ScopedOrdinary(witness) => {
                let q = ScopeRecoveryQualified::decode(&Self::get(
                    view,
                    Family::State,
                    &scope_recovery_qualified_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                let r = ScopeRoute::decode(&Self::get(
                    view,
                    Family::State,
                    &directory::scope_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                let (_, policy) = ArchiveRetentionPolicy::decode(&Self::get(
                    view,
                    Family::State,
                    &state::archive_retention_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                let (_, budget) = ReceiptBudget::decode(&Self::get(
                    view,
                    Family::State,
                    &state::receipt_budget_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                witness
                    .require_current(&q, &r, &policy, &budget, prior)
                    .map_err(ioerr)
            }
            RecoveryVersionUse::Pending(attempt) => {
                let raw = Self::get(
                    view,
                    Family::State,
                    &scope_recovery_pending_key(g).map_err(ioerr)?,
                )?;
                let GroupRecoveryPending::ScopeProvision(p) =
                    GroupRecoveryPending::decode(&raw).map_err(ioerr)?
                else {
                    return Err(err(
                        "snapshot scope pending role/grant has wrong pending kind",
                    ));
                };
                if p.route.scope_id != attempt.pending_scope_id
                    || p.created != attempt.created
                    || p.route.group_id != route.group_id
                    || p.route.cluster_incarnation != route.cluster_incarnation
                    || !p.created.at_or_before(prior)
                {
                    return Err(err(
                        "snapshot pending grant/role does not match original pending scope",
                    ));
                }
                let r = ScopeRoute::decode(&Self::get(
                    view,
                    Family::State,
                    &directory::scope_key(g, &attempt.pending_scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                if r.state != RouteState::Provisioning || r.binding().map_err(ioerr)? != p.route {
                    return Err(err("snapshot pending recovery scope not provisioning"));
                }
                Ok(())
            }
            RecoveryVersionUse::PendingAdvance(attempt) => {
                let raw = Self::get(
                    view,
                    Family::State,
                    &scope_recovery_pending_key(g).map_err(ioerr)?,
                )?;
                let GroupRecoveryPending::FloorAdvance(p) =
                    GroupRecoveryPending::decode(&raw).map_err(ioerr)?
                else {
                    return Err(err(
                        "snapshot pending maintenance role/grant wrong pending kind",
                    ));
                };
                if FloorAdvanceAttempt::from_pending(&p).map_err(ioerr)? != *attempt
                    || !p.created.at_or_before(prior)
                    || p.route.group_id != route.group_id
                    || p.route.cluster_incarnation != route.cluster_incarnation
                {
                    return Err(err(
                        "snapshot pending maintenance role/grant wrong exact attempt",
                    ));
                }
                let r = ScopeRoute::decode(&Self::get(
                    view,
                    Family::State,
                    &directory::scope_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                if !r.permits_ordinary(route).map_err(ioerr)? {
                    return Err(err(
                        "snapshot pending maintenance role/grant wrong active target",
                    ));
                }
                Ok(())
            }
            RecoveryVersionUse::QualifiedAdvance {
                attempt,
                floor,
                activation,
                proof_sha256,
            } => {
                let f = GroupRecoveryFloor::decode(&Self::get(
                    view,
                    Family::State,
                    &group_recovery_floor_key(g).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                f.require_applied(prior).map_err(ioerr)?;
                if f.advanced_from
                    .as_ref()
                    .is_none_or(|v| v.attempt != *attempt)
                    || f.floor() != *floor
                    || f.recorded_at != *activation
                    || f.proof_sha256 != *proof_sha256
                    || f.group_id != route.group_id
                    || f.cluster_incarnation != route.cluster_incarnation
                {
                    return Err(err("snapshot qualified maintenance role/grant wrong floor"));
                }
                let r = ScopeRoute::decode(&Self::get(
                    view,
                    Family::State,
                    &directory::scope_key(g, &route.scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                if !r.permits_ordinary(route).map_err(ioerr)? {
                    return Err(err(
                        "snapshot qualified maintenance role/grant wrong active target",
                    ));
                }
                Ok(())
            }
            RecoveryVersionUse::Qualified {
                attempt,
                floor,
                activation,
                proof_sha256,
            } => {
                let f = GroupRecoveryFloor::decode(&Self::get(
                    view,
                    Family::State,
                    &group_recovery_floor_key(g).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                f.require_applied(prior).map_err(ioerr)?;
                if f.floor() != *floor
                    || f.recorded_at != *activation
                    || f.proof_sha256 != *proof_sha256
                    || f.group_id != route.group_id
                    || f.cluster_incarnation != route.cluster_incarnation
                {
                    return Err(err(
                        "snapshot qualified role/grant not bound exact current recovery floor",
                    ));
                }
                let q = ScopeRecoveryQualified::decode(&Self::get(
                    view,
                    Family::State,
                    &scope_recovery_qualified_key(g, &attempt.pending_scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                if q.created != attempt.created
                    || q.floor_applied != *floor
                    || q.activated != *activation
                    || q.proof_sha256 != *proof_sha256
                    || q.membership != f.membership
                {
                    return Err(err(
                        "snapshot qualified recovery version differs from exact activation witness",
                    ));
                }
                let r = ScopeRoute::decode(&Self::get(
                    view,
                    Family::State,
                    &directory::scope_key(g, &attempt.pending_scope_id).map_err(ioerr)?,
                )?)
                .map_err(ioerr)?;
                q.require_route(&r, prior).map_err(ioerr)
            }
        }
    }
}
