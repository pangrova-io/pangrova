//! One durable original recovery floor for physical log purge and snapshot
//! advertisement. The selected state remains the only persisted authority.
//! Nonconsensus physical checks use the same injected trusted host clock.
use meta_protocol::{
    command::InstantValue,
    group::floor::advance::GroupRecoveryPending,
    group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
    root::genesis::{self, RootGenesisBody, RootGenesisCommitment, RootGenesisHistory},
    root::scope::scope_recovery_pending_key,
    state::{self, GroupPlacementIdentity},
    storage::{MembershipLimits, PersistedLogId, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn read(v: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
    v.read(family, key).map_err(err)
}
fn required(v: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    read(v, family, key)?.ok_or_else(|| err("original selected recovery floor preimage missing"))
}
#[derive(Clone)]
pub struct GroupRecoveryRuntime {
    pub placement: GroupPlacementIdentity,
    pub clock: Arc<dyn crate::replica::TrustedReadClock>,
    pub crypto: Arc<rustls::crypto::CryptoProvider>,
    pub authority: Arc<dyn crate::replica::GroupArchiveAuthority>,
    pub local: crate::replica::LocalRootRecoveryIdentity,
    pub recovery_timeout: std::time::Duration,
}
pub(crate) enum Gate {
    // An unactivated, zero-authority diagnostic group has no real floor.
    // Actual running group always requires its exact committed floor.
    Diagnostic,
    Held,
    Proven(FloorCut),
    Historical(FloorCut), // Prior valid floor; current membership must be requalified before another purge.
}
pub(crate) struct FloorCut {
    pub(crate) floor: GroupRecoveryFloor,
    pub(crate) pending: Option<GroupRecoveryPending>,
    selector: Vec<u8>,
    key: Vec<u8>,
    raw: Vec<u8>,
    membership_raw: Vec<u8>,
    target_marker_raw: Option<Vec<u8>>,
}
impl FloorCut {
    pub(crate) fn require_time(&self, now: InstantValue) -> io::Result<()> {
        now.validate().map_err(err)?;
        let (r1, r2) = self.floor.backup.original_retention();
        if now.nano % 1000 != 0
            || now < r1.observed_at.max(r2.observed_at)
            || now >= self.floor.effective_deadline()
            || self.floor.invalidated_at.is_some()
        {
            return Err(err(
                "current immutable recovery floor retention expired or clock regressed",
            ));
        }
        Ok(())
    }
    pub(crate) fn require_purge_time(&self, now: InstantValue) -> io::Result<()> {
        self.require_time(now)?;
        if !self.floor.covers_new_purge_at(now).map_err(err)? {
            return Err(err(
                "current immutable recovery floor cannot cover new purge protection horizon",
            ));
        }
        Ok(())
    }
    pub(crate) fn permits_purge(&self, target: PersistedLogId) -> io::Result<bool> {
        if let Some(p) = &self.pending {
            if !self.floor.floor().at_or_before(p.created())
                || self.floor.floor().index >= p.created().index
            {
                return Err(err(
                    "scope recovery pending must follow previous proven recovery floor",
                ));
            }
        }
        self.floor.permits_purge(target).map_err(err)
    }
    pub(crate) fn permits_publish(&self, target: PersistedLogId) -> bool {
        self.pending.is_none()
            && self.floor.invalidated_at.is_none()
            && target == self.floor.floor()
    }
    // Exact selected generation and authoritative floor CAS. A newly
    // pending scope can safely coexist with a previously scheduled purge
    // strictly below its creation; it does not revoke the immutable old floor.
    pub(crate) fn compare(&self, batch: &mut AtomicBatch) -> io::Result<()> {
        batch
            .compare(
                Family::HardState,
                state::ACTIVE_GENERATION_KEY,
                Some(&self.selector),
            )
            .map_err(err)?;
        batch
            .compare(Family::State, &self.key, Some(&self.raw))
            .map_err(err)?;
        // Membership is part of the Proven/Historical classification, and
        // must survive the same physical pre-WAL CAS as selector/floor.
        batch
            .compare(
                Family::HardState,
                state::APPLIED_MEMBERSHIP_KEY,
                Some(&self.membership_raw),
            )
            .map_err(err)?;
        if let Some(raw) = &self.target_marker_raw {
            batch
                .compare(
                    Family::HardState,
                    meta_protocol::group::provision::GROUP_BOOTSTRAP_KEY,
                    Some(raw),
                )
                .map_err(err)?;
        }
        Ok(())
    }
}
pub(crate) fn selected(
    v: &ReadView<'_>,
    placement: Option<&GroupPlacementIdentity>,
    membership_limits: MembershipLimits,
) -> io::Result<Gate> {
    use meta_protocol::group::provision::{GroupBootstrapMarker, GROUP_BOOTSTRAP_KEY};
    let marker = read(v, Family::HardState, genesis::ROOT_GENESIS_KEY)?
        .map(|r| RootGenesisCommitment::decode(&r).map_err(err))
        .transpose()?;
    let target_marker_raw = read(v, Family::HardState, GROUP_BOOTSTRAP_KEY)?;
    let target = target_marker_raw
        .as_ref()
        .map(|r| GroupBootstrapMarker::decode(r).map_err(err))
        .transpose()?;
    if marker.is_some() && target.is_some() {
        return Err(err("root and target recovery markers coexist"));
    }
    if let (Some(target), Some(placement)) = (&target, placement) {
        let body = target.body().map_err(err)?;
        if body.root_route.cluster_incarnation != placement.cluster_incarnation
            || body.target_group_id != placement.group_id
        {
            return Err(err(
                "target bootstrap marker differs from actual local placement",
            ));
        }
    }
    if marker
        .as_ref()
        .is_some_and(|m| m.retention_released.is_none())
    {
        return Ok(Gate::Held);
    }
    let selector = read(v, Family::HardState, state::ACTIVE_GENERATION_KEY)?;
    let Some(selector) = selector else {
        return if placement.is_some() || marker.is_some() || target.is_some() {
            Err(err("live group lacks selected state generation"))
        } else {
            Ok(Gate::Diagnostic)
        };
    };
    let generation = state::decode_active_generation(&selector).map_err(err)?;
    let key = group_recovery_floor_key(generation).map_err(err)?;
    let Some(raw) = read(v, Family::State, &key)? else {
        return if marker.is_some() {
            Err(err("released root lacks same committed recovery floor"))
        } else if placement.is_some() || target.is_some() {
            Ok(Gate::Held)
        } else {
            Ok(Gate::Diagnostic)
        };
    };
    if target.as_ref().is_some_and(|m| m.committed_at.is_none()) {
        return Err(err(
            "uncommitted target cannot have a selected recovery floor",
        ));
    }
    let floor = GroupRecoveryFloor::decode(&raw).map_err(err)?;
    let applied = PersistedLogId::decode(&required(v, Family::HardState, state::LAST_APPLIED_KEY)?)
        .map_err(err)?;
    floor.require_applied(applied).map_err(err)?;
    if let Some(p) = placement {
        if p.cluster_incarnation != floor.cluster_incarnation || p.group_id != floor.group_id {
            return Err(err(
                "recovery floor differs from actual local group placement",
            ));
        }
    }
    let membership_raw = required(v, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?;
    let membership =
        PersistedStoredMembership::decode(&membership_raw, membership_limits).map_err(err)?;
    // Membership changes require a fresh certified current-roster floor
    // before a newer physical compaction can proceed.
    let current_membership = membership.log_id == Some(floor.membership);
    if let Some(marker) = marker {
        let history_key = genesis::root_genesis_history_key(generation).map_err(err)?;
        let history =
            RootGenesisHistory::decode(&required(v, Family::State, &history_key)?).map_err(err)?;
        history.require_applied(applied).map_err(err)?;
        let body = RootGenesisBody::decode(&history.canonical_genesis).map_err(err)?;
        if history.marker != marker
            || body.group.cluster_incarnation != floor.cluster_incarnation
            || body.group.group_id != floor.group_id
        {
            return Err(err(
                "root recovery floor differs from exact original signed root history",
            ));
        }
        let release = marker
            .retention_released
            .ok_or_else(|| err("root recovery remains unreleased"))?;
        if !release.released_at.at_or_before(floor.recorded_at)
            || (release.released_at == floor.recorded_at
                && release.proof_sha256 != floor.proof_sha256)
        {
            return Err(err(
                "root recovery floor does not descend from actual release proof",
            ));
        }
    }
    if let Some(target) = target {
        let body = target.body().map_err(err)?;
        let committed = target
            .committed_at
            .ok_or_else(|| err("target bootstrap is not committed"))?;
        if body.root_route.cluster_incarnation != floor.cluster_incarnation
            || body.target_group_id != floor.group_id
            || !committed.at_or_before(applied)
            || !committed.at_or_before(floor.recorded_at)
        {
            return Err(err(
                "target recovery floor does not descend from exact original target bootstrap",
            ));
        }
    }
    let pending = read(
        v,
        Family::State,
        &scope_recovery_pending_key(generation).map_err(err)?,
    )?
    .map(|r| GroupRecoveryPending::decode(&r).map_err(err))
    .transpose()?;
    if let Some(p) = &pending {
        let (created, route, member) = match p {
            GroupRecoveryPending::ScopeProvision(p) => (p.created, &p.route, p.membership),
            GroupRecoveryPending::FloorAdvance(p) => {
                if p.prior.require_selected(&floor, &raw).is_err() {
                    // Real revocation may invalidate the exact prior floor
                    // after Begin. Keep the stale pending attempt held, not
                    // corrupt or newly qualified; the only tolerated delta
                    // is that exact later invalidation full LogId.
                    let Some(invalidated) = floor.invalidated_at else {
                        return Err(err("floor advance pending prior proof differs"));
                    };
                    if !p.created.at_or_before(invalidated) || p.created.index >= invalidated.index
                    {
                        return Err(err(
                            "floor advance pending prior invalidation chronology differs",
                        ));
                    }
                    let mut historical = floor.clone();
                    historical.invalidated_at = None;
                    let original = historical.encode().map_err(err)?;
                    p.prior
                        .require_selected(&historical, &original)
                        .map_err(err)?;
                }
                (p.created, &p.route, p.membership)
            }
        };
        if route.cluster_incarnation != floor.cluster_incarnation
            || route.group_id != floor.group_id
            || membership.log_id != Some(member)
            || !created.at_or_before(applied)
            || !floor.floor().at_or_before(created)
            || floor.floor().index >= created.index
        {
            return Err(err(
                "pending recovery and exact prior verified physical floor inconsistent",
            ));
        }
    }

    let cut = FloorCut {
        floor,
        pending,
        selector,
        key,
        raw,
        membership_raw,
        target_marker_raw,
    };
    Ok(if current_membership {
        Gate::Proven(cut)
    } else {
        Gate::Historical(cut)
    })
}
