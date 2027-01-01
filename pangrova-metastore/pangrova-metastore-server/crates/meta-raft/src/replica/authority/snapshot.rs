//! Snapshot closure for the same selected generation of both authorities.
//! Counts and occupied bytes are exact, not inferred from a manifest hash.
mod occupancy;
use meta_protocol::{
    coordinator::{
        self, CoordinatorCredentialIndex, CoordinatorFence, CoordinatorLifecycle,
        CoordinatorMembershipCell, CoordinatorRelativeValue, RetiredCoordinatorIdentity,
        COORDINATOR_REGISTRY_SCOPE,
    },
    root::directory::{
        self, DirectoryRelativeValue, GroupDescriptor, RootActorEnrollment, RootActorProcess,
        ScopeRoute, Transfer, TransferStatus, ROOT_DIRECTORY_SCOPE,
    },
    snapshot::SnapshotManifest,
    state::{self, RelativeValue, ValidatedRelativeRecord},
};
use meta_storage::{Family, ReadView};
use occupancy::Occupancy;
use std::io;
#[cfg(test)]
std::thread_local! {
    pub(in crate::replica) static ROOT_SCOPE_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn get(view: &ReadView<'_>, family: Family, key: Vec<u8>) -> io::Result<Vec<u8>> {
    view.read(family, &key)
        .map_err(err)?
        .ok_or_else(|| err("authority snapshot missing exact referenced record"))
}
fn checked_rev(rev: u64, m: &SnapshotManifest) -> io::Result<()> {
    if m.last_applied.is_none_or(|v| rev > v.index) {
        return Err(err("authority snapshot revision exceeds applied"));
    }
    Ok(())
}
fn member(
    view: &ReadView<'_>,
    g: u64,
    m: &SnapshotManifest,
    id: &str,
) -> io::Result<CoordinatorMembershipCell> {
    let (rev, cell) = CoordinatorMembershipCell::decode(&get(
        view,
        Family::State,
        coordinator::member_key(g, id).map_err(err)?,
    )?)
    .map_err(err)?;
    checked_rev(rev, m)?;
    if cell.member.fence.identity.coordinator_id != id {
        return Err(err("coordinator member key mismatch"));
    }
    Ok(cell)
}
fn credential(
    view: &ReadView<'_>,
    g: u64,
    m: &SnapshotManifest,
    cert: [u8; 32],
) -> io::Result<CoordinatorCredentialIndex> {
    let (rev, index) = CoordinatorCredentialIndex::decode(&get(
        view,
        Family::Auxiliary,
        coordinator::credential_key(g, cert).map_err(err)?,
    )?)
    .map_err(err)?;
    checked_rev(rev, m)?;
    if index.certificate_sha256 != cert {
        return Err(err("coordinator credential key mismatch"));
    }
    Ok(index)
}
fn retired(
    view: &ReadView<'_>,
    g: u64,
    m: &SnapshotManifest,
    fence: &CoordinatorFence,
) -> io::Result<Option<RetiredCoordinatorIdentity>> {
    let key = coordinator::retired_key(g, &fence.identity).map_err(err)?;
    let Some(raw) = view.read(Family::Auxiliary, &key).map_err(err)? else {
        return Ok(None);
    };
    let retired = RetiredCoordinatorIdentity::decode(&raw).map_err(err)?;
    checked_rev(retired.retired_revision, m)?;
    if retired.fence.identity != fence.identity {
        return Err(err("retired coordinator logical identity mismatch"));
    }
    Ok(Some(retired))
}
fn group(
    view: &ReadView<'_>,
    g: u64,
    m: &SnapshotManifest,
    id: &[u8],
) -> io::Result<(u64, GroupDescriptor)> {
    let (rev, descriptor) = GroupDescriptor::decode(&get(
        view,
        Family::State,
        directory::group_key(g, id).map_err(err)?,
    )?)
    .map_err(err)?;
    checked_rev(rev, m)?;
    if descriptor.group_id != id || descriptor.cluster_incarnation != m.cluster_incarnation {
        return Err(err("directory group key mismatch"));
    }
    Ok((rev, descriptor))
}
fn scope(view: &ReadView<'_>, g: u64, m: &SnapshotManifest, id: &[u8]) -> io::Result<ScopeRoute> {
    let row = ScopeRoute::decode(&get(
        view,
        Family::State,
        directory::scope_key(g, id).map_err(err)?,
    )?)
    .map_err(err)?;
    checked_rev(row.directory_revision, m)?;
    if row.stable_scope_id != id || row.cluster_incarnation != m.cluster_incarnation {
        return Err(err("directory scope key mismatch"));
    }
    Ok(row)
}

enum RootAuthority {
    TargetBootstrap,
    Signed { operator_signer_sha256: [u8; 32] },
}

/// One scan borrows one immutable storage view and one manifest. Only
/// record-independent checks can be shared across its two column families.
pub(in crate::replica) struct AuthorityScan<'a, 'db> {
    view: &'a ReadView<'db>,
    generation: u64,
    manifest: &'a SnapshotManifest,
    provider: &'a rustls::crypto::CryptoProvider,
    root: Option<RootAuthority>,
    occupancy: Occupancy,
}

impl<'a, 'db> AuthorityScan<'a, 'db> {
    pub(in crate::replica) fn load(
        view: &'a ReadView<'db>,
        generation: u64,
        manifest: &'a SnapshotManifest,
        provider: &'a rustls::crypto::CryptoProvider,
    ) -> io::Result<Self> {
        Ok(Self {
            view,
            generation,
            manifest,
            provider,
            root: None,
            occupancy: Occupancy::load(view, generation, manifest)?,
        })
    }

    pub(in crate::replica) fn record(
        &mut self,
        rec: &ValidatedRelativeRecord,
        key: usize,
        bytes: usize,
    ) -> io::Result<bool> {
        self.check(rec)?;
        self.occupancy
            .record(self.generation, &rec.value, key, bytes)
    }

    pub(in crate::replica) fn finish(self) -> io::Result<(u64, u64)> {
        self.occupancy.finish()
    }

    fn check(&mut self, rec: &ValidatedRelativeRecord) -> io::Result<()> {
        if rec.scope_id == COORDINATOR_REGISTRY_SCOPE {
            self.occupancy.require_coordinator()?;
        }
        if rec.scope_id == ROOT_DIRECTORY_SCOPE {
            if self.root.is_none() {
                self.root = Some(self.check_root()?);
            }
            // A target bootstrap admits only the original capacity row.
            // The shape check is required for every record, not once per scan.
            if matches!(self.root, Some(RootAuthority::TargetBootstrap)) {
                if !matches!(&rec.value, RelativeValue::Directory(row) if matches!(row.value, DirectoryRelativeValue::GroupCapacity(_)))
                {
                    return Err(err(
                        "nonroot target bootstrap cannot contain root authority",
                    ));
                }
                return Ok(());
            }
        }
        check_record(self, rec)
    }

    fn check_root(&self) -> io::Result<RootAuthority> {
        let (view, g, m) = (self.view, self.generation, self.manifest);
        if view
            .read(
                Family::HardState,
                meta_protocol::group::provision::GROUP_BOOTSTRAP_KEY,
            )
            .map_err(err)?
            .is_some()
        {
            return Ok(RootAuthority::TargetBootstrap);
        }

        #[cfg(test)]
        ROOT_SCOPE_CHECKS.set(ROOT_SCOPE_CHECKS.get() + 1);
        let db = self.occupancy.directory()?;
        let applied = m
            .last_applied
            .ok_or_else(|| err("root snapshot lacks applied boundary"))?;
        let (history, original) = meta_protocol::root::genesis::RootGenesisHistory::decode_applied(
            &get(
                view,
                Family::State,
                meta_protocol::root::genesis::root_genesis_history_key(g).map_err(err)?,
            )?,
            applied,
        )
        .map_err(err)?;
        if original.group.cluster_incarnation != m.cluster_incarnation
            || original.group.group_id != m.group_id
        {
            return Err(err("root history physical identity mismatch"));
        }
        let token_raw = get(
            view,
            Family::State,
            meta_protocol::execution::owner::token_key(g).map_err(err)?,
        )?;
        let (tr, _token) =
            meta_protocol::execution::owner::ExecutionTokenHighwater::decode(&token_raw)
                .map_err(err)?;
        if tr == 0 {
            return Err(err(
                "root snapshot global execution token not explicitly provisioned",
            ));
        }
        checked_rev(tr, m)?;

        if history.marker.retention_released.is_none()
            && (db.scopes != 1 || db.groups != 1 || db.transfers != 0)
        {
            return Err(err(
                "root unreleased generation contains non-root scope/group/transfer",
            ));
        }
        let cap_key = meta_protocol::root::scope::group_capacity_key(g).map_err(err)?;
        let (cr, cap) = meta_protocol::root::scope::GroupScopeCapacity::decode(&get(
            view,
            Family::State,
            cap_key,
        )?)
        .map_err(err)?;
        checked_rev(cr, m)?;
        if cap.max_records != original.max_group_records
            || cap.max_bytes != original.max_group_bytes
        {
            return Err(err(
                "root group capacity differs from signed original policy",
            ));
        }
        let floor_key = meta_protocol::group::floor::group_recovery_floor_key(g).map_err(err)?;
        let floor = view.read(Family::State, &floor_key).map_err(err)?;
        match (&history.marker.retention_released, floor) {
            (None, None) => (),
            (Some(released), Some(raw)) => {
                let floor =
                    meta_protocol::group::floor::GroupRecoveryFloor::decode(&raw).map_err(err)?;
                floor.require_applied(applied).map_err(err)?;
                let proof = meta_protocol::root::genesis::RootGenesisRetentionProof::decode(
                    history
                        .canonical_release
                        .as_deref()
                        .ok_or_else(|| err("released root lacks exact original proof"))?,
                )
                .map_err(err)?;
                if floor.cluster_incarnation != m.cluster_incarnation
                    || floor.group_id != m.group_id
                    || !released.released_at.at_or_before(floor.recorded_at)
                {
                    return Err(err(
                        "root recoverable floor differs from original release lineage",
                    ));
                }
                match (&floor.qualification_scope, &floor.advanced_from) {
                    (None, None) => {
                        if floor.recorded_at != released.released_at
                            || floor.proof_sha256 != released.proof_sha256
                            || floor.backup != proof.backup
                            || floor.retained_through
                                != proof.backup.minimum_retained_through().min(
                                    proof
                                        .acks
                                        .iter()
                                        .map(|a| a.retained_through)
                                        .min()
                                        .ok_or_else(|| err("empty root ACK roster"))?,
                                )
                            || floor.membership != original.group.membership_log_id
                        {
                            return Err(err(
                                "root initial recovery floor differs from original proof",
                            ));
                        }
                    }
                    (Some(id), None) => {
                        if floor.recorded_at.index <= released.released_at.index
                            || floor.floor().index <= proof.backup.applied().index
                        {
                            return Err(err("scope recovery floor did not advance"));
                        }
                        let q=meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&get(view,Family::State,meta_protocol::scope::recovery::release::scope_recovery_qualified_key(g,id).map_err(err)?)?).map_err(err)?;
                        floor.require_qualification(&q).map_err(err)?;
                        q.require_route(&scope(view, g, m, id)?, applied)
                            .map_err(err)?;
                    }
                    (None, Some(origin)) => {
                        if !released.released_at.at_or_before(origin.prior.recorded_at)
                            || !proof.backup.applied().at_or_before(origin.prior.floor)
                            || origin.prior.floor.index >= floor.floor().index
                        {
                            return Err(err(
                                "maintenance floor differs from original root lineage",
                            ));
                        }
                    }
                    _ => return Err(err("ambiguous recovery floor lineage")),
                }
            }
            _ => {
                return Err(err(
                    "root release marker and original recovery floor cardinality differ",
                ))
            }
        }
        let root = scope(view, g, m, ROOT_DIRECTORY_SCOPE)?;
        if root.home_group_id != m.group_id
            || root.state != directory::RouteState::Active
            || root.transfer_id.is_some()
            || root.parent_id.is_some()
        {
            return Err(err("root authority must remain in the exact root group"));
        }
        let (_, local_root, _) = state::decode_route(&get(
            view,
            Family::State,
            state::route_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?,
        )?)
        .map_err(err)?;
        if root.binding().map_err(err)? != local_root {
            return Err(err("root directory and existing route state disagree"));
        }
        let (_, descriptor) = group(view, g, m, &m.group_id)?;
        let nodes: Vec<_> = descriptor
            .replica_nodes
            .iter()
            .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
            .collect();
        if m.membership.log_id != Some(descriptor.membership_log_id)
            || m.membership.membership.configs != descriptor.voter_configs
            || m.membership.membership.nodes != nodes
        {
            return Err(err("root directory and actual snapshot membership differ"));
        }
        Ok(RootAuthority::Signed {
            operator_signer_sha256: history.marker.operator_signer_sha256,
        })
    }
}

fn check_record(scan: &AuthorityScan<'_, '_>, rec: &ValidatedRelativeRecord) -> io::Result<()> {
    let (view, g, m, provider) = (scan.view, scan.generation, scan.manifest, scan.provider);
    match &rec.value {
        RelativeValue::Coordinator(row) => match &row.value {
            CoordinatorRelativeValue::Member(cell) => {
                let key = state::route_key(g, COORDINATOR_REGISTRY_SCOPE).map_err(err)?;
                let (_, route, _) =
                    state::decode_route(&get(view, Family::State, key)?).map_err(err)?;
                let (_, floor) = state::decode_clock(&get(
                    view,
                    Family::State,
                    state::clock_key(g, COORDINATOR_REGISTRY_SCOPE).map_err(err)?,
                )?)
                .map_err(err)?;
                cell.require_clock_floor(floor).map_err(err)?;
                cell.enrollment
                    .require_current_credential(&route, cell.enrollment.certificate_sha256)
                    .map_err(err)?;
                let c = credential(view, g, m, cell.enrollment.certificate_sha256)?;
                if c.fence != cell.member.fence
                    || c.retired != (cell.member.lifecycle == CoordinatorLifecycle::Retired)
                {
                    return Err(err("coordinator current credential closure mismatch"));
                }
                let terminal = retired(view, g, m, &cell.member.fence)?;
                if cell.member.lifecycle == CoordinatorLifecycle::Retired {
                    if terminal.is_none_or(|t| {
                        t.fence != cell.member.fence
                            || t.certificate_sha256 != cell.enrollment.certificate_sha256
                    }) {
                        return Err(err("retired coordinator missing exact tombstone"));
                    }
                } else if terminal.is_some() {
                    return Err(err("live coordinator has retired identity"));
                }
            }
            CoordinatorRelativeValue::Retired(t) => {
                let current = member(view, g, m, &t.fence.identity.coordinator_id)?;
                let c = credential(view, g, m, t.certificate_sha256)?;
                if !c.retired || c.fence != t.fence {
                    return Err(err("retired coordinator missing exact credential"));
                }
                if t.fence == current.member.fence {
                    if current.member.lifecycle != CoordinatorLifecycle::Retired
                        || current.enrollment.certificate_sha256 != t.certificate_sha256
                    {
                        return Err(err("terminal coordinator mismatch"));
                    }
                } else if t.fence.identity == current.member.fence.identity
                    || t.fence.generation >= current.member.fence.generation
                    || t.fence.token >= current.member.fence.token
                    || current.enrollment.certificate_sha256 == t.certificate_sha256
                {
                    return Err(err("retired coordinator exceeds current highwater"));
                }
            }
            CoordinatorRelativeValue::Credential(c) => {
                let current = member(view, g, m, &c.fence.identity.coordinator_id)?;
                if c.retired {
                    if retired(view, g, m, &c.fence)?.is_none_or(|t| {
                        t.fence != c.fence || t.certificate_sha256 != c.certificate_sha256
                    }) {
                        return Err(err("retired credential lacks exact retired identity"));
                    }
                } else if current.member.fence != c.fence
                    || current.enrollment.certificate_sha256 != c.certificate_sha256
                    || current.member.lifecycle == CoordinatorLifecycle::Retired
                {
                    return Err(err("active credential lacks exact live member"));
                }
            }
            CoordinatorRelativeValue::Budget(_) => (),
        },
        RelativeValue::Directory(row) => {
            match &row.value {
                DirectoryRelativeValue::Group(v) => {
                    if v.cluster_incarnation != m.cluster_incarnation {
                        return Err(err("directory group cluster mismatch"));
                    }
                    if v.group_id != m.group_id {
                        use meta_protocol::group::provision::{
                            group_provision_key, GroupProvisionWitness,
                        };
                        let key = group_provision_key(g, &v.group_id).map_err(err)?;
                        let witness =
                            GroupProvisionWitness::decode(&get(view, Family::State, key)?)
                                .map_err(err)?;
                        let GroupProvisionWitness::Qualified(q) = witness else {
                            return Err(err(
                                "active directory group lacks exact qualified provision",
                            ));
                        };
                        let applied = m
                            .last_applied
                            .ok_or_else(|| err("group provision lacks root applied"))?;
                        q.require_descriptor_record(row.revision, v, applied)
                            .map_err(err)?;
                    }
                }
                DirectoryRelativeValue::Scope(v) => {
                    group(view, g, m, &v.home_group_id)?;
                    if v.home_group_id == m.group_id {
                        let (_, local, _) = state::decode_route(&get(
                            view,
                            Family::State,
                            state::route_key(g, &v.stable_scope_id).map_err(err)?,
                        )?)
                        .map_err(err)?;
                        if local != v.binding().map_err(err)? {
                            return Err(err(
                                "directory scope differs from original local physical route",
                            ));
                        }
                    }
                    if v.state == directory::RouteState::Provisioning {
                        let meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(pending)=meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&get(view,Family::State,meta_protocol::root::scope::scope_recovery_pending_key(g).map_err(err)?)?).map_err(err)? else{return Err(err("provisioning scope requires its exact pending kind"))};
                        let group_raw = get(
                            view,
                            Family::State,
                            directory::group_key(g, &v.home_group_id).map_err(err)?,
                        )?;
                        let (_, descriptor) = GroupDescriptor::decode(&group_raw).map_err(err)?;
                        pending
                            .require_route(
                                v,
                                &descriptor,
                                &group_raw,
                                m.last_applied.ok_or_else(|| {
                                    err("scope recovery missing applied boundary")
                                })?,
                            )
                            .map_err(err)?;
                    }
                    if v.home_group_id == m.group_id
                        && v.stable_scope_id != ROOT_DIRECTORY_SCOPE
                        && v.state == directory::RouteState::Active
                    {
                        let key =
                            meta_protocol::scope::recovery::release::scope_recovery_qualified_key(
                                g,
                                &v.stable_scope_id,
                            )
                            .map_err(err)?;
                        let q=meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&get(view,Family::State,key)?).map_err(err)?;
                        q.require_route(
                            v,
                            m.last_applied
                                .ok_or_else(|| err("scope qualification lacks applied boundary"))?,
                        )
                        .map_err(err)?;
                    }
                    if let Some(parent) = &v.parent_id {
                        let budget = scan.occupancy.directory()?;
                        // Floyd cycle check, constant memory, bounded by actual committed scope count.
                        let mut slow = Some(parent.clone());
                        let mut fast = Some(parent.clone());
                        let advance = |id: Option<Vec<u8>>| -> io::Result<Option<Vec<u8>>> {
                            match id {
                                None => Ok(None),
                                Some(id) => Ok(scope(view, g, m, &id)?.parent_id),
                            }
                        };
                        for _ in 0..budget.scopes {
                            slow = advance(slow)?;
                            fast = advance(advance(fast)?)?;
                            if fast.is_none() {
                                break;
                            }
                            if slow == fast {
                                return Err(err("directory scope parent cycle"));
                            }
                        }
                        if fast.is_some() {
                            return Err(err(
                                "directory scope parent chain exceeds committed roster",
                            ));
                        }
                    }
                    if let Some(id) = &v.transfer_id {
                        let (rev, t) = Transfer::decode(&get(
                            view,
                            Family::State,
                            directory::transfer_key(g, id).map_err(err)?,
                        )?)
                        .map_err(err)?;
                        checked_rev(rev, m)?;
                        t.require_current_route(v).map_err(err)?;
                    }
                }
                DirectoryRelativeValue::Transfer(t) => {
                    let current = scope(view, g, m, &t.scope_id)?;
                    group(view, g, m, &t.old_group)?;
                    group(view, g, m, &t.new_group)?;
                    if current.transfer_id.as_ref() == Some(&t.transfer_id) {
                        t.require_current_route(&current).map_err(err)?
                    } else if t.status != TransferStatus::Retired
                        || current.owner_epoch < t.new_epoch
                    {
                        return Err(err("unreferenced live transfer"));
                    }
                }
                DirectoryRelativeValue::Actor(a) => {
                    if a.cluster_incarnation != m.cluster_incarnation {
                        return Err(err("actor enrollment cluster mismatch"));
                    }
                    // Each stored permission binds an actual stable directory scope. No
                    // implicit grant if a route is missing.
                    for id in &a.allowed_scopes {
                        scope(view, g, m, id)?;
                    }
                    let expected = RootActorProcess::for_actor(a).map_err(err)?;
                    let (rev, index) = RootActorProcess::decode(&get(
                        view,
                        Family::State,
                        expected.key(g).map_err(err)?,
                    )?)
                    .map_err(err)?;
                    checked_rev(rev, m)?;
                    if index != expected {
                        return Err(err("root enrollment process index mismatch"));
                    }
                }
                DirectoryRelativeValue::ActorProcess(index) => {
                    let (rev, actor) = RootActorEnrollment::decode(&get(
                        view,
                        Family::State,
                        directory::actor_enrollment_key(g, index.certificate_sha256)
                            .map_err(err)?,
                    )?)
                    .map_err(err)?;
                    checked_rev(rev, m)?;
                    if RootActorProcess::for_actor(&actor).map_err(err)? != *index {
                        return Err(err("root process index missing exact enrollment"));
                    }
                }
                DirectoryRelativeValue::GenesisHistory(h) => h
                    .require_applied(
                        m.last_applied
                            .ok_or_else(|| err("root history missing applied"))?,
                    )
                    .map_err(err)?,
                DirectoryRelativeValue::GroupCapacity(cap) => {
                    if rec.scope_id != ROOT_DIRECTORY_SCOPE || cap.validate().is_err() {
                        return Err(err("invalid original root group capacity"));
                    }
                }
                DirectoryRelativeValue::ScopeRecoveryPending(p) => {
                    let current = scope(view, g, m, &p.route.scope_id)?;
                    let raw = get(
                        view,
                        Family::State,
                        directory::group_key(g, &p.route.group_id).map_err(err)?,
                    )?;
                    let (rev, descriptor) = GroupDescriptor::decode(&raw).map_err(err)?;
                    checked_rev(rev, m)?;
                    p.require_route(
                        &current,
                        &descriptor,
                        &raw,
                        m.last_applied
                            .ok_or_else(|| err("scope pending exact applied absent"))?,
                    )
                    .map_err(err)?;
                }
                DirectoryRelativeValue::FloorAdvancePending(p) => {
                    let applied = m
                        .last_applied
                        .ok_or_else(|| err("floor maintenance pending exact applied absent"))?;
                    let root = scope(view, g, m, ROOT_DIRECTORY_SCOPE)?;
                    let floor_raw = get(
                        view,
                        Family::State,
                        meta_protocol::group::floor::group_recovery_floor_key(g).map_err(err)?,
                    )?;
                    let floor = meta_protocol::group::floor::GroupRecoveryFloor::decode(&floor_raw)
                        .map_err(err)?;
                    floor.require_applied(applied).map_err(err)?;
                    p.prior
                        .require_held_lineage(&floor, &floor_raw, p.created)
                        .map_err(err)?;
                    if !p.created.at_or_before(applied)
                        || p.route != root.binding().map_err(err)?
                        || !root.permits_ordinary(&p.route).map_err(err)?
                    {
                        return Err(err("floor maintenance pending root lineage differs"));
                    }
                }
                DirectoryRelativeValue::ScopeRecoveryQualified(q) => q
                    .require_route(
                        &scope(view, g, m, &q.route.scope_id)?,
                        m.last_applied
                            .ok_or_else(|| err("scope qualified lacks applied boundary"))?,
                    )
                    .map_err(err)?,
                DirectoryRelativeValue::GroupRecoveryFloor(floor) => {
                    let applied = m
                        .last_applied
                        .ok_or_else(|| err("group recovery floor lacks applied boundary"))?;
                    floor.require_applied(applied).map_err(err)?;
                    let mut maximum = 0u64;
                    for captured in &floor.captured_archive.scopes {
                        let key = state::archive_retention_key(g, &captured.route.scope_id)
                            .map_err(err)?;
                        let (revision,policy)=meta_protocol::receipt::archive::retention::ArchiveRetentionPolicy::decode(&get(view,Family::State,key)?).map_err(err)?;
                        if revision > applied.index || policy.scope_id != captured.route.scope_id {
                            return Err(err(
                                "recovery floor original scope retention policy differs",
                            ));
                        }
                        maximum = maximum.max(policy.min_archive_protection_millis);
                    }
                    if maximum != floor.max_archive_protection_millis {
                        return Err(err(
                            "recovery floor exact maximum signed scope retention policy differs",
                        ));
                    }
                }
                DirectoryRelativeValue::GroupProvision(w) => {
                    use meta_protocol::group::provision::GroupProvisionWitness;
                    let applied = m
                        .last_applied
                        .ok_or_else(|| err("group witness lacks selected applied"))?;
                    if w.group_id() == m.group_id || !w.revision().at_or_before(applied) {
                        return Err(err("invalid original nonroot group witness"));
                    }
                    match w {
                        GroupProvisionWitness::Pending(p) => {
                            let key = directory::group_key(g, w.group_id()).map_err(err)?;
                            if view.read(Family::State, &key).map_err(err)?.is_some() {
                                return Err(err("pending witness overlaps active directory group"));
                            }
                            let Some(RootAuthority::Signed {
                                operator_signer_sha256,
                            }) = &scan.root
                            else {
                                return Err(err(
                                    "pending group witness lacks signed root authority",
                                ));
                            };
                            p.original
                                .verify(*operator_signer_sha256, provider)
                                .map_err(err)?;
                            if let Some((_, r)) = &p.refreshed {
                                r.verify(*operator_signer_sha256, provider).map_err(err)?;
                            }
                            if p.original.manifest.body.root_route.cluster_incarnation
                                != m.cluster_incarnation
                                || p.original.manifest.body.root_route.group_id != m.group_id
                            {
                                return Err(err("pending group immutable root identity mismatch"));
                            }
                        }
                        GroupProvisionWitness::Qualified(q) => {
                            let (revision, descriptor) = group(view, g, m, w.group_id())?;
                            q.require_descriptor_record(revision, &descriptor, applied)
                                .map_err(err)?;
                        }
                    }
                }
                DirectoryRelativeValue::Budget(_) => (),
            }
        }
        _ => (),
    }
    Ok(())
}
