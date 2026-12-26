//! Snapshot closure for the same selected generation of both authorities.
//! Counts and occupied bytes are exact, not inferred from a manifest hash.
use meta_protocol::{
    coordinator::{
        self, CoordinatorCredentialIndex, CoordinatorFence, CoordinatorLifecycle,
        CoordinatorMembershipCell, CoordinatorRegistryBudget, CoordinatorRelativeValue,
        RetiredCoordinatorIdentity, COORDINATOR_REGISTRY_SCOPE,
    },
    root::directory::{
        self, DirectoryBudget, DirectoryRelativeValue, GroupDescriptor, RootActorEnrollment,
        RootActorProcess, ScopeRoute, Transfer, TransferStatus, ROOT_DIRECTORY_SCOPE,
    },
    snapshot::SnapshotManifest,
    state::{self, RelativeValue, ValidatedRelativeRecord},
};
use meta_storage::{Family, ReadView};
use std::io;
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
pub(in crate::replica) fn closure(
    view: &ReadView<'_>,
    g: u64,
    m: &SnapshotManifest,
    rec: &ValidatedRelativeRecord,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<()> {
    if rec.scope_id == COORDINATOR_REGISTRY_SCOPE {
        let (rev, _) = CoordinatorRegistryBudget::decode(&get(
            view,
            Family::State,
            coordinator::registry_budget_key(g).map_err(err)?,
        )?)
        .map_err(err)?;
        checked_rev(rev, m)?;
    }
    if rec.scope_id == ROOT_DIRECTORY_SCOPE {
        // A physically authenticated nonroot bootstrap has no root genesis
        // history/directory. Only its one exact committed initial capacity row
        // is admitted until the separate target-group recovery protocol exists.
        if view
            .read(
                Family::HardState,
                meta_protocol::group::provision::GROUP_BOOTSTRAP_KEY,
            )
            .map_err(err)?
            .is_some()
        {
            if !matches!(&rec.value,RelativeValue::Directory(row) if matches!(row.value,DirectoryRelativeValue::GroupCapacity(_)))
            {
                return Err(err(
                    "nonroot target bootstrap cannot contain root authority",
                ));
            }
            return Ok(());
        }

        let (rev, _) = DirectoryBudget::decode(&get(
            view,
            Family::State,
            directory::directory_budget_key(g).map_err(err)?,
        )?)
        .map_err(err)?;
        checked_rev(rev, m)?;
        let history = meta_protocol::root::genesis::RootGenesisHistory::decode(&get(
            view,
            Family::State,
            meta_protocol::root::genesis::root_genesis_history_key(g).map_err(err)?,
        )?)
        .map_err(err)?;
        history
            .require_applied(
                m.last_applied
                    .ok_or_else(|| err("root snapshot lacks applied boundary"))?,
            )
            .map_err(err)?;
        let original =
            meta_protocol::root::genesis::RootGenesisBody::decode(&history.canonical_genesis)
                .map_err(err)?;
        if original.group.cluster_incarnation != m.cluster_incarnation
            || original.group.group_id != m.group_id
        {
            return Err(err("root history physical identity mismatch"));
        }
        let applied = m
            .last_applied
            .ok_or_else(|| err("root capacity lacks applied boundary"))?;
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

        if history.marker.retention_released.is_none() {
            let (_, db) = DirectoryBudget::decode(&get(
                view,
                Family::State,
                directory::directory_budget_key(g).map_err(err)?,
            )?)
            .map_err(err)?;
            if db.scopes != 1 || db.groups != 1 || db.transfers != 0 {
                return Err(err(
                    "root unreleased generation contains non-root scope/group/transfer",
                ));
            }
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
    }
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
                        let (_, budget) = DirectoryBudget::decode(&get(
                            view,
                            Family::State,
                            directory::directory_budget_key(g).map_err(err)?,
                        )?)
                        .map_err(err)?;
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
                            let h = meta_protocol::root::genesis::RootGenesisHistory::decode(&get(
                                view,
                                Family::State,
                                meta_protocol::root::genesis::root_genesis_history_key(g)
                                    .map_err(err)?,
                            )?)
                            .map_err(err)?;
                            p.original
                                .verify(h.marker.operator_signer_sha256, provider)
                                .map_err(err)?;
                            if let Some((_, r)) = &p.refreshed {
                                r.verify(h.marker.operator_signer_sha256, provider)
                                    .map_err(err)?;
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
#[derive(Default)]
pub(in crate::replica) struct Accounting {
    coordinator: Option<CoordinatorRegistryBudget>,
    directory: Option<DirectoryBudget>,
    ca: [u64; 4],
    da: [u64; 5],
    actor_indexes: u64,
    reserved_group_bytes: u64,
}
impl Accounting {
    pub(in crate::replica) fn load(view: &ReadView<'_>, g: u64) -> io::Result<Self> {
        let c = view
            .read(
                Family::State,
                &coordinator::registry_budget_key(g).map_err(err)?,
            )
            .map_err(err)?;
        let d = view
            .read(
                Family::State,
                &directory::directory_budget_key(g).map_err(err)?,
            )
            .map_err(err)?;
        Ok(Self {
            coordinator: c
                .map(|r| CoordinatorRegistryBudget::decode(&r).map(|v| v.1))
                .transpose()
                .map_err(err)?,
            directory: d
                .map(|r| DirectoryBudget::decode(&r).map(|v| v.1))
                .transpose()
                .map_err(err)?,
            ..Self::default()
        })
    }
    pub(in crate::replica) fn record(
        &mut self,
        g: u64,
        value: &RelativeValue,
        key: usize,
        bytes: usize,
    ) -> io::Result<bool> {
        if matches!(value,RelativeValue::Directory(v) if matches!(v.value,DirectoryRelativeValue::ActorProcess(_)))
        {
            self.actor_indexes = self
                .actor_indexes
                .checked_add(1)
                .ok_or_else(|| err("root process index count overflow"))?;
            let amount = u64::try_from(
                key.checked_add(bytes)
                    .ok_or_else(|| err("root process occupancy overflow"))?,
            )
            .map_err(err)?;
            self.da[4] = self.da[4]
                .checked_add(amount)
                .ok_or_else(|| err("root process occupancy overflow"))?;
            return Ok(true);
        }
        if let RelativeValue::Directory(v) = value {
            if let DirectoryRelativeValue::GroupProvision(w) = &v.value {
                if let meta_protocol::group::provision::GroupProvisionWitness::Pending(p) = w {
                    self.da[0] = self.da[0]
                        .checked_add(1)
                        .ok_or_else(|| err("pending group count overflow"))?;
                    self.reserved_group_bytes = self
                        .reserved_group_bytes
                        .checked_add(
                            meta_protocol::group::provision::GroupProvisionWitness::reserved_bytes(
                                g, p,
                            )
                            .map_err(err)?,
                        )
                        .ok_or_else(|| err("pending group reserved bytes overflow"))?;
                }
                self.da[4] = self.da[4]
                    .checked_add(
                        u64::try_from(
                            key.checked_add(bytes)
                                .ok_or_else(|| err("group witness bytes overflow"))?,
                        )
                        .map_err(err)?,
                    )
                    .ok_or_else(|| err("group witness bytes overflow"))?;
                return Ok(true);
            }
        }
        let (used, which) = match value {
            RelativeValue::Coordinator(v) => (
                &mut self.ca[..],
                match &v.value {
                    CoordinatorRelativeValue::Member(_) => 0,
                    CoordinatorRelativeValue::Retired(_) => 1,
                    CoordinatorRelativeValue::Credential(_) => 2,
                    CoordinatorRelativeValue::Budget(_) => return Ok(false),
                },
            ),
            RelativeValue::Directory(v) => (
                &mut self.da[..],
                match &v.value {
                    DirectoryRelativeValue::Group(_) => 0,
                    DirectoryRelativeValue::GroupProvision(_) => {
                        return Err(err("group witness accounting branch"))
                    }
                    DirectoryRelativeValue::Scope(_) => 1,
                    DirectoryRelativeValue::Transfer(_) => 2,
                    DirectoryRelativeValue::Actor(_) => 3,
                    DirectoryRelativeValue::ActorProcess(_) => {
                        return Err(err("root actor process counter path"))
                    }
                    DirectoryRelativeValue::Budget(_)
                    | DirectoryRelativeValue::GenesisHistory(_)
                    | DirectoryRelativeValue::GroupCapacity(_)
                    | DirectoryRelativeValue::ScopeRecoveryPending(_)
                    | DirectoryRelativeValue::FloorAdvancePending(_)
                    | DirectoryRelativeValue::GroupRecoveryFloor(_)
                    | DirectoryRelativeValue::ScopeRecoveryQualified(_) => return Ok(false),
                },
            ),
            _ => return Ok(false),
        };
        used[which] = used[which]
            .checked_add(1)
            .ok_or_else(|| err("authority count overflow"))?;
        let amount = u64::try_from(
            key.checked_add(bytes)
                .ok_or_else(|| err("authority bytes overflow"))?,
        )
        .map_err(err)?;
        let last = used.len() - 1;
        used[last] = used[last]
            .checked_add(amount)
            .ok_or_else(|| err("authority occupancy overflow"))?;
        Ok(true)
    }
    pub(in crate::replica) fn finish(self) -> io::Result<(u64, u64)> {
        let mut caps = [0u64; 2];
        if self.actor_indexes != self.da[3] {
            return Err(err("root actor process cardinality mismatch"));
        }
        if let Some(b) = &self.directory {
            if self.reserved_group_bytes != b.reserved_group_bytes {
                return Err(err("directory pending group byte reserve mismatch"));
            }
            caps[0] = b
                .max_actors
                .checked_add(
                    b.max_groups
                        .checked_sub(1)
                        .ok_or_else(|| err("directory group reserve invalid"))?,
                )
                .ok_or_else(|| err("directory future group count overflow"))?;
        } else if self.reserved_group_bytes != 0 {
            return Err(err("unowned pending group reservation"));
        }
        let c = self.coordinator.map(|b| {
            (
                vec![b.members, b.retired, b.credentials, b.bytes],
                vec![b.max_members, b.max_retired, b.max_credentials, b.max_bytes],
            )
        });
        let d = self.directory.map(|b| {
            (
                vec![b.groups, b.scopes, b.transfers, b.actors, b.bytes],
                vec![
                    b.max_groups,
                    b.max_scopes,
                    b.max_transfers,
                    b.max_actors,
                    b.max_bytes,
                ],
            )
        });
        for (b, used) in [(c, self.ca.as_slice()), (d, self.da.as_slice())] {
            match b {
                None if used.iter().all(|v| *v == 0) => (),
                Some((actual, max)) if actual == used => {
                    let (last, counts) = max
                        .split_last()
                        .ok_or_else(|| err("authority capacity list empty"))?;
                    for v in counts {
                        caps[0] = caps[0]
                            .checked_add(*v)
                            .ok_or_else(|| err("authority capacity count overflow"))?
                    }
                    caps[1] = caps[1]
                        .checked_add(*last)
                        .ok_or_else(|| err("authority capacity bytes overflow"))?;
                }
                _ => return Err(err("authority committed quota differs from actual records")),
            }
        }
        Ok((caps[0], caps[1]))
    }
}
