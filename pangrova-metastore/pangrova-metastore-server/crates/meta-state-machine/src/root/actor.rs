//! One deterministic original root actor mutation. Same selected root state,
//! exact current administrator authorization, archive/receipt and quota batch.
use meta_protocol::{
    command::TypedResponse,
    receipt::archive::{retention::AdmissionDecision, ReceiptKind},
    root::actor::{RootActorChange, RootActorCommand, RootActorReceipt, RootActorRejection},
    root::directory::{
        self, DirectoryBudget, RootActorEnrollment, RootActorProcess, RootActorRole, ScopeRoute,
        ROOT_DIRECTORY_SCOPE,
    },
    state::{self, OperationReceipt, ReceiptBudget},
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn need(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(family, key)
        .map_err(err)?
        .ok_or_else(|| err("root actor authority missing required state"))
}
fn prior(rev: u64, previous: u64) -> io::Result<()> {
    if rev > previous {
        return Err(err("root actor record exceeds selected applied boundary"));
    }
    Ok(())
}
pub(crate) fn stage(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<meta_protocol::storage::PersistedLogId>,
    applied: meta_protocol::storage::PersistedLogId,
    cmd: &RootActorCommand,
    batch: &mut AtomicBatch,
    capacity: crate::CommittedCapacity,
) -> io::Result<TypedResponse> {
    let membership_limits = capacity.membership;
    let revision = applied.index;
    let op = &cmd.intent.operation_id;
    let digest = cmd.intent_sha256;
    let deadline = cmd.intent.absolute_deadline;
    let reject = |reason| TypedResponse::RootActorRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        reason,
    };
    if cmd.validate().is_err() {
        return Ok(reject(RootActorRejection::Conflict));
    }

    let current = match crate::root::admin::authorize(
        view,
        g,
        previous,
        &cmd.route,
        cmd.activation_version,
        cmd.intent.administrator_certificate,
        cmd.intent.administrator_revision,
        cmd.observed_at,
        batch,
        membership_limits,
    )? {
        Ok(v) => v,
        Err(reason) => return Ok(reject(reason)),
    };
    let crate::root::admin::CurrentRootAdmin {
        previous: prev,
        route,
        clock_key,
        clock_raw,
        ..
    } = current;
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        prev,
        crate::archive::admission::OperationIdentity {
            scope: ROOT_DIRECTORY_SCOPE,
            operation: op,
            kind: ReceiptKind::RootActor,
            intent_sha256: digest,
        },
        cmd.archive_evidence.as_ref(),
        Some(batch),
    )?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::RootActor(r)) => {
            if r.absolute_deadline != deadline
                || r.certificate != cmd.intent.change.target()
                || r.active != matches!(&cmd.intent.change, RootActorChange::Enroll(_))
            {
                return Err(err("exact root actor replay changed original intent"));
            }
            return Ok(TypedResponse::RootActor(r));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("archive root actor replay changed intent kind"))
        }
        AdmissionDecision::Conflict => return Ok(reject(RootActorRejection::Conflict)),
        AdmissionDecision::NotAdmittedUnavailable => {
            return Ok(TypedResponse::ArchiveUnavailable {
                operation_id: op.clone(),
                intent_sha256: digest,
                applied_revision: revision,
            })
        }
        AdmissionDecision::ProvenNewOperation => (),
    }
    batch
        .compare(Family::State, &clock_key, Some(&clock_raw))
        .map_err(err)?;
    let target_key = directory::actor_enrollment_key(g, cmd.intent.change.target()).map_err(err)?;
    let target_raw = view.read(Family::State, &target_key).map_err(err)?;
    batch
        .compare(Family::State, &target_key, target_raw.as_deref())
        .map_err(err)?;
    let mut new_process = None;
    let marker_raw = need(
        view,
        Family::HardState,
        meta_protocol::root::genesis::ROOT_GENESIS_KEY,
    )?;
    let marker =
        meta_protocol::root::genesis::RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
    if marker.retention_released.is_none() {
        // Only the initial root backup provider credential may be enrolled or
        // revoked before genuine all-voter recovery release. The same root admin
        // gate already owns the exact marker preimage. No general actor growth
        // consumes bootstrap-reserved log capacity.
        let backup = match &cmd.intent.change {
            RootActorChange::Enroll(a) => a.role == RootActorRole::BackupProvider,
            RootActorChange::Revoke { .. } => match target_raw.as_ref() {
                Some(raw) => {
                    RootActorEnrollment::decode(raw).map_err(err)?.1.role
                        == RootActorRole::BackupProvider
                }
                None => false,
            },
        };
        if !backup {
            return Ok(reject(RootActorRejection::PermissionDenied));
        }
    }
    if marker.retention_released.is_some()
        && matches!(&cmd.intent.change,RootActorChange::Enroll(a) if a.role!=RootActorRole::BackupProvider)
        && !crate::recovery::horizon::require_current(
            view,
            g,
            previous.ok_or_else(|| err("root enroll before applied baseline"))?,
            &route,
            cmd.observed_at,
            membership_limits,
            batch,
        )?
    {
        return Ok(TypedResponse::ArchiveUnavailable {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    }
    let next = match &cmd.intent.change {
        RootActorChange::Enroll(actor) => {
            if target_raw.is_some()
                || actor.cluster_incarnation != route.cluster_incarnation
                || actor.root_authority_epoch != route.authority_epoch
            {
                return Ok(reject(RootActorRejection::Conflict));
            }
            let scope = match actor.role {
                RootActorRole::Coordinator => {
                    meta_protocol::coordinator::COORDINATOR_REGISTRY_SCOPE
                }
                RootActorRole::Worker => meta_protocol::worker::WORKER_REGISTRY_SCOPE,
                RootActorRole::Administrator | RootActorRole::BackupProvider => {
                    ROOT_DIRECTORY_SCOPE
                }
                RootActorRole::AuthenticationIssuer
                | RootActorRole::CatalogConfigProvider
                | RootActorRole::QualityResultProvider
                | RootActorRole::SemanticDefinitionProvider => {
                    directory::SECURITY_SOURCE_PUBLICATION_SCOPE
                }
                RootActorRole::QueryJournalProvider | RootActorRole::TaskWindow => {
                    directory::EXECUTION_OWNER_SCOPE
                }
                RootActorRole::Shuffle => directory::SHUFFLE_CUSTODY_SCOPE,
            };
            let registry_key = directory::scope_key(g, scope).map_err(err)?;
            let Some(registry_raw) = view.read(Family::State, &registry_key).map_err(err)? else {
                return Ok(reject(RootActorRejection::StaleRoute));
            };
            let registry = ScopeRoute::decode(&registry_raw).map_err(err)?;
            prior(registry.directory_revision, prev)?;
            if registry.cluster_incarnation != route.cluster_incarnation
                || registry.stable_scope_id != scope
                || registry.authority_epoch != actor.registry_authority_epoch
                || !registry
                    .permits_ordinary(&registry.binding().map_err(err)?)
                    .map_err(err)?
            {
                return Ok(reject(RootActorRejection::StaleRoute));
            }
            if scope != ROOT_DIRECTORY_SCOPE {
                if !crate::root::admin::scope_qualified(
                    view,
                    g,
                    &registry,
                    previous.ok_or_else(|| err("missing root applied"))?,
                    batch,
                )? {
                    return Ok(reject(RootActorRejection::StaleRoute));
                }
                batch
                    .compare(Family::State, &registry_key, Some(&registry_raw))
                    .map_err(err)?;
            }
            if matches!(
                actor.role,
                RootActorRole::Worker
                    | RootActorRole::AuthenticationIssuer
                    | RootActorRole::BackupProvider
                    | RootActorRole::CatalogConfigProvider
                    | RootActorRole::QualityResultProvider
                    | RootActorRole::SemanticDefinitionProvider
                    | RootActorRole::QueryJournalProvider
                    | RootActorRole::TaskWindow
                    | RootActorRole::Shuffle
                    | RootActorRole::Administrator
            ) && actor.allowed_scopes.as_slice() != [scope.to_vec()]
                || actor.role == RootActorRole::Coordinator
                    && actor.allowed_scopes.binary_search(&scope.to_vec()).is_err()
            {
                return Ok(reject(RootActorRejection::PermissionDenied));
            }
            for scope_id in &actor.allowed_scopes {
                if scope_id == ROOT_DIRECTORY_SCOPE || scope_id.as_slice() == scope {
                    continue;
                }
                let key = directory::scope_key(g, scope_id).map_err(err)?;
                let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
                    return Ok(reject(RootActorRejection::StaleRoute));
                };
                let row = ScopeRoute::decode(&raw).map_err(err)?;
                prior(row.directory_revision, prev)?;
                if row.stable_scope_id != *scope_id
                    || row.cluster_incarnation != route.cluster_incarnation
                    || !row
                        .permits_ordinary(&row.binding().map_err(err)?)
                        .map_err(err)?
                {
                    return Ok(reject(RootActorRejection::StaleRoute));
                }
                if !crate::root::admin::scope_qualified(
                    view,
                    g,
                    &row,
                    previous.ok_or_else(|| err("missing root applied"))?,
                    batch,
                )? {
                    return Ok(reject(RootActorRejection::StaleRoute));
                }
                batch
                    .compare(Family::State, &key, Some(&raw))
                    .map_err(err)?;
            }
            let process = RootActorProcess::for_actor(actor).map_err(err)?;
            let key = process.key(g).map_err(err)?;
            let existing = view.read(Family::State, &key).map_err(err)?;
            batch
                .compare(Family::State, &key, existing.as_deref())
                .map_err(err)?;
            if existing.is_some() {
                return Ok(reject(RootActorRejection::Conflict));
            }
            new_process = Some((key, process.encode(revision).map_err(err)?));
            actor.clone()
        }
        RootActorChange::Revoke {
            certificate,
            expected_revision,
        } => {
            let Some(raw) = &target_raw else {
                return Ok(reject(RootActorRejection::Conflict));
            };
            let (rev, mut current) = RootActorEnrollment::decode(raw).map_err(err)?;
            prior(rev, prev)?;
            if current.certificate_sha256 != *certificate {
                return Err(err("root actor target key mismatch"));
            }
            if rev != *expected_revision || !current.active {
                return Ok(reject(RootActorRejection::Conflict));
            }
            let process = RootActorProcess::for_actor(&current).map_err(err)?;
            let key = process.key(g).map_err(err)?;
            let raw = need(view, Family::State, &key)?;
            let (rev, index) = RootActorProcess::decode(&raw).map_err(err)?;
            prior(rev, prev)?;
            if index != process {
                return Err(err("root actor process index mismatch"));
            }
            batch
                .compare(Family::State, &key, Some(&raw))
                .map_err(err)?;
            current.active = false;
            current
        }
    };
    let bytes = next.encode(revision).map_err(err)?;
    let directory_budget_key = directory::directory_budget_key(g).map_err(err)?;
    let directory_budget_raw = need(view, Family::State, &directory_budget_key)?;
    let (br, mut budget) = DirectoryBudget::decode(&directory_budget_raw).map_err(err)?;
    prior(br, prev)?;
    batch
        .compare(
            Family::State,
            &directory_budget_key,
            Some(&directory_budget_raw),
        )
        .map_err(err)?;
    if target_raw.is_none() {
        budget.actors = budget
            .actors
            .checked_add(1)
            .ok_or_else(|| err("root actor count overflow"))?;
        budget.bytes = budget
            .bytes
            .checked_add(u64::try_from(target_key.len()).map_err(err)?)
            .ok_or_else(|| err("root actor key occupancy overflow"))?;
    } else {
        let old_len = target_raw
            .as_ref()
            .ok_or_else(|| err("root actor old occupancy absent"))?
            .len();
        budget.bytes = budget
            .bytes
            .checked_sub(u64::try_from(old_len).map_err(err)?)
            .ok_or_else(|| err("root actor old occupancy underflow"))?;
    }
    budget.bytes = budget
        .bytes
        .checked_add(u64::try_from(bytes.len()).map_err(err)?)
        .ok_or_else(|| err("root actor value occupancy overflow"))?;
    if let Some((key, value)) = &new_process {
        budget.bytes = budget
            .bytes
            .checked_add(
                u64::try_from(
                    key.len()
                        .checked_add(value.len())
                        .ok_or_else(|| err("root actor process occupancy overflow"))?,
                )
                .map_err(err)?,
            )
            .ok_or_else(|| err("root actor process occupancy overflow"))?;
    }
    if budget.actors > budget.max_actors
        || budget
            .bytes
            .checked_add(budget.reserved_group_bytes)
            .is_none_or(|n| n > budget.max_bytes)
        || marker.retention_released.is_none()
            && !meta_protocol::root::emergency::preserves_emergency_directory(
                &budget,
                &route.cluster_incarnation,
            )
            .map_err(err)?
    {
        batch
            .put(
                Family::State,
                &clock_key,
                &state::encode_clock(cmd.observed_at, revision).map_err(err)?,
            )
            .map_err(err)?;
        return Ok(reject(RootActorRejection::Capacity));
    }
    let receipt_key = state::receipt_key(g, ROOT_DIRECTORY_SCOPE, op).map_err(err)?;
    let receipt_budget_key = state::receipt_budget_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let receipt_budget_raw = need(view, Family::State, &receipt_budget_key)?;
    let (rr, rb) = ReceiptBudget::decode(&receipt_budget_raw).map_err(err)?;
    prior(rr, prev)?;
    batch
        .compare(
            Family::State,
            &receipt_budget_key,
            Some(&receipt_budget_raw),
        )
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;
    let receipt = RootActorReceipt {
        operation_id: op.clone(),
        intent_sha256: digest,
        absolute_deadline: deadline,
        applied_revision: revision,
        certificate: next.certificate_sha256,
        active: next.active,
    };
    let value = OperationReceipt::RootActor(receipt.clone());
    let Some((new_rb, receipt_bytes)) = rb
        .admit_receipt(ROOT_DIRECTORY_SCOPE, &value)
        .map_err(err)?
    else {
        batch
            .put(
                Family::State,
                &clock_key,
                &state::encode_clock(cmd.observed_at, revision).map_err(err)?,
            )
            .map_err(err)?;
        return Ok(TypedResponse::NotAdmitted {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    };
    if marker.retention_released.is_none()
        && !meta_protocol::root::emergency::preserves_emergency_receipt(&new_rb).map_err(err)?
    {
        return Ok(reject(RootActorRejection::Capacity));
    }
    if matches!(&cmd.intent.change, RootActorChange::Revoke { .. })
        && next.role == RootActorRole::Administrator
    {
        crate::recovery::horizon::invalidate_root_actor(
            view,
            g,
            previous.ok_or_else(|| err("root actor revoke lacks full applied baseline"))?,
            applied,
            next.certificate_sha256,
            batch,
        )?;
    }
    if matches!(&cmd.intent.change, RootActorChange::Revoke { .. })
        && next.role == RootActorRole::Worker
    {
        stage_matching_worker_fence(
            view,
            g,
            previous.ok_or_else(|| err("worker fence missing prior apply"))?,
            applied,
            &route,
            &next,
            &bytes,
            batch,
        )?;
    }
    batch.put(Family::State, &target_key, &bytes).map_err(err)?;
    if let Some((key, value)) = new_process {
        batch.put(Family::State, &key, &value).map_err(err)?;
    }
    batch
        .put(
            Family::State,
            &directory_budget_key,
            &budget.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &receipt_budget_key,
            &new_rb.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::Auxiliary, &receipt_key, &receipt_bytes)
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(cmd.observed_at, revision).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::RootActor(receipt))
}

/// Emit only for the exact currently stored membership of the newly revoked
/// permanent root Worker process. No lease/registration rewrite, retirement,
/// inferred absence or second Worker receipt. Current different generations
/// do not inherit the old process transport fence.
fn stage_matching_worker_fence(
    view: &ReadView<'_>,
    g: u64,
    previous: meta_protocol::storage::PersistedLogId,
    applied: meta_protocol::storage::PersistedLogId,
    root_route: &meta_protocol::command::MetaScopeRoute,
    actor: &RootActorEnrollment,
    revoked_raw: &[u8],
    batch: &mut AtomicBatch,
) -> io::Result<()> {
    use meta_protocol::worker::{
        self, WorkerLeaseRecord, WorkerMember, WorkerRegistrationRecord, WORKER_REGISTRY_SCOPE,
    };
    use sha2::{Digest, Sha256};
    let identity = actor.worker_identity().map_err(err)?;
    let rk = worker::registration_key_by_id(g, WORKER_REGISTRY_SCOPE, &identity.worker_id)
        .map_err(err)?;
    let lk = worker::lease_key_by_id(g, WORKER_REGISTRY_SCOPE, &identity.worker_id).map_err(err)?;
    let rr = view.read(Family::State, &rk).map_err(err)?;
    let lr = view.read(Family::State, &lk).map_err(err)?;
    let (rr, lr) = match (rr, lr) {
        (None, None) => {
            batch.compare(Family::State, &rk, None).map_err(err)?;
            batch.compare(Family::State, &lk, None).map_err(err)?;
            return Ok(());
        }
        (Some(r), Some(l)) => (r, l),
        _ => {
            return Err(err(
                "worker transport fence selected registration/lease mismatch",
            ))
        }
    };
    let registration = WorkerRegistrationRecord::decode(&rr).map_err(err)?;
    let lease = WorkerLeaseRecord::decode(&lr).map_err(err)?;
    prior(registration.revision, previous.index)?;
    prior(lease.revision, previous.index)?;
    let member = WorkerMember::join_records(registration, lease.clone()).map_err(err)?;
    if member.fence.identity.worker_id != identity.worker_id {
        return Err(err("worker transport fence selected key identity mismatch"));
    }
    batch.compare(Family::State, &rk, Some(&rr)).map_err(err)?;
    batch.compare(Family::State, &lk, Some(&lr)).map_err(err)?;
    if member.fence.identity != identity {
        return Ok(());
    }
    let dk = directory::scope_key(g, WORKER_REGISTRY_SCOPE).map_err(err)?;
    let raw = need(view, Family::State, &dk)?;
    let directory = ScopeRoute::decode(&raw).map_err(err)?;
    let route = directory.binding().map_err(err)?;
    if !directory.permits_ordinary(&route).map_err(err)?
        || route.group_id != root_route.group_id
        || route.cluster_incarnation != root_route.cluster_incarnation
    {
        return Err(err(
            "current matching worker transport fence lacks exact co-located registry",
        ));
    }
    prior(directory.directory_revision, previous.index)?;
    batch.compare(Family::State, &dk, Some(&raw)).map_err(err)?;
    if !crate::root::admin::scope_qualified(view, g, &directory, previous, batch)? {
        return Err(err(
            "worker transport fence registry recovery qualification missing",
        ));
    }
    let pk = state::route_key(g, WORKER_REGISTRY_SCOPE).map_err(err)?;
    let pr = need(view, Family::State, &pk)?;
    let (rev, physical, activation) = state::decode_route(&pr).map_err(err)?;
    prior(rev, previous.index)?;
    if physical != route || activation != 1 {
        return Err(err("worker transport fence route authority changed"));
    }
    batch.compare(Family::State, &pk, Some(&pr)).map_err(err)?;
    crate::watch::stage_worker_transport_fenced(
        view,
        g,
        applied,
        previous,
        lease,
        actor.certificate_sha256,
        Sha256::digest(revoked_raw).into(),
        batch,
    )
}
