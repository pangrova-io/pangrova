//! Bind the administrator, archive and target to a single linearizable
//! selection. The mutation owner validates its specific action before
//! inspecting a target. Apply still checks the live preimages at commit.
use super::{
    archive_cut, decode_scope, err, exact_scope, load_root_actor, with_verified_view, ActualRaft,
    ArchiveAdmissionEvidence, CurrentRootActor, MetaScopeRoute, ReadDeadline, ReadFailure,
    RootActorRole, RouteState, TrustedReadClock,
};
use meta_protocol::{
    receipt::archive::transfer::ArchiveActor, root_recovery_anchor::ROOT_RECOVERY_EXECUTION_ID,
};
use std::sync::Arc;

pub(crate) struct SnapshotTarget {
    pub route: MetaScopeRoute,
    pub allow_provisioning: bool,
    pub anchor: Option<ArchiveActor>,
}

pub(crate) struct AdminSelection {
    pub actor: CurrentRootActor,
    pub archive_evidence: Option<ArchiveAdmissionEvidence>,
    pub activation: u64,
}

pub(crate) async fn prepare_root_admin(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    target: Result<Option<SnapshotTarget>, ReadFailure>,
) -> Result<AdminSelection, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let actor = match load_root_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                certificate,
                RootActorRole::Administrator,
            )? {
                Ok(actor) => actor,
                Err(denied) => return Ok(Err(denied)),
            };
            // Only a proven empty archive can produce local nonmembership.
            let (archive, limits) = archive_cut(inner, view, selected, applied)?;
            let archive_evidence = if archive.count == 0 {
                Some(archive.empty_admission_evidence(limits).map_err(err)?)
            } else {
                None
            };
            let target = match target {
                Ok(selection) => selection,
                Err(denied) => return Ok(Err(denied)),
            };
            let activation = if let Some(SnapshotTarget {
                route: target,
                anchor,
                allow_provisioning,
            }) = target
            {
                if anchor.is_some_and(|a| {
                    a.execution_id != ROOT_RECOVERY_EXECUTION_ID
                        || a.owner_id != actor.enrollment.logical_id
                        || a.owner_incarnation != actor.enrollment.process_incarnation
                        || a.fencing_token <= 0
                }) {
                    return Ok(Err(ReadFailure::PermissionDenied));
                }
                if target.cluster_incarnation != route.cluster_incarnation
                    || target.group_id != route.group_id
                {
                    return Ok(Err(ReadFailure::StaleRoute));
                }
                let Some(directory) =
                    decode_scope(inner, view, selected, &target.scope_id, cluster, applied)?
                else {
                    return Ok(Err(ReadFailure::StaleRoute));
                };
                if directory.binding().map_err(err)? != target
                    || directory.transfer_id.is_some()
                    || !(directory.state == RouteState::Active
                        || allow_provisioning && directory.state == RouteState::Provisioning)
                {
                    return Ok(Err(ReadFailure::StaleRoute));
                }
                match exact_scope(
                    inner, view, selected, cluster, group, applied, observed, &target,
                )? {
                    Ok(activation) => activation,
                    Err(denied) => return Ok(Err(denied)),
                }
            } else {
                actor.activation_version
            };
            Ok(Ok(AdminSelection {
                actor,
                archive_evidence,
                activation,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
