//! Local readiness for an already qualified remote placement. Followers may
//! report their actual applied cut. This cannot authorize a business read.
use crate::ActualRaft;
use super::{authority_read::exact_membership, LocalRootRecoveryIdentity};
use crate::codec::{log_from_library, stored_from_library};
use meta_protocol::{
    group_provision_model::{GroupBootstrapMarker, QualifiedGroupProvision, GROUP_BOOTSTRAP_KEY},
    root_directory_model::GroupDescriptor,
    root_genesis::ROOT_GENESIS_KEY,
    state_model::GroupPlacementIdentity,
    storage_model::PersistedLogId,
};
use meta_storage::Family;
use std::io;

fn error(cause: impl std::fmt::Display) -> io::Error {
    io::Error::other(cause.to_string())
}

pub(crate) async fn local_target_applied(
    raft: &ActualRaft,
    placement: GroupPlacementIdentity,
    descriptor: GroupDescriptor,
    qualified: QualifiedGroupProvision,
    root_applied: PersistedLogId,
    local: LocalRootRecoveryIdentity,
) -> io::Result<PersistedLogId> {
    qualified
        .require_descriptor(&descriptor, root_applied)
        .map_err(error)?;
    let voter = descriptor
        .require_peer(
            placement.node_id,
            placement.storage_generation,
            local.certificate_sha256,
        )
        .map_err(error)?;
    if !voter.voter
        || voter.placement != placement
        || voter.process_incarnation != local.process_incarnation
    {
        return Err(error("local voter enrollment differs"));
    }

    // No network IO in the state callback. The durable selector, applied log
    // ID, membership and original marker all come from one RocksDB view.
    raft.with_state_machine(move |sm| {
        Box::pin(async move {
            let core = sm.current_read_core();
            let (cluster, group) = sm.current_group_identity();
            core.run(move |inner| {
                if placement.cluster_incarnation != cluster || placement.group_id != group {
                    return Err(error("local target identity differs"));
                }
                let view = inner.db.read_view().map_err(error)?;
                let selected = inner.selected(&view)?;
                let applied = selected
                    .applied
                    .0
                    .as_ref()
                    .map(log_from_library)
                    .ok_or_else(|| error("local target has no applied state"))?;
                exact_membership(&selected, &descriptor, &cluster, &group, applied)
                    .map_err(|_| error("local target membership differs"))?;
                if view
                    .read(Family::HardState, ROOT_GENESIS_KEY)
                    .map_err(error)?
                    .is_some()
                {
                    return Err(error("root cannot act as remote target"));
                }
                let raw = view
                    .read(Family::HardState, GROUP_BOOTSTRAP_KEY)
                    .map_err(error)?
                    .ok_or_else(|| error("local target marker missing"))?;
                let marker = GroupBootstrapMarker::decode(&raw).map_err(error)?;
                qualified.require_local_marker(&marker).map_err(error)?;
                marker
                    .require_initial_membership(
                        &stored_from_library(&selected.applied.1),
                        inner.entry_limits.membership,
                    )
                    .map_err(error)?;
                if !qualified.bootstrap_committed.at_or_before(applied) {
                    return Err(error("local applied cut does not cover target bootstrap"));
                }
                inner.db.check_healthy().map_err(error)?;
                Ok(applied)
            })
            .await
        })
    })
    .await
    .map_err(error)?
}
