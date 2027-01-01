//! Bounded pinned reads of the authoritative FILE/Stage namespace and
//! immutable storage-profile registry. Only an authenticated current
//! Coordinator actor may read through the existing selected source route.
use crate::replica::{
    read::deadline::ReadDeadline,
    source::authority::{with_coordinator_metadata, CoordinatorMetadataRead},
    ReadFailure, TrustedReadClock,
};
use crate::ActualRaft;
use meta_protocol::{
    command::MetaScopeRoute,
    source::file::{FileRegistryObservation, FileRegistryQuery},
};
use std::{io, sync::Arc};

pub type SelectedFileRegistryObservation = CoordinatorMetadataRead<FileRegistryObservation>;

pub(crate) async fn read_file_registry(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: FileRegistryQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SelectedFileRegistryObservation, ReadFailure> {
    with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock,
        move |inner, view, selected, applied, observed, target, actor| {
            if let FileRegistryQuery::StageWork(work) = &query {
                meta_state_machine::source::read_stage_work(
                    view,
                    selected.generation,
                    applied,
                    target,
                    work,
                    actor,
                    observed,
                    crate::codec::stored_from_library(&selected.applied.1),
                    inner.apply_limits,
                    inner.crypto_provider()?,
                )
            } else {
                meta_state_machine::source::read_file_registry(
                    view,
                    selected.generation,
                    applied,
                    &query,
                    crate::codec::stored_from_library(&selected.applied.1),
                    inner.apply_limits,
                )
            }
            .inspect_err(|failure| {
                if failure.kind() == io::ErrorKind::InvalidData {
                    inner.db.quarantine();
                }
            })
        },
    )
    .await
}
