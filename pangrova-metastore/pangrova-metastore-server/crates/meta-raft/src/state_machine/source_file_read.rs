//! Bounded pinned reads of the authoritative FILE/Stage namespace and
//! immutable storage-profile registry. Only an authenticated current
//! Coordinator actor may read through the existing selected source route.
use super::{
    read_deadline::ReadDeadline,
    source_authority_read::{with_coordinator_metadata, CoordinatorMetadataRead},
    ReadFailure, TrustedReadClock,
};
type ActualRaft = openraft::Raft<crate::codec::MetaConfig, super::StateMachine>;
use meta_protocol::{
    command_model::MetaScopeRoute,
    source_file_model::{FileRegistryObservation, FileRegistryQuery},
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
        move |inner, view, selected, applied, _, _, _| {
            meta_state_machine::read_file_registry(view, selected.generation, applied, &query)
                .inspect_err(|failure| {
                    if failure.kind() == io::ErrorKind::InvalidData {
                        inner.db.quarantine();
                    }
                })
                .map(Some)
        },
    )
    .await
}
