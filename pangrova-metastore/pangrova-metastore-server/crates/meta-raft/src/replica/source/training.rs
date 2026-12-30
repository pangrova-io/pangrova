// SPDX-License-Identifier: Apache-2.0
use crate::{
    replica::{
        read::deadline::ReadDeadline,
        source::authority::{with_coordinator_metadata, CoordinatorMetadataRead},
        ReadFailure, TrustedReadClock,
    },
    ActualRaft,
};
use meta_protocol::command::MetaScopeRoute;
use meta_protocol::source::training::Observation;
use meta_protocol::source::training::Selection;
use std::sync::Arc;

pub type SelectedDataset = CoordinatorMetadataRead<Option<Observation>>;

pub(crate) async fn read_training_dataset(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: Selection,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SelectedDataset, ReadFailure> {
    with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock,
        move |inner, view, selected, applied, now, _, _| {
            meta_state_machine::source::read_training_dataset(
                view,
                selected.generation,
                applied,
                &query,
                now,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await
}

pub type SelectedAncestor=CoordinatorMetadataRead<Option<(u64,meta_protocol::command::InstantValue)>>;
pub(crate) async fn read_original_dataset_ancestor(root:&ActualRaft,route:MetaScopeRoute,
    query:meta_protocol::source::training::ordinary::Ancestor,certificate:[u8;32],deadline:ReadDeadline,
    clock:Arc<dyn TrustedReadClock>)->Result<SelectedAncestor,ReadFailure>{
    with_coordinator_metadata(root,route,certificate,deadline,clock,move|inner,view,selected,applied,now,route,actor|{
        meta_state_machine::source::read_original_dataset_ancestor(view,selected.generation,applied,
            crate::codec::stored_from_library(&selected.applied.1),inner.apply_limits,&query,route,actor,now,inner.crypto_provider()?)
    }).await
}
