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
use meta_protocol::source::stream::{SelectedDefinition, StreamQuery};
use std::sync::Arc;

pub type SelectedStreams = CoordinatorMetadataRead<Vec<SelectedDefinition>>;

pub(crate) async fn read_stream_definitions(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: StreamQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SelectedStreams, ReadFailure> {
    with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock,
        move |inner, view, selected, applied, _, _, _| {
            meta_state_machine::source::read_stream_definitions(
                view,
                selected.generation,
                applied,
                &query,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )
        },
    )
    .await
}
