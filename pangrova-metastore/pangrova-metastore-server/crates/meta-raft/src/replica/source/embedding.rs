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
use meta_protocol::source::embedding::EmbeddingDirectory;
use meta_protocol::source::embedding::Query;
use std::sync::Arc;

pub type SelectedEmbeddingDirectory = CoordinatorMetadataRead<EmbeddingDirectory>;

pub(crate) async fn read_embedding_models(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: Query,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SelectedEmbeddingDirectory, ReadFailure> {
    with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock,
        move |inner, view, selected, applied, _, _, _| {
            meta_state_machine::source::read_embedding_models(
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
