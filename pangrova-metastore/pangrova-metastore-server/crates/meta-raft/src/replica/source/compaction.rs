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
use meta_protocol::source::compaction::Query;
use std::sync::Arc;

pub type SelectedCompactionPage = CoordinatorMetadataRead<Option<Vec<u8>>>;

pub(crate) async fn read_compaction_page(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: Query,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SelectedCompactionPage, ReadFailure> {
    with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock,
        move |inner, view, selected, applied, _, _, _| {
            meta_state_machine::source::read_compaction_page(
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
