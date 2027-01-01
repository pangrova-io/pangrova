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
use meta_protocol::source::maintenance::Query;
use std::sync::Arc;

pub type SelectedTableMaintenance = CoordinatorMetadataRead<Option<Vec<u8>>>;

pub(crate) async fn read_table_maintenance(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: Query,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SelectedTableMaintenance, ReadFailure> {
    let target=route.clone();
    with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock,
        move |inner, view, selected, applied, observed, _, _| {
            meta_state_machine::source::read_table_maintenance(
                view,
                selected.generation,
                applied,
                &query,
                &target,
                certificate,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )
        },
    )
    .await
}
