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
use meta_protocol::source::generation::Query;
use std::sync::Arc;

pub type SelectedGeneration =
    CoordinatorMetadataRead<meta_protocol::source::generation::Observation>;

pub(crate) async fn read_generation(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: Query,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SelectedGeneration, ReadFailure> {
    with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock,
        move |inner, view, selected, applied, now, route, actor| {
            meta_state_machine::source::read_generation(
                view,
                selected.generation,
                applied,
                &query,
                now,
                actor.certificate_sha256,
                route,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )
        },
    )
    .await
}
