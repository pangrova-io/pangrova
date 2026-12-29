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
use meta_protocol::source::security_audit::AuditQuery;
use meta_state_machine::source::AuditPage;
use std::sync::Arc;

pub type SelectedAuditPage = CoordinatorMetadataRead<AuditPage>;

pub(crate) async fn read_security_audit(
    root: &ActualRaft,
    route: MetaScopeRoute,
    query: AuditQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<SelectedAuditPage, ReadFailure> {
    with_coordinator_metadata(
        root,
        route,
        certificate,
        deadline,
        clock,
        move |inner, view, selected, applied, _, _, _| {
            meta_state_machine::source::read_security_audit(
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
