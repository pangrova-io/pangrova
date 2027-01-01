//! Current selected QueryJournal reads. The original issuer and intended
//! provider are independently selected in one actual verified ReadIndex view.
#[cfg(test)]
pub(in crate::replica) mod tests;

use crate::replica::{
    read::deadline::ReadDeadline,
    read::{with_verified_view, ReadFailure, TrustedReadClock},
    source::authority::{select_actor, CurrentSourceActorObservation},
};
use crate::{replica::ReadPublication, ActualRaft};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    root::directory::RootActorRole,
    source::transport::SourceTransportActor,
    storage::PersistedLogId,
};
pub use meta_state_machine::source::JournalTransferReadPurpose;
pub use meta_state_machine::source::{
    DeliveryQuery, DeliveryRead, QueryAuditListing, QueryAuditPage,
    QueryJournalAcceptanceObservation, QueryJournalAcceptanceReadIntent,
    QueryJournalAcceptanceSelector, QueryJournalAcceptedFrameIdentity,
    QueryJournalAcceptedFrameObservation, QueryJournalTransferObservation,
    QueryJournalTransferReadIntent, SelectedJournalClaim, SelectedQueryJournalAcceptance,
};
use std::sync::Arc;
fn err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}
#[derive(Clone, Debug)]
pub struct JournalReadCut<T> {
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub expires: InstantValue,
    pub value: T,
}
fn expiry(
    deadline: ReadDeadline,
    observed: InstantValue,
    horizon: Option<InstantValue>,
) -> Result<InstantValue, ReadFailure> {
    let end = deadline.absolute_deadline().min(
        meta_protocol::state::plus_millis(deadline.start_wall, 5000)
            .map_err(|_| ReadFailure::Unavailable)?,
    );
    let end = horizon.map_or(end, |h| h.min(end));
    if observed >= end {
        return Err(ReadFailure::DeadlineExceeded);
    }
    Ok(end)
}
#[derive(Clone, Debug)]
pub enum JournalAcceptanceRead {
    Selected {
        cut: JournalReadCut<SelectedJournalClaim>,
        execution_retired: Option<bool>,
    },
    PendingHeld(ReadPublication),
    NotAccepted(ReadPublication),
    Conflict(ReadPublication),
    ReceiptExpired(ReadPublication),
    Absent(ReadPublication),
}
#[derive(Clone, Debug)]
pub struct JournalClaimIdentity {
    pub intent: QueryJournalAcceptanceReadIntent,
    pub issuer: SourceTransportActor,
    pub provider: SourceTransportActor,
    pub original_applied: PersistedLogId,
    pub original_observed: InstantValue,
    pub expires: InstantValue,
    pub accepted_frame: QueryJournalAcceptedFrameIdentity,
    pub terminal_frame: Option<QueryJournalAcceptedFrameIdentity>,
    pub original_replay_valid_through: Option<InstantValue>,
}
pub(crate) async fn read_lineage_delivery(
    root: &ActualRaft,
    intent: DeliveryQuery,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<JournalReadCut<DeliveryRead>, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let (_, _, actor) = match select_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &intent.source_route,
                &RootActorRole::Coordinator,
                certificate,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let Some(value) = meta_state_machine::source::read_lineage_delivery(
                view,
                selected.generation,
                applied,
                &intent,
                &actor,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
            )?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let expires = match expiry(deadline, observed, Some(value.valid_through)) {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            Ok(Ok(JournalReadCut {
                applied,
                observed,
                expires,
                value,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
pub(crate) async fn list_terminal_audits(
    root: &ActualRaft,
    intent: QueryAuditListing,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<JournalReadCut<QueryAuditPage>, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let (_, _, issuer) = match select_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &intent.source_route,
                &RootActorRole::AuthenticationIssuer,
                certificate,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let Some(value) = meta_state_machine::source::list_query_terminal_audits(
                view,
                selected.generation,
                applied,
                &intent,
                &issuer,
                observed,
                crate::codec::stored_from_library(&selected.applied.1),
                inner.apply_limits,
                inner.crypto_provider()?,
            )?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let expires = match expiry(deadline, observed, Some(value.valid_through)) {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            Ok(Ok(JournalReadCut {
                applied,
                observed,
                expires,
                value,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
pub(crate) async fn read_acceptance(
    root: &ActualRaft,
    intent: QueryJournalAcceptanceReadIntent,
    certificate: [u8; 32],
    provider_cert: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<JournalAcceptanceRead, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let (_, _, issuer) = match select_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &intent.source_route,
                &RootActorRole::AuthenticationIssuer,
                certificate,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            let g = selected.generation;
            let crypto = inner.crypto_provider()?;
            let accepted = match meta_state_machine::source::read_query_journal_acceptance(
                view,
                g,
                applied,
                &intent,
                &issuer,
                observed,
                membership,
                inner.apply_limits,
                crypto,
            )? {
                SelectedQueryJournalAcceptance::Accepted(v) => v,
                SelectedQueryJournalAcceptance::NotAccepted(floor) => {
                    return Ok(Ok(JournalAcceptanceRead::NotAccepted(
                        ReadPublication::new(deadline, observed, floor),
                    )))
                }
                SelectedQueryJournalAcceptance::PendingHeld(floor) => {
                    return Ok(Ok(JournalAcceptanceRead::PendingHeld(
                        ReadPublication::new(deadline, observed, floor),
                    )))
                }
                SelectedQueryJournalAcceptance::Conflict(floor) => {
                    return Ok(Ok(JournalAcceptanceRead::Conflict(ReadPublication::new(
                        deadline, observed, floor,
                    ))))
                }
                SelectedQueryJournalAcceptance::ReceiptExpired(floor) => {
                    return Ok(Ok(JournalAcceptanceRead::ReceiptExpired(
                        ReadPublication::new(deadline, observed, floor),
                    )))
                }
                SelectedQueryJournalAcceptance::Absent(floor) => {
                    return Ok(Ok(JournalAcceptanceRead::Absent(ReadPublication::new(
                        deadline, observed, floor,
                    ))))
                }
                SelectedQueryJournalAcceptance::Unavailable => {
                    return Ok(Err(ReadFailure::PermissionDenied))
                }
            };
            let execution_retired = accepted.execution_retired();
            let Some(value) = accepted.frames(provider_cert, None)? else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let expires = match expiry(deadline, observed, Some(value.accepted.valid_through)) {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            Ok(Ok(JournalAcceptanceRead::Selected {
                cut: JournalReadCut {
                    applied,
                    observed,
                    expires,
                    value,
                },
                execution_retired,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
pub(crate) async fn redeem(
    root: &ActualRaft,
    claim: JournalClaimIdentity,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<JournalReadCut<SelectedJournalClaim>, ReadFailure> {
    if certificate != claim.provider.certificate_sha256 {
        return Err(ReadFailure::PermissionDenied);
    }
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if !claim.original_applied.at_or_before(applied)
                || observed < claim.original_observed
                || observed >= claim.expires
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let (_, _, issuer) = match select_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &claim.intent.source_route,
                &RootActorRole::AuthenticationIssuer,
                claim.issuer.certificate_sha256,
                Some(claim.issuer.enrollment_revision),
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            if issuer != claim.issuer {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            let g = selected.generation;
            let crypto = inner.crypto_provider()?;
            let SelectedQueryJournalAcceptance::Accepted(accepted) =
                meta_state_machine::source::read_query_journal_acceptance(
                    view,
                    g,
                    applied,
                    &claim.intent,
                    &issuer,
                    observed,
                    membership,
                    inner.apply_limits,
                    crypto,
                )?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            if accepted.observation().original_replay_valid_through
                != claim.original_replay_valid_through
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let expected = (
                &claim.provider,
                &claim.accepted_frame,
                claim.terminal_frame.as_ref(),
            );
            let Some(value) = accepted.frames(certificate, Some(expected))? else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let expires = match expiry(
                deadline,
                observed,
                Some(value.accepted.valid_through.min(claim.expires)),
            ) {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            Ok(Ok(JournalReadCut {
                applied,
                observed,
                expires,
                value,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
pub(crate) async fn read_transfer(
    root: &ActualRaft,
    intent: QueryJournalTransferReadIntent,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<JournalReadCut<QueryJournalTransferObservation>, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let (_, _, root_actor) = match select_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &intent.route,
                &RootActorRole::QueryJournalProvider,
                certificate,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let g = selected.generation;
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            let crypto = inner.crypto_provider()?;
            let Some(value) = meta_state_machine::source::read_query_journal_transfer(
                view,
                g,
                applied,
                &intent,
                &root_actor,
                observed,
                membership,
                inner.apply_limits,
                crypto,
            )?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let expires = match expiry(deadline, observed, value.valid_through) {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            Ok(Ok(JournalReadCut {
                applied,
                observed,
                expires,
                value,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
pub(crate) async fn read_provider(
    root: &ActualRaft,
    route: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CurrentSourceActorObservation, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let (_, _, root_actor) = match select_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &route,
                &RootActorRole::QueryJournalProvider,
                certificate,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            let Some(actor) =
                meta_state_machine::source::read_current_query_journal_provider_actor(
                    view,
                    selected.generation,
                    applied,
                    &route,
                    certificate,
                    observed,
                    membership,
                    inner.apply_limits,
                    inner.crypto_provider()?,
                )?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            if actor != root_actor {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let expires_at = match expiry(deadline, observed, None) {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            Ok(Ok(CurrentSourceActorObservation {
                route,
                applied,
                observed,
                expires_at,
                role: RootActorRole::QueryJournalProvider,
                actor,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}

mod command;
pub(in crate::replica) use command::select_cold_journal_actor;
pub use command::QueryJournalOriginal;
pub(crate) use command::{prepare, resolve, QueryJournalPrepared, QueryJournalResolve};
