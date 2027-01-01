//! Recover a CDC HTTP request across coordinator incarnations. The current
//! actor authorizes the read, while the persisted receipt owns the result.
use super::*;
use meta_protocol::{
    receipt::{
        admission::ReceiptAdmissionIntent,
        archive::{lookup_historical, LookupDecision},
    },
    source::publication::SourceIntentPreimage,
};

impl SourceAuthorityOriginal {
    pub(crate) fn cdc_status(
        &self,
        request_id: [u8; 16],
    ) -> Result<ReceiptAdmissionIntent, ReadFailure> {
        let preimage = SourceIntentPreimage {
            scope_id: self.route.scope_id.clone(),
            operation_id: self.operation_id.clone(),
            absolute_deadline: self.absolute_deadline,
            intent: self.intent.clone(),
        };
        if preimage
            .digest()
            .map_err(|_| ReadFailure::PermissionDenied)?
            != self.intent_sha256
        {
            return Err(ReadFailure::PermissionDenied);
        }
        let lookup = ReceiptAdmissionIntent::SourceCdcStatus {
            preimage: Box::new(preimage),
            request_id,
        };
        // This derives the operation from the tenant, principal and original HTTP key.
        lookup
            .operation_id()
            .map_err(|_| ReadFailure::PermissionDenied)?;
        Ok(lookup)
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn read(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    observed: InstantValue,
    original: SourceAuthorityOriginal,
    command: &SourceAuthorityCommand,
    root: &ArchiveRoot,
    limits: ArchiveLimits,
) -> io::Result<Result<SourceAuthorityResolved, ReadFailure>> {
    let SourceIntent::Cdc(intent) = &command.intent else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    let status = |value| Ok(Ok(SourceAuthorityResolved::Status(value)));
    let missing = || status(SourceAuthorityStatus::KnownMissing { applied, observed });
    let unavailable = || status(SourceAuthorityStatus::Unavailable);
    let receipt = match selected_receipt(inner, view, selected, applied, command, limits)? {
        Err(reason) => return Ok(Err(reason)),
        Ok(Some(receipt)) => receipt,
        Ok(None) if root.count == 0 => return missing(),
        Ok(None) => {
            let Some(evidence) = original.archive_evidence.as_ref() else {
                return Ok(Ok(SourceAuthorityResolved::Cold {
                    original,
                    actor: transport_actor_cut(&command.transport_actor, command.route.clone()),
                    activation_version: command.activation_version,
                }));
            };
            let Ok(proof) = evidence.decode_for_policy(limits) else {
                return unavailable();
            };
            match lookup_historical(
                root,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
                &command.operation_id,
                ReceiptKind::SourceAuthority,
                Some(&proof.membership),
                limits,
            ) {
                Ok(LookupDecision::ProvenNonmembership)
                    if proof.archived_receipt_bytes.is_none() =>
                {
                    return missing()
                }
                Ok(LookupDecision::Historical(leaf)) => {
                    let Some(bytes) = proof.archived_receipt_bytes.as_ref() else {
                        return unavailable();
                    };
                    let Ok(OperationReceipt::SourceAuthority(receipt)) =
                        leaf.verify_receipt_bytes(bytes, limits)
                    else {
                        return unavailable();
                    };
                    receipt
                }
                _ => return unavailable(),
            }
        }
    };
    if receipt.operation_id != command.operation_id || receipt.applied_revision > applied.index {
        return unavailable();
    }
    if !meta_state_machine::source::matches_cdc_receipt(
        view,
        selected.generation,
        applied.index,
        intent,
        &receipt,
    )? {
        return status(SourceAuthorityStatus::CdcConflict);
    }
    status(SourceAuthorityStatus::Receipt(receipt))
}
