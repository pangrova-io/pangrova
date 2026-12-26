//! Original operator-signed root transition. The new current TLS leaf is
//! bound by the committed signer pin, never a caller-supplied credential.
use crate::replica::{
    read::deadline::ReadDeadline, read::with_verified_view, root::control::load_root_actor,
    ReadFailure, TrustedReadClock,
};
use crate::ActualRaft;
use meta_protocol::{
    root::directory::{RootActorRole, ROOT_DIRECTORY_SCOPE},
    root::emergency::{RootEmergencyCommand, RootEmergencyIntent, RootEmergencyReceipt},
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    state::{self, OperationReceipt},
    storage::PersistedLogId,
};
use meta_storage::Family;
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[derive(Clone, Debug)]
pub struct SignedRootEmergencyIntent {
    pub canonical_body: Vec<u8>,
    pub operator_key: [u8; 32],
    pub detached_signature: Vec<u8>,
}
impl SignedRootEmergencyIntent {
    pub fn details(&self, presented: [u8; 32]) -> Result<RootEmergencyIntent, ReadFailure> {
        let intent = RootEmergencyIntent::decode(&self.canonical_body)
            .map_err(|_| ReadFailure::PermissionDenied)?;
        if self.operator_key == [0; 32]
            || self.detached_signature.len() != 64
            || presented != intent.new_administrator.certificate_sha256
        {
            return Err(ReadFailure::PermissionDenied);
        }
        Ok(intent)
    }
}
#[derive(Clone, Debug)]
pub struct OriginalEmergencyReceipt {
    pub receipt: RootEmergencyReceipt,
    pub observed_applied: PersistedLogId,
}
pub(crate) enum EmergencyPreflight {
    Known(OriginalEmergencyReceipt),
    New(RootEmergencyCommand),
}
pub(crate) async fn prepare(
    raft: &ActualRaft,
    signed: SignedRootEmergencyIntent,
    presented: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<EmergencyPreflight, ReadFailure> {
    let intent = signed.details(presented)?;
    if deadline.absolute_deadline() != intent.absolute_deadline {
        return Err(ReadFailure::PermissionDenied);
    }
    let cut = with_verified_view(
        raft,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, now| {
            if now < intent.not_before || now >= intent.absolute_deadline {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let mut command = RootEmergencyCommand {
                canonical_body: signed.canonical_body,
                operator_key: signed.operator_key,
                signature: signed.detached_signature,
                presented_certificate_sha256: presented,
                observed_at: now,
                archive_evidence: None,
            };
            if intent.route.scope_id != ROOT_DIRECTORY_SCOPE
                || intent.route.group_id != group
                || intent.route.cluster_incarnation != cluster
            {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            // Same canonical deterministic preimages, with no hypothetical applied
            // LogId or write batch. Nonempty cold authority must be explicitly
            // qualified by the original archive owner; no guessed absence.
            use meta_state_machine::root::emergency::{
                prepare_current_emergency, EmergencyPreflight as Selected,
            };
            let mut preflight = prepare_current_emergency(
                view,
                selected.generation,
                applied,
                &command,
                presented,
                inner.entry_limits.membership,
                inner.crypto_provider()?,
            )?;
            // A genuine hot miss requires canonical nonmembership even when the
            // selected original archive is empty. The first preflight has already
            // verified the original pinned operator signature, exact current root,
            // presented new TLS leaf, membership and clock before reaching this
            // branch. Reuse that same selected cut and canonical proof parser.
            // Nonempty archives still need their real immutable provider witness.
            if matches!(preflight, Selected::ArchiveUnavailable) {
                let (root, limits) =
                    crate::replica::root::control::archive_cut(inner, view, selected, applied)?;
                if root.count == 0 {
                    command.archive_evidence =
                        Some(root.empty_admission_evidence(limits).map_err(err)?);
                    preflight = prepare_current_emergency(
                        view,
                        selected.generation,
                        applied,
                        &command,
                        presented,
                        inner.entry_limits.membership,
                        inner.crypto_provider()?,
                    )?;
                }
            }
            match preflight {
                meta_state_machine::root::emergency::EmergencyPreflight::ExactReplay(receipt) => {
                    Ok(Ok(EmergencyPreflight::Known(OriginalEmergencyReceipt {
                        receipt,
                        observed_applied: applied,
                    })))
                }
                meta_state_machine::root::emergency::EmergencyPreflight::ReadyForProposal => {
                    Ok(Ok(EmergencyPreflight::New(command)))
                }
                meta_state_machine::root::emergency::EmergencyPreflight::Rejected(_) => {
                    Ok(Err(ReadFailure::PermissionDenied))
                }
                meta_state_machine::root::emergency::EmergencyPreflight::ArchiveUnavailable => {
                    Ok(Err(ReadFailure::Unavailable))
                }
            }
        },
    )
    .await?;
    Ok(cut.value)
}
/// Resolution can outlive the signed *submission* deadline, but only the
/// current exact newly enrolled administrator may read its original receipt.
pub(crate) async fn resolve(
    raft: &ActualRaft,
    signed: SignedRootEmergencyIntent,
    presented: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<OriginalEmergencyReceipt, ReadFailure> {
    let intent = signed.details(presented)?;
    let cut = with_verified_view(
        raft,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, now| {
            let actor = match load_root_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                now,
                &intent.route,
                presented,
                RootActorRole::Administrator,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            if actor.enrollment != intent.new_administrator {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let Some(marker_raw) = view
                .read(Family::HardState, ROOT_GENESIS_KEY)
                .map_err(err)?
            else {
                return inner.corrupt("root emergency selected signer marker absent");
            };
            let marker = RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
            if marker.root_genesis_sha256 != intent.root_genesis_sha256
                || marker.signed_manifest_sha256 != intent.signed_manifest_sha256
                || meta_protocol::root::bootstrap::verify_operator_signature(
                    inner.crypto_provider()?,
                    &signed.operator_key,
                    marker.operator_signer_sha256,
                    &signed.canonical_body,
                    &signed.detached_signature,
                )
                .is_err()
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let Some(raw) = view
                .read(
                    Family::Auxiliary,
                    &state::receipt_key(
                        selected.generation,
                        ROOT_DIRECTORY_SCOPE,
                        &intent.operation_id,
                    )
                    .map_err(err)?,
                )
                .map_err(err)?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            let receipt = match state::decode_operation_receipt(
                &raw,
                inner.apply_limits.max_receipt_bytes,
                inner.apply_limits.max_anchors,
            )
            .map_err(err)?
            {
                OperationReceipt::RootEmergency(r) => r,
                _ => return Ok(Err(ReadFailure::PermissionDenied)),
            };
            if receipt.intent_sha256 != intent.digest().map_err(err)?
                || receipt.operation_id != intent.operation_id
                || receipt.absolute_deadline != intent.absolute_deadline
                || receipt.previous_certificate != intent.old_certificate
                || receipt.new_certificate != presented
                || receipt.applied_revision > applied.index
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            Ok(Ok(OriginalEmergencyReceipt {
                receipt,
                observed_applied: applied,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
