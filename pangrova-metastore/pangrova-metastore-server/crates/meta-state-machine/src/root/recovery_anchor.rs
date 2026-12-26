//! Actual original root recovery anchor acquisition/renewal. The sole
//! authenticated administrator and current root authority are consulted in the
//! same selected view; no arbitrary execution ID and no old expired takeover.
use crate::preimage::{err, need, prior};
use meta_protocol::{
    command::TypedResponse,
    receipt::archive::{retention::AdmissionDecision, ReceiptKind},
    root::actor::RootActorRejection as Reject,
    root::anchor::{
        self, RootRecoveryAnchorCommand, RootRecoveryAnchorReceipt, ROOT_RECOVERY_EXECUTION_ID,
    },
    root::directory::ROOT_DIRECTORY_SCOPE,
    state::{self, AnchorState, OperationReceipt, OwnerIndex, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;
pub(crate) fn stage(
    view: &ReadView<'_>,
    g: u64,
    previous_id: Option<PersistedLogId>,
    applied: PersistedLogId,
    command: &RootRecoveryAnchorCommand,
    batch: &mut AtomicBatch,
    capacity: crate::CommittedCapacity,
) -> io::Result<TypedResponse> {
    let membership_limits = capacity.membership;
    let revision = applied.index;
    let intent = match command.intent() {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::RootActorRejected {
                operation_id: Vec::new(),
                intent_sha256: command.intent_sha256,
                applied_revision: revision,
                reason: Reject::Conflict,
            })
        }
    };
    let op = &intent.operation_id;
    let digest = command.intent_sha256;
    let reject = |reason| TypedResponse::RootActorRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        reason,
    };
    let current = match crate::root::admin::authorize(
        view,
        g,
        previous_id,
        &command.route,
        command.activation_version,
        intent.administrator_certificate,
        intent.administrator_revision,
        command.observed_at,
        batch,
        membership_limits,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(reject(e)),
    };
    let crate::root::admin::CurrentRootAdmin {
        previous: prev,
        clock_key,
        clock_raw,
        administrator,
        group,
        ..
    } = current;
    if group.capability_set & RootRecoveryAnchorCommand::REQUIRED_FEATURES
        != RootRecoveryAnchorCommand::REQUIRED_FEATURES
    {
        return Ok(reject(Reject::StaleRoute));
    }
    let token_key = meta_protocol::execution::owner::token_key(g).map_err(err)?;
    let token_raw = need(view, Family::State, &token_key)?;
    let (tr, highwater) =
        meta_protocol::execution::owner::ExecutionTokenHighwater::decode(&token_raw)
            .map_err(err)?;
    prior(tr, prev)?;
    batch
        .compare(Family::State, &token_key, Some(&token_raw))
        .map_err(err)?;
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        prev,
        crate::archive::admission::OperationIdentity {
            scope: ROOT_DIRECTORY_SCOPE,
            operation: op,
            kind: ReceiptKind::RootRecoveryAnchor,
            intent_sha256: digest,
        },
        command.archive_evidence.as_ref(),
        Some(batch),
    )?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::RootRecoveryAnchor(r)) => {
            highwater
                .require_issued(r.anchor.fencing_token)
                .map_err(err)?;
            if r.absolute_deadline != intent.absolute_deadline
                || r.anchor.owner_id != administrator.logical_id
                || r.anchor.owner_incarnation != administrator.process_incarnation
            {
                return Err(err("root recovery original anchor receipt mismatch"));
            }
            return Ok(TypedResponse::RootRecoveryAnchor(r));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("root recovery original anchor receipt kind mismatch"))
        }
        AdmissionDecision::Conflict => return Ok(reject(Reject::Conflict)),
        AdmissionDecision::NotAdmittedUnavailable => {
            return Ok(TypedResponse::ArchiveUnavailable {
                operation_id: op.clone(),
                intent_sha256: digest,
                applied_revision: revision,
            })
        }
        AdmissionDecision::ProvenNewOperation => (),
    }
    batch
        .compare(Family::State, &clock_key, Some(&clock_raw))
        .map_err(err)?;
    let scope = ROOT_DIRECTORY_SCOPE;
    let anchor_key = state::authoritative_anchor_key(g, ROOT_RECOVERY_EXECUTION_ID).map_err(err)?;
    let anchor_raw = view.read(Family::State, &anchor_key).map_err(err)?;
    let anchor = anchor_raw
        .as_ref()
        .map(|raw| {
            let (ar, v) = AnchorState::decode(raw).map_err(err)?;
            prior(ar, prev)?;
            if v.anchor.execution_id != ROOT_RECOVERY_EXECUTION_ID {
                return Err(err("root recovery original anchor key mismatch"));
            }
            Ok(v)
        })
        .transpose()?;
    let index_key = state::authoritative_owner_index_key(
        g,
        &administrator.logical_id,
        &administrator.process_incarnation,
        ROOT_RECOVERY_EXECUTION_ID,
    )
    .map_err(err)?;
    let index_raw = view.read(Family::Auxiliary, &index_key).map_err(err)?;
    let index = index_raw
        .as_ref()
        .map(|raw| {
            let (ir, v) = OwnerIndex::decode(raw).map_err(err)?;
            prior(ir, prev)?;
            Ok::<_, io::Error>(v)
        })
        .transpose()?;
    if anchor.as_ref().is_some_and(|a| {
        a.anchor.owner_id == administrator.logical_id
            && a.anchor.owner_incarnation == administrator.process_incarnation
    }) && index.is_none()
        || anchor.is_none() && index.is_some()
    {
        return Err(err("root recovery original anchor/index pair mismatch"));
    }
    batch
        .compare(Family::State, &anchor_key, anchor_raw.as_deref())
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &index_key, index_raw.as_deref())
        .map_err(err)?;
    if let Some(anchor) = &anchor {
        highwater
            .require_issued(anchor.anchor.fencing_token)
            .map_err(err)?;
    }
    let allocation = if matches!(intent.action, anchor::RootRecoveryAnchorAction::Acquire)
        && anchor.is_none()
        && index.is_none()
    {
        Some(highwater.issue().map_err(err)?)
    } else {
        None
    };
    let Some(next) = anchor::plan(
        &intent,
        &administrator.logical_id,
        &administrator.process_incarnation,
        command.observed_at,
        anchor.as_ref(),
        index,
        allocation.map(|(_, token)| token),
    )
    .map_err(err)?
    else {
        return Ok(reject(Reject::Conflict));
    };
    let receipt = RootRecoveryAnchorReceipt {
        operation_id: op.clone(),
        intent_sha256: digest,
        absolute_deadline: intent.absolute_deadline,
        applied_revision: revision,
        anchor: next.anchor.clone(),
        anchor_version: next.version,
    };
    let value = OperationReceipt::RootRecoveryAnchor(receipt.clone());
    let rb_key = state::receipt_budget_key(g, scope).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rr, prev)?;
    let amount = match state::operation_receipt_storage_bytes(
        scope,
        &value,
        rb.max_receipt_payload as usize,
    ) {
        Ok(v) => v,
        Err(meta_protocol::storage::CodecError::Bounds) => return Ok(reject(Reject::Capacity)),
        Err(e) => return Err(err(e)),
    };
    let Some(rb) = rb.admit_encoded_bytes(amount).map_err(err)? else {
        return Ok(TypedResponse::NotAdmitted {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    };
    let receipt_key = state::receipt_key(g, scope, op).map_err(err)?;
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;
    if let Some((next, _)) = allocation {
        batch
            .put(
                Family::State,
                &token_key,
                &next.encode(revision).map_err(err)?,
            )
            .map_err(err)?;
    }
    let before = previous_id
        .ok_or_else(|| err("root recovery anchor write lacks selected applied baseline"))?;
    crate::recovery::horizon::invalidate_if(view, g, before, applied, batch, |floor| {
        anchor.as_ref().is_none_or(|old| {
            old.anchor.fencing_token != next.anchor.fencing_token
                || old.anchor.owner_id != next.anchor.owner_id
                || old.anchor.owner_incarnation != next.anchor.owner_incarnation
        }) || next.anchor.expires_at < floor.authorization_valid_through
    })?;
    batch
        .put(
            Family::State,
            &anchor_key,
            &next.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::Auxiliary,
            &index_key,
            &OwnerIndex {
                token: next.anchor.fencing_token,
                version: next.version,
            }
            .encode(revision)
            .map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::State, &rb_key, &rb.encode(revision).map_err(err)?)
        .map_err(err)?;
    batch
        .put(
            Family::Auxiliary,
            &receipt_key,
            &value.encode(rb.max_receipt_payload as usize).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(command.observed_at, revision).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::RootRecoveryAnchor(receipt))
}
