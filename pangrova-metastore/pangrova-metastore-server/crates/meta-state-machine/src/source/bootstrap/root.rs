//! Root-admin pending source producer. No ordinary source role is inferred
//! from a signed import manifest; only the original current pending scope may
//! admit the bounded canonical M page. Existing shared source receipt owns
//! new admission, replay and conflict.
use crate::preimage::{err, need, prior};
use meta_protocol::{
    command::TypedResponse,
    receipt::archive::{retention::AdmissionDecision, ReceiptKind},
    root::actor::RootActorRejection,
    root::directory::{self, ScopeRoute, SECURITY_SOURCE_PUBLICATION_SCOPE},
    root::scope::{scope_recovery_pending_key, ScopeRecoveryPending},
    source::bootstrap::command::SourceBootstrapCommand,
    source::bootstrap::import::SourceBootstrapAction,
    source::policy::{source_scope_policy_key, SourceScopePolicy},
    source::publication::{SourceAuthorityReceipt, SourceOutcome},
    state::{self, OperationReceipt, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView};
use sha2::{Digest, Sha256};
use std::io;

pub(crate) fn pending_root(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    root_route: &meta_protocol::command::MetaScopeRoute,
    root_activation: u64,
    target_route: &meta_protocol::command::MetaScopeRoute,
    target_activation: Option<u64>,
    certificate: [u8; 32],
    admin_revision: u64,
    observed: meta_protocol::command::InstantValue,
    batch: &mut AtomicBatch,
    snapshot: crate::CommittedCapacity,
) -> io::Result<
    Result<
        (
            crate::root::admin::CurrentRootAdmin,
            PersistedLogId,
            ScopeRecoveryPending,
            SourceScopePolicy,
        ),
        RootActorRejection,
    >,
> {
    let current = match crate::root::admin::authorize(
        view,
        g,
        previous,
        root_route,
        root_activation,
        certificate,
        admin_revision,
        observed,
        batch,
        snapshot.membership,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(Err(e)),
    };
    let before = previous.ok_or_else(|| err("source bootstrap before root baseline"))?;
    let marker = meta_protocol::root::genesis::RootGenesisCommitment::decode(&need(
        view,
        Family::HardState,
        meta_protocol::root::genesis::ROOT_GENESIS_KEY,
    )?)
    .map_err(err)?;
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(before))
    {
        return Ok(Err(RootActorRejection::PermissionDenied));
    }
    let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
    let pending_key = scope_recovery_pending_key(g).map_err(err)?;
    let pending_raw = view.read(Family::State, &pending_key).map_err(err)?;
    let Some(pending_raw) = pending_raw else {
        return Ok(Err(RootActorRejection::StaleRoute));
    };
    let meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(pending) =
        meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&pending_raw)
            .map_err(err)?
    else {
        return Ok(Err(RootActorRejection::StaleRoute));
    };
    let directory_key = directory::scope_key(g, scope).map_err(err)?;
    let directory_raw = need(view, Family::State, &directory_key)?;
    let directory = ScopeRoute::decode(&directory_raw).map_err(err)?;
    prior(directory.directory_revision, before.index)?;
    if pending
        .require_route(&directory, &current.group, &current.group_raw, before)
        .is_err()
        || &pending.route != target_route
    {
        return Ok(Err(RootActorRejection::StaleRoute));
    }
    let route_key = state::route_key(g, scope).map_err(err)?;
    let route_raw = need(view, Family::State, &route_key)?;
    let (rr, physical, activation) = state::decode_route(&route_raw).map_err(err)?;
    prior(rr, before.index)?;
    if physical != pending.route {
        return Err(err("pending source physical route mismatch"));
    }
    if target_activation.is_some_and(|v| v != activation) {
        return Ok(Err(RootActorRejection::StaleRoute));
    }
    let policy_raw = need(
        view,
        Family::State,
        &source_scope_policy_key(g).map_err(err)?,
    )?;
    let (pr, policy) = SourceScopePolicy::decode(&policy_raw).map_err(err)?;
    prior(pr, before.index)?;
    for (k, v) in [
        (&pending_key, &pending_raw),
        (&directory_key, &directory_raw),
        (&route_key, &route_raw),
        (&current.clock_key, &current.clock_raw),
    ] {
        batch.compare(Family::State, k, Some(v)).map_err(err)?;
    }
    Ok(Ok((current, before, pending, policy)))
}

pub(crate) fn stage(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    cmd: &SourceBootstrapCommand,
    batch: &mut AtomicBatch,
    snapshot: crate::CommittedCapacity,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<TypedResponse> {
    let revision = applied.index;
    let intent = match cmd.intent() {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::RootActorRejected {
                operation_id: Vec::new(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                reason: RootActorRejection::Conflict,
            })
        }
    };
    let op = match intent.operation_id() {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::RootActorRejected {
                operation_id: Vec::new(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                reason: RootActorRejection::Conflict,
            })
        }
    };
    let digest = cmd.intent_sha256;
    let reject = |reason| TypedResponse::RootActorRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        reason,
    };
    let (current, before, pending, policy) = match pending_root(
        view,
        g,
        previous,
        &cmd.root_route,
        cmd.activation_version,
        &intent.target_route,
        None,
        intent.administrator_certificate,
        intent.administrator_revision,
        cmd.observed_at,
        batch,
        snapshot,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(reject(e)),
    };
    let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        before.index,
        crate::archive::admission::OperationIdentity {
            scope,
            operation: &op,
            kind: ReceiptKind::SourceAuthority,
            intent_sha256: digest,
        },
        cmd.archive_evidence.as_ref(),
        Some(batch),
    )?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(r)) => {
            intent
                .action
                .require_replay(&r, &digest, intent.absolute_deadline)
                .map_err(err)?;
            return Ok(TypedResponse::SourceAuthority(r));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("source bootstrap receipt kind mismatch"))
        }
        AdmissionDecision::Conflict => return Ok(reject(RootActorRejection::Conflict)),
        AdmissionDecision::NotAdmittedUnavailable => {
            return Ok(TypedResponse::ArchiveUnavailable {
                operation_id: op.clone(),
                intent_sha256: digest,
                applied_revision: revision,
            })
        }
        AdmissionDecision::ProvenNewOperation => (),
    }
    // Reserve original shared receipt before writing any import effects.
    let rb_key = state::receipt_budget_key(g, scope).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rr, before.index)?;
    let receipt_key = state::receipt_key(g, scope, &op).map_err(err)?;
    let receipt = |outcome| SourceAuthorityReceipt {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        absolute_deadline: intent.absolute_deadline,
        outcome,
    };
    let placeholder = match &intent.action {
        SourceBootstrapAction::ImportPage(_) => SourceOutcome::BootstrapPage {
            progress_sha256: [1; 32],
        },
        SourceBootstrapAction::VerifyComplete(_) => SourceOutcome::BootstrapComplete {
            receipt_sha256: [1; 32],
        },
    };
    // All exact bootstrap receipt digests are fixed width. This sizes only
    // the same canonical type; the placeholder is never stored or returned.
    let amount = state::operation_receipt_storage_bytes(
        scope,
        &OperationReceipt::SourceAuthority(receipt(placeholder)),
        rb.max_receipt_payload as usize,
    )
    .map_err(err)?;
    let Some(rb) = rb.admit_encoded_bytes(amount).map_err(err)? else {
        return Ok(TypedResponse::NotAdmitted {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    };
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;
    let outcome = match &intent.action {
        SourceBootstrapAction::ImportPage(page) => {
            // Malformed/foreign signed operator input is a known typed denial.
            if page.verify(&pending, &policy, before, provider).is_err() {
                return Ok(reject(RootActorRejection::PermissionDenied));
            }
            let plan = crate::source::bootstrap::page::prepare_source_bootstrap_page(
                view, g, before, applied, &policy, &pending, page, provider,
            )?;
            if !plan.is_new() {
                return Err(err("source import page admitted without original receipt"));
            }
            let progress_sha256 =
                Sha256::digest(plan.progress.encode(revision).map_err(err)?).into();
            plan.append_to(batch)?;
            SourceOutcome::BootstrapPage { progress_sha256 }
        }
        SourceBootstrapAction::VerifyComplete(evidence) => {
            if evidence
                .verify(&pending, &policy, before, provider)
                .is_err()
            {
                return Ok(reject(RootActorRejection::PermissionDenied));
            }
            let plan = crate::source::activation::prepare_source_bootstrap_receipt(
                view,
                g,
                before,
                applied,
                cmd.observed_at,
                &policy,
                &pending,
                evidence,
                provider,
            )?;
            if !plan.is_new() {
                return Err(err(
                    "source bootstrap completion admitted without original receipt",
                ));
            }
            let receipt_sha256 = Sha256::digest(plan.receipt.encode().map_err(err)?).into();
            plan.append_to(batch)?;
            SourceOutcome::BootstrapComplete { receipt_sha256 }
        }
    };
    let receipt = receipt(outcome);
    batch
        .put(Family::State, &rb_key, &rb.encode(revision).map_err(err)?)
        .map_err(err)?;
    batch
        .put(
            Family::Auxiliary,
            &receipt_key,
            &OperationReceipt::SourceAuthority(receipt.clone())
                .encode(rb.max_receipt_payload as usize)
                .map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &current.clock_key,
            &state::encode_clock(cmd.observed_at, revision).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::SourceAuthority(receipt))
}

// Exact command31 inner2 uses the same pending root current authority and
// same original source receipt gate; no ordinary source permission.
pub(crate) fn stage_catalog_qualification(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    cmd: &meta_protocol::source::publication::SourceAuthorityCommand,
    batch: &mut AtomicBatch,
    snapshot: crate::CommittedCapacity,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<TypedResponse> {
    use meta_protocol::{root::directory::ROOT_DIRECTORY_SCOPE, source::publication::SourceIntent};
    let op = &cmd.operation_id;
    let digest = cmd.intent_sha256;
    let revision = applied.index;
    let reject = |reason| TypedResponse::RootActorRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        reason,
    };
    if cmd.validate().is_err() {
        return Ok(reject(RootActorRejection::Conflict));
    }
    let SourceIntent::QualifyCatalogConfig(intent) = &cmd.intent else {
        return Ok(reject(RootActorRejection::Conflict));
    };
    let root_raw = need(
        view,
        Family::State,
        &state::route_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?,
    )?;
    let (_, root_route, root_activation) = state::decode_route(&root_raw).map_err(err)?;
    let (current, before, pending, policy) = match pending_root(
        view,
        g,
        previous,
        &root_route,
        root_activation,
        &cmd.route,
        Some(cmd.activation_version),
        intent.administrator_certificate_sha256,
        intent.administrator_enrollment_revision,
        cmd.observed_at,
        batch,
        snapshot,
    )? {
        Ok(v) => v,
        Err(e) => return Ok(reject(e)),
    };
    let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        before.index,
        crate::archive::admission::OperationIdentity {
            scope,
            operation: op,
            kind: ReceiptKind::SourceAuthority,
            intent_sha256: digest,
        },
        cmd.archive_evidence.as_ref(),
        Some(batch),
    )?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(r)) => {
            if r.absolute_deadline != cmd.absolute_deadline
                || !matches!(&r.outcome,SourceOutcome::CatalogConfigQualified{policy_sha256,..} if *policy_sha256==intent.scope_policy_sha256)
            {
                return Err(err("catalog config original receipt mismatch"));
            }
            return Ok(TypedResponse::SourceAuthority(r));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("catalog config receipt kind mismatch"))
        }
        AdmissionDecision::Conflict => return Ok(reject(RootActorRejection::Conflict)),
        AdmissionDecision::NotAdmittedUnavailable => {
            return Ok(TypedResponse::ArchiveUnavailable {
                operation_id: op.clone(),
                intent_sha256: digest,
                applied_revision: revision,
            })
        }
        AdmissionDecision::ProvenNewOperation => (),
    }
    if intent.verify(&policy, provider).is_err() {
        return Ok(reject(RootActorRejection::PermissionDenied));
    }
    let plan = crate::source::bootstrap::page::prepare_catalog_config_qualification(
        view,
        g,
        before,
        applied,
        &policy,
        &pending,
        cmd,
        &current.administrator,
        intent.administrator_enrollment_revision,
        provider,
    )?;
    if !plan.is_new() {
        return Err(err(
            "catalog config qualification admitted without original source receipt",
        ));
    }
    let receipt = SourceAuthorityReceipt {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome: SourceOutcome::CatalogConfigQualified {
            policy_sha256: intent.scope_policy_sha256,
            acceptance_sha256: plan.acceptance_sha256,
        },
    };
    let value = OperationReceipt::SourceAuthority(receipt.clone());
    let rb_key = state::receipt_budget_key(g, scope).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rr, before.index)?;
    let receipt_key = state::receipt_key(g, scope, op).map_err(err)?;
    let amount =
        state::operation_receipt_storage_bytes(scope, &value, rb.max_receipt_payload as usize)
            .map_err(err)?;
    let Some(rb) = rb.admit_encoded_bytes(amount).map_err(err)? else {
        return Ok(TypedResponse::NotAdmitted {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    };
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;
    plan.append_to(batch)?;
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
            &current.clock_key,
            &state::encode_clock(cmd.observed_at, revision).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::SourceAuthority(receipt))
}
