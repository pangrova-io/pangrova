//! Sole current selected managed-format CAS; SDK metadata remains external.
//! New journals cannot be synthesized from a request. The original qualified
//! SDK producer and eager-write journal admission must first be wired.
use super::*;
use meta_protocol::managed::format::{
    ManagedFormat, ManagedFormatAction, ManagedFormatHead, ManagedFormatIntent,
    ManagedFormatJournal, ManagedFormatJournalPhase, NativeNameIndex,
};
pub(super) struct Facts {
    head: ManagedFormatHead,
    journal: Option<Box<ManagedFormatJournal>>,
}
pub(super) fn select(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedFormatIntent,
    route: &MetaScopeRoute,
    now: meta_protocol::command::InstantValue,
) -> io::Result<Option<Facts>> {
    // Current source-only rollout has no actual original provider/namespace
    // qualification producer. Fail closed even for a structurally sound old
    // journal/head; never enable publication/abort from invented state. This
    // sole explicit gate is replaced by actual selected original proof, not
    // a separate path, when the genuine producer/recovery is wired.
    if !super::proof_policy::require_installed(selected)? {
        return Ok(None);
    }
    // New typed slot effects remain closed until same selected signed
    // original provider/global name/receipt reserve authorization is wired.
    if matches!(&intent.action, ManagedFormatAction::SlotEffect(_)) {
        return Ok(None);
    }
    let w = &intent.write;
    let g = selected.generation;
    let Some(_) = selected.ddl_owner(&w.owner, route, now)? else {
        return Ok(None);
    };
    let Some(acl) = load_acl(selected, &w.identity.table.tenant, &w.principal)? else {
        return Ok(None);
    };
    let refs = acl.refs();
    if acl
        .view(&refs)
        .require_insert(&w.principal, &w.identity.table)
        .is_err()
    {
        return Ok(None);
    }
    let Some(subject) = load_subject(selected, w.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    if subject.subject.tenant != w.identity.table.tenant
        || subject.subject.principal != w.principal
        || subject.subject.commitment().map_err(err)? != w.subject_attestation_sha256
        || subject.admission.commitment().map_err(err)? != w.query_admission_sha256
        || subject
            .current(route, now)?
            .require(route, &subject.subject)
            .is_err()
    {
        return Ok(None);
    }
    let Some(CatalogCell::Current(c)) = selected
        .catalog(catalog::catalog_current_key(g, &w.identity.table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if w.identity.require_catalog_projection(w.format, &c).is_err() {
        return Ok(None);
    }
    let key = published::source_head_identity_key(
        g,
        &w.identity.table,
        &w.identity.deployment_incarnation,
    )
    .map_err(err)?;
    let head = match selected.source(key)? {
        Some(SourceCell::IcebergHead(v)) => ManagedFormatHead::Iceberg(*v),
        Some(SourceCell::PaimonHead(v)) => ManagedFormatHead::Paimon(*v),
        _ => return Ok(None),
    };
    if head.format() != w.format || head.identity() != &w.identity {
        return Ok(None);
    }
    for idx in NativeNameIndex::for_head(head.identity(), head.format()).map_err(err)? {
        let Some(SourceCell::NativeNameIndex(actual)) =
            selected.source(published::native_name_index_key(g, &idx).map_err(err)?)?
        else {
            return Ok(None);
        };
        if actual != idx {
            return Ok(None);
        }
    }
    let journal = match selected
        .source(published::original_journal_key(g, &w.owner.execution_id).map_err(err)?)?
    {
        None => None,
        Some(SourceCell::ManagedFormatJournal(v)) if v.write == *w => Some(v),
        _ => return Ok(None),
    };
    Ok(Some(Facts { head, journal }))
}
pub(super) fn plan(
    facts: Facts,
    intent: &ManagedFormatIntent,
    cmd: &SourceAuthorityCommand,
    old: Option<&SourceAuthorityReceipt>,
    applied: meta_protocol::storage::PersistedLogId,
    g: u64,
    mut domain: SourceDomainBudget,
) -> io::Result<Option<(SourceDomainBudget, (u64, u64), Mutation)>> {
    let Some(mut journal) = facts.journal else {
        return Ok(None);
    };
    let old_reserve = journal.future_domain_reserve().map_err(err)?;
    if let Some(receipt) = old {
        if cmd.intent.require_outcome(&receipt.outcome).is_err() {
            return Ok(None);
        }
        let SourceOutcome::ManagedFormat {
            journal_sha256,
            head_sha256,
            ..
        } = &receipt.outcome
        else {
            return Ok(None);
        };
        if *journal_sha256 != journal.commitment().map_err(err)? {
            return Ok(None);
        }
        match (&intent.action, &journal.phase) {
            (
                ManagedFormatAction::Publish { .. },
                ManagedFormatJournalPhase::Accepted {
                    operation_id,
                    intent_sha256,
                    head_sha256: expected,
                    accepted_at,
                    ..
                },
            ) if operation_id == &cmd.operation_id
                && intent_sha256 == &cmd.intent_sha256
                && head_sha256 == expected
                && accepted_at.index == receipt.applied_revision => {}
            (
                ManagedFormatAction::AbortNeverDispatched { .. },
                ManagedFormatJournalPhase::Aborted { at },
            ) if at.index == receipt.applied_revision => {}
            _ => return Ok(None),
        }
        return Ok(Some((
            domain,
            (old_reserve, old_reserve),
            Mutation {
                changes: Vec::new(),
                receipt: receipt.clone(),
                entered_now: false,
            },
        )));
    }
    let mut cells = Vec::new();
    let head_sha = match intent.action {
        // No selected original authorizer/SDK producer may be invented here.
        ManagedFormatAction::Admit | ManagedFormatAction::SlotEffect(_) => return Ok(None),
        ManagedFormatAction::Publish {
            expected_preparation_sha256,
        } => {
            let ManagedFormatJournalPhase::Prepared(preparation) = &journal.phase else {
                return Ok(None);
            };
            if preparation.commitment(&journal.write).map_err(err)? != expected_preparation_sha256
                || journal.write.require_head(&facts.head).is_err()
            {
                return Ok(None);
            }
            let reference = if journal.write.format == ManagedFormat::Paimon {
                let (next, value) = domain.issue_paimon_reference().map_err(err)?;
                domain = next;
                Some(value)
            } else {
                None
            };
            let Ok(head) = preparation.publish(&journal.write, &facts.head, reference) else {
                return Ok(None);
            };
            let sha = head.commitment().map_err(err)?;
            journal.phase = ManagedFormatJournalPhase::Accepted {
                preparation: preparation.clone(),
                head_sha256: sha,
                published_reference: reference,
                accepted_at: applied,
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
            };
            cells.push(match head {
                ManagedFormatHead::Iceberg(v) => SourceCell::IcebergHead(Box::new(v)),
                ManagedFormatHead::Paimon(v) => SourceCell::PaimonHead(Box::new(v)),
            });
            sha
        }
        ManagedFormatAction::AbortNeverDispatched {
            expected_journal_sha256,
        } => {
            if !matches!(
                journal.phase,
                ManagedFormatJournalPhase::PendingNeverDispatched
            ) || journal.commitment().map_err(err)? != expected_journal_sha256
            {
                return Ok(None);
            }
            journal.phase = ManagedFormatJournalPhase::Aborted { at: applied };
            facts.head.commitment().map_err(err)?
        }
    };
    let outcome = SourceOutcome::ManagedFormat {
        format: intent.write.format,
        action: intent.action_tag(),
        journal_sha256: journal.commitment().map_err(err)?,
        head_sha256: head_sha,
        effect_state_sha256: None,
    };
    let new_reserve = journal.future_domain_reserve().map_err(err)?;
    cells.push(SourceCell::ManagedFormatJournal(journal));
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        absolute_deadline: cmd.absolute_deadline,
        applied_revision: applied.index,
        outcome,
    };
    Ok(Some((
        domain,
        (old_reserve, new_reserve),
        Mutation {
            changes: source_rows(g, applied.index, cells)?,
            receipt,
            entered_now: false,
        },
    )))
}
