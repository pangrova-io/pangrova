//! Sole current selected managed-format CAS; SDK metadata remains external.
//! New journals cannot be synthesized from a request. The original qualified
//! SDK producer and eager-write journal admission are not wired yet, so the
//! source authority boundary rejects these intents as Unsupported; this guard
//! remains fail-closed if a future producer should activate the plan.
use super::*;
use meta_protocol::managed::format::{
    ManagedFormatAction, ManagedFormatHead, ManagedFormatIntent, NativeNameIndex,
};
pub(super) fn select(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedFormatIntent,
    route: &MetaScopeRoute,
    now: meta_protocol::command::InstantValue,
) -> io::Result<bool> {
    // Current source-only rollout has no actual original provider/namespace
    // qualification producer. Fail closed even for a structurally sound old
    // journal/head; never enable publication/abort from invented state. This
    // sole explicit gate is replaced by actual selected original proof, not
    // a separate path, when the genuine producer/recovery is wired.
    if !super::proof_policy::require_installed(selected)? {
        return Ok(false);
    }
    // New typed slot effects remain closed until same selected signed
    // original provider/global name/receipt reserve authorization is wired.
    if matches!(&intent.action, ManagedFormatAction::SlotEffect(_)) {
        return Ok(false);
    }
    let w = &intent.write;
    let g = selected.generation;
    let Some(_) = selected.ddl_owner(&w.owner, route, now)? else {
        return Ok(false);
    };
    let Some(acl) = load_acl(selected, &w.identity.table.tenant, &w.principal)? else {
        return Ok(false);
    };
    let refs = acl.refs();
    if acl
        .view(&refs)
        .require_insert(&w.principal, &w.identity.table)
        .is_err()
    {
        return Ok(false);
    }
    let Some(subject) = load_subject(selected, w.owner.execution_id.as_bytes())? else {
        return Ok(false);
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
        return Ok(false);
    }
    let Some(CatalogCell::Current(c)) = selected
        .catalog(catalog::catalog_current_key(g, &w.identity.table.catalog).map_err(err)?)?
    else {
        return Ok(false);
    };
    if w.identity.require_catalog_projection(w.format, &c).is_err() {
        return Ok(false);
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
        _ => return Ok(false),
    };
    if head.format() != w.format || head.identity() != &w.identity {
        return Ok(false);
    }
    for idx in NativeNameIndex::for_head(head.identity(), head.format()).map_err(err)? {
        let Some(SourceCell::NativeNameIndex(actual)) =
            selected.source(published::native_name_index_key(g, &idx).map_err(err)?)?
        else {
            return Ok(false);
        };
        if actual != idx {
            return Ok(false);
        }
    }
    let journal = match selected
        .source(published::original_journal_key(g, &w.owner.execution_id).map_err(err)?)?
    {
        None => None,
        Some(SourceCell::ManagedFormatJournal(v)) if v.write == *w => Some(v),
        _ => return Ok(false),
    };
    let _ = (head, journal);
    Ok(true)
}
