// SPDX-License-Identifier: Apache-2.0
//! Lift the original genuine prepared SDK write into the *same* Raft batch
//! as the original SQL journal commit. Nothing here admits an unprepared
//! write, signs a new namespace, or takes ownership of an external catalog.
use super::*;
use meta_protocol::{
    managed::{
        format::{ManagedFormat, ManagedFormatJournalPhase, NativeNameIndex},
        iceberg::{OrdinaryFirstCommit, OrdinaryFirstHistory},
    },
    source::publication::{self as published, SourceAuthorityCommand},
};
use sha2::{Digest, Sha256};

pub(super) struct Context<'a> {
    pub command: &'a SourceAuthorityCommand,
    pub applied: PersistedLogId,
    pub crypto: &'a rustls::crypto::CryptoProvider,
}
pub(super) fn plan(
    s: &mut Selected<'_, '_>,
    cmd: &Context<'_>,
    intent: &ManagedIcebergCatalogIntent,
    before: &ManagedIcebergTable,
    ns: &ManagedIcebergNamespace,
) -> io::Result<PlanDecision> {
    let ManagedIcebergCatalogAction::CommitTable {
        permit: Some(permit),
        next_metadata_location: uri,
        format_version: 2,
        ..
    } = &intent.action
    else {
        return Ok(PlanDecision::Conflict);
    };
    if permit.stream.is_some() || permit.generated.is_some() {
        return Ok(PlanDecision::Conflict);
    }
    let g = s.generation;
    let op = cmd.command;
    let Some(policy) = crate::source::apply::native_origin::current_for_append(
        s,
        &op.route,
        op.observed_at,
        cmd.crypto,before,
    )?
    else {
        return Ok(PlanDecision::Conflict);
    };
    let Some((_, SourceCell::NativeNameCustody(custody))) =
        s.table_cell::<SourceCell>(published::native_global_name_custody_key(g).map_err(err)?)?
    else {
        return Ok(PlanDecision::Conflict);
    };
    let Some(catalog) = catalog_descriptor(s, intent)? else {
        return Ok(PlanDecision::Conflict);
    };
    let Some(acl) = load_acl(s, &before.tenant, &intent.principal)? else {
        return Ok(PlanDecision::Conflict);
    };
    let (active,prior)=if before.ordinary.is_some(){
        let Some((_,active))=s.ordinary_first_write(before,&acl,&intent.principal,permit.authorization_revision)? else{return Ok(PlanDecision::Conflict)};
        (active,None)
    }else{
        let Some(p)=s.ordinary_positive_parent(before,&acl,&intent.principal,permit.authorization_revision)? else{return Ok(PlanDecision::Conflict)};
        (p.proof,Some(p.head))
    };
    let execution = &permit.owner.execution_id;
    let Some(query) = s.admission(execution.as_bytes())? else {
        return Ok(PlanDecision::Conflict);
    };
    let Some(subject) = s.subject(execution.as_bytes())? else {
        return Ok(PlanDecision::Conflict);
    };
    if crate::source::statement::authorize(
        s,
        &permit.owner,
        permit.acceptance_sha256,
        subject.clone(),
        permit.authorization_revision,
        &op.route,
        op.observed_at,
        cmd.crypto,
    )?
    .is_none()
    {
        return Ok(PlanDecision::Conflict);
    }
    let journal_key = published::original_journal_key(g, execution).map_err(err)?;
    let Some((jr, SourceCell::ManagedFormatJournal(journal))) =
        s.table_cell::<SourceCell>(journal_key.clone())?
    else {
        return Ok(PlanDecision::Conflict);
    };
    let ManagedFormatJournalPhase::Prepared(prep) = &journal.phase else {
        return Ok(PlanDecision::Conflict);
    };
    if !crate::source::apply::iceberg_append::verified_archive(s, &journal, &policy)?
        || permit.native_preparation_sha256 != Some(prep.commitment(&journal.write).map_err(err)?)
        || prep.prepared_at.index != jr
        || !prep.prepared_at.at_or_before(s.applied)
    {
        return Ok(PlanDecision::Conflict);
    }
    let owner = meta_protocol::managed::iceberg::OrdinaryAppendOwner {
        write: permit.selection(intent).map_err(err)?,
        policy: active,
        parent:match &prior{Some(h)=>h.commitment().map_err(err)?,None=>meta_protocol::managed::iceberg::IcebergSnapshot::ordinary_first_write(before,active).map_err(err)?.head_sha256},
        base_uri:before.metadata_location.clone(),
        base:match &prior{Some(h)=>h.metadata.clone(),None=>before.ordinary.as_ref().ok_or_else(||err("missing CREATE anchor"))?.metadata.clone()},
        table_root: before.location.clone(),
    };
    let mut key = owner.slot_prefix(g).map_err(err)?;
    key.extend(&Sha256::digest(uri.as_bytes())[..16]);
    let Some((sr, SourceCell::OrdinaryIcebergAppendSlot(slot))) =
        s.table_cell::<SourceCell>(key)?
    else {
        return Ok(PlanDecision::Conflict);
    };
    if sr != slot.last().index
        || slot.slot.owner != owner
        || s.table_cell::<SourceCell>(slot.slot.claim_key(g).map_err(err)?)?
            != Some((
                slot.reserved.index,
                SourceCell::OrdinaryIcebergAppendClaim(Box::new(slot.slot.clone())),
            ))
    {
        return Ok(PlanDecision::Conflict);
    }
    let Ok(prepared) = OrdinaryFirstCommit::from_parent(
        before,
        &catalog,
        prior.as_deref(),
        active,
        &policy,
        &custody,
        &query,
        &subject,
        &slot,
        &journal,
        uri,
        &op.operation_id,
        op.intent_sha256,
        cmd.applied,
    ) else {
        return Ok(PlanDecision::Conflict);
    };
    let accepted_head_sha256=prepared.head.commitment().map_err(err)?;
    let history=match &prior{
        None=>{let h=OrdinaryFirstHistory{empty:before.clone(),next_slot:slot.slot.clone(),accepted_head_sha256,accepted_at:cmd.applied};
            h.require_accepted(&prepared.journal,&slot).map_err(err)?;SourceCell::OrdinaryIcebergFirstHistory(Box::new(h))},
        Some(head)=>{let h=meta_protocol::managed::iceberg::OrdinaryPositiveHistory{before:before.clone(),native:(**head).clone(),
            slot:slot.slot.clone(),accepted_head_sha256,accepted_at:cmd.applied};
            if h.project(&prepared.journal,&slot).map_err(err)?!=prepared.head{return Ok(PlanDecision::Conflict);}
            SourceCell::OrdinaryIcebergPositiveHistory(Box::new(h))}
    };
    let Some(mut changes) = s.plan_row(Some(before), Some(&prepared.table), cmd.applied.index)?
    else {
        return Ok(PlanDecision::Conflict);
    };
    let history_key=history.key(g).map_err(err)?;
    if s.get(history_key.clone())?.is_some(){return Ok(PlanDecision::Conflict);}
    changes.push(Change::Put(history_key,history.encode(cmd.applied.index).map_err(err)?));
    for index in NativeNameIndex::for_head(&prepared.head.identity,ManagedFormat::Iceberg).map_err(err)? {
        let cell=SourceCell::NativeNameIndex(index);let k=cell.key(g).map_err(err)?;
        let found=s.source(k.clone())?;
        if prior.is_some(){if found!=Some(cell){return Ok(PlanDecision::Conflict);}}
        else{if found.is_some(){return Ok(PlanDecision::Conflict);}changes.push(Change::Put(k,cell.encode(cmd.applied.index).map_err(err)?));}
    }
    let cell=SourceCell::IcebergHead(Box::new(prepared.head));let k=cell.key(g).map_err(err)?;
    if s.source(k.clone())?!=prior.map(SourceCell::IcebergHead) || s.exhausted{return Ok(PlanDecision::Conflict);}
    changes.push(Change::Put(k,cell.encode(cmd.applied.index).map_err(err)?));
    let cell = SourceCell::ManagedFormatJournal(Box::new(prepared.journal));
    if cell.key(g).map_err(err)? != journal_key {
        return Err(err("first Iceberg journal identity changed"));
    }
    changes.push(Change::Put(
        journal_key,
        cell.encode(cmd.applied.index).map_err(err)?,
    ));
    Ok(PlanDecision::Applied {
        changes,
        outcome: ManagedIcebergCatalogOutcome {
            action: 5,
            catalog: before.catalog.clone(),
            namespace: before.namespace.clone(),
            table: before.table.clone(),
            table_uuid: before.table_uuid,
            namespace_revision: ns.revision,
            head_revision: prepared.table.head_revision,
            metadata_location: uri.clone(),
        },
    })
}
