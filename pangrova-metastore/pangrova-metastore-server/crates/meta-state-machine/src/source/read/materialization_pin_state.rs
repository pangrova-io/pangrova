// SPDX-License-Identifier: Apache-2.0
//! Observe the exact original query's retained generation pin. A missing row
//! is never a release proof; require original typed acquisition receipt,
//! terminal query journal and the real drained retired execution owner.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::materialization::{self as m,MaterializationCell as Cell,ReaderAcquisition,ReaderSelection,ReaderIntent,
        ReaderHold,ReaderPinStateQuery,ReaderPinStateObservation},
    source::transport::SourceTransportActor,
    journal::{acceptance::{QueryJournalRecord,query_acceptance_key},provider::MAX_JOURNAL_EVENT_BYTES},
    storage::{PersistedLogId,PersistedStoredMembership},
};

fn receipt(s:&mut Selected<'_, '_>,target:&MetaScopeRoute,intent:&ReaderIntent,pin:u64,generation:[u8;16])->io::Result<Option<ReaderAcquisition>>{
    let operation=intent.operation_id().map_err(err)?;
    let SqlReceiptLookup::Found(r)=original_sql_receipt(s,target,&operation,None)? else{return Ok(None)};
    let published::SourceOutcome::MaterializationReaderSelected(a)=r.outcome else{return Ok(None)};
    if r.operation_id!=operation||r.applied_revision!=pin||pin>s.applied.index
        ||a.intent_sha256!=intent.digest().map_err(err)?||a.selection!=3||a.generation!=Some(generation){
        return Ok(None)
    }
    Ok(Some(a))
}

#[allow(clippy::too_many_arguments)]
pub fn read_materialization_pin_state(view:&ReadView<'_>,g:u64,applied:PersistedLogId,target:&MetaScopeRoute,
    q:&ReaderPinStateQuery,transport:&SourceTransportActor,now:InstantValue,membership:PersistedStoredMembership,
    limits:crate::ApplyLimits)->io::Result<Option<ReaderPinStateObservation>>{
    if q.validate().is_err(){return Ok(None)}
    let mut s=Selected::at_prior(view,g,applied,membership,limits);
    let Some(ready)=selected_reader_deadline(&mut s,target,transport,now)? else{return Ok(None)};
    if s.acl(AclIdentity::AuthorizationRevision)?!=Some(AclCell::AuthorizationRevision(q.authorization_revision)){return Ok(None)}
    let Some(owned)=load_acl(&mut s,&q.tenant,&q.principal)? else{return Ok(None)};
    let refs=owned.refs();let Ok(acl)=owned.view(&refs).scope_privileges(&q.principal,&q.tenant) else{return Ok(None)};
    let Some(CatalogCell::Current(catalog))=s.catalog(catalog::catalog_current_key(g,&q.name.catalog).map_err(err)?)? else{return Ok(None)};
    let Some((_,Cell::Declared(declaration)))=s.table_cell::<Cell>(m::head_key(g,&catalog.incarnation,&q.name).map_err(err)?)?
        else{return Ok(None)};
    if declaration.identity.name!=q.name||!crate::source::apply::materialization::visible(&mut s,&declaration.identity,&acl,"SELECT")?{
        return Ok(None)
    }
    let Some((generation_cut,Cell::Capture(capture)))=s.table_cell::<Cell>(m::capture_key(g,&q.generation).map_err(err)?)?
        else{return Ok(None)};
    if capture.refresh.generation()!=q.generation||capture.declaration.identity.incarnation!=declaration.identity.incarnation
        ||capture.declaration.identity.name!=q.name||capture.applied.index!=generation_cut{return Ok(None)}
    let Some((publication,Cell::Clock(tenant)))=s.table_cell::<Cell>(m::clock_key(g,&q.tenant).map_err(err)?)?
        else{return Ok(None)};
    if tenant!=q.tenant||publication<q.minimum_publication_revision||publication<generation_cut{return Ok(None)}
    let Some(admission)=s.admission(q.execution.as_bytes())? else{return Ok(None)};
    let Some(raw)=s.get(query_acceptance_key(g,&q.execution).map_err(err)?)? else{return Ok(None)};
    let (at,journal)=QueryJournalRecord::decode(&raw,MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
    prior(at,s.previous)?;
    journal.require_original_admission(&admission).map_err(err)?;journal.require_at(applied).map_err(err)?;
    let QueryJournalRecord::Accepted{value,terminal_proof,..}=journal else{return Ok(None)};
    let owner=&value.original_owner;
    if owner.execution_id!=q.execution||owner.coordinator_certificate_sha256!=transport.certificate_sha256
        ||owner.coordinator_enrollment_revision!=transport.enrollment_revision||value.subject!=admission.owner
        ||value.subject.tenant!=q.tenant||value.subject.principal!=q.principal{return Ok(None)}
    let Some((anchor_at,anchor))=s.execution_anchor(&q.execution,|a|a.owner_id==owner.owner_id
        &&a.owner_incarnation==owner.owner_incarnation&&a.fencing_token==owner.fence)? else{return Ok(None)};
    if anchor.query_tenant.as_deref()!=Some(q.tenant.as_str())||anchor.quality_parent.is_some()
        ||anchor.publication_revision.is_none_or(|cut|cut<generation_cut){return Ok(None)}
    if let Some((rev,Cell::Reader(row)))=s.table_cell::<Cell>(m::reader_key(g,&q.execution,&q.name).map_err(err)?)?{
        let ReaderSelection::Pinned(original)=&row.selection else{return Ok(None)};
        let intent=&row.intent;
        if anchor.retired||anchor.recovery_drain_state!=0||intent.owner!=*owner||intent.acceptance!=value.accepted.acceptance_sha256
            ||intent.subject!=value.subject||intent.logical!=q.name||intent.dependency.is_some()
            ||anchor.publication_revision!=Some(intent.publication_revision)||original.generation!=q.generation
            ||original.incarnation!=declaration.identity.incarnation||original.generation_revision!=generation_cut
            ||q.original.as_ref().is_some_and(|(prior,cut)|prior!=intent||*cut!=rev){return Ok(None)}
        let hold=row.hold(rev).map_err(err)?.ok_or_else(||err("original reader pin missing hold"))?;
        if s.table_cell::<Cell>(hold.key(g).map_err(err)?)?!=Some((rev,Cell::ReaderHold(Box::new(hold)))){return Ok(None)}
        let Some(acquired)=receipt(&mut s,target,intent,rev,q.generation)? else{return Ok(None)};
        if acquired!=ReaderAcquisition::from_row(&row).map_err(err)?||s.exhausted{return Ok(None)}
        // A diagnostic may observe an existing retained pin after local
        // execution lease expiry. It neither refreshes nor uses that lease.
        return Ok(Some(ReaderPinStateObservation{intent:intent.clone(),pin_revision:rev,generation:q.generation,terminal:None,valid_through:ready}));
    }
    let Some((intent,pin))=&q.original else{return Ok(None)};
    let Some(proof)=terminal_proof else{return Ok(None)};
    let Some(event)=value.terminal else{return Ok(None)};
    if !anchor.retired||anchor_at<=proof.committed_at.index||proof.committed_at.index<=*pin
        ||intent.owner!=*owner||intent.subject!=value.subject||intent.acceptance!=value.accepted.acceptance_sha256
        ||anchor.publication_revision!=Some(intent.publication_revision){return Ok(None)}
    let hold=ReaderHold{generation:q.generation,intent:intent.clone(),pin_revision:*pin};
    if s.table_cell::<Cell>(hold.key(g).map_err(err)?)?.is_some()||receipt(&mut s,target,intent,*pin,q.generation)?.is_none()||s.exhausted{
        return Ok(None)
    }
    Ok(Some(ReaderPinStateObservation{intent:intent.clone(),pin_revision:*pin,generation:q.generation,
        terminal:Some((event.event_id,proof.committed_at.index)),valid_through:ready}))
}
