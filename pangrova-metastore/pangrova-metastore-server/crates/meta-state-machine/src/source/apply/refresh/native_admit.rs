// SPDX-License-Identifier: Apache-2.0
//! The private refresh may reserve its unique native REDO only from the
//! persisted exact seed, original authenticated query and committed SQL
//! REDO. This records a Pending journal but authorizes no external effect.
use super::*;
use meta_protocol::{
    managed::format::{IcebergHead,ManagedFormat,ManagedFormatAction,ManagedFormatHead,ManagedFormatIdentity,
        ManagedFormatIntent,ManagedFormatJournal,ManagedFormatJournalPhase,ManagedNativeAuthority,NativeNameIndex,
        NativeProofNamespace,PrivateNativeAdmission,PrivateNativeObservation,PrivateNativeQuery,PrivateNativeRequest,
        PrivateNativeTerminal,PrivateNativePreparedQuery,private_native_declaration},
    source::transport::SourceTransportActor,
    storage::PersistedStoredMembership,
};

struct Original{
    refresh:Box<Refresh>,
    freeze:u64,
    admission:[u8;32],
    subject:[u8;32],
    base:IcebergHead,
    proof:NativeProofNamespace,
    redo:ImmutableObjectRef,
    recorded:PersistedLogId,
    event:[u8;16],
    through:InstantValue,
}

fn original(s:&mut Selected<'_, '_>,q:&PrivateNativeQuery,route:&MetaScopeRoute,now:InstantValue,
    provider:&rustls::crypto::CryptoProvider)->io::Result<Option<Original>>{
    let g=s.generation;let execution=&q.owner.execution_id;
    let Some((freeze,Cell::Refresh{original:r,..}))=s.table_cell::<Cell>(refresh_key(g,execution).map_err(err)?)?
        else{return Ok(None)};
    if !q.matches_refresh(&r).map_err(err)?{return Ok(None)}
    let Some(through)=super::current_seed(s,&r,freeze,route,now,provider)? else{return Ok(None)};
    let quality=q.quality_query(&r).map_err(err)?;
    let Some((redo,recorded,event))=crate::source::journal::write::original_redo(s,&quality)? else{return Ok(None)};
    if !recorded.at_or_before(s.applied)||recorded.index<=freeze{return Ok(None)}
    let Some(admission)=s.admission(execution.as_bytes())? else{return Ok(None)};
    let Some(subject)=s.subject(execution.as_bytes())? else{return Ok(None)};
    let admission_sha=admission.commitment().map_err(err)?;
    let subject_sha=subject.commitment().map_err(err)?;
    let t=&r.prepared;
    if admission.owner!=r.request.identity.subject||admission.query_operation_id!=execution.as_bytes()
        ||subject.original_query_admission_sha256!=admission_sha||subject.query_operation_id!=execution.as_bytes()
        ||subject.tenant!=t.tenant||subject.principal!=admission.owner.principal
        ||subject.statement_sha256!=r.seed().subject_statement_sha256().map_err(err)?{return Ok(None)}
    let Some(CatalogCell::Current(catalog))=s.catalog(catalog::catalog_current_key(g,&t.catalog).map_err(err)?)?
        else{return Ok(None)};
    let Some(ManagedNativeAuthority::InternalMetaManaged{namespace_id})=&catalog.native_format_owner else{return Ok(None)};
    let identity=ManagedFormatIdentity{table:t.table_identity(),deployment_incarnation:t.catalog_incarnation.clone(),
        deployment_revision:t.catalog_revision,table_uuid:t.table_uuid,table_root:t.location.clone(),
        storage_namespace_sha256:r.metadata.scope_sha256,native_catalog_namespace_id:namespace_id.clone()};
    if identity.require_catalog_projection(ManagedFormat::Iceberg,&catalog).is_err()
        ||identity.object_uri(&r.metadata,meta_protocol::managed::format::MAX_NATIVE_METADATA_BYTES).ok().as_deref()!=Some(t.metadata_location.as_str()){
        return Ok(None)
    }
    let Some(policy)=super::super::native_origin::current_for_identity(s,route,now,provider,&identity)?
        else{return Ok(None)};
    if policy.body.writer.certificate_sha256!=q.owner.coordinator_certificate_sha256
        ||policy.body.writer.enrollment_revision!=q.owner.coordinator_enrollment_revision{return Ok(None)}
    let proof=policy.body.namespace(policy.original.clone()).map_err(err)?;
    if s.source(published::source_head_identity_key(g,&identity.table,&identity.deployment_incarnation).map_err(err)?)?.is_some(){
        return Ok(None)
    }
    for index in NativeNameIndex::for_head(&identity,ManagedFormat::Iceberg).map_err(err)?{
        if s.source(SourceCell::NativeNameIndex(index).key(g).map_err(err)?)?.is_some(){return Ok(None)}
    }
    let base=IcebergHead{identity,head_revision:1,metadata:r.metadata.clone(),previous_metadata:None,
        declaration_sha256:private_native_declaration(&r).map_err(err)?,accepted:None};
    if s.exhausted{return Ok(None)}
    Ok(Some(Original{refresh:r,freeze,admission:admission_sha,subject:subject_sha,base,proof,redo,recorded,event,through}))
}

fn matches(request:&PrivateNativeRequest,write:&meta_protocol::managed::format::ManagedFormatWrite,
    original:&Original)->io::Result<bool>{
    Ok(request.matches(write).map_err(err)?&&request.original_redo==original.redo
        &&request.freeze_revision==original.freeze&&request.redo_committed_at==original.recorded.index
        &&write.proof_namespace==original.proof&&write.principal==original.refresh.request.identity.subject.principal
        &&write.subject_attestation_sha256==original.subject&&write.query_admission_sha256==original.admission
        &&write.require_head(&ManagedFormatHead::Iceberg(original.base.clone())).is_ok())
}

fn qualified(s:&mut Selected<'_, '_>,i:&ManagedFormatIntent,route:&MetaScopeRoute,now:InstantValue,
    provider:&rustls::crypto::CryptoProvider)->io::Result<Option<(SourceAuthorization,PrivateNativeTerminal)>>{
    let ManagedFormatAction::AdmitMaterialization(request)=&i.action else{return Ok(None)};
    let Some(o)=original(s,&request.original,route,now,provider)? else{return Ok(None)};
    if !matches(request,&i.write,&o)?{return Ok(None)}
    let Some(terminal)=super::dependency_terminal::capture(s,&o.refresh,request,&i.write,route,now,provider)? else{return Ok(None)};
    Ok(Some((SourceAuthorization{expires_at:Some(o.through)},terminal)))
}

pub(in crate::source) fn authorize(s:&mut Selected<'_, '_>,i:&ManagedFormatIntent,route:&MetaScopeRoute,now:InstantValue,
    provider:&rustls::crypto::CryptoProvider)->io::Result<Option<SourceAuthorization>>{
    Ok(qualified(s,i,route,now,provider)?.map(|(a,_)|a))
}

/// Existing private journal reauthorization for common Native slot effects.
/// The typed private admission must exist; a schema string is only a guard,
/// not authority. No ordinary grant may be used here.
pub(in crate::source) fn authorize_existing(s:&mut Selected<'_, '_>,a:&PrivateNativeAdmission,j:&ManagedFormatJournal,
    route:&MetaScopeRoute,now:InstantValue,provider:&rustls::crypto::CryptoProvider)->io::Result<Option<(SourceAuthorization,IcebergHead)>>{
    if a.require_journal(j).is_err()||!j.created.at_or_before(s.applied){return Ok(None)}
    let execution=&a.request.original.owner.execution_id;
    if s.get(published::ordinary_native_admission_key(s.generation,execution).map_err(err)?)?.is_some(){return Ok(None)}
    let Some(o)=original(s,&a.request.original,route,now,provider)? else{return Ok(None)};
    if !matches(&a.request,&j.write,&o)?{return Ok(None)}
    // Before the shared Native layer dispatches any provider side effect,
    // the exact accepted task/window terminal output must be present. This
    // check is intentionally independent of Pending admission.
    if super::dependency_terminal::capture(s,&o.refresh,&a.request,&j.write,route,now,provider)?!=Some(a.terminal.clone()){
        return Ok(None)
    }
    Ok((!s.exhausted).then_some((SourceAuthorization{expires_at:Some(o.through)},o.base)))
}

#[allow(clippy::too_many_arguments)]
pub fn read_private_native_original(view:&ReadView<'_>,g:u64,applied:PersistedLogId,target:&MetaScopeRoute,
    q:&PrivateNativeQuery,tenant:&str,principal:&str,catalog:&str,actor:&SourceTransportActor,now:InstantValue,
    membership:PersistedStoredMembership,limits:crate::ApplyLimits,provider:&rustls::crypto::CryptoProvider)
    ->io::Result<Option<PrivateNativeObservation>>{
    if q.owner.coordinator_certificate_sha256!=actor.certificate_sha256
        ||q.owner.coordinator_enrollment_revision!=actor.enrollment_revision{return Ok(None)}
    let mut s=Selected::at_prior(view,g,applied,membership,limits);
    let Some(ready)=crate::source::read::selected_reader_deadline(&mut s,target,actor,now)? else{return Ok(None)};
    let Some(o)=original(&mut s,q,target,now,provider)? else{return Ok(None)};
    if o.base.identity.table.catalog!=catalog||o.base.identity.table.tenant!=tenant
        ||o.refresh.request.identity.subject.principal!=principal{return Ok(None)}
    let exact=q.observation(&o.refresh,&o.base,&o.proof,o.subject,o.admission,&o.redo,o.freeze,o.recorded.index,o.event).map_err(err)?;
    Ok(Some(PrivateNativeObservation{exact,valid_through:ready.min(o.through),
        catalog_incarnation:o.base.identity.deployment_incarnation,catalog_revision:o.base.identity.deployment_revision}))
}

/// Same original private prepared output only after independently verified
/// native archive and exact original typed admission. No publication or
/// second SDK writer is authorized by this observation.
#[allow(clippy::too_many_arguments)]
pub fn read_private_native_prepared(view:&ReadView<'_>,g:u64,applied:PersistedLogId,target:&MetaScopeRoute,
    q:&PrivateNativePreparedQuery,tenant:&str,principal:&str,catalog:&str,actor:&SourceTransportActor,now:InstantValue,
    membership:PersistedStoredMembership,limits:crate::ApplyLimits,provider:&rustls::crypto::CryptoProvider)
    ->io::Result<Option<PrivateNativeObservation>>{
    let owner=&q.original.owner;
    if owner.coordinator_certificate_sha256!=actor.certificate_sha256||owner.coordinator_enrollment_revision!=actor.enrollment_revision{
        return Ok(None);
    }
    let mut s=Selected::at_prior(view,g,applied,membership,limits);
    let Some(ready)=crate::source::read::selected_reader_deadline(&mut s,target,actor,now)? else{return Ok(None)};
    let Some((admitted,SourceCell::PrivateNativeAdmission(a)))=s.table_cell::<SourceCell>(
        published::materialization_native_admission_key(g,&owner.execution_id).map_err(err)?)? else{return Ok(None)};
    let Some((at,SourceCell::ManagedFormatJournal(j)))=s.table_cell::<SourceCell>(
        published::original_journal_key(g,&owner.execution_id).map_err(err)?)? else{return Ok(None)};
    let ManagedFormatJournalPhase::Prepared(prep)=&j.phase else{return Ok(None)};
    if admitted!=j.created.index||at!=prep.prepared_at.index||!prep.prepared_at.at_or_before(applied)
        ||a.request.original!=q.original||j.write.principal!=principal||j.write.identity.table.tenant!=tenant
        ||j.write.identity.table.catalog!=catalog{return Ok(None)}
    let Some((auth,_original_head))=authorize_existing(&mut s,&a,&j,target,now,provider)? else{return Ok(None)};
    let Some(until)=auth.expires_at else{return Ok(None)};
    let Some(policy)=super::super::native_origin::current_for_identity(&mut s,target,now,provider,&j.write.identity)? else{return Ok(None)};
    if !super::super::iceberg_append::verified_archive(&mut s,&j,&policy)?||prep.producer!=policy.body.writer
        ||prep.observer!=policy.body.observer||s.exhausted{return Ok(None)}
    let exact=match q.prepared_observation(&a,&j){Ok(v)=>v,Err(_)=>return Ok(None)};
    Ok(Some(PrivateNativeObservation{exact,valid_through:ready.min(until),
        catalog_incarnation:j.write.identity.deployment_incarnation.clone(),catalog_revision:j.write.identity.deployment_revision}))
}

impl Transition<'_>{
    pub(in crate::source) fn admit_private_native(&mut self,s:&mut Selected<'_, '_>,i:&ManagedFormatIntent,request:&PrivateNativeRequest)
        ->Result<Mutation,PlanError>{
        let cmd=self.cmd;let at=self.applied;
        let Some((_,terminal))=qualified(s,i,&cmd.route,cmd.observed_at,self.provider)? else{return Err(PlanError::Denied)};
        if let Some(replay)=self.admit_ddl(s)?{return Ok(replay)}
        let j=ManagedFormatJournal{window_witness:None,write:i.write.clone(),created:at,phase:ManagedFormatJournalPhase::PendingNeverDispatched};
        let a=PrivateNativeAdmission{request:request.clone(),original_write:i.write.commitment().map_err(err)?,created:at,terminal};
        a.require_journal(&j).map_err(err)?;
        let execution=&request.original.owner.execution_id;
        if s.get(published::ordinary_native_admission_key(s.generation,execution).map_err(err)?)?.is_some(){return Err(PlanError::Denied)}
        let outcome=SourceOutcome::ManagedFormat{format:ManagedFormat::Iceberg,action:8,journal_sha256:j.commitment().map_err(err)?,
            head_sha256:i.write.base_head_sha256,effect_state_sha256:None};
        self.native_reserve=Some((0,j.future_domain_reserve().map_err(err)?));
        let mut changes=Vec::new();
        for row in [SourceCell::PrivateNativeAdmission(Box::new(a)),SourceCell::ManagedFormatJournal(Box::new(j))]{
            let key=row.key(s.generation).map_err(err)?;
            if s.get(key.clone())?.is_some()||s.exhausted{return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict))}
            changes.push(Change::Put(key,row.encode(at.index).map_err(err)?));
        }
        Ok(Mutation{changes,entered_now:false,receipt:SourceAuthorityReceipt{operation_id:cmd.operation_id.clone(),intent_sha256:cmd.intent_sha256,
            absolute_deadline:cmd.absolute_deadline,applied_revision:at.index,outcome}})
    }
}
