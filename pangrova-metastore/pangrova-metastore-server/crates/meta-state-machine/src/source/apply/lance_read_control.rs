// SPDX-License-Identifier: Apache-2.0
//! Observe the original authorized read and elected process in the applied cut; this is not a generic command bus.
use super::*;
use meta_protocol::{command::InstantValue,source::lance::{self,read_control::{self,Cell,Grant,Intent,Phase,Ticket}}};
fn wrapped(i:&Intent,reverse:bool)->SourceCell{SourceCell::LanceBlobReadControl(Box::new(Cell{original:i.clone(),reverse}))}
fn current(s:&mut Selected<'_,'_>,t:&Ticket)->io::Result<Option<Intent>>{
    let g=s.generation;let k=read_control::owner_key(g,&t.reader.owner.execution_id).map_err(err)?;
    let Some((at,row))=s.table_cell::<SourceCell>(k)? else{return Ok(None)};
    let SourceCell::LanceBlobReadControl(v)=row else{return Err(err("wrong original read control key"))};
    let i=v.original;
    if v.reverse || i.ticket.reader.owner.execution_id!=t.reader.owner.execution_id{return Err(err("wrong original read control owner"));}
    let reverse=wrapped(&i,true);if s.table_cell::<SourceCell>(reverse.key(g).map_err(err)?)?!=Some((at,reverse)){
        return Err(err("lost original read control reverse"));} Ok(Some(i))
}

pub(in crate::source) fn authorize(s:&mut Selected<'_,'_>,i:&Intent,route:&MetaScopeRoute,now:InstantValue,
    provider:&rustls::crypto::CryptoProvider)->io::Result<Option<SourceAuthorization>>{
    let t=&i.ticket;let r=&t.reader;let g=s.generation;
    let Some((execution,_))=s.active_route(meta_protocol::root::directory::EXECUTION_OWNER_SCOPE)? else{return Ok(None)};
    if execution.authority_epoch!=t.epoch || execution.group_id!=route.group_id || execution.cluster_incarnation!=route.cluster_incarnation || !matches!(i.phase,Phase::Joined(_)) && t.deadline<=now{return Ok(None);}
    let original=current(s,t)?;
    if !matches!(i.phase,Phase::Issue) && !original.as_ref().is_some_and(|o|o.ticket==*t){return Ok(None);}
    let Some(SourceCell::LanceDeclaration(v))=s.source(lance::declaration_key(g,r.uuid).map_err(err)?)? else{return Ok(None)};
    let lance::Slot::Document(d)=*v else{return Ok(None)};
    if d.source.table!=r.table || d.source.table_uuid().map_err(err)?!=r.uuid
       || d.source.deployment_incarnation!=r.incarnation || d.source.deployment_revision!=r.catalog_revision{return Ok(None)}
    let stable=d.source.stable_scope(&d.schema_sha256).map_err(err)?;
    let Some(w)=s.stage_worker(&t.worker,stable,route,now,provider)? else{return Ok(None)};
    let Some(mut auth)=(SourceAuthorization{expires_at:(!matches!(i.phase,Phase::Joined(_))).then_some(t.deadline)}).with_worker(w.current(route,now),&t.worker,stable,
        matches!(i.phase,Phase::Issue|Phase::Enter)) else{return Ok(None)};
    if matches!(i.phase,Phase::Joined(_)){
        // Joining cannot grant any I/O. A revoked principal may not start another command.
        return Ok((!s.exhausted).then_some(auth));
    }
    let Some(granted)=super::lance_blob_reader::authorize(s,r,route,now,provider)? else{return Ok(None)};
    let Some(grant_expiry)=granted.expires_at else{return Ok(None)};
    auth.expires_at=auth.expires_at.map(|e|e.min(grant_expiry));
    let Some((_,historical,_))=super::lance_blob_reader::raw_source(s,r,now)? else{return Ok(None)};
    let Some(b)=historical.accepted.as_ref() else{return Ok(None)};
    if read_control::native_scope(t,&d,b,true).map_err(err)?!=t.scope && (t.opcode!=61 || read_control::native_scope(t,&d,b,false).map_err(err)?!=t.scope){
        return Ok(None);
    }
    match &t.grant{
        Grant::Sql(pin)=>{let Some((_,held))=super::lance_blob_reader::current(s,r,now)? else{return Ok(None)};
            if held.digest().map_err(err)?!=*pin{return Ok(None);}}
        Grant::Dataset{key,hold,lease,name,preparing}=>{
            // This branch never borrows a SQL read pin: original published Dataset AND its distinct active read are both necessary.
            let Some((_,row))=super::training::lookup(s,key)? else{return Ok(None)};
            let mut sources=row.holds.iter().filter(|h|h.identity==*hold && h.phase==3);
            let Some(h)=sources.next().and_then(|h|h.lance.as_ref()) else{return Ok(None)};
            if sources.next().is_some() || h.snapshot!=r.version{return Ok(None);}
            let held=lance::DatasetOriginal{key:key.clone(),owner:h.owner.clone(),hold:*hold,version:h.snapshot,
                membership:h.membership,manifest:h.manifest,include_members:false,blob_read:None};
            let req=lance::dataset_blob::Read{lease:r.owner.execution_id.clone(),identity:*lease,name:name.clone(),field:Some(r.field),
                preparing_plan:*preparing,exact:None};
            let q=lance::Query{compaction_candidate:false,official_btree:None,coordinator:r.owner.owner_id.clone(),incarnation:r.owner.owner_incarnation.clone(),table:r.table.clone(),
                table_uuid:r.uuid,catalog_incarnation:r.incarnation.clone(),catalog_revision:r.catalog_revision,
                physical_id:d.source.table_id.clone(),dataset_uri:d.source.dataset_uri.clone(),principal:r.actor.principal.clone(),
                authorization_revision:r.authorization_revision,blob_audit:None,custody_counts:false,append:None,reader:None,original:None,dataset:None,scalar:None,quality:None, protected:None,maintenance:None};
            let Some(SourceCell::Head(head))=s.source(published::source_head_key(g,&d.source).map_err(err)?)? else{return Ok(None)};
            if head.accepted.is_none() || head.ordinary.is_some(){return Ok(None);}
            let Some(frozen)=super::lance_declaration::dataset_blob::read(s,&q,&held,&req,head,d,grant_expiry,now)? else{return Ok(None)};
            auth.expires_at=auth.expires_at.map(|e|e.min(frozen.valid_through));
        }
    }
    Ok((!s.exhausted).then_some(auth))
}
impl Transition<'_>{
    pub(super) fn lance_read_control(&mut self,s:&mut Selected<'_,'_>,i:&Intent)->Result<Mutation,PlanError>{
        let cmd=self.cmd;let g=s.generation;
        authorize(s,i,&cmd.route,cmd.observed_at,self.provider)?.ok_or(PlanError::Denied)?;
        let old=current(s,&i.ticket)?;
        if let Some(replay)=self.admit_ddl(s)?{
            // A replaced ticket is never reissued, nor is a replay a fresh permission to enter Native.
            if old.as_ref()!=Some(i){return Err(PlanError::Denied);}return Ok(replay);
        }
        match (&i.phase,old.as_ref()){
            (Phase::Issue,None)=>(),
            (Phase::Issue,Some(o)) if matches!(o.phase,Phase::Joined(_)) && o.ticket.digest().map_err(err)?!=i.ticket.digest().map_err(err)?=>(),
            (Phase::Enter,Some(o)) if o.ticket==i.ticket && matches!(o.phase,Phase::Issue)=>(),
            (Phase::Joined(_),Some(o)) if o.ticket==i.ticket && matches!(o.phase,Phase::Enter)=>(),
            _=>return Err(super::refresh::conflict()),
        }
        let mut changes=Vec::with_capacity(3);
        if matches!(i.phase,Phase::Issue){
            if s.source(read_control::ticket_key(g,&i.ticket.digest().map_err(err)?).map_err(err)?)?.is_some(){return Err(PlanError::Denied);}
            if let Some(o)=old{changes.push(Change::Delete(wrapped(&o,true).key(g).map_err(err)?));}
        }
        let at=self.applied.index;
        for reverse in [false,true]{let v=wrapped(i,reverse);changes.push(Change::Put(v.key(g).map_err(err)?,v.encode(at).map_err(err)?));}
        if s.exhausted{return Err(PlanError::Denied);}
        Ok(Mutation{changes,entered_now:matches!(i.phase,Phase::Enter),receipt:SourceAuthorityReceipt{
            operation_id:cmd.operation_id.clone(),intent_sha256:cmd.intent_sha256,absolute_deadline:cmd.absolute_deadline,
            applied_revision:at,outcome:SourceOutcome::LanceBlobReadControl((i.digest().map_err(err)?,i.ticket.digest().map_err(err)?))}})
    }
}

pub fn prepare_original_blob_read_control(view:&ReadView<'_>,g:u64,applied:meta_protocol::storage::PersistedLogId,
    actor:&meta_protocol::source::transport::SourceTransportActor,r:&read_control::Advance,now:InstantValue,
    membership:meta_protocol::storage::PersistedStoredMembership,limits:crate::ApplyLimits)->io::Result<Option<Intent>> {
    if r.validate().is_err() || r.deadline<=now{return Ok(None);}
    let mut s=Selected::at_prior(view,g,applied,membership,limits);
    let Some(SourceCell::LanceBlobReadControl(slot))=s.source(read_control::ticket_key(g,&r.ticket).map_err(err)?)? else{return Ok(None)};
    if !slot.reverse{return Err(err("not an original read ticket reverse index"))}
    let o=slot.original;let t=&o.ticket;
    if t.reader.owner.execution_id!=r.execution || t.digest().map_err(err)?!=r.ticket || t.command!=r.command || t.scope!=r.scope || t.opcode!=r.opcode
       || !matches!(r.phase,Phase::Joined(_)) && t.deadline!=r.deadline || t.worker.certificate_sha256!=actor.certificate_sha256 || t.worker.enrollment_revision!=actor.enrollment_revision
       || current(&mut s,t)?.as_ref()!=Some(&o) || s.exhausted{return Ok(None);}
    Ok(Some(Intent{ticket:o.ticket,phase:r.phase.clone()}))
}
/// No task count or timeout is evidence that a direct Native call has stopped.
pub(crate) fn original_read_control_drained(view:&ReadView<'_>,g:u64,applied:u64,id:&str)->io::Result<bool>{
    if !super::stage_import::retained::drained(view, g, applied, id)? {
        return Ok(false);
    }
    let k=read_control::owner_key(g,id).map_err(err)?;
    let Some(bytes)=view.read(Family::State,&k).map_err(err)? else{return Ok(true)};
    let (at,row)=SourceCell::decode(&bytes).map_err(err)?;
    let SourceCell::LanceBlobReadControl(v)=row else{return Err(err("invalid original read control ledger"))};
    if v.reverse || v.original.ticket.reader.owner.execution_id!=id || at>applied{return Err(err("changed original reader owner"));}
    let peer=wrapped(&v.original,true);
    let bytes=view.read(Family::State,&peer.key(g).map_err(err)?).map_err(err)?.ok_or_else(||err("missing read control peer"))?;
    if SourceCell::decode(&bytes).map_err(err)?!=(at,peer){return Err(err("changed original read control peer"))}
    Ok(matches!(v.original.phase,Phase::Joined(_)))
}
pub(in crate::source) fn retire(view:&ReadView<'_>,g:u64,applied:u64,owner:&meta_protocol::command::AnchorReceipt)
    ->io::Result<Vec<(Vec<u8>,Vec<u8>)>> {
    let key=read_control::owner_key(g,&owner.execution_id).map_err(err)?;
    let Some(bytes)=view.read(Family::State,&key).map_err(err)? else{return Ok(Vec::new())};
    if !original_read_control_drained(view,g,applied,&owner.execution_id)?{return Err(err("attempted to remove unjoined native read"))}
    let (_,SourceCell::LanceBlobReadControl(v))=SourceCell::decode(&bytes).map_err(err)? else{return Err(err("not an original read control"))};
    let original=&v.original.ticket.reader.owner;
    if original.owner_id!=owner.owner_id || original.owner_incarnation!=owner.owner_incarnation || original.fence!=owner.fencing_token{return Err(err("not original retired reader"));}
    let peer=wrapped(&v.original,true).key(g).map_err(err)?;
    let raw=view.read(Family::State,&peer).map_err(err)?.ok_or_else(||err("missing original read ticket peer"))?;
    Ok(vec![(key,bytes),(peer,raw)])
}
