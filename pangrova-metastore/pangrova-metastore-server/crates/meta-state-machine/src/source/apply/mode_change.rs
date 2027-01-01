// SPDX-License-Identifier: Apache-2.0
//! Mode change's verified definition is held privately. A failed or unfinished
//! full build never replaces the current public declaration or generation.
use super::*;
use meta_protocol::{
    command::InstantValue,
    object::transfer::{OriginalAction,OriginalTransferCuts},
    source::{input::FrameTransferPhase,materialization::{Action,Declaration,MaterializationCell as Cell,
        ModeChangeIntent,ModeChangeRow,Outcome,Seed,mode_change_key}},
};

pub(super) fn row(selected:&mut Selected<'_, '_>,execution:&str)->io::Result<Option<(u64,Box<ModeChangeRow>)>>{
    match selected.table_cell::<Cell>(mode_change_key(selected.generation,execution).map_err(err)?)?{
        None=>Ok(None),Some((revision,Cell::ModeChange(row)))=>Ok(Some((revision,row))),
        _=>Err(err("invalid original materialization mode change cell")),
    }
}
fn current(selected:&mut Selected<'_, '_>,intent:&ModeChangeIntent,now:InstantValue)->io::Result<Option<Box<Declaration>>>{
    let request=&intent.original.request;
    let Some((at,Cell::Declared(declaration)))=selected.table_cell::<Cell>(request.identity.key(selected.generation).map_err(err)?)?
        else{return Ok(None)};
    if declaration.identity!=request.identity||declaration.suspended||declaration.updated>now
        ||declaration.epoch.checked_add(1)!=Some(request.epoch)||!intent.fence.matches(&declaration){return Ok(None)}
    let schedule=match super::materialization::schedule(selected,&declaration){
        Ok(Some(value))=>value,Err(PlanError::Storage(error))=>return Err(error),_=>return Ok(None)};
    if schedule.lease.is_some()||schedule.definition_revision!=intent.fence.previous_definition_revision||at<schedule.definition_revision
        ||selected.exhausted{return Ok(None)}
    // Until the existing revision-bound reverse links support atomic definition
    // replacement, never silently invalidate an already declared dependent.
    let prefix=meta_protocol::source::materialization::DependencyLink::prefix(selected.generation,
        &request.identity.name.tenant,request.identity.incarnation,true).map_err(err)?;
    let mut incoming=false;
    let complete=selected.table_range::<Cell>(&prefix,1,|_,page|{incoming|=!page.rows.is_empty();Ok(())})?;
    if incoming||!complete||selected.exhausted{return Ok(None)}
    Ok(Some(declaration))
}
pub(in crate::source) fn authorize(selected:&mut Selected<'_, '_>,intent:&ModeChangeIntent,route:&MetaScopeRoute,now:InstantValue,
    policy:&SourceScopePolicy,provider:&rustls::crypto::CryptoProvider)->io::Result<Option<SourceAuthorization>>{
    let request=&intent.original.request;let actor=&request.identity.subject;let query=&request.owner.execution_id;
    let Some(subject)=selected.subject(query.as_bytes())? else{return Ok(None)};
    if subject.principal!=actor.principal||subject.tenant!=actor.tenant||subject.query_operation_id!=query.as_bytes()
        ||subject.statement_sha256!=intent.statement_sha256().map_err(err)?{return Ok(None)}
    let Action::Define(draft,action)=&intent.original.action else{return Ok(None)};
    if !draft.allowed(request,&policy.frame_provider)||!selected.source_provider_actor(RootActorRole::SemanticDefinitionProvider,
        draft.provider,draft.enrollment,route)?{return Ok(None)}
    if let OriginalAction::Ack(proof)=action{
        let Some((_,original))=row(selected,query)?else{return Ok(None)};
        if original.committed.is_some()||!original.matches_intent(intent){return Ok(None)}
        let matches=match &original.pending.phase{
            FrameTransferPhase::Started{start_sha256}=>*start_sha256==proof.start_sha256,
            FrameTransferPhase::Acknowledged{start_sha256,revision}|FrameTransferPhase::Verified{start_sha256,revision}=>
                *start_sha256==proof.start_sha256&&*revision==proof.revision,
            FrameTransferPhase::Reserved=>false,
        };
        return Ok((matches&&!selected.exhausted).then_some(SourceAuthorization{expires_at:None}))
    }
    let Some(auth)=statement::authorize(selected,&request.owner,request.acceptance,subject,request.revision,route,now,provider)? else{return Ok(None)};
    if current(selected,intent,now)?.is_none(){return Ok(None)}
    let Some(owned)=load_acl(selected,&actor.tenant,&actor.principal)?else{return Ok(None)};
    let refs=owned.refs();let Ok(acl)=owned.view(&refs).scope_privileges(&actor.principal,&actor.tenant)else{return Ok(None)};
    if !iceberg::covers_tables(&acl,&request.identity.name.catalog,Some(&request.identity.name.schema),"CREATE_TABLE")
        ||!super::materialization::visible(selected,&request.identity,&acl,"ALTER")?||selected.exhausted{return Ok(None)}
    Ok(Some(auth))
}
/// The original verified replacement must be committed before its private seed
/// may own any output. Current declaration and schedule remain unchanged here.
pub(super) fn selected(selected:&mut Selected<'_, '_>,seed:&Seed,now:InstantValue)->io::Result<Option<Box<ModeChangeRow>>>{
    let Some((at,original))=row(selected,&seed.request.owner.execution_id)?else{return Ok(None)};
    if original.committed.map(|cut|cut.index)!=Some(at)||!original.matches_seed(seed){return Ok(None)}
    let intent=ModeChangeIntent{fence:original.fence.clone(),original:meta_protocol::source::materialization::Intent{
        request:original.pending.request.clone(),action:Action::Define(Box::new(original.pending.draft.clone()),OriginalAction::Reserve)}};
    if current(selected,&intent,now)?.as_deref()!=Some(original.previous.as_ref()){return Ok(None)}
    Ok(Some(original))
}

impl Transition<'_>{
    pub(super) fn materialization_mode_change(&mut self,selected:&mut Selected<'_, '_>,intent:&ModeChangeIntent)->Result<Mutation,PlanError>{
        let cmd=self.cmd;let now=cmd.observed_at;
        if authorize(selected,intent,&cmd.route,now,self.scope_policy,self.provider)?.is_none(){return Err(PlanError::Denied)}
        if let Some(replay)=self.admit_ddl(selected)?{return Ok(replay)}
        let request=&intent.original.request;let g=selected.generation;
        let Action::Define(draft,action)=&intent.original.action else{return Err(PlanError::Denied)};
        let prior=row(selected,&request.owner.execution_id)?;
        let mut entered_now=false;let mut start=None;
        let original=match action{
            OriginalAction::Reserve=>{
                if prior.is_some(){return Err(super::refresh::conflict())}
                ModeChangeRow{fence:intent.fence.clone(),original_statement_sha256:intent.statement_sha256().map_err(err)?,
                    pending:meta_protocol::source::materialization::Pending{request:request.clone(),draft:(**draft).clone(),reserved:self.applied,
                        phase:FrameTransferPhase::Reserved,cuts:OriginalTransferCuts::reserved()},
                    previous:current(selected,intent,now)?.ok_or(PlanError::Denied)?,committed:None}
            }
            _=>{
                let Some((_,mut prior))=prior else{return Err(super::refresh::conflict())};
                if !prior.matches_intent(intent)||prior.committed.is_some(){return Err(super::refresh::conflict())}
                if let OriginalAction::Commit(proof)=action{
                    let FrameTransferPhase::Verified{start_sha256,revision}=&prior.pending.phase else{return Err(super::refresh::conflict())};
                    if *start_sha256!=proof.start_sha256||*revision!=proof.revision{return Err(super::refresh::conflict())}
                    prior.committed=Some(self.applied);start=Some(*start_sha256);
                }else{
                    prior.pending.advance(action,cmd.intent_sha256,self.applied).map_err(|_|super::refresh::conflict())?;
                    start=Some(action.proof().map_or(cmd.intent_sha256,|p|p.start_sha256));
                    entered_now=matches!(action,OriginalAction::Start);
                }
                *prior
            }
        };
        let changes=vec![super::refresh::put(Cell::ModeChange(Box::new(original)),g,self.applied.index)?];
        Ok(Mutation{changes,entered_now,receipt:SourceAuthorityReceipt{operation_id:cmd.operation_id.clone(),intent_sha256:cmd.intent_sha256,
            absolute_deadline:cmd.absolute_deadline,applied_revision:self.applied.index,
            outcome:SourceOutcome::MaterializationModeChange(Outcome{action:intent.original.number(),checkpoint:request.identity.incarnation,epoch:request.epoch,start})}})
    }
}
