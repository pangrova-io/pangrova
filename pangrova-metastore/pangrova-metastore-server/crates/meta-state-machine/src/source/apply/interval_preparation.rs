// SPDX-License-Identifier: Apache-2.0
//! Hold the three original interval endpoints under the original accepted
//! foreground DDL before opening any versioned historical SDK object. The
//! later seed and freeze must consume this exact single pre-freeze cut.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::materialization::{
        clock_key, retained_interval_roster, Declaration, IntervalPreparation, IntervalPreparationIntent,
        MaterializationCell as Cell, RetainedRole, RetainedSourceUse, Seed,
    },
    storage::PersistedLogId,
};
pub(in crate::source) type Selection=(IntervalPreparation,RetainedSourceUse,RetainedSourceUse,RetainedSourceUse);
type Authorized=(SourceAuthorization,Box<Declaration>);

/// Never trust the client's historical public evidence as original authority.
fn selected_authority(selected:&mut Selected<'_, '_>,intent:&IntervalPreparationIntent,current_clock:u64,route:&MetaScopeRoute,
    now:InstantValue,provider:&rustls::crypto::CryptoProvider)->io::Result<Option<Authorized>>{
    let request=&intent.request;
    if selected.original_publication_revision(&request.owner)?!=Some(intent.publication_revision){
        return Ok(None)
    }
    let Some((clock,Cell::Clock(tenant)))=selected.table_cell::<Cell>(clock_key(selected.generation,&request.identity.name.tenant).map_err(err)?)?
        else{return Ok(None)};
    if clock!=current_clock||tenant!=request.identity.name.tenant{return Ok(None)}
    let Some(subject)=selected.subject(request.owner.execution_id.as_bytes())? else{return Ok(None)};
    if subject.statement_sha256!=intent.digest().map_err(err)?||subject.principal!=request.identity.subject.principal
        ||subject.tenant!=request.identity.subject.tenant||subject.query_operation_id!=request.owner.execution_id.as_bytes(){
        return Ok(None)
    }
    let Some(auth)=statement::authorize(selected,&request.owner,request.acceptance,subject,request.revision,route,now,provider)?
        else{return Ok(None)};
    let Some(through)=auth.expires_at else{return Ok(None)};
    if through<=now{return Ok(None)}
    let Some((at,Cell::Declared(declaration)))=selected.table_cell::<Cell>(request.identity.key(selected.generation).map_err(err)?)?
        else{return Ok(None)};
    if declaration.identity!=request.identity||declaration.original.content_sha256!=intent.definition_sha256
        ||declaration.epoch.checked_add(1)!=Some(request.epoch)||declaration.suspended
        ||declaration.updated>now||at>intent.publication_revision
        ||declaration.active.as_ref().map(|active|active.id)!=Some(intent.base_generation){
        return Ok(None)
    }
    let Some(schedule)=convert(super::materialization::schedule(selected,&declaration))?.flatten() else{return Ok(None)};
    if schedule.definition_revision!=intent.definition_revision
        ||schedule.lease.as_ref().is_some_and(|lease|lease.execution_id!=request.owner.execution_id||lease.revoked){
        return Ok(None)
    }
    let Some(owned)=load_acl(selected,&request.identity.subject.tenant,&request.identity.subject.principal)? else{return Ok(None)};
    let refs=owned.refs();
    let Ok(acl)=owned.view(&refs).scope_privileges(&request.identity.subject.principal,&request.identity.subject.tenant)
        else{return Ok(None)};
    if !iceberg::covers_tables(&acl,&request.identity.name.catalog,Some(&request.identity.name.schema),"CREATE_TABLE")
        ||!super::materialization::visible(selected,&request.identity,&acl,"ALTER")?||selected.exhausted{
        return Ok(None)
    }
    Ok(Some((auth,declaration)))
}

fn convert<T>(result:Result<T,PlanError>)->io::Result<Option<T>>{
    match result{Ok(value)=>Ok(Some(value)),Err(PlanError::Storage(error))=>Err(error),Err(_)=>Ok(None)}
}

pub(in crate::source) fn authorize(selected:&mut Selected<'_, '_>,intent:&IntervalPreparationIntent,
    route:&MetaScopeRoute,now:InstantValue,provider:&rustls::crypto::CryptoProvider)->io::Result<Option<SourceAuthorization>>{
    Ok(selected_authority(selected,intent,intent.publication_revision,route,now,provider)?.map(|(auth,_)|auth))
}

fn roles(selected:&mut Selected<'_, '_>,intent:&IntervalPreparationIntent,declaration:&Declaration,
    applied:PersistedLogId,through:InstantValue,route:&MetaScopeRoute,now:InstantValue,
    provider:&rustls::crypto::CryptoProvider)->Result<Selection,PlanError>{
    let target=super::retained::ordinary_target(selected,&intent.request,intent.target_head_revision,
        intent.definition_revision,applied,now,through,route,provider)?;
    if target.snapshot!=Some(intent.target_snapshot)||target.head_sha256!=intent.target_head_sha256{return Err(PlanError::Denied)}
    let (before,base)=super::retained::interval_roles(selected,declaration,intent.definition_sha256,intent.base_generation,
        intent.before_retained_use_sha256,intent.before_snapshot,intent.target_snapshot,&target,route,now,provider)?;
    let prepared=IntervalPreparation{original:intent.clone(),held_at:applied,
        roster_sha256:retained_interval_roster(&target,&before,&base).map_err(err)?,consumed_at:None};
    prepared.require_roles(&target,&before,&base).map_err(err)?;
    for row in [&target,&before,&base]{
        let Some(policy)=super::native_origin::current_for_retained(selected,route,now,provider,row)? else{return Err(PlanError::Denied);};
        let expected=policy.body.namespace(policy.original.clone()).map_err(err)?;
        if IntervalPreparation::require_role_namespace(row,&expected).is_err(){return Err(PlanError::Denied);}
    }
    Ok((prepared,target,before,base))
}

fn held(selected:&mut Selected<'_, '_>,intent:&IntervalPreparationIntent,role:RetainedRole,
    cut:u64)->io::Result<Option<RetainedSourceUse>>{
    let g=selected.generation;
    let Some((at,Cell::RetainedSource(row)))=selected.table_cell::<Cell>(super::retained::selected_key(g,&intent.request.owner.execution_id,role)?)?
        else{return Ok(None)};
    if at!=cut||row.held_at.index!=cut||row.role!=role||row.released.is_some(){return Ok(None)}
    let hold=row.hold().map_err(err)?;
    if selected.table_cell::<Cell>(hold.key(g).map_err(err)?)?!=Some((cut,Cell::RetainedHold(Box::new(hold)))){return Ok(None)}
    Ok(Some(*row))
}

/// Exact pre-freeze original row, original reverse holds and actual source
/// versions reselected on the same authenticated current cut.
pub(in crate::source) fn current_original(selected:&mut Selected<'_, '_>,intent:&IntervalPreparationIntent,
    route:&MetaScopeRoute,now:InstantValue,provider:&rustls::crypto::CryptoProvider)->io::Result<Option<(InstantValue,Selection)>>{
    let Some((at,Cell::IntervalPreparation(prepared)))=selected.table_cell::<Cell>(intent.key(selected.generation).map_err(err)?)?
        else{return Ok(None)};
    if prepared.original!=*intent||prepared.consumed_at.map_or(prepared.held_at.index!=at,|v|v.index!=at){return Ok(None)}
    // The original freeze itself advances the tenant's publication clock. A
    // post-freeze reader may cross precisely that own CAS, not an unrelated
    // later cut or a refreshed declaration. The original anchor's cut remains
    // immutable, and the exact consumed row must be the matching frozen draft.
    let current_clock=if let Some(consumed)=prepared.consumed_at{
        let Some((at,Cell::Refresh{original,retained_interval_sha256,..}))=selected.table_cell::<Cell>(
            meta_protocol::source::materialization::refresh_key(selected.generation,&intent.request.owner.execution_id).map_err(err)?)?
            else{return Ok(None)};
        if at!=consumed.index||!intent.matches_seed(&original.seed())||retained_interval_sha256!=Some(prepared.roster_sha256){return Ok(None)}
        consumed.index
    }else{intent.publication_revision};
    let Some((auth,declaration))=selected_authority(selected,intent,current_clock,route,now,provider)? else{return Ok(None)};
    let Some(through)=auth.expires_at else{return Ok(None)};
    let cut=prepared.held_at.index;
    let (Some(target),Some(before),Some(base))=(held(selected,intent,RetainedRole::Target,cut)?,
        held(selected,intent,RetainedRole::Before,cut)?,held(selected,intent,RetainedRole::BasePhysical,cut)?)
        else{return Ok(None)};
    if prepared.require_roles(&target,&before,&base).is_err(){return Ok(None)}
    let Some((reselected,t,b,p))=convert(roles(selected,intent,&declaration,prepared.held_at,through,route,now,provider))?
        else{return Ok(None)};
    if reselected.roster_sha256!=prepared.roster_sha256||t!=target||b!=before||p!=base||selected.exhausted{return Ok(None)}
    Ok(Some((through,(*prepared,target,before,base))))
}

pub(super) fn current(seed:&Seed,selected:&mut Selected<'_, '_>,route:&MetaScopeRoute,
    now:InstantValue,provider:&rustls::crypto::CryptoProvider,consumed:bool)->io::Result<Option<Selection>>{
    let Some((_,Cell::IntervalPreparation(prepared)))=selected.table_cell::<Cell>(
        meta_protocol::source::materialization::interval_preparation_key(selected.generation,&seed.request.owner.execution_id).map_err(err)?)?
        else{return Ok(None)};
    if !prepared.original.matches_seed(seed)||prepared.consumed_at.is_some()!=consumed{return Ok(None)}
    Ok(current_original(selected,&prepared.original,route,now,provider)?.map(|(_,value)|value))
}

pub(super) fn seed_authorized(seed:&Seed,selected:&mut Selected<'_, '_>,route:&MetaScopeRoute,
    now:InstantValue,provider:&rustls::crypto::CryptoProvider)->io::Result<bool>{
    let Some((_,Cell::IntervalPreparation(prepared)))=selected.table_cell::<Cell>(
        meta_protocol::source::materialization::interval_preparation_key(selected.generation,&seed.request.owner.execution_id).map_err(err)?)?
        else{return Ok(false)};
    Ok(prepared.original.matches_seed(seed)&&current_original(selected,&prepared.original,route,now,provider)?.is_some())
}

impl Transition<'_>{
    pub(super) fn materialization_interval_preparation(&mut self,selected:&mut Selected<'_, '_>,intent:&IntervalPreparationIntent)
        ->Result<Mutation,PlanError>{
        let cmd=self.cmd;let now=cmd.observed_at;
        let Some((auth,declaration))=selected_authority(selected,intent,intent.publication_revision,&cmd.route,now,self.provider)? else{return Err(PlanError::Denied)};
        if let Some(replay)=self.admit_ddl(selected)?{
            if current_original(selected,intent,&cmd.route,now,self.provider)?.is_none(){return Err(PlanError::Denied)}
            return Ok(replay)
        }
        let g=selected.generation;
        let key=intent.key(g).map_err(err)?;
        if selected.table_cell::<Cell>(key)?.is_some(){return Err(super::refresh::conflict())}
        let (prepared,target,before,base)=roles(selected,intent,&declaration,self.applied,
            auth.expires_at.ok_or(PlanError::Denied)?,&cmd.route,now,self.provider)?;
        let mut changes=Vec::new();
        for row in [&target,&before,&base]{changes.extend(super::retained::hold_changes(selected,row,self.applied.index)?)}
        changes.push(super::refresh::put(Cell::IntervalPreparation(Box::new(prepared)),g,self.applied.index)?);
        if selected.exhausted{return Err(PlanError::Denied)}
        Ok(Mutation{changes,entered_now:false,receipt:SourceAuthorityReceipt{
            operation_id:cmd.operation_id.clone(),intent_sha256:cmd.intent_sha256,absolute_deadline:cmd.absolute_deadline,
            applied_revision:self.applied.index,outcome:SourceOutcome::MaterializationIntervalPreparation(intent.digest().map_err(err)?),
        }})
    }
}
