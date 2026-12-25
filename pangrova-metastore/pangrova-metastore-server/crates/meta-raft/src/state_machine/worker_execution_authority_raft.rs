//! Single pinned root read for one originally admitted Worker task; the fixed
//! source and execution routes are selected here, never generic caller lookup.
use super::*;
use meta_state_machine::{WorkerExecutionProofIntent,SelectedWorkerExecutionProof};
#[derive(Clone,Debug)]
pub struct WorkerExecutionAuthorityObservation{
 pub root:MetaScopeRoute,pub worker_registry:MetaScopeRoute,pub source:MetaScopeRoute,pub applied:PersistedLogId,
 pub observed:InstantValue,pub expires_at:InstantValue,pub selected:SelectedWorkerExecutionProof,
}
pub(crate) async fn read_worker_execution_authority(root:&ActualRaft,root_route:MetaScopeRoute,registry:MetaScopeRoute,intent:WorkerExecutionProofIntent,
 certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)->Result<WorkerExecutionAuthorityObservation,ReadFailure>{
 let initial=clock.now().map_err(|_|ReadFailure::Unavailable)?;
 let clock=super::super::ReceiptAdmissionObservationClock::new(clock,deadline,initial).map_err(|_|ReadFailure::Unavailable)?;
 let cut=with_verified_view(root,deadline,clock.clone(),move|inner,view,selected,cluster,group,applied,observed|{
  if root_route.scope_id!=ROOT_DIRECTORY_SCOPE||registry.scope_id!=meta_protocol::worker_model::WORKER_REGISTRY_SCOPE{return Ok(Err(ReadFailure::StaleRoute))}
  let(source,_)=match selected_route(inner,view,selected,cluster,group,applied,observed,SECURITY_SOURCE_PUBLICATION_SCOPE)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let(execution,_)=match selected_route(inner,view,selected,cluster,group,applied,observed,meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let(_,_,actor)=match select_actor(inner,view,selected,cluster,group,applied,observed,&source,&RootActorRole::Worker,certificate,None)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  if actor.root_route!=root_route||actor.registry_route!=registry{return Ok(Err(ReadFailure::StaleRoute))}
  let(_,floor)=match super::super::authority_read::require_live_ordinary_floor(inner,view,observed)?{Ok(v)=>v,Err(e)=>return Ok(Err(e))};
  let membership=crate::codec::stored_from_library(&selected.applied.1);
  let Some(v)=meta_state_machine::read_worker_execution_authority(view,selected.generation,applied,&source,&execution,&intent,&actor,observed,membership,inner.apply_limits,inner.crypto_provider()?)?else{return Ok(Err(ReadFailure::PermissionDenied))};
  let expires_at=deadline.absolute.min(v.expires_at).min(floor).min(state_model::plus_millis(deadline.start_wall,5000).map_err(err)?);
  if expires_at<=observed{return Ok(Err(ReadFailure::DeadlineExceeded))}
  Ok(Ok(WorkerExecutionAuthorityObservation{root:root_route,worker_registry:registry,source,applied,observed,expires_at,selected:v}))
  }).await?;
 let final_wall=clock.now().map_err(|_|ReadFailure::Unavailable)?;
 if final_wall<cut.observed||final_wall>=cut.value.expires_at{return Err(ReadFailure::DeadlineExceeded)}
 let narrowed=deadline.shorten_to(final_wall,cut.value.expires_at).map_err(|e|match e{super::super::read_deadline::DeadlineFailure::Exceeded=>ReadFailure::DeadlineExceeded,super::super::read_deadline::DeadlineFailure::ClockRegressed=>ReadFailure::Unavailable})?;
 super::super::current_anchor_read::deadline_check(narrowed,clock.as_ref(),Some(final_wall))?;
 Ok(cut.value)
}
